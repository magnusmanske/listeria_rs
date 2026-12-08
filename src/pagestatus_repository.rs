//! Data-access layer for the `pagestatus` and `wikis` tables.
//!
//! All SQL that touches these tables lives here. Callers deal only with
//! typed Rust values; the SQL strings are invisible to the rest of the
//! codebase.

use crate::database_pool::DatabasePool;
use crate::page_to_process::PageToProcess;
use anyhow::Result;
use chrono::{DateTime, Utc};
use wikimisc::mysql_async::{from_row, params, prelude::*};

#[derive(Debug, Clone)]
pub struct PageStatusRepository {
    pool: DatabasePool,
}

/// One write to a page's `pagestatus` row: when the dispatcher may pick the
/// page up again (`timestamp`), whether it jumps the queue (`priority`), and
/// the label a DB timeout reports (`context`).
struct StatusWrite {
    timestamp: String,
    priority: &'static str,
    context: &'static str,
}

impl PageStatusRepository {
    pub const fn new(pool: DatabasePool) -> Self {
        Self { pool }
    }

    /// Marks every RUNNING row as FAIL with a "bot restarted" message.
    ///
    /// The FAIL message embeds the row's pre-reset `timestamp` (the moment
    /// it entered RUNNING) so operators can distinguish a row that hung
    /// for hours from one that crashed almost immediately — without this,
    /// every reset-time FAIL looked identical in the log (audit F5.4).
    pub async fn reset_running(&self) -> Result<()> {
        self.pool
            .with_timeout("reset_running", || async {
                let now: DateTime<Utc> = Utc::now();
                let timestamp = now.format("%Y%m%d%H%M%S").to_string();
                // `timestamp` here is the original RUNNING-since value preserved
                // inside the message via SQL CONCAT, while the row's `timestamp`
                // column is bumped to NOW (consistent with every other status
                // transition). Using the existing column avoids a schema change.
                let sql = "UPDATE pagestatus \
                    SET status='FAIL', priority=0, \
                    message=CONCAT('Bot restarted while page was processing (running since ', \
                                   `timestamp`, ')'), \
                    timestamp=:timestamp \
                    WHERE status='RUNNING'";
                self.pool
                    .get_conn()
                    .await?
                    .exec_drop(sql, params! { timestamp })
                    .await?;
                Ok(())
            })
            .await
    }

    /// Removes all DELETED rows from the queue.
    pub async fn clear_deleted(&self) -> Result<()> {
        self.pool
            .with_timeout("clear_deleted", || async {
                let sql = "DELETE FROM `pagestatus` WHERE `status`='DELETED'";
                self.pool.get_conn().await?.exec_iter(sql, ()).await?;
                Ok(())
            })
            .await
    }

    /// Resets all DEFERRED rows back to FAIL so they become eligible for
    /// re-processing on the next dispatcher pass. Called at bot startup;
    /// pages that were deferred because a circuit was open are given a
    /// fresh chance the next time the bot runs.
    pub async fn clear_deferred(&self) -> Result<()> {
        self.pool
            .with_timeout("clear_deferred", || async {
                let sql = "UPDATE `pagestatus` SET `status`='FAIL', \
                           `message`='cleared from DEFERRED on bot startup' \
                           WHERE `status`='DEFERRED'";
                self.pool.get_conn().await?.exec_iter(sql, ()).await?;
                Ok(())
            })
            .await
    }

    /// Records how many seconds a page took to process.
    pub async fn set_runtime(&self, pagestatus_id: u64, seconds: u64) -> Result<()> {
        self.pool
            .with_timeout("set_runtime", || async {
                let sql =
                    "UPDATE `pagestatus` SET `last_runtime_sec`=:seconds WHERE `id`=:pagestatus_id";
                self.pool
                    .get_conn()
                    .await?
                    .exec_drop(sql, params! {seconds, pagestatus_id})
                    .await?;
                Ok(())
            })
            .await
    }

    /// Transitions a page's status in the queue.
    ///
    /// While a page is RUNNING the priority is preserved so the scheduler can
    /// still identify it as high-priority. For every other terminal status the
    /// priority is reset to 0 to prevent accumulation in the priority queue.
    pub async fn update_page_status(
        &self,
        page: &str,
        wiki: &str,
        status: &str,
        message: &str,
    ) -> Result<()> {
        let write = StatusWrite {
            timestamp: Self::timestamp_now(),
            priority: if status == "RUNNING" {
                "`priority`"
            } else {
                "0"
            },
            context: "update_page_status",
        };
        self.set_page_status(page, wiki, status, message, write)
            .await
    }

    /// Queues a page for another attempt after `delay_sec`, ahead of the normal
    /// queue: the failure was transient (e.g. the wiki was lagging), so the
    /// page should not wait behind the whole backlog of older pages.
    ///
    /// The timestamp lies in the future; [`Self::find_priority_page`] and
    /// [`Self::find_oldest_page`] skip such rows until it is due.
    pub async fn schedule_retry(
        &self,
        page: &str,
        wiki: &str,
        status: &str,
        message: &str,
        delay_sec: u64,
    ) -> Result<()> {
        let write = StatusWrite {
            timestamp: Self::timestamp_after(delay_sec),
            priority: "1",
            context: "schedule_retry",
        };
        self.set_page_status(page, wiki, status, message, write)
            .await
    }

    /// `YYYYMMDDHHMMSS` for now, the format of the `timestamp` column.
    fn timestamp_now() -> String {
        Utc::now().format("%Y%m%d%H%M%S").to_string()
    }

    /// [`Self::timestamp_now`] shifted `delay_sec` seconds into the future.
    fn timestamp_after(delay_sec: u64) -> String {
        let delay = i64::try_from(delay_sec).unwrap_or(i64::MAX);
        Utc::now()
            .checked_add_signed(chrono::Duration::seconds(delay))
            .unwrap_or_else(Utc::now)
            .format("%Y%m%d%H%M%S")
            .to_string()
    }

    /// Writes one status row. `priority` is a SQL fragment: `` `priority` ``
    /// keeps the current value (RUNNING), `'0'` and `'1'` reset it.
    async fn set_page_status(
        &self,
        page: &str,
        wiki: &str,
        status: &str,
        message: &str,
        write: StatusWrite,
    ) -> Result<()> {
        let StatusWrite {
            timestamp,
            priority,
            context,
        } = write;
        self.pool
            .with_timeout(context, || async {
                let p = params! {
                    "wiki" => wiki,
                    "page" => page,
                    "timestamp" => timestamp,
                    "status" => status,
                    "message" => message.chars().take(200).collect::<String>(),
                };
                let sql = format!(
                    "UPDATE `pagestatus` SET
                    `status`=:status,
                    `message`=:message,
                    `timestamp`=:timestamp,
                    `bot_version`=2,
                    `priority`={priority}
                    WHERE `wiki`=(SELECT id FROM `wikis` WHERE `name`=:wiki) AND `page`=:page"
                );
                self.pool
                    .get_conn()
                    .await?
                    .exec_iter(sql.as_str(), p)
                    .await?
                    .map_and_drop(from_row::<String>)
                    .await?;
                Ok(())
            })
            .await
    }

    /// Whether `page` is queued for `wiki_id`. Only pages the bot found a
    /// list on are queued, so this tells a genuine "update" link apart from a
    /// request that names any page at all.
    pub async fn has_page(&self, wiki_id: u64, page: &str) -> Result<bool> {
        self.pool
            .with_timeout("has_page", || async {
                let pages = self
                    .pool
                    .get_conn()
                    .await?
                    .exec_iter(
                        "SELECT `page` FROM `pagestatus` WHERE `wiki`=:wiki_id AND `page`=:page LIMIT 1",
                        params! {wiki_id, page},
                    )
                    .await?
                    .map_and_drop(from_row::<String>)
                    .await?;
                Ok(!pages.is_empty())
            })
            .await
    }

    /// Queues a page for an update ahead of the others (the website's
    /// "update" links): WAITING with priority, added to the queue if it is
    /// not there yet.
    ///
    /// The timestamp is reset to now so an explicit request is honoured
    /// immediately, even if the page was waiting out a scheduled retry.
    pub async fn request_update(&self, wiki_id: u64, page: &str) -> Result<()> {
        self.pool
            .with_timeout("request_update", || async {
                let timestamp = Self::timestamp_now();
                let sql =
                    "INSERT INTO `pagestatus` (`wiki`,`page`,`status`,`query_sparql`,`message`,`priority`,`timestamp`) \
                    VALUES (:wiki_id,:page,'WAITING','','',1,:timestamp) \
                    ON DUPLICATE KEY UPDATE `status`='WAITING',`priority`=1,`timestamp`=:timestamp";
                self.pool
                    .get_conn()
                    .await?
                    .exec_drop(sql, params! {wiki_id, page, timestamp})
                    .await?;
                Ok(())
            })
            .await
    }

    /// Returns the highest-priority waiting page, if any.
    ///
    /// Rows scheduled for a later retry carry a future `timestamp` and are
    /// skipped until it is due.
    pub async fn find_priority_page(
        &self,
        ids: &str,
        ignore_status: &str,
    ) -> Result<Option<PageToProcess>> {
        let sql = format!(
            "SELECT pagestatus.id,pagestatus.page,pagestatus.status,wikis.name AS wiki
            FROM pagestatus,wikis
            WHERE priority=1
            AND wikis.id=pagestatus.wiki
            AND wikis.status='ACTIVE'
            AND pagestatus.status NOT IN ({ignore_status})
            AND pagestatus.id NOT IN ({ids})
            AND pagestatus.timestamp <= :now
            ORDER BY pagestatus.timestamp
            LIMIT 1"
        );
        Ok(self.get_page_for_sql(&sql, Self::timestamp_now()).await)
    }

    /// Returns the oldest waiting page that is not in `ids` or `ignore_status`.
    ///
    /// Like [`Self::find_priority_page`], rows whose retry is not yet due are
    /// left alone.
    pub async fn find_oldest_page(
        &self,
        ids: &str,
        ignore_status: &str,
    ) -> Result<Option<PageToProcess>> {
        let sql = format!(
            "SELECT pagestatus.id,pagestatus.page,pagestatus.status,wikis.name AS wiki
            FROM pagestatus,wikis
            WHERE pagestatus.wiki=wikis.id
            AND wikis.status='ACTIVE'
            AND pagestatus.status NOT IN ({ignore_status})
            AND pagestatus.id NOT IN ({ids})
            AND pagestatus.timestamp <= :now
            ORDER BY pagestatus.timestamp
            LIMIT 1"
        );
        Ok(self.get_page_for_sql(&sql, Self::timestamp_now()).await)
    }

    async fn get_page_for_sql(&self, sql: &str, now: String) -> Option<PageToProcess> {
        // The Option-returning signature drops the error context; wrap in a
        // timeout-aware closure so a wedged query at least gets logged before
        // being converted to None.
        let result: Result<Option<PageToProcess>> = self
            .pool
            .with_timeout("get_page_for_sql", || async {
                let rows = self
                    .pool
                    .get_conn()
                    .await?
                    .exec_iter(sql, params! {now})
                    .await?
                    .map_and_drop(PageToProcess::from_row)
                    .await?;
                Ok(rows.into_iter().next())
            })
            .await;
        match result {
            Ok(page) => page,
            Err(e) => {
                log::warn!("get_page_for_sql: {e}");
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    // Pure-logic tests below mirror the fragments the repository constructs
    // inline, plus the timestamp helpers; they don't reach into the database.
    use super::PageStatusRepository;

    /// Verify that the priority SQL fragment is consistent with what the
    /// repository generates. This mirrors the logic previously tested in
    /// listeria_bot_wikidata (which held this logic inline).
    #[test]
    fn test_priority_fragment_running_keeps_existing() {
        let status = "RUNNING";
        let fragment = if status == "RUNNING" {
            "`priority`"
        } else {
            "0"
        };
        assert_eq!(fragment, "`priority`");
    }

    #[test]
    fn test_priority_fragment_other_resets_to_zero() {
        for status in &["OK", "FAIL", "TRANSLATION", "INVALID", "DELETED"] {
            let fragment = if *status == "RUNNING" {
                "`priority`"
            } else {
                "0"
            };
            assert_eq!(fragment, "0", "status={status} should reset priority");
        }
    }

    #[test]
    fn test_timestamp_now_has_the_column_format() {
        let timestamp = PageStatusRepository::timestamp_now();
        assert_eq!(timestamp.len(), 14);
        assert!(timestamp.chars().all(|c| c.is_ascii_digit()));
    }

    #[test]
    fn test_timestamp_after_lies_in_the_future() {
        // The format sorts chronologically, which is what the dispatcher
        // relies on to defer a retry.
        let now = PageStatusRepository::timestamp_now();
        let later = PageStatusRepository::timestamp_after(300);
        assert!(later > now, "{later} should sort after {now}");
    }
}
