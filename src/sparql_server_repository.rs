//! Data-access layer for the `sparql_server` table.
//!
//! One row per wiki page with a single Wikidata list, recording which SPARQL
//! server that list uses and, in `note`, why it was not moved to QLever
//! automatically. The table is an operator overview, not part of the
//! processing pipeline: a failed write is logged and never fails the page.
//!
//! Pages with several lists are skipped for now, as the table is keyed by
//! page and it would be ambiguous which list a row describes.

use crate::database_pool::DatabasePool;
use anyhow::Result;
use wikimisc::mysql_async::{params, prelude::*};

/// Maximum length of `note`; the column is `varchar(1024)`.
const MAX_NOTE_LENGTH: usize = 1024;
/// Maximum length of `server`; the column is `varchar(255)`.
const MAX_SERVER_LENGTH: usize = 255;

#[derive(Debug, Clone)]
pub struct SparqlServerRepository {
    pool: DatabasePool,
}

impl SparqlServerRepository {
    pub const fn new(pool: DatabasePool) -> Self {
        Self { pool }
    }

    /// Creates the table if it does not exist yet. Called once at bot startup;
    /// [`Self::record`] retries the insert through this when the table is
    /// missing, so one-off commands work too.
    pub async fn ensure_table(&self) -> Result<()> {
        self.pool
            .with_timeout("ensure_sparql_server_table", || async {
                let sql = "CREATE TABLE IF NOT EXISTS `sparql_server` (\
                    `wiki` varchar(255) NOT NULL, \
                    `page` varchar(255) NOT NULL, \
                    `server` varchar(255) NOT NULL, \
                    `note` varchar(1024) NOT NULL DEFAULT '', \
                    `timestamp` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP \
                        ON UPDATE CURRENT_TIMESTAMP, \
                    PRIMARY KEY (`wiki`,`page`)\
                ) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin";
                self.pool.get_conn().await?.exec_drop(sql, ()).await?;
                Ok(())
            })
            .await
    }

    /// Inserts or updates the row for `wiki`/`page`.
    pub async fn record(&self, wiki: &str, page: &str, server: &str, note: &str) -> Result<()> {
        match self.insert(wiki, page, server, note).await {
            Ok(()) => Ok(()),
            Err(error) if is_missing_table(&error) => {
                self.ensure_table().await?;
                self.insert(wiki, page, server, note).await
            }
            Err(error) => Err(error),
        }
    }

    async fn insert(&self, wiki: &str, page: &str, server: &str, note: &str) -> Result<()> {
        let server = truncate(server, MAX_SERVER_LENGTH);
        let note = truncate(note, MAX_NOTE_LENGTH);
        self.pool
            .with_timeout("record_sparql_server", || async {
                let sql = "INSERT INTO `sparql_server` (`wiki`,`page`,`server`,`note`) \
                    VALUES (:wiki,:page,:server,:note) \
                    ON DUPLICATE KEY UPDATE `server`=VALUES(`server`),`note`=VALUES(`note`)";
                self.pool
                    .get_conn()
                    .await?
                    .exec_drop(sql, params! {wiki, page, server, note})
                    .await?;
                Ok(())
            })
            .await
    }
}

fn truncate(value: &str, max: usize) -> String {
    value.chars().take(max).collect()
}

fn is_missing_table(error: &anyhow::Error) -> bool {
    let text = error.to_string().to_ascii_lowercase();
    text.contains("1146") || text.contains("doesn't exist") || text.contains("does not exist")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_truncate_keeps_short_values() {
        assert_eq!(truncate("abc", 5), "abc");
    }

    #[test]
    fn test_truncate_counts_characters_not_bytes() {
        assert_eq!(truncate("äöü", 2), "äö");
    }

    #[test]
    fn test_missing_table_detection() {
        assert!(is_missing_table(&anyhow::anyhow!(
            "Table 'x.sparql_server' doesn't exist"
        )));
        assert!(is_missing_table(&anyhow::anyhow!(
            "ERROR 1146 (42S02): Table 'x.sparql_server' doesn't exist"
        )));
        assert!(!is_missing_table(&anyhow::anyhow!("duplicate entry")));
    }
}
