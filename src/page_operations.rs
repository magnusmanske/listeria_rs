use crate::circuit_breaker::with_breaker;
use crate::listeria_error::ListeriaError;
use crate::listeria_page::ListeriaPage;
use crate::page_element::PageElement;
use crate::telemetry;
use crate::wiki_page_result::{PageStatus, WikiPageResult};
use anyhow::{Result, anyhow};
use std::collections::HashMap;
use std::fmt::Display;
use std::time::Duration;
use wikimisc::mediawiki::media_wiki_error::MediaWikiError;
use wikimisc::retry::{Retry, RetryPolicy};

/// Max MediaWiki API attempts per request (1 initial + retries).
///
/// Used only for transport-level errors (network / timeout / 5xx) at the
/// `post_query_api_json` boundary. API-level errors that arrive as `Ok(json)`
/// with a populated `error` object are not retried — those are semantic
/// failures (e.g. `missingtitle`) where retrying changes nothing.
const MW_API_MAX_ATTEMPTS: u32 = 3;
/// Initial backoff between MediaWiki API retries; doubles each attempt.
const MW_API_INITIAL_BACKOFF_MS: u64 = 250;
/// The retry policy for MediaWiki API calls: [`MW_API_MAX_ATTEMPTS`] attempts,
/// waiting [`MW_API_INITIAL_BACKOFF_MS`] and doubling, every retry logged.
/// Callers retry every error (`run_if(…, |_| true, …)`), except that an edit
/// is not tried again after `maxlag` (see [`is_maxlag`]).
fn mw_api_retry_policy<E: Display + 'static>() -> RetryPolicy<E> {
    RetryPolicy::new(MW_API_MAX_ATTEMPTS - 1)
        .with_initial_backoff(Duration::from_millis(MW_API_INITIAL_BACKOFF_MS))
        .on_retry(log_mw_api_retry)
}

/// Logs a retry with the `operation`, `attempt`, `backoff_ms` and `error`
/// fields, so that the retry behaviour is observable in production.
fn log_mw_api_retry<E: Display>(retry: &Retry<'_, E>) {
    tracing::warn!(
        operation = retry.endpoint,
        attempt = retry.retry,
        backoff_ms = u64::try_from(retry.wait.as_millis()).unwrap_or(u64::MAX),
        error = %retry.error,
        "external call failed; retrying"
    );
}

/// Marks the error of a MediaWiki API reply that was not JSON; such a page is
/// tried again soon (`WikiPageResult::standardize_message`).
pub const NON_JSON_RESPONSE: &str = "NON_JSON_RESPONSE";

/// Converts a MediaWiki client error into the typed error that the queue's
/// retry/defer decisions are made from.
fn mw_api_error(error: MediaWikiError) -> anyhow::Error {
    if is_maxlag(&error) {
        return ListeriaError::MaxLag.into();
    }
    match error {
        error @ MediaWikiError::NonJsonResponse { .. } => {
            ListeriaError::NonJsonResponse(error.to_string()).into()
        }
        other => other.into(),
    }
}

/// Whether the MediaWiki client gave up on an edit because the wiki kept
/// reporting replication lag. The client has already waited through
/// `maxlag_retry_attempts` rounds of that, so trying the edit again here only
/// holds the page for minutes before it is re-queued anyway.
fn is_maxlag(error: &MediaWikiError) -> bool {
    // The MediaWiki crate reports `maxlag` only inside a `String` error, so
    // this substring check is the boundary where it becomes a typed error.
    error.to_string().contains("[MAXLAG]")
}

/// MediaWiki's default `$wgMaxArticleSize` (2048 KiB). Edits above this are
/// rejected by the API with an opaque error, and historically the page could
/// end up truncated mid-wikitext, destroying content after
/// `{{Wikidata list end}}` (issues #118, #179). Refusing to save keeps the
/// existing page intact and surfaces an actionable message instead.
const MAX_PAGE_BYTES: usize = 2048 * 1024;

/// Handles page loading, saving, and update operations for ListeriaPage
#[derive(Debug, Clone, Copy)]
pub struct PageOperations;

impl PageOperations {
    /// Loads a page and extracts all Listeria template blocks.
    pub async fn load_page(
        page: &mut ListeriaPage,
    ) -> Result<Vec<PageElement>, Box<WikiPageResult>> {
        let mut text = Self::load_page_as(page, "wikitext").await?;
        let mut ret = Vec::new();
        let mut again: bool = true;
        while again {
            let mut element = match PageElement::new_from_text(&text, page) {
                Some(pe) => pe,
                None => {
                    again = false;
                    PageElement::new_just_text(&text, page).map_err(|e| Self::fail(page, &e))?
                }
            };
            if again {
                text = element.get_and_clean_after();
            }
            ret.push(element);
        }
        Ok(ret)
    }

    /// Loads page content via the MediaWiki API in the specified format.
    pub async fn load_page_as(
        page: &ListeriaPage,
        mode: &str,
    ) -> Result<String, Box<WikiPageResult>> {
        // When wikitext is already available locally (simulate mode), skip the
        // action=parse round-trip — the API would return the same text unchanged.
        if mode == "wikitext"
            && let Some(t) = page.page_params().simulated_text()
        {
            return Ok(t.clone());
        }

        let mut params: HashMap<String, String> = [("action", "parse"), ("prop", mode)]
            .iter()
            .map(|x| (x.0.to_string(), x.1.to_string()))
            .collect();

        match page.page_params().simulated_text() {
            Some(t) => {
                params.insert("title".to_string(), page.page_params().page().to_string());
                params.insert("text".to_string(), t.clone());
            }
            None => {
                params.insert("page".to_string(), page.page_params().page().to_string());
            }
        }
        let wiki = page.page_params().wiki().to_string();
        let breaker = page.page_params().config().mw_api_circuit_breaker(&wiki);
        let result = with_breaker(
            &breaker,
            || {
                ListeriaError::CircuitOpen {
                    kind: "MW API",
                    target: wiki.clone(),
                }
                .into()
            },
            || async {
                mw_api_retry_policy()
                    .run_if(
                        "load_page_as",
                        |_| true,
                        || async {
                            page.page_params()
                                .mw_api()
                                .post_query_api_json(&params)
                                .await
                        },
                    )
                    .await
                    .map_err(mw_api_error)
            },
        )
        .await
        .map_err(|e| Self::fail(page, &e))?;
        if let Some(error) = result["error"]["code"].as_str() {
            match error {
                "missingtitle" => {
                    return Err(Box::new(WikiPageResult::new(
                        page.page_params().wiki(),
                        page.page_params().page(),
                        PageStatus::Deleted,
                        "Wiki says this page is missing".to_string(),
                    )));
                }
                "invalid" => {
                    return Err(Box::new(WikiPageResult::new(
                        page.page_params().wiki(),
                        page.page_params().page(),
                        PageStatus::Invalid,
                        "Wiki says this page has an invalid title".to_string(),
                    )));
                }
                other => {
                    return Err(Box::new(WikiPageResult::new(
                        page.page_params().wiki(),
                        page.page_params().page(),
                        PageStatus::Fail,
                        other.to_string(),
                    )));
                }
            }
        };
        match result["parse"][mode]["*"].as_str() {
            Some(ret) => Ok(ret.to_string()),
            None => Err(Self::fail(page, &anyhow!("No parse tree for {mode}"))),
        }
    }

    /// Rejects wikitext that MediaWiki would refuse to store (issues #118, #179).
    fn check_page_size(wikitext: &str) -> Result<()> {
        if wikitext.len() > MAX_PAGE_BYTES {
            return Err(anyhow!(
                "Page would be {} bytes, above the {MAX_PAGE_BYTES}-byte MediaWiki limit; \
                 shorten the list (e.g. add a LIMIT to the SPARQL query, drop columns, \
                 or split it across several pages)",
                wikitext.len()
            ));
        }
        Ok(())
    }

    pub async fn save_wikitext_to_page(
        page: &ListeriaPage,
        title: &str,
        wikitext: &str,
        basetimestamp: Option<&str>,
    ) -> Result<()> {
        Self::check_page_size(wikitext)?;
        let page_params = page.page_params();
        let api_arc = page_params.mw_api();
        let mut api = (**api_arc).clone();
        // Token fetch is itself a network call — retry it on transient failure
        // so an edit isn't lost just because the CSRF endpoint flaked.
        // Inline retry inside `get_edit_token_with_retries` because
        // `get_edit_token` borrows `&mut api`, which an `FnMut`-returning-async
        // closure cannot express without escape-of-captured-variable errors.
        let wiki = page_params.wiki().to_string();
        let breaker = page_params.config().mw_api_circuit_breaker(&wiki);
        // Token fetch is inside the breaker — a flapping CSRF endpoint should
        // count against the same wiki budget that the edit POST uses.
        let token = with_breaker(
            &breaker,
            || {
                ListeriaError::CircuitOpen {
                    kind: "MW API",
                    target: wiki.clone(),
                }
                .into()
            },
            || async { Self::get_edit_token_with_retries(&mut api).await },
        )
        .await?;
        let summary = page_params.config().get_edit_summary(&wiki);
        let mut params: HashMap<String, String> = vec![
            ("action", "edit"),
            ("title", title),
            ("text", wikitext),
            ("summary", summary.as_str()),
            ("token", &token),
            ("bot", "1"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        // Lost-update guard: when basetimestamp is set, MediaWiki rejects the
        // edit with an `editconflict` error if any other revision has been
        // saved since we read the page. Without this, a human edit between
        // our load and save would be silently overwritten, and a retried-but-
        // already-landed POST could produce a duplicate edit (audit F2.4).
        if let Some(ts) = basetimestamp {
            params.insert("basetimestamp".to_string(), ts.to_string());
        }
        // Retries on every error but `maxlag`, like the other MediaWiki API
        // calls, although an edit is not idempotent: a POST that landed but whose response was
        // lost is sent again. When `basetimestamp` is set (above), such a
        // repeat becomes an edit conflict rather than a duplicate edit.
        let j = with_breaker(
            &breaker,
            || {
                ListeriaError::CircuitOpen {
                    kind: "MW API",
                    target: wiki.clone(),
                }
                .into()
            },
            || async {
                mw_api_retry_policy()
                    .run_if(
                        "save_wikitext_to_page",
                        |e| !is_maxlag(e),
                        || async { api.post_query_api_json(&params).await },
                    )
                    .await
                    .map_err(mw_api_error)
            },
        )
        .await?;
        match j["error"].as_object() {
            Some(o) => {
                let msg = o["info"].as_str().unwrap_or("Error while saving");
                Err(anyhow!("{msg}"))
            }
            None => {
                telemetry::record_edit();
                Ok(())
            }
        }
    }

    /// Fetches the current revision's `timestamp` via
    /// `action=query&prop=revisions&rvprop=timestamp`.
    ///
    /// Returns `None` when the field is unavailable (deleted page, API
    /// quirk) — callers fall back to saving without a `basetimestamp`,
    /// which preserves the historical no-guard behaviour rather than
    /// failing the whole edit.
    pub async fn load_revision_timestamp(page: &ListeriaPage) -> Option<String> {
        Self::load_revision_timestamp_filtered(page, None).await
    }

    /// Fetches the timestamp of the most recent revision authored by
    /// `bot_username` (from the configuration). Returns `None` when no
    /// username is configured or when the bot has never edited the page.
    ///
    /// Used by the `freq=` template parameter guard so that a fresh page
    /// with edits only from other users does not block the bot's first
    /// run (codeberg #84). The save-time `basetimestamp` guard must keep
    /// using the unfiltered [`load_revision_timestamp`] — it needs to
    /// detect any concurrent edit, not just the bot's own.
    pub async fn load_last_bot_revision_timestamp(page: &ListeriaPage) -> Option<String> {
        let page_params = page.page_params();
        let username = page_params.config().bot_username().to_string();
        if username.is_empty() {
            return None;
        }
        Self::load_revision_timestamp_filtered(page, Some(&username)).await
    }

    async fn load_revision_timestamp_filtered(
        page: &ListeriaPage,
        rvuser: Option<&str>,
    ) -> Option<String> {
        if page.page_params().simulate() {
            return None;
        }
        let mut params: HashMap<String, String> = [
            ("action", "query"),
            ("prop", "revisions"),
            ("titles", page.page_params().page()),
            ("rvlimit", "1"),
            ("rvprop", "timestamp"),
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        if let Some(user) = rvuser {
            params.insert("rvuser".to_string(), user.to_string());
        }
        let result = page
            .page_params()
            .mw_api()
            .get_query_api_json(&params)
            .await
            .ok()?;
        let ts =
            result["query"]["pages"].as_object()?.values().next()?["revisions"][0]["timestamp"]
                .as_str()?
                .to_string();
        Some(ts)
    }

    /// Manual exponential-backoff retry for `Api::get_edit_token`.
    ///
    /// `get_edit_token` borrows `&mut Api`, so it cannot be expressed as an
    /// `FnMut`-returning-async closure for [`RetryPolicy::run_if`] without
    /// hitting "captured variable cannot escape FnMut closure body". Mirrors
    /// [`mw_api_retry_policy`]: `MW_API_MAX_ATTEMPTS` total tries with
    /// `MW_API_INITIAL_BACKOFF_MS` doubling each retry.
    async fn get_edit_token_with_retries(
        api: &mut wikimisc::mediawiki::api::Api,
    ) -> Result<String> {
        let mut backoff = Duration::from_millis(MW_API_INITIAL_BACKOFF_MS);
        let mut attempt: u32 = 1;
        loop {
            match api.get_edit_token().await {
                Ok(token) => return Ok(token),
                Err(e) if attempt < MW_API_MAX_ATTEMPTS => {
                    tracing::warn!(
                        operation = "get_edit_token",
                        attempt = attempt,
                        backoff_ms = backoff.as_millis() as u64,
                        error = %e,
                        "MediaWiki API call failed; retrying"
                    );
                    tokio::time::sleep(backoff).await;
                    backoff *= 2;
                    attempt += 1;
                }
                Err(e) => return Err(mw_api_error(e)),
            }
        }
    }

    pub async fn purge_page(page: &ListeriaPage) -> Result<()> {
        if page.page_params().simulate() {
            log::info!(
                "SIMULATING: purging [[{}]] on {}",
                page.page_params().page(),
                page.page_params().wiki()
            );
            return Ok(());
        }
        let params: HashMap<String, String> =
            [("action", "purge"), ("titles", page.page_params().page())]
                .iter()
                .map(|x| (x.0.to_string(), x.1.to_string()))
                .collect();

        let wiki = page.page_params().wiki().to_string();
        let breaker = page.page_params().config().mw_api_circuit_breaker(&wiki);
        let _ = with_breaker(
            &breaker,
            || {
                ListeriaError::CircuitOpen {
                    kind: "MW API",
                    target: wiki.clone(),
                }
                .into()
            },
            || async {
                mw_api_retry_policy()
                    .run_if(
                        "purge_page",
                        |_| true,
                        || async {
                            page.page_params()
                                .mw_api()
                                .get_query_api_json(&params)
                                .await
                        },
                    )
                    .await
                    .map_err(mw_api_error)
            },
        )
        .await?;
        Ok(())
    }

    fn fail(page: &ListeriaPage, error: &anyhow::Error) -> Box<WikiPageResult> {
        Box::new(WikiPageResult::from_error(
            page.wiki(),
            page.page_params().page(),
            error,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn create_test_page() -> ListeriaPage {
        let api = crate::test_utils::cached_api("https://en.wikipedia.org/w/api.php").await;
        let config = crate::test_utils::cached_config().await;
        ListeriaPage::new(config, api, "Test:Page".to_string())
            .await
            .unwrap()
    }

    #[test]
    fn test_mw_api_error_names_non_json_replies() {
        let error = serde_json::from_str::<serde_json::Value>("<!DOCTYPE html>").unwrap_err();
        let message = mw_api_error(MediaWikiError::NonJsonResponse {
            status: wikimisc::mediawiki::reqwest::StatusCode::BAD_GATEWAY,
            error,
            body: "<!DOCTYPE html>".to_string(),
        })
        .to_string();
        assert!(message.starts_with(NON_JSON_RESPONSE), "{message}");
        assert!(message.contains("HTTP 502"), "{message}");
    }

    #[test]
    fn test_mw_api_error_keeps_other_errors() {
        let message = mw_api_error(MediaWikiError::String("Login failed".into())).to_string();
        assert_eq!(message, "Login failed");
    }

    #[test]
    fn test_mw_api_error_classifies_maxlag() {
        let error = mw_api_error(MediaWikiError::String(
            "Max attempts reached [MAXLAG] after 15 attempts".into(),
        ));
        assert!(matches!(
            error.downcast_ref::<ListeriaError>(),
            Some(ListeriaError::MaxLag)
        ));
    }

    #[test]
    fn test_mw_api_error_classifies_non_json_response() {
        let error = serde_json::from_str::<serde_json::Value>("<!DOCTYPE html>").unwrap_err();
        let error = mw_api_error(MediaWikiError::NonJsonResponse {
            status: wikimisc::mediawiki::reqwest::StatusCode::BAD_GATEWAY,
            error,
            body: "<!DOCTYPE html>".to_string(),
        });
        assert!(matches!(
            error.downcast_ref::<ListeriaError>(),
            Some(ListeriaError::NonJsonResponse(_))
        ));
    }

    #[test]
    fn test_is_maxlag() {
        let maxlag = MediaWikiError::String(
            "Max attempts reached [MAXLAG] after 15 attempts, cumulative maxlag 75".into(),
        );
        assert!(is_maxlag(&maxlag));
        assert!(!is_maxlag(&MediaWikiError::String("editconflict".into())));
    }

    #[test]
    fn test_page_operations_is_debug() {
        // Verify that PageOperations implements Debug
        let _ = format!("{:?}", PageOperations);
    }

    #[tokio::test]
    async fn test_load_revision_timestamp_returns_none_in_simulate_mode() {
        // Simulate-mode pages have no real revision to query — the helper
        // must short-circuit to None so the basetimestamp guard is omitted
        // rather than firing a doomed network call.
        let mut page = create_test_page().await;
        page.do_simulate(Some("Test wikitext content".to_string()), None, None)
            .unwrap();
        let ts = PageOperations::load_revision_timestamp(&page).await;
        assert!(ts.is_none(), "simulate mode must not yield a basetimestamp");
    }

    #[tokio::test]
    async fn test_load_last_bot_revision_timestamp_returns_none_in_simulate_mode() {
        // Same short-circuit as the unfiltered helper: simulate mode must
        // not fire a network call even when a bot username is set.
        let mut page = create_test_page().await;
        page.do_simulate(Some("Test wikitext content".to_string()), None, None)
            .unwrap();
        let ts = PageOperations::load_last_bot_revision_timestamp(&page).await;
        assert!(ts.is_none(), "simulate mode must not yield a bot timestamp");
    }

    #[tokio::test]
    async fn test_load_page_as_wikitext_with_simulation() {
        let mut page = create_test_page().await;
        // Set up simulation with some test text
        page.do_simulate(Some("Test wikitext content".to_string()), None, None)
            .unwrap();

        // This should work with simulated text
        let result = PageOperations::load_page_as(&page, "wikitext").await;
        // The result might fail due to API issues, but the function should handle it
        // We're mainly testing that it doesn't panic
        let _ = result;
    }

    #[tokio::test]
    async fn test_purge_page_with_simulation() {
        let mut page = create_test_page().await;
        page.do_simulate(Some("Test".to_string()), None, None)
            .unwrap();

        // Purge should succeed in simulation mode without making actual API calls
        let result = PageOperations::purge_page(&page).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_fail_creates_wiki_page_result() {
        let page = create_test_page().await;
        let result = PageOperations::fail(&page, &anyhow!("Test error message"));

        assert_eq!(result.result(), PageStatus::Fail);
        assert!(result.message().contains("Test error message"));
    }

    #[tokio::test]
    async fn test_load_page_with_simulation() {
        let mut page = create_test_page().await;
        page.do_simulate(Some("{{Wikidata list}}".to_string()), None, None)
            .unwrap();

        // This should attempt to load and parse the page
        let result = PageOperations::load_page(&mut page).await;
        // The result may vary, but we're testing it doesn't panic
        let _ = result;
    }

    #[test]
    fn test_check_page_size_accepts_page_at_the_limit() {
        let wikitext = "x".repeat(MAX_PAGE_BYTES);
        assert!(PageOperations::check_page_size(&wikitext).is_ok());
    }

    #[test]
    fn test_check_page_size_rejects_oversized_page() {
        // Issues #118/#179: saving must fail loudly rather than let MediaWiki
        // reject or truncate the page and destroy content after the template.
        let wikitext = "x".repeat(MAX_PAGE_BYTES + 1);
        let err = PageOperations::check_page_size(&wikitext)
            .expect_err("oversized page must be rejected");
        let msg = err.to_string();
        assert!(msg.contains("MediaWiki limit"), "unexpected message: {msg}");
        assert!(msg.contains("LIMIT"), "message must suggest a fix: {msg}");
    }
}
