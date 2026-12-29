//! Result tracking for processed wiki pages.

use crate::listeria_error::ListeriaError;
use std::fmt;
use std::str::FromStr;
use std::time::{Duration, Instant};
use thiserror::Error;

/// A page's status in the queue and in monitoring.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PageStatus {
    Ok,
    Fail,
    Retry,
    Deferred,
    Translation,
    Running,
    Waiting,
    Paused,
    Invalid,
    Deleted,
    Error,
}

impl PageStatus {
    /// Every status, in display order.
    pub const ALL: &[Self] = &[
        Self::Ok,
        Self::Fail,
        Self::Retry,
        Self::Deferred,
        Self::Translation,
        Self::Running,
        Self::Waiting,
        Self::Paused,
        Self::Invalid,
        Self::Deleted,
        Self::Error,
    ];

    /// Whether a row with this status keeps its priority while it is active.
    #[must_use]
    pub const fn keeps_priority(self) -> bool {
        matches!(self, Self::Running)
    }

    /// The status as stored in the `pagestatus.status` column.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "OK",
            Self::Fail => "FAIL",
            Self::Retry => "RETRY",
            Self::Deferred => "DEFERRED",
            Self::Translation => "TRANSLATION",
            Self::Running => "RUNNING",
            Self::Waiting => "WAITING",
            Self::Paused => "PAUSED",
            Self::Invalid => "INVALID",
            Self::Deleted => "DELETED",
            Self::Error => "ERROR",
        }
    }
}

impl fmt::Display for PageStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Returned when a string does not name a known [`PageStatus`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("unknown page status: {0}")]
pub struct UnknownPageStatus(String);

impl FromStr for PageStatus {
    type Err = UnknownPageStatus;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .iter()
            .copied()
            .find(|status| status.as_str().eq_ignore_ascii_case(s))
            .ok_or_else(|| UnknownPageStatus(s.to_string()))
    }
}

#[derive(Debug, Clone)]
pub struct WikiPageResult {
    wiki: String,
    page: String,
    result: PageStatus,
    message: String,
    duration: Option<Duration>,
    completed: Option<Instant>,
}

impl WikiPageResult {
    #[must_use]
    pub fn new(wiki: &str, page: &str, status: PageStatus, message: String) -> Self {
        Self {
            wiki: wiki.to_string(),
            page: page.to_string(),
            result: status,
            message,
            duration: None,
            completed: None,
        }
    }

    #[must_use]
    pub fn wiki(&self) -> &str {
        &self.wiki
    }

    #[must_use]
    pub fn page(&self) -> &str {
        &self.page
    }

    #[must_use]
    pub const fn result(&self) -> PageStatus {
        self.result
    }

    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    #[must_use]
    pub fn fail(wiki: &str, page: &str, message: &str) -> Self {
        Self::new(wiki, page, PageStatus::Fail, message.to_string())
    }

    /// Builds a result from an error, choosing the queue status from its type.
    ///
    /// `downcast_ref` looks through `.context(...)` wrappers, so an error keeps
    /// its classification after a caller adds context.
    #[must_use]
    pub fn from_error(wiki: &str, page: &str, error: &anyhow::Error) -> Self {
        let status = match error.downcast_ref::<ListeriaError>() {
            Some(ListeriaError::CircuitOpen { .. }) => PageStatus::Deferred,
            Some(ListeriaError::MaxLag | ListeriaError::NonJsonResponse(_)) => PageStatus::Retry,
            _ => PageStatus::Fail,
        };
        let mut result = Self::new(wiki, page, status, format!("{error:#}"));
        result.standardize_message();
        result
    }

    pub const fn runtime(&self) -> Option<Duration> {
        self.duration
    }

    pub const fn set_runtime(&mut self, runtime: Duration) {
        self.duration = Some(runtime);
    }

    pub const fn completed(&self) -> Option<Instant> {
        self.completed
    }

    pub const fn set_completed(&mut self, completed: Instant) {
        self.completed = Some(completed);
    }

    pub fn standardize_message(&mut self) {
        if self
            .message
            .contains("This page is a translation of the page")
        {
            self.result = PageStatus::Translation;
            self.message = "This page is a translation".into();
            return;
        }
        const REPLACEMENTS: &[(&str, &str)] = &[
            (
                "Connection reset by peer (os error 104)",
                "104_RESET_BY_PEER",
            ),
            ("api.php): operation timed out", "WIKI_TIMEOUT"),
            ("/sparql): operation timed out", "SPARQL_TIMEOUT"),
            (
                "expected value at line 1 column 1: SPARQL-QUERY:",
                "SPARQL_ERROR",
            ),
        ];
        if let Some((_, replacement)) = REPLACEMENTS
            .iter()
            .find(|(needle, _)| self.message.contains(needle))
        {
            self.message = (*replacement).to_string();
            return;
        }
        for needle in [
            "No 'sparql' parameter in Template",
            "Could not determine SPARQL variable for item",
        ] {
            if self.message.contains(needle) {
                self.message = format!("SPARQL_ERROR {}", self.message);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_new() {
        let result =
            WikiPageResult::new("enwiki", "Main_Page", PageStatus::Ok, "Success".to_string());

        assert_eq!(result.wiki(), "enwiki");
        assert_eq!(result.page(), "Main_Page");
        assert_eq!(result.result(), PageStatus::Ok);
        assert_eq!(result.message(), "Success");
        assert!(result.runtime().is_none());
        assert!(result.completed().is_none());
    }

    #[test]
    fn test_fail() {
        let result = WikiPageResult::fail("dewiki", "Test_Page", "Something went wrong");

        assert_eq!(result.wiki(), "dewiki");
        assert_eq!(result.page(), "Test_Page");
        assert_eq!(result.result(), PageStatus::Fail);
        assert_eq!(result.message(), "Something went wrong");
    }

    #[test]
    fn test_set_runtime() {
        let mut result = WikiPageResult::new("enwiki", "Test", PageStatus::Ok, "Done".to_string());

        assert!(result.runtime().is_none());

        let duration = Duration::from_secs(5);
        result.set_runtime(duration);

        assert_eq!(result.runtime(), Some(duration));
    }

    #[test]
    fn test_set_completed() {
        let mut result = WikiPageResult::new("enwiki", "Test", PageStatus::Ok, "Done".to_string());

        assert!(result.completed().is_none());

        let now = Instant::now();
        result.set_completed(now);

        assert_eq!(result.completed(), Some(now));
    }

    #[test]
    fn test_clone() {
        let result1 = WikiPageResult::new("enwiki", "Test", PageStatus::Ok, "Success".to_string());

        let result2 = result1.clone();

        assert_eq!(result1.wiki(), result2.wiki());
        assert_eq!(result1.page(), result2.page());
        assert_eq!(result1.result(), result2.result());
        assert_eq!(result1.message(), result2.message());
    }

    #[test]
    fn test_standardize_message_translation() {
        let mut result = WikiPageResult::new(
            "enwiki",
            "Test",
            PageStatus::Ok,
            "This page is a translation of the page Foo".to_string(),
        );

        result.standardize_message();

        assert_eq!(result.result(), PageStatus::Translation);
        assert_eq!(result.message(), "This page is a translation");
    }

    #[test]
    fn test_standardize_message_connection_reset() {
        let mut result = WikiPageResult::new(
            "enwiki",
            "Test",
            PageStatus::Fail,
            "Connection reset by peer (os error 104)".to_string(),
        );

        result.standardize_message();

        assert_eq!(result.message(), "104_RESET_BY_PEER");
    }

    #[test]
    fn test_from_error_maxlag_is_retry() {
        let error = anyhow::Error::new(ListeriaError::MaxLag);
        let result = WikiPageResult::from_error("wikidatawiki", "Test", &error);
        assert_eq!(result.result(), PageStatus::Retry);
    }

    #[test]
    fn test_from_error_non_json_response_is_retry() {
        let error = anyhow::Error::new(ListeriaError::NonJsonResponse("HTTP 502".to_string()));
        let result = WikiPageResult::from_error("wikidatawiki", "Test", &error);
        assert_eq!(result.result(), PageStatus::Retry);
        assert!(result.message().contains("HTTP 502"));
    }

    #[test]
    fn test_from_error_circuit_open_is_deferred() {
        let error = anyhow::Error::new(ListeriaError::CircuitOpen {
            kind: "SPARQL",
            target: "https://wdqs.example/sparql".to_string(),
        });
        let result = WikiPageResult::from_error("enwiki", "Test", &error);
        assert_eq!(result.result(), PageStatus::Deferred);
    }

    #[test]
    fn test_from_error_wrapped_in_context_still_classifies() {
        let error = anyhow::Error::new(ListeriaError::CircuitOpen {
            kind: "MW API",
            target: "enwiki".to_string(),
        })
        .context("saving the page");
        let result = WikiPageResult::from_error("enwiki", "Test", &error);
        assert_eq!(result.result(), PageStatus::Deferred);
    }

    #[test]
    fn test_from_error_plain_error_is_fail() {
        let error = anyhow::anyhow!("something else");
        let result = WikiPageResult::from_error("enwiki", "Test", &error);
        assert_eq!(result.result(), PageStatus::Fail);
    }

    #[test]
    fn test_standardize_message_sparql_syntax_error_is_not_retried() {
        // A SPARQL endpoint's non-JSON reply is a query problem, not the wiki's.
        let mut result = WikiPageResult::new(
            "wikidatawiki",
            "Test",
            PageStatus::Fail,
            "expected value at line 1 column 1: SPARQL-QUERY: SELECT".to_string(),
        );

        result.standardize_message();

        assert_eq!(result.result(), PageStatus::Fail);
        assert_eq!(result.message(), "SPARQL_ERROR");
    }

    #[test]
    fn test_standardize_message_wiki_timeout() {
        let mut result = WikiPageResult::new(
            "enwiki",
            "Test",
            PageStatus::Fail,
            "Error calling api.php): operation timed out".to_string(),
        );

        result.standardize_message();

        assert_eq!(result.message(), "WIKI_TIMEOUT");
    }

    #[test]
    fn test_standardize_message_sparql_timeout() {
        let mut result = WikiPageResult::new(
            "enwiki",
            "Test",
            PageStatus::Fail,
            "Error calling /sparql): operation timed out".to_string(),
        );

        result.standardize_message();

        assert_eq!(result.message(), "SPARQL_TIMEOUT");
    }

    #[test]
    fn test_standardize_message_sparql_error_json() {
        let mut result = WikiPageResult::new(
            "enwiki",
            "Test",
            PageStatus::Fail,
            "expected value at line 1 column 1: SPARQL-QUERY: SELECT ...".to_string(),
        );

        result.standardize_message();

        assert_eq!(result.message(), "SPARQL_ERROR");
    }

    #[test]
    fn test_standardize_message_no_sparql_parameter() {
        let mut result = WikiPageResult::new(
            "enwiki",
            "Test",
            PageStatus::Fail,
            "No 'sparql' parameter in Template {{Foo}}".to_string(),
        );

        result.standardize_message();

        assert!(result.message().starts_with("SPARQL_ERROR"));
        assert!(
            result
                .message()
                .contains("No 'sparql' parameter in Template")
        );
    }

    #[test]
    fn test_standardize_message_sparql_variable_error() {
        let mut result = WikiPageResult::new(
            "enwiki",
            "Test",
            PageStatus::Fail,
            "Could not determine SPARQL variable for item Q123".to_string(),
        );

        result.standardize_message();

        assert!(result.message().starts_with("SPARQL_ERROR"));
        assert!(
            result
                .message()
                .contains("Could not determine SPARQL variable for item")
        );
    }

    #[test]
    fn test_standardize_message_multiple_conditions() {
        // Test that multiple conditions can be checked (even though only first match applies)
        let mut result1 = WikiPageResult::new(
            "enwiki",
            "Test",
            PageStatus::Fail,
            "This page is a translation of the page Foo and Connection reset by peer (os error 104)".to_string(),
        );

        result1.standardize_message();

        // Translation should be detected first
        assert_eq!(result1.result(), PageStatus::Translation);
        assert_eq!(result1.message(), "This page is a translation");
    }

    #[test]
    fn test_standardize_message_no_match() {
        let mut result = WikiPageResult::new(
            "enwiki",
            "Test",
            PageStatus::Fail,
            "Some random error message".to_string(),
        );

        let original_message = result.message().to_string();
        result.standardize_message();

        // Message should remain unchanged
        assert_eq!(result.message(), original_message);
    }

    #[test]
    fn test_getters_with_different_values() {
        let result = WikiPageResult::new(
            "wikidatawiki",
            "Wikidata:Main_Page",
            PageStatus::Deferred,
            "All good".to_string(),
        );

        assert_eq!(result.wiki(), "wikidatawiki");
        assert_eq!(result.page(), "Wikidata:Main_Page");
        assert_eq!(result.result(), PageStatus::Deferred);
        assert_eq!(result.message(), "All good");
    }

    #[test]
    fn test_empty_strings() {
        let result = WikiPageResult::new("", "", PageStatus::Ok, String::new());

        assert_eq!(result.wiki(), "");
        assert_eq!(result.page(), "");
        assert_eq!(result.result(), PageStatus::Ok);
        assert_eq!(result.message(), "");
    }

    #[test]
    fn test_page_status_round_trip() {
        for status in PageStatus::ALL {
            assert_eq!(status.as_str().parse::<PageStatus>().unwrap(), *status);
            assert_eq!(status.to_string(), status.as_str());
        }
        assert_eq!("ok".parse::<PageStatus>().unwrap(), PageStatus::Ok);
        let error = "UNKNOWN".parse::<PageStatus>().unwrap_err();
        assert_eq!(error.to_string(), "unknown page status: UNKNOWN");
    }

    #[test]
    fn test_with_runtime_and_completed() {
        let mut result =
            WikiPageResult::new("enwiki", "Test", PageStatus::Ok, "Success".to_string());

        let duration = Duration::from_millis(1234);
        let now = Instant::now();

        result.set_runtime(duration);
        result.set_completed(now);

        assert_eq!(result.runtime(), Some(duration));
        assert_eq!(result.completed(), Some(now));
    }
}
