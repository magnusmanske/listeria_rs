//! Service-dashboard telemetry: setup and the bot's own metrics.
//!
//! [`install`] starts pushing to the dashboard (see `wikimisc::telemetry`);
//! process readings, panics and watchdog kills are reported by wikimisc.
//! The functions here record what the bot does. Without an installed
//! telemetry they are no-ops, so library code and tests can call them freely.
//!
//! Labels must stay bounded (the dashboard keeps at most 500 series): never
//! label by page or wiki.

use crate::configuration::Configuration;
use crate::secret::Secret;
use crate::wiki_page_result::PageStatus;
use serde::Deserialize;
use std::time::Duration;
use wikimisc::metrics::{counter, gauge, histogram};
use wikimisc::sandbox::SandboxStatus;
use wikimisc::telemetry::{self as wm_telemetry, ExitReason};

/// Where to push service-dashboard telemetry, from the optional `telemetry`
/// block (`{"url": …, "token": …}`, both optional).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct TelemetryConfig {
    pub url: Option<String>,
    pub token: Option<Secret>,
}

/// Circuit-breaker kinds, the `kind` label of `listeria_circuit_breaker_trips_total`.
pub const BREAKER_SPARQL: &str = "sparql";
pub const BREAKER_MW_API: &str = "mw_api";

/// Starts pushing to the service dashboard as `component`. Telemetry never
/// stops the bot: without a token, or on any other error, it is logged and
/// the bot runs without it. Without `handle_signals`, the process sends the
/// final push on SIGTERM or SIGINT itself.
pub fn install(component: &str, config: &Configuration, handle_signals: bool) {
    let settings = config.telemetry();
    let wm_config = wm_telemetry::TelemetryConfig {
        url: settings.url.clone(),
        token: settings
            .token
            .as_ref()
            .map(|token| token.expose().to_string()),
    };
    wm_telemetry::install(
        component,
        env!("CARGO_PKG_VERSION"),
        Some(&wm_config),
        handle_signals,
    );
}

/// Sends the final push, reporting how the run ended; a no-op without
/// telemetry. Signals and watchdog kills are reported by wikimisc itself.
/// The error itself is only logged: its text can name pages or users, and the
/// dashboard shows exit details publicly.
pub async fn shutdown(result: &anyhow::Result<()>) {
    let reason = match result {
        Ok(()) => ExitReason::Exit,
        Err(_) => ExitReason::Other("stopped with an error (see the log)".to_string()),
    };
    wm_telemetry::shutdown(reason).await;
}

/// Records a processed page: `listeria_pages_total{status}` and
/// `listeria_page_duration_seconds`.
pub fn record_page(status: PageStatus, duration: Duration) {
    counter!("listeria_pages_total", "status" => status.as_str()).increment(1);
    histogram!("listeria_page_duration_seconds").record(duration.as_secs_f64());
}

/// Records a page that exceeded its wall-clock budget: counted as a failed
/// page, and in `listeria_page_timeouts_total`.
pub fn record_page_timeout(duration: Duration) {
    counter!("listeria_page_timeouts_total").increment(1);
    record_page(PageStatus::Fail, duration);
}

/// Records a page whose processing panicked as a failed page. The panic itself
/// is reported by wikimisc, by source location only: page titles stay out of
/// telemetry, as lists often live in user space (`User:Name/…`).
pub fn record_page_panic(duration: Duration) {
    record_page(PageStatus::Fail, duration);
}

/// Records a saved edit (`listeria_edits_total`).
pub fn record_edit() {
    counter!("listeria_edits_total").increment(1);
}

/// Records a SPARQL query that failed after all retries because the endpoint
/// did not answer (`listeria_sparql_failures_total`). Malformed queries are
/// the query's fault, not the endpoint's, and are not counted.
pub fn record_sparql_failure() {
    counter!("listeria_sparql_failures_total").increment(1);
}

/// Records a circuit breaker opening (`listeria_circuit_breaker_trips_total{kind}`).
pub fn record_circuit_breaker_trip(kind: &'static str) {
    counter!("listeria_circuit_breaker_trips_total", "kind" => kind).increment(1);
}

/// Sets `listeria_sparql_concurrency_limit{endpoint}`, how many queries may
/// currently run at once on a SPARQL endpoint.
pub fn set_sparql_concurrency_limit(endpoint: &str, limit: usize) {
    gauge!("listeria_sparql_concurrency_limit", "endpoint" => endpoint.to_string())
        .set(limit as f64);
}

/// Sets `listeria_max_threads`, the number of pages processed in parallel at most.
pub fn set_max_threads(max_threads: usize) {
    gauge!("listeria_max_threads").set(max_threads as f64);
}

/// Sets `listeria_sandbox_abi`, the effective Landlock ABI (0 when
/// unavailable).
pub fn set_sandbox_abi(abi: u8) {
    gauge!("listeria_sandbox_abi").set(f64::from(abi));
}

/// Sets `listeria_sandbox_enforced`: 0 when not enforced or disabled, 1 when
/// partially enforced, 2 when fully enforced.
pub fn set_sandbox_status(status: SandboxStatus) {
    let level = match status {
        SandboxStatus::FullyEnforced => 2.0,
        SandboxStatus::PartiallyEnforced => 1.0,
        SandboxStatus::NotEnforced => 0.0,
    };
    gauge!("listeria_sandbox_enforced").set(level);
}

/// Counts a page being processed in `listeria_bots_running` for as long as it lives.
#[derive(Debug)]
pub struct RunningBot(());

impl RunningBot {
    #[must_use]
    pub fn start() -> Self {
        gauge!("listeria_bots_running").increment(1.0);
        Self(())
    }
}

impl Drop for RunningBot {
    fn drop(&mut self) {
        gauge!("listeria_bots_running").decrement(1.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_recording_without_telemetry_is_a_noop() {
        record_page(PageStatus::Ok, Duration::from_secs(1));
        record_page_timeout(Duration::from_secs(600));
        record_page_panic(Duration::from_secs(1));
        record_edit();
        record_sparql_failure();
        record_circuit_breaker_trip(BREAKER_SPARQL);
        set_max_threads(8);
        set_sandbox_abi(0);
        set_sandbox_status(SandboxStatus::NotEnforced);
        drop(RunningBot::start());
    }
}
