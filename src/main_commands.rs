//! CLI command implementations for the bot's operation modes.

use crate::status_server::{AppState, StatusServer};
use crate::telemetry;
use crate::wiki_page_result::{PageStatus, WikiPageResult};
use crate::{
    configuration::Configuration, entity_container_wrapper::EntityContainerWrapper,
    listeria_bot::ListeriaBot, listeria_bot_single::ListeriaBotSingle,
    listeria_bot_wikidata::ListeriaBotWikidata, listeria_page::ListeriaPage, wiki_apis::WikiApis,
};
use anyhow::{Result, anyhow};
use std::collections::HashMap;
use std::fs::read_to_string;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{RwLock, Semaphore};
use tracing::Instrument;
use wikimisc::{seppuku::Seppuku, wikibase::EntityTrait};

/// How much longer than `page_timeout` the watchdog waits; see [`watchdog_window`].
const WATCHDOG_MARGIN: Duration = Duration::from_secs(120);
/// Pause before asking the queue again after it failed to hand out a page, so
/// a database problem does not turn into a tight loop hammering the database.
const DISPATCH_RETRY_DELAY: Duration = Duration::from_secs(5);
/// How often the Wikidata bot runs [`MainCommands::update_wikis`], which adds
/// new wikis and newly tagged pages to the queue.
const UPDATE_WIKIS_INTERVAL: Duration = Duration::from_secs(60 * 60);

/// Caps how many pages are processed at once; the dispatcher takes a permit
/// before starting a page and the page's task returns it on completion.
static THREADS_SEMAPHORE: Semaphore = Semaphore::const_new(0);

/// How long the inactivity watchdog waits for a page to start or finish.
///
/// A page may legitimately run for up to `page_timeout`, so the window has to
/// be longer than that: with a shorter one, a bot whose every worker is busy
/// with slow pages (e.g. while WDQS is slow) starts no page for a while and
/// is killed although it is working. Every page ends within `page_timeout`,
/// so a working bot always shows activity within the window; if it does not,
/// it is wedged, and exiting lets the job be restarted.
fn watchdog_window(page_timeout: Duration) -> Duration {
    page_timeout + WATCHDOG_MARGIN
}

/// The inactivity watchdog, armed; see [`watchdog_window`].
fn watchdog(page_timeout: Duration) -> Seppuku {
    let seppuku = Seppuku::new(watchdog_window(page_timeout).as_secs());
    seppuku.arm();
    seppuku
}

/// How processing one page ended; see [`run_page`].
#[derive(Debug)]
enum PageOutcome {
    /// Processing returned a result, after recording the page's status.
    Done(WikiPageResult),
    /// Processing returned an error.
    Failed(anyhow::Error),
    /// Processing was cut short, before it could record the page's status.
    Aborted(PageAbort),
}

#[derive(Debug)]
enum PageAbort {
    TimedOut(Duration),
    /// The panic message.
    Panicked(String),
}

impl std::fmt::Display for PageAbort {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TimedOut(budget) => write!(
                f,
                "Page processing exceeded {}s wall-clock budget",
                budget.as_secs()
            ),
            Self::Panicked(message) => write!(f, "Page processing panicked: {message}"),
        }
    }
}

impl PageOutcome {
    fn record_telemetry(&self, runtime: Duration) {
        match self {
            Self::Done(result) => telemetry::record_page(result.result(), runtime),
            Self::Failed(_) => telemetry::record_page(PageStatus::Error, runtime),
            Self::Aborted(PageAbort::TimedOut(_)) => telemetry::record_page_timeout(runtime),
            Self::Aborted(PageAbort::Panicked(_)) => telemetry::record_page_panic(runtime),
        }
    }
}

/// Processes one page (`processing`) within `page_timeout`, in a task of its
/// own, so that a panic fails only this page: tokio catches it at the task
/// boundary and it comes back as [`PageAbort::Panicked`].
///
/// The task also keeps the panic off the main thread, which matters even
/// where the caller runs on it (single-wiki mode): wikimisc's telemetry takes
/// a panic on the main thread for the end of the process. Spawned tasks run
/// on the multi-thread runtime's worker threads, never on the main thread.
async fn run_page<F>(page_timeout: Duration, processing: F) -> PageOutcome
where
    F: Future<Output = Result<WikiPageResult>> + Send + 'static,
{
    let task = tokio::spawn(tokio::time::timeout(page_timeout, processing).in_current_span());
    match task.await {
        Ok(Ok(Ok(result))) => PageOutcome::Done(result),
        Ok(Ok(Err(e))) => PageOutcome::Failed(e),
        Ok(Err(_elapsed)) => PageOutcome::Aborted(PageAbort::TimedOut(page_timeout)),
        Err(e) if e.is_panic() => {
            PageOutcome::Aborted(PageAbort::Panicked(panic_message(&*e.into_panic())))
        }
        // The task is never aborted, so this happens at runtime shutdown at most.
        Err(e) => PageOutcome::Failed(anyhow!("page task ended: {e}")),
    }
}

/// Runs `job` every `period`, forever; the first time one period from now,
/// so a bot that keeps restarting does not keep starting the job.
///
/// Each run is a task of its own, bounded by `period`: a run that fails,
/// panics or hangs is logged, and the schedule carries on. Runs never
/// overlap; one that takes longer than expected delays the next.
async fn run_periodically<F, Fut>(name: &str, period: Duration, job: F)
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        log::info!("Starting {name}");
        match tokio::spawn(tokio::time::timeout(period, job())).await {
            Ok(Ok(Ok(()))) => log::info!("Finished {name}"),
            Ok(Ok(Err(e))) => log::error!("{name} failed: {e}"),
            Ok(Err(_elapsed)) => log::error!("{name} exceeded {}s", period.as_secs()),
            Err(e) if e.is_panic() => {
                log::error!("{name} panicked: {}", panic_message(&*e.into_panic()));
            }
            Err(e) => log::error!("{name} task ended: {e}"),
        }
    }
}

/// Logs `what` with the error of `result`, if any.
fn warn_on_error(result: Result<()>, what: &str) {
    if let Err(e) = result {
        log::warn!("{what}: {e}");
    }
}

/// The message of a panic, from its payload.
fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|s| (*s).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "(non-string panic payload)".to_string())
}

#[derive(Debug, Clone)]
pub struct MainCommands {
    pub config: Arc<Configuration>,
}

impl MainCommands {
    /// Processes a single page and updates it with generated list content.
    async fn update_page(&self, page_title: &str, api_url: &str) -> Result<String> {
        let mut mw_api = wikimisc::mediawiki::api::Api::new(api_url).await?;
        self.config.configure_mediawiki_api(&mut mw_api);

        let mw_api = Arc::new(mw_api);
        let mut page = ListeriaPage::new(self.config.clone(), mw_api, page_title.into()).await?;
        page.run().await.map_err(|e| anyhow!("{e:?}"))?;

        let edited = page
            .update_source_page()
            .await
            .map_err(|e| anyhow!("{e:?}"))?;
        Ok(if edited {
            format!("{page_title} edited")
        } else {
            format!("{page_title} not edited")
        })
    }

    /// Updates the wiki list in the database and processes all queued pages.
    pub async fn update_wikis(&self) -> Result<()> {
        let wiki_list = WikiApis::new(self.config.clone()).await?;
        wiki_list.update_wiki_list_in_database().await?;
        wiki_list.update_all_wikis().await?;
        Ok(())
    }

    #[expect(
        clippy::print_stdout,
        reason = "the subcommand's purpose is to print the entity cache JSON"
    )]
    pub async fn load_test_entities(&mut self) -> Result<()> {
        let mut items = crate::coop::run_blocking(|| -> Result<Vec<String>> {
            let content = read_to_string("test_data/entities.tab")?;
            Ok(content.lines().map(str::to_string).collect())
        })
        .await??;
        // These two can be missing for some reason?
        items.extend(["Q3".to_string(), "Q4".to_string()]);

        self.config = Arc::new(
            (*self.config)
                .clone()
                .with_max_local_cached_entities(1_000_000),
        );
        let ecw = EntityContainerWrapper::new(self.config.max_concurrent_entry_queries())?
            .with_circuit_breaker(
                self.config
                    .mw_api_circuit_breaker(crate::configuration::MW_API_ENTITIES_KEY),
            );
        let mut api =
            wikimisc::mediawiki::api::Api::new("https://www.wikidata.org/w/api.php").await?;
        self.config.configure_mediawiki_api(&mut api);
        ecw.load_entities(&api, &items).await?;

        let mut first = true;
        for item in items {
            let Some(entity) = ecw.get_entity(&item) else {
                continue;
            };
            if first {
                println!("{{");
                first = false;
            } else {
                println!(",");
            }
            print!("\"{item}\":{}", serde_json::to_string(&entity.to_json())?);
        }
        println!("\n}}");
        Ok(())
    }

    pub async fn process_page(&self, server: &str, page: &str) -> Result<()> {
        let wiki_api = format!("https://{server}/w/api.php");
        let message = match self.update_page(page, &wiki_api).await {
            Ok(m) => format!("OK: {m}"),
            Err(e) => format!("ERROR: {e}"),
        };
        log::info!("{message}");
        Ok(())
    }

    pub async fn run_wikidata_bot(&self) -> Result<()> {
        let config = Arc::clone(&self.config);
        let bot = ListeriaBotWikidata::new_from_config(config).await?;
        let max_threads = bot.config().max_threads();
        log::info!("Starting {max_threads} bots");
        warn_on_error(bot.reset_running().await, "Could not reset running pages");
        warn_on_error(bot.clear_deleted().await, "Could not clear deleted pages");
        warn_on_error(bot.clear_deferred().await, "Could not clear deferred pages");
        warn_on_error(bot.clear_log_table().await, "Could not clear the log table");

        let main = self.clone();
        tokio::spawn(run_periodically(
            "update_wikis",
            UPDATE_WIKIS_INTERVAL,
            move || {
                let main = main.clone();
                async move { main.update_wikis().await }
            },
        ));

        let bot = Arc::new(bot);
        THREADS_SEMAPHORE.add_permits(max_threads);
        telemetry::set_max_threads(max_threads);
        let seppuku = watchdog(bot.config().page_timeout());
        loop {
            let page = match bot.prepare_next_single_page().await {
                Ok(page) => page,
                Err(e) => {
                    log::warn!("Trying to get next page to process: {e}");
                    tokio::time::sleep(DISPATCH_RETRY_DELAY).await;
                    continue;
                }
            };

            let permit = THREADS_SEMAPHORE.acquire().await?;
            let running = telemetry::RunningBot::start();
            log::info!(
                "Starting new bot, {} running, {} available",
                max_threads - THREADS_SEMAPHORE.available_permits(),
                THREADS_SEMAPHORE.available_permits()
            );
            let bot = bot.clone();
            seppuku.alive();
            let seppuku = seppuku.clone();
            // Per-page span: every log line and trace event emitted inside
            // run_single_bot inherits {wiki, page} fields, making concurrent
            // bot output easy to attribute when many pages run in parallel.
            let span = tracing::info_span!(
                "page_process",
                wiki = %page.wiki(),
                page = %page.title(),
            );
            let page_timeout = bot.config().page_timeout();
            // Snapshot identifiers before moving `page` into run_single_bot,
            // so we can mark the row FAIL on timeout or panic without owning
            // the page.
            let pagestatus_id = page.id();
            let page_title = page.title().to_string();
            let page_wiki = page.wiki().to_string();
            tokio::spawn(
                async move {
                    let start_time = Instant::now();
                    let page_bot = Arc::clone(&bot);
                    let processing = async move { page_bot.run_single_bot(page).await };
                    let outcome = run_page(page_timeout, processing).await;
                    seppuku.alive();
                    let runtime = start_time.elapsed();
                    outcome.record_telemetry(runtime);
                    match outcome {
                        PageOutcome::Done(_) => {}
                        PageOutcome::Failed(e) => log::error!("Bot run failed: {e}"),
                        PageOutcome::Aborted(abort) => {
                            let msg = abort.to_string();
                            log::error!("{msg}: {page_wiki}/{page_title}");
                            if let Err(e) =
                                bot.mark_page_failed(&page_wiki, &page_title, &msg).await
                            {
                                log::error!("Failed to mark aborted page FAIL: {e}");
                            }
                        }
                    }
                    if let Err(e) = bot.set_runtime(pagestatus_id, runtime.as_secs()).await {
                        log::warn!("Could not store runtime for page {pagestatus_id}: {e}");
                    }
                    bot.release_running(pagestatus_id).await;
                    drop(running);
                    drop(permit);
                }
                .instrument(span),
            );
        }
    }

    /// Serves the tool's website (multi-wiki mode only).
    pub async fn run_webserver(&self) -> Result<()> {
        if self.config.is_single_wiki() {
            return Err(anyhow!("The website is for the multi-wiki bot only"));
        }
        crate::webserver::run(self.config.clone()).await
    }

    pub async fn run_single_wiki_bot(&self, once: bool) -> Result<()> {
        let state = AppState {
            pages: Arc::new(RwLock::new(HashMap::new())),
            started: Instant::now(),
            wiki_page_pattern: self.config.wiki_page_pattern().map(str::to_owned),
        };
        if let Some(port) = self.config.status_server_port() {
            let state_clone = state.clone();
            tokio::spawn(async move {
                if let Err(e) = StatusServer::run(port, state_clone).await {
                    log::error!("Status server error: {e}");
                }
            });
        }
        let bot = Arc::new(ListeriaBotSingle::new_from_config(Arc::clone(&self.config)).await?);
        let seppuku = watchdog(bot.config().page_timeout());
        loop {
            let page = match bot.prepare_next_single_page().await {
                Ok(page) => page,
                Err(_error) => {
                    if !bot.config().quiet() {
                        if once {
                            log::info!("All pages processed");
                        } else {
                            log::info!("All pages processed, restarting from beginning");
                        }
                    }
                    if once {
                        return Ok(());
                    }
                    continue;
                }
            };

            seppuku.alive();
            let start_time = Instant::now();
            // Same span treatment as the multi-wiki bot — keeps log output
            // attributable even though pages are processed sequentially here.
            let span = tracing::info_span!(
                "page_process",
                wiki = %page.wiki(),
                page = %page.title(),
            );
            let page_timeout = bot.config().page_timeout();
            let (page_bot, page_to_run) = (Arc::clone(&bot), page.clone());
            let processing = async move { page_bot.run_single_bot(page_to_run).await };
            let outcome = run_page(page_timeout, processing).instrument(span).await;
            seppuku.alive();
            let runtime = start_time.elapsed();
            outcome.record_telemetry(runtime);
            let mut result = match outcome {
                PageOutcome::Done(result) => result,
                PageOutcome::Failed(e) => {
                    WikiPageResult::new("wiki", page.title(), PageStatus::Error, e.to_string())
                }
                PageOutcome::Aborted(abort) => {
                    WikiPageResult::new("wiki", page.title(), PageStatus::Error, abort.to_string())
                }
            };
            result.set_runtime(runtime);
            result.set_completed(Instant::now());
            state
                .pages
                .write()
                .await
                .insert(page.title().to_string(), result);
            if let Some(seconds) = bot.config().delay_after_page_check_sec() {
                seppuku.disarm();
                tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
                seppuku.arm();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn test_watchdog_window_outlasts_the_longest_page() {
        // A page may run for the whole page_timeout without any other page
        // starting or finishing; the watchdog must not fire before that.
        for secs in [30, 600, 3600] {
            let page_timeout = Duration::from_secs(secs);
            assert!(watchdog_window(page_timeout) > page_timeout, "{secs}");
        }
    }

    const NO_TIMEOUT: Duration = Duration::from_secs(60);

    fn panicking_page(
        message: &'static str,
    ) -> impl std::future::Future<Output = Result<WikiPageResult>> {
        std::future::poll_fn(move |_| -> std::task::Poll<Result<WikiPageResult>> {
            panic!("{message}")
        })
    }

    fn panicking_page_with_str() -> impl std::future::Future<Output = Result<WikiPageResult>> {
        std::future::poll_fn(|_| -> std::task::Poll<Result<WikiPageResult>> { panic!("boom") })
    }

    #[tokio::test]
    async fn test_run_page_turns_a_panic_into_an_abort() {
        // A formatted panic carries a String payload, a literal one a &str.
        for outcome in [
            run_page(NO_TIMEOUT, panicking_page("boom")).await,
            run_page(NO_TIMEOUT, panicking_page_with_str()).await,
        ] {
            match outcome {
                PageOutcome::Aborted(abort @ PageAbort::Panicked(_)) => {
                    assert_eq!(abort.to_string(), "Page processing panicked: boom");
                }
                other => panic!("Expected a panic, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn test_run_page_times_out() {
        let outcome = run_page(Duration::from_millis(10), std::future::pending()).await;
        assert!(matches!(
            outcome,
            PageOutcome::Aborted(PageAbort::TimedOut(_))
        ));
    }

    #[tokio::test]
    async fn test_run_page_passes_results_and_errors_through() {
        let done = run_page(NO_TIMEOUT, async {
            Ok(WikiPageResult::new(
                "wiki",
                "Page",
                PageStatus::Ok,
                String::new(),
            ))
        })
        .await;
        assert!(matches!(done, PageOutcome::Done(result) if result.result() == PageStatus::Ok));
        let failed = run_page(NO_TIMEOUT, async { Err(anyhow!("nope")) }).await;
        assert!(matches!(failed, PageOutcome::Failed(e) if e.to_string() == "nope"));
    }
    /// Starts `run_periodically` with an hourly `job` that records each run
    /// and then does what `outcome` says for that run (0-based).
    fn start_hourly(
        outcome: fn(usize) -> Result<()>,
    ) -> (tokio::task::JoinHandle<()>, Arc<AtomicUsize>) {
        let runs = Arc::new(AtomicUsize::new(0));
        let counter = runs.clone();
        let schedule = tokio::spawn(run_periodically(
            "test job",
            Duration::from_secs(3600),
            move || {
                let run = counter.fetch_add(1, Ordering::SeqCst);
                async move { outcome(run) }
            },
        ));
        (schedule, runs)
    }

    fn runs_after(runs: &AtomicUsize) -> usize {
        runs.load(Ordering::SeqCst)
    }

    #[tokio::test(start_paused = true)]
    async fn test_run_periodically_starts_after_one_period() {
        let (schedule, runs) = start_hourly(|_| Ok(()));
        tokio::time::sleep(Duration::from_secs(3599)).await;
        assert_eq!(runs_after(&runs), 0);
        tokio::time::sleep(Duration::from_secs(2 * 3600)).await;
        assert_eq!(runs_after(&runs), 2);
        schedule.abort();
    }

    /// A run that fails or panics must not end the schedule.
    #[tokio::test(start_paused = true)]
    async fn test_run_periodically_survives_failures_and_panics() {
        let (schedule, runs) = start_hourly(|run| match run {
            0 => Err(anyhow!("nope")),
            1 => panic!("boom"),
            _ => Ok(()),
        });
        tokio::time::sleep(Duration::from_secs(3 * 3600 + 1)).await;
        assert_eq!(runs_after(&runs), 3);
        assert!(!schedule.is_finished());
        schedule.abort();
    }

    /// A hung run is given up on after one period, and runs never overlap.
    #[tokio::test(start_paused = true)]
    async fn test_run_periodically_times_out_hung_runs() {
        let runs = Arc::new(AtomicUsize::new(0));
        let counter = runs.clone();
        let schedule = tokio::spawn(run_periodically(
            "test job",
            Duration::from_secs(3600),
            move || {
                counter.fetch_add(1, Ordering::SeqCst);
                std::future::pending()
            },
        ));
        // Run 1 starts at 1h and is given up on at 2h; run 2 starts then.
        tokio::time::sleep(Duration::from_secs(3600 + 1)).await;
        assert_eq!(runs_after(&runs), 1);
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert_eq!(runs_after(&runs), 2);
        schedule.abort();
    }

    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    async fn test_main_commands() -> MainCommands {
        MainCommands {
            config: crate::test_utils::cached_config().await,
        }
    }

    #[tokio::test]
    async fn test_update_page_error_handling() {
        let mock_server = MockServer::start().await;
        let api_url = format!("{}/w/api.php", mock_server.uri());

        // Mock a server error response
        Mock::given(method("GET"))
            .and(path("/w/api.php"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&mock_server)
            .await;

        let result = test_main_commands()
            .await
            .update_page("Test Page", &api_url)
            .await;
        assert!(result.is_err(), "Should return error for server failure");
    }

    #[tokio::test]
    async fn test_update_page_with_invalid_api_url() {
        let result = test_main_commands()
            .await
            .update_page("Test Page", "http://127.0.0.1:1/api.php")
            .await;
        assert!(result.is_err(), "Should return error for invalid URL");
    }
}
