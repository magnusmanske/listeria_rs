//! Bot configuration management.
//!
//! Handles loading and parsing configuration from JSON files, including API endpoints,
//! template mappings, database settings, and operational parameters.

use crate::adaptive_limiter::AdaptiveLimiter;
use crate::circuit_breaker::CircuitBreaker;

use crate::database_pool::DatabasePool;
use crate::secret::Secret;
use crate::telemetry::{self, TelemetryConfig};
use crate::webserver::WebserverConfig;
use crate::wiki::Wiki;
use anyhow::{Result, anyhow};
use dashmap::DashMap;
use serde::Deserialize;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use std::{fs::File, io::BufReader, path::Path};
use tokio::sync::Semaphore;
use wikimisc::mediawiki::api::Api;
use wikimisc::sparql_endpoint::{
    QLEVER_WIKIDATA_URL, SparqlEndpoint, WDQS_SCHOLARLY_URL, WDQS_URL, WIKIDATA_MAIN_URL,
    WIKIDATA_PREFIXES, WIKIDATA_SCHOLARLY_URL,
};
use wikimisc::toolforge::db::normalize_dbname;
use wikimisc::toolforge::{Credentials, Service};
use wikimisc::wikibase::EntityTrait;
use wikimisc::wikibase::entity_container::EntityContainer;

/// Default for `max_sparql_response_mb`.
const DEFAULT_MAX_SPARQL_RESPONSE_MB: u64 = 50;

/// Default for `max_list_items`.
///
/// The bot job runs with a 1 GiB memory limit (see `restart.sh`), and a loaded
/// item takes ~11 KiB even with only the statements its list reads. 20,000
/// items are therefore ~220 MiB, leaving room for the rows, the SPARQL table
/// and the other pages processed in parallel.
const DEFAULT_MAX_LIST_ITEMS: usize = 20_000;

/// Default for `max_list_cells`.
///
/// A list's rows each become a `ResultRow` with one `ResultCell` per column,
/// so a wide list costs memory beyond its items. The observed OOM at 1 GiB
/// was a 48,668-item list with 22 columns; capping rows × columns keeps such
/// a list from being rendered in the first place.
const DEFAULT_MAX_LIST_CELLS: usize = 200_000;

/// Default for `maxlag_retry_attempts`.
///
/// A wiki that is lagging refuses edits with `maxlag`. The MediaWiki client
/// waits the lag the wiki reports (usually 5 s) and tries again; five tries
/// (the `mediawiki` crate's default) ride out only ~25 s, which a longer
/// replication spike outlasts. Fifteen tries cover roughly a minute, still
/// well inside `page_timeout_sec`.
const DEFAULT_MAXLAG_RETRY_ATTEMPTS: u64 = 15;

/// Default for `maxlag_retry_delay_sec`.
///
/// After the client has exhausted its `maxlag` retries, or the wiki replied
/// with an error page instead of JSON, the page is re-queued for another
/// attempt after this pause. Short enough that the update is not
/// pushed behind the whole queue, long enough not to hammer a lagging wiki.
const DEFAULT_MAXLAG_RETRY_DELAY_SEC: u64 = 300;

/// Circuit-breaker key for the Wikidata entity-loading API (`wbgetentities`).
/// Used by [`EntityContainerWrapper`] so a flapping Wikidata API doesn't keep
/// hammering through every page's entity load.
pub const MW_API_ENTITIES_KEY: &str = "wikidata_entities";

/// Boolean kill-switches for expensive pipeline sub-stages.
///
/// All flags default to `true` so behaviour is identical to pre-flag code
/// unless an operator explicitly disables a stage. Disable a stage in an
/// incident (e.g. Wikidata's `wbgetentities` is slow → turn off autodesc and
/// references) without redeploying.
#[derive(Debug, Clone, Copy)]
pub struct FeatureFlags {
    /// Loads autodesc descriptions for items lacking a label in the page's
    /// language. Costs one extra `wbgetentities` round per missing label.
    pub enable_autodesc: bool,
    /// Compares local file titles against Commons to detect shadowed uploads.
    /// Already opt-in per-wiki via `shadow_images_check`; this flag is the
    /// global kill-switch.
    pub enable_shadow_check: bool,
    /// Resolves reference items ("stated in" claims) so they can be rendered
    /// as proper citations rather than bare Q-ids. Loads extra entities.
    pub enable_references: bool,
    /// Computes geographic region names for `Location` cells on wikis that
    /// declare a `location_regions` mapping.
    pub enable_regions: bool,
}

impl Default for FeatureFlags {
    fn default() -> Self {
        Self {
            enable_autodesc: true,
            enable_shadow_check: true,
            enable_references: true,
            enable_regions: true,
        }
    }
}

impl FeatureFlags {
    fn from_json(j: &Value) -> Self {
        let defaults = Self::default();
        Self {
            enable_autodesc: j["enable_autodesc"]
                .as_bool()
                .unwrap_or(defaults.enable_autodesc),
            enable_shadow_check: j["enable_shadow_check"]
                .as_bool()
                .unwrap_or(defaults.enable_shadow_check),
            enable_references: j["enable_references"]
                .as_bool()
                .unwrap_or(defaults.enable_references),
            enable_regions: j["enable_regions"]
                .as_bool()
                .unwrap_or(defaults.enable_regions),
        }
    }
}

#[derive(Debug, Clone)]
pub enum NamespaceGroup {
    All,            // All namespaces forbidden
    List(Vec<i64>), // List of forbidden namespaces
}

impl NamespaceGroup {
    #[must_use]
    pub fn can_edit_namespace(&self, nsid: i64) -> bool {
        match self {
            Self::All => false,
            Self::List(list) => nsid >= 0 && !list.contains(&nsid),
        }
    }
}

/// How to talk to one SPARQL endpoint URL, from its `sparql_endpoints` entry.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct SparqlEndpointSettings {
    /// Sent instead of the bot's own user agent. WDQS v2 admits only
    /// allow-listed user agents during its pilot.
    user_agent: Option<String>,
    /// Rewrite Blazegraph-only query features (WDQS v1) into standard SPARQL
    /// before sending a query there.
    rewrite_blazegraph: bool,
    /// How many queries may run at once at most, as the endpoint copes;
    /// `None` keeps it at `max_sparql_simultaneous`.
    max_concurrent: Option<usize>,
}

/// The `mysql` block of the config.
#[derive(Debug, Clone, Deserialize)]
pub struct MysqlConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: Secret,
    pub schema: String,
    #[serde(default = "default_mysql_max_connections")]
    pub max_connections: usize,
}

const DEFAULT_MYSQL_MAX_CONNECTIONS: usize = 8;

const fn default_mysql_max_connections() -> usize {
    DEFAULT_MYSQL_MAX_CONNECTIONS
}

/// Wiki API clients. `Debug` prints only their keys: an `Api` stores the
/// OAuth2 token, and a `Configuration` may be logged as a whole.
#[derive(Clone, Default)]
struct ApiMap(HashMap<String, Arc<Api>>);

impl fmt::Debug for ApiMap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let keys: Vec<&String> = self.0.keys().collect();
        f.debug_tuple("ApiMap").field(&keys).finish()
    }
}

/// Toolforge replica credentials read before the sandbox, so
/// `replica.my.cnf` no longer needs to be readable afterwards.
#[derive(Clone, Default)]
struct ReplicaCredentials(Option<Credentials>);

impl fmt::Debug for ReplicaCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ReplicaCredentials")
            .field(&self.0.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct Configuration {
    wb_apis: ApiMap,
    namespace_blocks: HashMap<String, NamespaceGroup>,
    default_api: String,
    prefer_preferred: bool,
    default_language: String,
    template_start_sites: HashMap<String, String>,
    template_end_sites: HashMap<String, String>,
    location_templates: HashMap<String, String>,
    /// Per-wiki edit summary used by `PageOperations::save_wikitext_to_page`.
    /// Keyed by wiki name with a `"default"` fallback; missing keys fall back
    /// to the historic literal `"Wikidata list updated [V2]"` (codeberg #50).
    edit_summaries: HashMap<String, String>,
    shadow_images_check: Vec<String>,
    default_thumbnail_size: Option<u64>,
    location_regions: Vec<String>,
    mysql: Option<MysqlConfig>,
    oauth2_token: Secret,
    /// Username of the bot account performing edits. Read from
    /// `wiki_login.user` in the JSON config. Used to filter the page-history
    /// lookup so the `freq=` template parameter only counts the bot's own
    /// edits (codeberg #84) — otherwise a brand-new list page edited by a
    /// human within the last `freq` days would suppress the bot's first edit.
    /// Empty string disables the freq guard (no filtering possible).
    bot_username: String,
    template_start_q: String,
    pattern_string_start: String,
    pattern_string_end: String,
    max_mw_apis_per_wiki: Option<usize>,
    max_mw_apis_total: Option<usize>,
    max_local_cached_entities: usize,
    max_concurrent_entry_queries: usize,
    /// Process-wide cap on in-flight entity-loading batches, created from
    /// `max_concurrent_entry_queries` on first use and shared by all
    /// `Configuration` clones and pages. Without sharing, the limit applied
    /// per page and 64 pages could multiply the memory of concurrent
    /// `wbgetentities` responses.
    entity_load_semaphore: Arc<OnceLock<Arc<Semaphore>>>,
    api_timeout: u64,
    /// How often the MediaWiki client retries an edit while the wiki reports
    /// database replication lag (`maxlag`).
    maxlag_retry_attempts: u64,
    /// Seconds a page whose edit failed on `maxlag` waits before it is queued
    /// for another attempt.
    maxlag_retry_delay_sec: u64,
    /// Wall-clock budget for processing a single page (seconds). Bounds the
    /// worst-case time a slow SPARQL endpoint or hung MediaWiki API can hold a
    /// dispatcher slot. On expiry the page is marked FAIL in the queue so it
    /// can be retried in a future pass rather than blocking forever.
    page_timeout_sec: u64,
    /// Per-DB-operation wall-clock budget (seconds). A wedged replica or a
    /// slow `pagestatus` UPDATE would otherwise hang the dispatcher hot path
    /// (`prepare_next_single_page`) indefinitely.
    db_query_timeout_sec: u64,
    ms_delay_after_edit: Option<u64>,
    max_threads: usize,
    pool: Option<Arc<DatabasePool>>,
    max_sparql_simultaneous: u64,
    /// Largest SPARQL result read, in MiB; see [`Self::max_sparql_response_bytes`].
    max_sparql_response_mb: u64,
    /// Most items a list's query may return; see [`Self::max_list_items`].
    max_list_items: usize,
    /// Most cells (rows × columns) a list may render; see
    /// [`Self::max_list_cells`].
    max_list_cells: usize,
    profiling: bool,
    wikis: HashMap<String, Wiki>,
    is_single_wiki: bool, // Set single wiki mode
    quiet: bool,
    wiki_page_pattern: Option<String>, // For single wiki mode, the pattern for wiki pages
    delay_after_page_check_sec: Option<u64>, // For single wiki mode, the delay after checking a page
    query_endpoint: Option<String>,          // For single wiki mode, the SPARQL endpoint
    status_server_port: Option<u16>,         // For single wiki mode, the port for the status server
    sparql_prefix: Option<String>, // For single wiki mode, a prefix for all SPARQL queries
    main_item_prefix: String,      // For single wiki mode, the prefix for items
    /// Named SPARQL endpoints (lower-case name → endpoint), selectable per
    /// list with the template parameter `sparql_endpoint=`.
    sparql_endpoints: HashMap<String, SparqlEndpoint>,
    /// Wikibase key (e.g. `wikidata`) → name of the `sparql_endpoints` entry
    /// its lists use when the template names none. A wikibase not listed here
    /// uses the endpoint its siteinfo advertises.
    default_sparql_endpoints: HashMap<String, String>,
    /// Name of the `sparql_endpoints` entry lists without `sparql_endpoint=`
    /// are migrated to when their query can run on QLever. When unset, the
    /// first configured endpoint for Wikidata's main QLever graph is used.
    qlever_endpoint: Option<String>,
    /// Endpoint URL → how to talk to it, from `sparql_endpoints`.
    sparql_endpoint_settings: HashMap<String, SparqlEndpointSettings>,
    /// HTTP clients for SPARQL requests, one per user agent, built on first
    /// use. Shared across all `Configuration` clones.
    sparql_http_clients: Arc<DashMap<String, reqwest::Client>>,
    /// Per-endpoint SPARQL concurrency limits; see
    /// [`Configuration::sparql_limiter_for`]. Each endpoint URL gets its own,
    /// so a slow Commons-Query-Service can't starve calls to the
    /// Wikidata-Query-Service. Shared across all `Configuration` clones via
    /// the same `Arc`.
    sparql_limiters: Arc<DashMap<String, Arc<AdaptiveLimiter>>>,
    /// Per-endpoint circuit breakers. Shared across all `Configuration` clones
    /// so that failures recorded by one clone are visible to all others.
    sparql_circuit_breakers: Arc<DashMap<String, Arc<CircuitBreaker>>>,
    /// Per-key circuit breakers for MediaWiki API calls (page reads, edits,
    /// `wbgetentities`). Keyed by wiki name for per-wiki MW APIs; by an
    /// arbitrary identifier (e.g. `"wikidata_entities"`) for the Wikidata
    /// entity-loading API. Same `DashMap` lazy-creation pattern as
    /// `sparql_circuit_breakers`.
    mw_api_circuit_breakers: Arc<DashMap<String, Arc<CircuitBreaker>>>,
    /// Maps inbound wiki identifiers to their database names, from the JSON
    /// config's `wiki_name_aliases` key. Names not present in the map go
    /// through [`normalize_dbname`].
    wiki_name_aliases: HashMap<String, String>,
    /// Explicit list of wikis whose `general.case` is `case-sensitive`.
    /// Wiktionary projects (`*wiktionary`) are detected by suffix and don't
    /// need to be listed; this set is for wikis that need the same treatment
    /// but don't match the wiktionary pattern (e.g. a custom MediaWiki
    /// installation in single-wiki mode).
    case_sensitive_wikis: HashSet<String>,
    /// Per-stage feature flags — see [`FeatureFlags`].
    feature_flags: FeatureFlags,
    /// Where to push service-dashboard telemetry, from the optional
    /// `telemetry` block (`{"url": …, "token": …}`, both optional).
    telemetry: TelemetryConfig,
    /// The website's settings, from the optional `webserver` block.
    webserver: Option<WebserverConfig>,
    /// Toolforge replica credentials loaded before the sandbox.
    replica_credentials: ReplicaCredentials,
}

impl Default for Configuration {
    fn default() -> Self {
        Self {
            wb_apis: ApiMap::default(),
            namespace_blocks: HashMap::new(),
            default_api: String::new(),
            prefer_preferred: false,
            default_language: String::new(),
            template_start_sites: HashMap::new(),
            template_end_sites: HashMap::new(),
            location_templates: HashMap::new(),
            edit_summaries: HashMap::new(),
            shadow_images_check: Vec::new(),
            default_thumbnail_size: None,
            location_regions: Vec::new(),
            mysql: None,
            oauth2_token: Secret::default(),
            bot_username: String::new(),
            template_start_q: String::new(),
            pattern_string_start: String::new(),
            pattern_string_end: String::new(),
            max_mw_apis_per_wiki: None,
            max_mw_apis_total: None,
            max_local_cached_entities: 0,
            max_concurrent_entry_queries: 0,
            entity_load_semaphore: Arc::new(OnceLock::new()),
            api_timeout: 0,
            maxlag_retry_attempts: DEFAULT_MAXLAG_RETRY_ATTEMPTS,
            maxlag_retry_delay_sec: DEFAULT_MAXLAG_RETRY_DELAY_SEC,
            page_timeout_sec: 0,
            db_query_timeout_sec: 0,
            ms_delay_after_edit: None,
            max_threads: 0,
            pool: None,
            max_sparql_simultaneous: 0,
            max_sparql_response_mb: DEFAULT_MAX_SPARQL_RESPONSE_MB,
            max_list_items: DEFAULT_MAX_LIST_ITEMS,
            max_list_cells: DEFAULT_MAX_LIST_CELLS,
            profiling: false,
            wikis: HashMap::new(),
            is_single_wiki: false,
            quiet: false,
            wiki_page_pattern: None,
            delay_after_page_check_sec: None,
            query_endpoint: None,
            status_server_port: None,
            sparql_prefix: None,
            main_item_prefix: String::new(),
            sparql_endpoints: HashMap::new(),
            default_sparql_endpoints: HashMap::new(),
            qlever_endpoint: None,
            sparql_endpoint_settings: HashMap::new(),
            sparql_http_clients: Arc::new(DashMap::new()),
            sparql_limiters: Arc::new(DashMap::new()),
            sparql_circuit_breakers: Arc::new(DashMap::new()),
            mw_api_circuit_breakers: Arc::new(DashMap::new()),
            wiki_name_aliases: HashMap::new(),
            case_sensitive_wikis: HashSet::new(),
            feature_flags: FeatureFlags::default(),
            telemetry: TelemetryConfig::default(),
            webserver: None,
            replica_credentials: ReplicaCredentials::default(),
        }
    }
}

impl Configuration {
    /// Normalises a wiki identifier into its database name.
    ///
    /// Returns the configured alias when one is registered for the input;
    /// otherwise applies `toolforge`'s [`normalize_dbname`]: lowercase, strip
    /// a `_p` suffix, hyphens to underscores, and `be_taraskwiki` to the
    /// `be_x_oldwiki` database it still lives in (Phabricator T11216).
    #[must_use]
    pub fn fix_wiki_name(&self, wiki: &str) -> String {
        self.wiki_name_aliases
            .get(wiki)
            .cloned()
            .unwrap_or_else(|| normalize_dbname(wiki))
    }

    /// Returns `true` when `wiki` treats page titles as case-sensitive
    /// (MediaWiki's `general.case = "case-sensitive"` setting).
    ///
    /// All Wiktionary projects are detected automatically by suffix; other
    /// case-sensitive wikis can be listed in the JSON config under
    /// `case_sensitive_wikis`. The default is `false` (first-letter
    /// case-folding, matching most Wikipedias and Wikidata).
    #[must_use]
    pub fn is_wiki_case_sensitive(&self, wiki: &str) -> bool {
        if self.case_sensitive_wikis.contains(wiki) {
            return true;
        }
        // Every Wiktionary project (`enwiktionary`, `dewiktionary`, …) is
        // case-sensitive in MediaWiki's siteinfo.
        wiki.ends_with("wiktionary")
    }

    /// Reads and parses a configuration file, without network access or a
    /// runtime, so the sandbox can be applied before the runtime starts.
    pub fn read_json<P: AsRef<Path>>(path: P) -> Result<Value> {
        let file = File::open(path)?;
        let reader = BufReader::new(file);
        let j = serde_json::from_reader(reader)?;
        Ok(j)
    }

    /// Loads configuration from a JSON file.
    pub async fn new_from_file<P: AsRef<Path>>(path: P) -> Result<Self> {
        let j = Self::read_json(path)?;
        Self::new_from_json(j).await
    }

    /// Reads the Toolforge replica credentials, before the sandbox is applied,
    /// so `replica.my.cnf` need not stay readable afterwards. Missing
    /// credentials are not an error here: commands that never touch the Wiki
    /// Replicas work without them.
    #[must_use]
    pub fn load_replica_credentials() -> Option<Credentials> {
        match Credentials::lookup(Service::Replicas) {
            Ok(credentials) => Some(credentials),
            Err(error) => {
                log::debug!("No Toolforge replica credentials: {error}");
                None
            }
        }
    }

    /// Uses credentials read before the sandbox; see
    /// [`Self::load_replica_credentials`].
    #[must_use]
    pub fn with_replica_credentials(mut self, credentials: Option<Credentials>) -> Self {
        self.replica_credentials = ReplicaCredentials(credentials);
        self
    }

    /// The Toolforge replica credentials read before the sandbox, if any.
    #[must_use]
    pub const fn replica_credentials(&self) -> Option<&Credentials> {
        self.replica_credentials.0.as_ref()
    }

    pub const fn set_max_local_cached_entities(&mut self, max_local_cached_entities: usize) {
        self.max_local_cached_entities = max_local_cached_entities;
    }

    #[must_use]
    pub const fn with_max_local_cached_entities(
        mut self,
        max_local_cached_entities: usize,
    ) -> Self {
        self.max_local_cached_entities = max_local_cached_entities;
        self
    }

    pub fn set_wikis(&mut self, wikis: HashMap<String, Wiki>) {
        self.wikis = wikis;
    }

    #[must_use]
    pub fn with_wikis(mut self, wikis: HashMap<String, Wiki>) -> Self {
        self.wikis = wikis;
        self
    }

    #[must_use]
    pub fn get_wiki(&self, wiki: &str) -> Option<&Wiki> {
        self.wikis.get(wiki)
    }

    /// Constructs a configuration from parsed JSON.
    /// Sets up APIs, database connections, and template mappings.
    pub async fn new_from_json(j: Value) -> Result<Self> {
        let mut ret: Self = Self {
            max_mw_apis_per_wiki: j["max_mw_apis_per_wiki"]
                .as_u64()
                .and_then(|u| u.try_into().ok()),
            is_single_wiki: j["template_start"].as_str().is_some()
                && j["template_end"].as_str().is_some()
                && j["apis"]["wiki"].as_str().is_some(),
            ..Default::default()
        };
        ret.new_from_json_misc(&j);
        ret.new_from_json_sparql_endpoints(&j)?;
        ret.new_from_json_locations(&j);
        ret.new_from_json_wikibase_apis(&j).await?;
        ret.new_from_json_namespace_blocks(&j)?;
        ret.new_from_json_start_end_tempate_mappings(&j).await?;
        if j["mysql"].as_object().is_some() {
            ret.pool = Some(Arc::new(DatabasePool::new(&ret)?));
        }
        if j["webserver"].is_object() {
            ret.webserver = Some(serde_json::from_value(j["webserver"].clone())?);
        }
        ret.validate()?;
        Ok(ret)
    }

    #[must_use]
    pub fn query_endpoint(&self) -> Option<String> {
        self.query_endpoint.clone()
    }

    pub fn sparql_prefix(&self) -> Option<&str> {
        self.sparql_prefix.as_deref()
    }

    /// The endpoint configured under `name` in `sparql_endpoints`; the name
    /// is case-insensitive.
    pub fn sparql_endpoint(&self, name: &str) -> Option<&SparqlEndpoint> {
        self.sparql_endpoints.get(&name.to_lowercase())
    }

    /// The endpoint `default_sparql_endpoints` assigns to `wikibase_key`, if
    /// any.
    pub fn default_sparql_endpoint(&self, wikibase_key: &str) -> Option<&SparqlEndpoint> {
        let name = self
            .default_sparql_endpoints
            .get(&wikibase_key.to_lowercase())?;
        self.sparql_endpoints.get(name)
    }

    /// The name of the endpoint `default_sparql_endpoints` assigns to
    /// `wikibase_key`, if any.
    pub fn default_sparql_endpoint_name(&self, wikibase_key: &str) -> Option<&str> {
        self.default_sparql_endpoints
            .get(&wikibase_key.to_lowercase())
            .map(String::as_str)
    }

    /// The endpoint lists are migrated to when their query can run on QLever.
    ///
    /// This is the `qlever_endpoint` config entry when set; otherwise the
    /// first configured endpoint for Wikidata's main QLever graph (Wikimedia's
    /// WDQS v2, then QLever's own), by name for determinism. The scholarly
    /// graphs are never picked automatically: a list without an endpoint uses
    /// the main graph, and moving it to the scholarly graph would change its
    /// results.
    pub fn qlever_endpoint_name(&self) -> Option<&str> {
        if let Some(name) = &self.qlever_endpoint {
            return Some(name.as_str());
        }
        for url in [WIKIDATA_MAIN_URL, QLEVER_WIKIDATA_URL] {
            let mut names: Vec<&String> = self
                .sparql_endpoints
                .iter()
                .filter(|(_name, endpoint)| endpoint.url() == url)
                .map(|(name, _endpoint)| name)
                .collect();
            names.sort();
            if let Some(name) = names.first() {
                return Some(name.as_str());
            }
        }
        None
    }

    /// The endpoint named by [`Self::qlever_endpoint_name`], with its
    /// configured name.
    pub fn qlever_endpoint(&self) -> Option<(&str, &SparqlEndpoint)> {
        let name = self.qlever_endpoint_name()?;
        let endpoint = self.sparql_endpoints.get(name)?;
        Some((name, endpoint))
    }

    /// A short, stable label for the endpoint at `url`, for the
    /// `sparql_server` table: its configured name when one exists, else a
    /// known endpoint's conventional name, else the URL's host. The column is
    /// only 32 characters wide.
    pub fn sparql_endpoint_label(&self, url: &str) -> String {
        let mut names: Vec<&String> = self
            .sparql_endpoints
            .iter()
            .filter(|(_name, endpoint)| endpoint.url() == url)
            .map(|(name, _endpoint)| name)
            .collect();
        names.sort();
        if let Some(name) = names.first() {
            return (*name).clone();
        }
        match url {
            WDQS_URL => "wdqs-v1",
            WDQS_SCHOLARLY_URL => "wdqs-v1-scholarly",
            WIKIDATA_MAIN_URL => "wdqs-v2",
            WIKIDATA_SCHOLARLY_URL => "wdqs-v2-scholarly",
            QLEVER_WIKIDATA_URL => "qlever",
            other => other
                .trim_start_matches("https://")
                .trim_start_matches("http://")
                .split('/')
                .next()
                .unwrap_or(other),
        }
        .to_string()
    }

    /// The user agent sent to the SPARQL endpoint at `endpoint_url`: the one
    /// configured for it, else the bot's own, which Wikimedia's user-agent
    /// policy requires of WDQS clients.
    pub fn sparql_user_agent(&self, endpoint_url: &str) -> &str {
        self.sparql_endpoint_settings
            .get(endpoint_url)
            .and_then(|s| s.user_agent.as_deref())
            .unwrap_or(crate::LISTERIA_USER_AGENT)
    }

    /// Whether queries to the SPARQL endpoint at `endpoint_url` get their
    /// Blazegraph-only features rewritten into standard SPARQL first.
    pub fn rewrites_blazegraph_queries(&self, endpoint_url: &str) -> bool {
        self.sparql_endpoint_settings
            .get(endpoint_url)
            .is_some_and(|s| s.rewrite_blazegraph)
    }

    /// The HTTP client for requests to the SPARQL endpoint at `endpoint_url`.
    /// It carries [`Self::sparql_user_agent`] and `api_timeout` as its
    /// request timeout. Clients are shared, so connections are reused.
    pub fn sparql_http_client(&self, endpoint_url: &str) -> Result<reqwest::Client> {
        let user_agent = self.sparql_user_agent(endpoint_url);
        if let Some(client) = self.sparql_http_clients.get(user_agent) {
            return Ok(client.clone());
        }
        let client = reqwest::Client::builder()
            .user_agent(user_agent)
            .timeout(self.api_timeout())
            .gzip(true)
            .deflate(true)
            .brotli(true)
            .build()?;
        Ok(self
            .sparql_http_clients
            .entry(user_agent.to_string())
            .or_insert(client)
            .clone())
    }

    fn new_from_json_namespace_blocks(&mut self, j: &Value) -> Result<()> {
        // Namespace blocks on wikis
        if let Some(o) = j["namespace_blocks"].as_object() {
            for (k, v) in o.iter() {
                // Check for string value ("*")
                if let Some(s) = v.as_str() {
                    if s == "*" {
                        // All namespaces
                        self.namespace_blocks.insert(k.clone(), NamespaceGroup::All);
                    } else {
                        return Err(anyhow!(
                            "Unrecognized string value for namespace_blocks[{k}]:{v}"
                        ));
                    }
                }

                // Check for array of integers
                if let Some(a) = v.as_array() {
                    let nsids: Vec<i64> = a
                        .iter()
                        .filter_map(|x| x.as_u64())
                        .filter_map(|x| x.try_into().ok())
                        .collect();
                    self.namespace_blocks
                        .insert(k.clone(), NamespaceGroup::List(nsids));
                }
            }
        }
        Ok(())
    }

    pub const fn max_sparql_simultaneous(&self) -> u64 {
        self.max_sparql_simultaneous
    }

    /// The largest SPARQL result, in bytes, that is read at all. A query
    /// with a runaway join can make WDQS stream hundreds of megabytes before
    /// its timeout truncates them, and parsing that takes several times as
    /// much memory; no list that big could be saved anyway, as MediaWiki
    /// refuses pages over 2 MB.
    pub fn max_sparql_response_bytes(&self) -> usize {
        usize::try_from(self.max_sparql_response_mb.saturating_mul(1024 * 1024))
            .unwrap_or(usize::MAX)
    }

    /// The most distinct items a list's query may return; a list with more
    /// is refused before any of them are loaded. A loaded item takes around
    /// 10 KiB even with only the statements the list reads, so a query for
    /// hundreds of thousands of them takes gigabytes (well within
    /// [`Self::max_sparql_response_bytes`], as a row of a single `?item`
    /// is ~100 bytes); and no list that long could be saved anyway.
    pub const fn max_list_items(&self) -> usize {
        self.max_list_items
    }

    /// The most cells (SPARQL rows × columns) a list may render; a list with
    /// more is refused before any entity is loaded. Rows and columns drive
    /// the memory a list needs beyond its entities: every cell becomes a
    /// [`crate::result_cell::ResultCell`] with one or more parts.
    pub const fn max_list_cells(&self) -> usize {
        self.max_list_cells
    }

    /// Maximum number of `wbgetentities` outer batches that may be in flight
    /// concurrently across the whole process. A value of `1` keeps loading
    /// sequential. Clamped to `1` at the call site (see
    /// [`EntityContainerWrapper::new`]) so a misconfigured `0` cannot deadlock
    /// the entity-loading semaphore.
    pub const fn max_concurrent_entry_queries(&self) -> usize {
        self.max_concurrent_entry_queries
    }

    /// The process-wide semaphore capping concurrent entity-loading batches.
    /// Shared by every [`Configuration`] clone, so all concurrently processed
    /// pages together never exceed `max_concurrent_entry_queries` in-flight
    /// `wbgetentities` requests.
    pub fn entity_load_semaphore(&self) -> Arc<Semaphore> {
        Arc::clone(
            self.entity_load_semaphore
                .get_or_init(|| Arc::new(Semaphore::new(self.max_concurrent_entry_queries.max(1)))),
        )
    }

    /// Returns the limit on concurrent SPARQL requests to the given endpoint
    /// URL, creating it on first access. It starts at
    /// `max_sparql_simultaneous` and adapts to how the endpoint copes, up to
    /// the endpoint's `max_concurrent` (by default `max_sparql_simultaneous`)
    /// and down to one. Per-endpoint isolation means a slow endpoint cannot
    /// starve calls to a healthy one.
    pub fn sparql_limiter_for(&self, endpoint: &str) -> Arc<AdaptiveLimiter> {
        self.sparql_limiters
            .entry(endpoint.to_owned())
            .or_insert_with(|| {
                let initial = self.max_sparql_simultaneous as usize;
                let max = self
                    .sparql_endpoint_settings
                    .get(endpoint)
                    .and_then(|s| s.max_concurrent)
                    .unwrap_or(initial);
                let name = self.sparql_endpoint_label(endpoint);
                Arc::new(AdaptiveLimiter::new(&name, initial, 1, max))
            })
            .clone()
    }

    /// Returns the circuit breaker for the given SPARQL endpoint URL, creating
    /// one on first access. All `Configuration` clones share the same breaker map.
    pub fn sparql_circuit_breaker(&self, endpoint: &str) -> Arc<CircuitBreaker> {
        self.sparql_circuit_breakers
            .entry(endpoint.to_owned())
            .or_insert_with(|| Arc::new(CircuitBreaker::new(telemetry::BREAKER_SPARQL)))
            .clone()
    }

    /// Returns the circuit breaker for a MediaWiki API key, creating one on
    /// first access. The `key` is the wiki name for per-wiki page reads/edits;
    /// for the Wikidata entity-loading API pass a stable identifier such as
    /// [`MW_API_ENTITIES_KEY`].
    pub fn mw_api_circuit_breaker(&self, key: &str) -> Arc<CircuitBreaker> {
        self.mw_api_circuit_breakers
            .entry(key.to_owned())
            .or_insert_with(|| Arc::new(CircuitBreaker::new(telemetry::BREAKER_MW_API)))
            .clone()
    }

    pub const fn profiling(&self) -> bool {
        self.profiling
    }

    pub const fn quiet(&self) -> bool {
        self.quiet
    }

    pub const fn set_profiling(&mut self, profiling: bool) {
        self.profiling = profiling;
    }

    #[must_use]
    pub const fn with_profiling(mut self, profiling: bool) -> Self {
        self.profiling = profiling;
        self
    }

    /// Returns the database connection pool if configured.
    pub fn pool(&self) -> Result<&Arc<DatabasePool>> {
        self.pool
            .as_ref()
            .ok_or_else(|| anyhow!("Database pool not configured"))
    }

    pub const fn max_threads(&self) -> usize {
        self.max_threads
    }

    pub const fn ms_delay_after_edit(&self) -> Option<u64> {
        self.ms_delay_after_edit
    }

    pub const fn api_timeout(&self) -> Duration {
        Duration::from_secs(self.api_timeout)
    }

    /// How often the MediaWiki client retries an edit while the wiki reports
    /// replication lag (`maxlag`), before returning the error to the caller.
    pub const fn maxlag_retry_attempts(&self) -> u64 {
        self.maxlag_retry_attempts
    }

    /// Seconds a page whose edit failed on `maxlag` waits before the queue
    /// picks it up again.
    pub const fn maxlag_retry_delay_sec(&self) -> u64 {
        self.maxlag_retry_delay_sec
    }

    /// Applies the settings every MediaWiki API handle of the bot shares: its
    /// user agent, the OAuth2 token used for editing, and the `maxlag` retry
    /// budget. Handles still set what is specific to them (e.g. the edit
    /// delay) on top.
    pub fn configure_mediawiki_api(&self, api: &mut Api) {
        api.set_user_agent(crate::LISTERIA_USER_AGENT);
        api.set_oauth2(self.oauth2_token.expose());
        api.set_max_retry_attempts(self.maxlag_retry_attempts);
    }

    /// Wall-clock budget for processing one page end-to-end.
    /// Used by the dispatch loop to abort and re-queue a stuck page.
    pub const fn page_timeout(&self) -> Duration {
        Duration::from_secs(self.page_timeout_sec)
    }

    /// Wall-clock budget for an individual DB operation
    /// (connection checkout + query execution combined).
    pub const fn db_query_timeout(&self) -> Duration {
        Duration::from_secs(self.db_query_timeout_sec)
    }

    /// Per-stage feature flags — operators can disable individual pipeline
    /// stages without a redeploy via the JSON config.
    pub const fn feature_flags(&self) -> &FeatureFlags {
        &self.feature_flags
    }

    pub fn oauth2_token(&self) -> &str {
        self.oauth2_token.expose()
    }

    /// Username of the bot account, used to filter page revisions when
    /// evaluating the `freq=` template parameter. Empty if not configured.
    pub fn bot_username(&self) -> &str {
        &self.bot_username
    }

    pub const fn mysql(&self) -> Option<&MysqlConfig> {
        self.mysql.as_ref()
    }

    pub const fn max_local_cached_entities(&self) -> usize {
        self.max_local_cached_entities
    }

    fn get_sitelink_mapping(
        entities: &EntityContainer,
        q: &str,
    ) -> Result<HashMap<String, String>> {
        let entity = entities
            .get_entity(q)
            .ok_or_else(|| anyhow!("Entity {q} not found"))?;
        match entity.sitelinks() {
            Some(sl) => Ok(sl
                .iter()
                .map(|s| (s.site().clone(), s.title().clone()))
                .collect()),
            None => Err(anyhow!("No sitelink in {q}")),
        }
    }

    pub fn check_for_shadow_images(&self, wiki: &str) -> bool {
        self.shadow_images_check.iter().any(|w| w == wiki)
    }

    /// Helper method to extract template title from a template map
    fn get_local_template_title(
        template_map: &HashMap<String, String>,
        wiki: &str,
        template_type: &str,
    ) -> Result<String> {
        let template = template_map
            .get(wiki)
            .ok_or_else(|| anyhow!("Cannot find local {template_type} template"))?;

        template
            .split(':')
            .next_back()
            .map(|s| s.to_string())
            .ok_or_else(|| anyhow!("Invalid template format"))
    }

    pub fn get_local_template_title_start(&self, wiki: &str) -> Result<String> {
        Self::get_local_template_title(&self.template_start_sites, wiki, "start")
    }

    pub fn main_item_prefix(&self) -> String {
        self.main_item_prefix.clone()
    }

    pub const fn get_max_mw_apis_per_wiki(&self) -> &Option<usize> {
        &self.max_mw_apis_per_wiki
    }

    pub const fn get_max_mw_apis_total(&self) -> &Option<usize> {
        &self.max_mw_apis_total
    }

    pub fn get_local_template_title_end(&self, wiki: &str) -> Result<String> {
        if let Ok(title) = Self::get_local_template_title(&self.template_end_sites, wiki, "end") {
            return Ok(title);
        }
        // A wiki can link the start template without linking the end template
        // (gucwiki, issue #158). Fall back to the canonical end template name;
        // start-only lists are handled by their render markers anyway.
        if !self.template_start_sites.contains_key(wiki) {
            return Err(anyhow!("Cannot find local start template"));
        }
        self.template_end_sites
            .get("enwiki")
            .or_else(|| self.template_end_sites.values().next())
            .and_then(|title| title.split(':').next_back())
            .map(str::to_string)
            .ok_or_else(|| anyhow!("Cannot find a default end template title"))
    }

    /// Checks if editing is allowed in the given namespace on this wiki.
    pub fn can_edit_namespace(&self, wiki: &str, nsid: i64) -> bool {
        self.namespace_blocks
            .get(wiki)
            .map_or_else(|| true, |nsg| nsg.can_edit_namespace(nsid))
    }

    pub fn get_location_template(&self, wiki: &str) -> String {
        self.location_templates
            .get(wiki)
            .or_else(|| self.location_templates.get("default"))
            .cloned()
            .unwrap_or_default()
    }

    /// Returns the configured edit summary for the given wiki, falling back to
    /// the `"default"` entry, then to the hard-coded `"Wikidata list updated [V2]"`
    /// (preserves historic behaviour when no map is configured). Codeberg #50.
    #[must_use]
    pub fn get_edit_summary(&self, wiki: &str) -> String {
        self.edit_summaries
            .get(wiki)
            .or_else(|| self.edit_summaries.get("default"))
            .cloned()
            .unwrap_or_else(|| "Wikidata list updated [V2]".to_string())
    }

    pub fn get_template_start_q(&self) -> String {
        self.template_start_q.clone()
    }

    pub const fn prefer_preferred(&self) -> bool {
        self.prefer_preferred
    }

    pub fn default_language(&self) -> &str {
        &self.default_language
    }

    pub fn default_thumbnail_size(&self) -> u64 {
        self.default_thumbnail_size.unwrap_or(128)
    }

    pub const fn location_regions(&self) -> &Vec<String> {
        &self.location_regions
    }

    pub fn wbapi_login(&mut self, key: &str) -> bool {
        let oauth2_token = self.oauth2_token().to_owned();
        match self.wb_apis.0.get_mut(key) {
            Some(api) => {
                if let Some(api) = Arc::get_mut(api) {
                    api.set_oauth2(&oauth2_token);
                }
                true
            }
            None => false,
        }
    }

    pub fn get_wbapi(&self, key: &str) -> Option<&Arc<Api>> {
        self.wb_apis.0.get(key)
    }

    pub fn get_default_api(&self) -> &str {
        &self.default_api
    }

    /// Returns the default Wikibase API client.
    pub fn get_default_wbapi(&self) -> Result<&Arc<Api>> {
        self.wb_apis
            .0
            .get(&self.default_api)
            .ok_or_else(|| anyhow!("No default API set in config file"))
    }

    pub fn pattern_string_start(&self) -> &str {
        &self.pattern_string_start
    }

    pub fn pattern_string_end(&self) -> &str {
        &self.pattern_string_end
    }

    pub const fn is_single_wiki(&self) -> bool {
        self.is_single_wiki
    }

    /// Validates that required configuration fields are sensible.
    ///
    /// Returns an error if any constraint is violated so callers can
    /// fail fast with a clear message instead of crashing later.
    pub fn validate(&self) -> Result<()> {
        if !self.is_single_wiki && self.default_api.is_empty() {
            return Err(anyhow!("default_api must be set in multi-wiki mode"));
        }
        if self.max_sparql_simultaneous == 0 {
            return Err(anyhow!("max_sparql_simultaneous must be > 0"));
        }
        if self.max_sparql_response_mb == 0 {
            return Err(anyhow!("max_sparql_response_mb must be > 0"));
        }
        if self.max_list_items == 0 {
            return Err(anyhow!("max_list_items must be > 0"));
        }
        if self.max_list_cells == 0 {
            return Err(anyhow!("max_list_cells must be > 0"));
        }
        if self.max_threads == 0 {
            return Err(anyhow!("max_threads must be > 0"));
        }
        if self.api_timeout == 0 {
            return Err(anyhow!("api_timeout must be > 0"));
        }
        if self.maxlag_retry_attempts == 0 {
            return Err(anyhow!("maxlag_retry_attempts must be > 0"));
        }
        if self.maxlag_retry_delay_sec == 0 {
            return Err(anyhow!("maxlag_retry_delay_sec must be > 0"));
        }
        if self.max_concurrent_entry_queries == 0 {
            return Err(anyhow!("max_concurrent_entry_queries must be > 0"));
        }
        if self.page_timeout_sec == 0 {
            return Err(anyhow!("page_timeout_sec must be > 0"));
        }
        if self.db_query_timeout_sec == 0 {
            return Err(anyhow!("db_query_timeout_sec must be > 0"));
        }
        Ok(())
    }

    pub const fn delay_after_page_check_sec(&self) -> Option<u64> {
        self.delay_after_page_check_sec
    }

    pub const fn status_server_port(&self) -> Option<u16> {
        self.status_server_port
    }

    pub const fn telemetry(&self) -> &TelemetryConfig {
        &self.telemetry
    }

    /// The website's settings; `None` without a `webserver` block.
    pub const fn webserver(&self) -> Option<&WebserverConfig> {
        self.webserver.as_ref()
    }

    pub fn wiki_page_pattern(&self) -> Option<String> {
        self.wiki_page_pattern.clone()
    }

    async fn new_from_json_start_end_tempate_mappings(&mut self, j: &Value) -> Result<()> {
        if let (Some(template_start), Some(template_end)) =
            (j["template_start"].as_str(), j["template_end"].as_str())
        {
            self.template_start_sites
                .insert("wiki".to_string(), template_start.replace('_', " "));
            self.template_end_sites
                .insert("wiki".to_string(), template_end.replace('_', " "));
            return Ok(());
        }

        let api = self.get_default_wbapi()?;
        let q_start = j["template_start_q"]
            .as_str()
            .ok_or_else(|| anyhow!("No template_start_q in config"))?
            .to_string();
        let q_end = j["template_end_q"]
            .as_str()
            .ok_or_else(|| anyhow!("No template_end_q in config"))?
            .to_string();

        let to_load = vec![q_start.clone(), q_end.clone()];
        let entity_container = EntityContainer::new();
        entity_container
            .load_entities(api, &to_load)
            .await
            .map_err(|e| anyhow!("Error loading entities: {e}"))?;

        self.template_start_sites = Self::get_sitelink_mapping(&entity_container, &q_start)?;
        self.template_end_sites = Self::get_sitelink_mapping(&entity_container, &q_end)?;
        self.template_start_q = q_start;
        Ok(())
    }

    async fn new_from_json_wikibase_apis(&mut self, j: &Value) -> Result<()> {
        self.oauth2_token = Secret::new(j["wiki_login"]["token"].as_str().unwrap_or_default());
        // Accept both `user` (current config.json) and `username` (more
        // explicit alternative) so existing deployments keep working.
        self.bot_username = j["wiki_login"]["user"]
            .as_str()
            .or_else(|| j["wiki_login"]["username"].as_str())
            .unwrap_or_default()
            .to_string();
        if j["mysql"].is_object() {
            self.mysql = Some(
                serde_json::from_value(j["mysql"].clone())
                    .map_err(|e| anyhow!("Invalid mysql config: {e}"))?,
            );
        }

        if let Some(o) = j["apis"].as_object() {
            for (k, v) in o.iter() {
                if let (name, Some(url)) = (k.as_str(), v.as_str()) {
                    let mut api = Api::new(url).await?;
                    self.configure_mediawiki_api(&mut api);
                    self.wb_apis.0.insert(name.to_string(), Arc::new(api));
                }
            }
        }
        Ok(())
    }

    /// Reads the optional SPARQL endpoint configuration:
    ///
    /// ```json
    /// "sparql_endpoints": {
    ///     "qlever": {
    ///         "url": "https://qlever.dev/api/wikidata",
    ///         "wikidata_prefixes": true,
    ///         "prefixes": { "ex": "http://example.org/" }
    ///     },
    ///     "wdqs-v2": {
    ///         "url": "https://query-next.wikidata.org/sparql",
    ///         "user_agent": "ListeriaBot/v2pilot (<mail@example.org>)",
    ///         "rewrite_blazegraph": true,
    ///         "max_concurrent": 10
    ///     }
    /// },
    /// "default_sparql_endpoints": { "wikidata": "qlever" },
    /// "qlever_endpoint": "qlever"
    /// ```
    ///
    /// `wikidata_prefixes` declares the prefixes WDQS predeclares, which an
    /// engine like QLever lacks; `prefixes` adds others. A prefix a query
    /// declares itself is never added again. `user_agent` replaces the bot's
    /// own for requests to that URL; `rewrite_blazegraph` rewrites queries
    /// written for Blazegraph (WDQS v1) into standard SPARQL before sending
    /// them there. `max_concurrent` lets the number of queries running there
    /// at once grow up to it while the endpoint copes (see
    /// [`Self::sparql_limiter_for`]). Without these keys every query goes to the endpoint the
    /// wikibase advertises, unchanged, as before.
    fn new_from_json_sparql_endpoints(&mut self, j: &Value) -> Result<()> {
        if let Some(o) = j["sparql_endpoints"].as_object() {
            for (name, v) in o {
                let endpoint = Self::parse_sparql_endpoint(name, v)?;
                let settings = SparqlEndpointSettings {
                    user_agent: v["user_agent"].as_str().map(str::to_string),
                    rewrite_blazegraph: v["rewrite_blazegraph"].as_bool().unwrap_or_default(),
                    max_concurrent: Self::parse_max_concurrent(name, v)?,
                };
                self.set_sparql_endpoint_settings(name, endpoint.url(), settings)?;
                self.sparql_endpoints.insert(name.to_lowercase(), endpoint);
            }
        }
        if let Some(o) = j["default_sparql_endpoints"].as_object() {
            for (wikibase_key, name) in o {
                let name = name
                    .as_str()
                    .ok_or_else(|| {
                        anyhow!("default_sparql_endpoints.{wikibase_key} must be a string")
                    })?
                    .to_lowercase();
                if !self.sparql_endpoints.contains_key(&name) {
                    return Err(anyhow!(
                        "default_sparql_endpoints.{wikibase_key} names unknown endpoint '{name}'"
                    ));
                }
                self.default_sparql_endpoints
                    .insert(wikibase_key.to_lowercase(), name);
            }
        }
        if let Some(name) = j["qlever_endpoint"].as_str() {
            let name = name.trim().to_lowercase();
            if !self.sparql_endpoints.contains_key(&name) {
                return Err(anyhow!("qlever_endpoint names unknown endpoint '{name}'"));
            }
            self.qlever_endpoint = Some(name);
        }
        Ok(())
    }

    /// The optional `max_concurrent` of the `sparql_endpoints` entry `name`.
    fn parse_max_concurrent(name: &str, j: &Value) -> Result<Option<usize>> {
        if j["max_concurrent"].is_null() {
            return Ok(None);
        }
        match j["max_concurrent"].as_u64() {
            Some(n) if n > 0 => Ok(Some(n as usize)),
            _ => Err(anyhow!(
                "sparql_endpoints.{name}.max_concurrent must be a positive integer"
            )),
        }
    }

    /// Records `settings` for `url`. Settings belong to the URL, so two
    /// endpoints sharing a URL cannot ask for different ones.
    fn set_sparql_endpoint_settings(
        &mut self,
        name: &str,
        url: &str,
        settings: SparqlEndpointSettings,
    ) -> Result<()> {
        match self.sparql_endpoint_settings.get(url) {
            Some(existing) if *existing != settings => Err(anyhow!(
                "sparql_endpoints.{name}: another endpoint with url {url} sets different user_agent/rewrite_blazegraph/max_concurrent"
            )),
            _ => {
                self.sparql_endpoint_settings
                    .insert(url.to_string(), settings);
                Ok(())
            }
        }
    }

    fn parse_sparql_endpoint(name: &str, j: &Value) -> Result<SparqlEndpoint> {
        let url = j["url"]
            .as_str()
            .ok_or_else(|| anyhow!("sparql_endpoints.{name} needs a \"url\""))?;
        let mut endpoint = SparqlEndpoint::new(url);
        if j["wikidata_prefixes"].as_bool().unwrap_or_default() {
            endpoint = endpoint.with_prefixes(WIKIDATA_PREFIXES.iter().copied());
        }
        if let Some(prefixes) = j["prefixes"].as_object() {
            for (prefix, iri) in prefixes {
                let iri = iri.as_str().ok_or_else(|| {
                    anyhow!("sparql_endpoints.{name}.prefixes.{prefix} must be a string")
                })?;
                endpoint = endpoint.with_prefix(prefix.as_str(), iri);
            }
        }
        Ok(endpoint)
    }

    fn new_from_json_locations(&mut self, j: &Value) {
        // Location regions — skip any non-string entries with a warning rather
        // than panicking at startup. Other config-array fields use the same
        // lenient pattern (audit F5.3).
        if let Some(lr) = j["location_regions"].as_array() {
            self.location_regions = lr
                .iter()
                .filter_map(|s| match s.as_str() {
                    Some(s) => Some(s.to_string()),
                    None => {
                        log::warn!("Ignoring non-string entry in location_regions config: {s}");
                        None
                    }
                })
                .collect();
        }

        // Location template patterns
        if let Some(o) = j["location_templates"].as_object() {
            for (k, v) in o.iter() {
                if let (k, Some(v)) = (k.as_str(), v.as_str()) {
                    self.location_templates.insert(k.to_string(), v.to_string());
                }
            }
        }

        // Per-wiki edit summaries (codeberg #50).
        if let Some(o) = j["edit_summaries"].as_object() {
            for (k, v) in o.iter() {
                if let (k, Some(v)) = (k.as_str(), v.as_str()) {
                    self.edit_summaries.insert(k.to_string(), v.to_string());
                }
            }
        }
    }

    /// Reads the optional `telemetry` block. A malformed one only disables
    /// its settings: telemetry must never keep the bot from starting.
    fn parse_telemetry(j: &Value) -> TelemetryConfig {
        if j.is_null() {
            return TelemetryConfig::default();
        }
        serde_json::from_value(j.clone()).unwrap_or_else(|e| {
            log::warn!("Ignoring malformed telemetry config: {e}");
            TelemetryConfig::default()
        })
    }

    fn new_from_json_misc(&mut self, j: &Value) {
        self.max_mw_apis_total = j["max_mw_apis_total"]
            .as_u64()
            .and_then(|u| u.try_into().ok());
        self.default_api = j["default_api"].as_str().unwrap_or_default().to_string();
        self.query_endpoint = j["query_endpoint"].as_str().map(|s| s.to_string());
        self.default_language = j["default_language"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        self.prefer_preferred = j["prefer_preferred"].as_bool().unwrap_or_default();
        self.max_sparql_simultaneous = j["max_sparql_simultaneous"].as_u64().unwrap_or(10);
        self.max_sparql_response_mb = j["max_sparql_response_mb"]
            .as_u64()
            .unwrap_or(DEFAULT_MAX_SPARQL_RESPONSE_MB);
        self.max_list_items = j["max_list_items"]
            .as_u64()
            .and_then(|u| u.try_into().ok())
            .unwrap_or(DEFAULT_MAX_LIST_ITEMS);
        self.max_list_cells = j["max_list_cells"]
            .as_u64()
            .and_then(|u| u.try_into().ok())
            .unwrap_or(DEFAULT_MAX_LIST_CELLS);
        self.default_thumbnail_size = j["default_thumbnail_size"].as_u64();
        self.max_local_cached_entities = j["max_local_cached_entities"]
            .as_u64()
            .and_then(|u| u.try_into().ok())
            .unwrap_or(5000);
        self.max_concurrent_entry_queries = j["max_concurrent_entry_queries"]
            .as_u64()
            .and_then(|u| u.try_into().ok())
            .unwrap_or(5);
        self.api_timeout = j["api_timeout"].as_u64().unwrap_or(360);
        self.maxlag_retry_attempts = j["maxlag_retry_attempts"]
            .as_u64()
            .unwrap_or(DEFAULT_MAXLAG_RETRY_ATTEMPTS);
        self.maxlag_retry_delay_sec = j["maxlag_retry_delay_sec"]
            .as_u64()
            .unwrap_or(DEFAULT_MAXLAG_RETRY_DELAY_SEC);
        self.page_timeout_sec = j["page_timeout_sec"].as_u64().unwrap_or(600);
        self.db_query_timeout_sec = j["db_query_timeout_sec"].as_u64().unwrap_or(30);
        self.ms_delay_after_edit = j["ms_delay_after_edit"].as_u64();
        self.delay_after_page_check_sec = j["delay_after_page_check_sec"].as_u64();
        self.max_threads = j["max_threads"]
            .as_u64()
            .and_then(|u| u.try_into().ok())
            .unwrap_or(8);
        self.status_server_port = j["status_server_port"]
            .as_u64()
            .and_then(|u| u.try_into().ok());
        self.profiling = j["profiling"].as_bool().unwrap_or_default();
        self.quiet = j["quiet"].as_bool().unwrap_or_default();
        if let Some(obj) = j["wiki_name_aliases"].as_object() {
            for (k, v) in obj {
                if let Some(target) = v.as_str() {
                    self.wiki_name_aliases.insert(k.clone(), target.to_string());
                }
            }
        }
        if let Some(arr) = j["case_sensitive_wikis"].as_array() {
            for v in arr {
                if let Some(name) = v.as_str() {
                    self.case_sensitive_wikis.insert(name.to_string());
                }
            }
        }
        self.wiki_page_pattern = j["wiki_page_pattern"].as_str().map(|s| s.to_string());
        self.pattern_string_start = j["pattern_string_start"]
            .as_str()
            .unwrap_or(r#"\{\{(Wikidata[ _]list[^\|]*|"#)
            .to_string();
        self.pattern_string_end = j["pattern_string_end"]
            .as_str()
            .unwrap_or(r#"\{\{(Wikidata[ _]list[ _]end|"#)
            .to_string();
        self.main_item_prefix = j["main_item_prefix"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        self.sparql_prefix = j["sparql_prefix"].as_str().map(|s| s.to_string());
        if let Some(obj) = j["feature_flags"].as_object() {
            self.feature_flags = FeatureFlags::from_json(&Value::Object(obj.clone()));
        }
        self.telemetry = Self::parse_telemetry(&j["telemetry"]);
        if let Some(sic) = j["shadow_images_check"].as_array() {
            self.shadow_images_check = sic
                .iter()
                .filter_map(|s| match s.as_str() {
                    Some(s) => Some(s.to_string()),
                    None => {
                        log::warn!("Ignoring non-string entry in shadow_images_check config: {s}");
                        None
                    }
                })
                .collect();
        }
    }
}

/// Builders for tests that need SPARQL or database settings without a JSON
/// config file.
#[cfg(test)]
impl Configuration {
    pub fn with_sparql_endpoint(mut self, name: &str, endpoint: SparqlEndpoint) -> Self {
        self.sparql_endpoints.insert(name.to_lowercase(), endpoint);
        self
    }

    pub fn with_sparql_user_agent(mut self, endpoint_url: &str, user_agent: &str) -> Self {
        self.sparql_endpoint_settings
            .entry(endpoint_url.to_string())
            .or_default()
            .user_agent = Some(user_agent.to_string());
        self
    }

    pub const fn with_max_sparql_response_mb(mut self, mb: u64) -> Self {
        self.max_sparql_response_mb = mb;
        self
    }

    pub const fn with_max_list_items(mut self, max: usize) -> Self {
        self.max_list_items = max;
        self
    }

    pub const fn with_max_list_cells(mut self, max: usize) -> Self {
        self.max_list_cells = max;
        self
    }

    pub const fn with_db_query_timeout_sec(mut self, seconds: u64) -> Self {
        self.db_query_timeout_sec = seconds;
        self
    }

    pub fn with_blazegraph_rewrite(mut self, endpoint_url: &str) -> Self {
        self.sparql_endpoint_settings
            .entry(endpoint_url.to_string())
            .or_default()
            .rewrite_blazegraph = true;
        self
    }

    pub fn with_default_sparql_endpoint(mut self, wikibase_key: &str, name: &str) -> Self {
        self.default_sparql_endpoints
            .insert(wikibase_key.to_lowercase(), name.to_lowercase());
        self
    }

    pub fn with_qlever_endpoint(mut self, name: &str) -> Self {
        self.qlever_endpoint = Some(name.to_lowercase());
        self
    }

    /// Single-wiki mode with its `query_endpoint` and `sparql_prefix`.
    pub fn with_single_wiki_sparql(mut self, query_endpoint: &str, sparql_prefix: &str) -> Self {
        self.is_single_wiki = true;
        self.query_endpoint = Some(query_endpoint.to_string());
        self.sparql_prefix = Some(sparql_prefix.to_string());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_namespace_group_all_blocks_all() {
        let group = NamespaceGroup::All;
        assert!(!group.can_edit_namespace(0)); // Main namespace
        assert!(!group.can_edit_namespace(1)); // Talk
        assert!(!group.can_edit_namespace(10)); // Template
        assert!(!group.can_edit_namespace(-1)); // Special
        assert!(!group.can_edit_namespace(100)); // Any custom namespace
    }

    #[test]
    fn test_namespace_group_list_allows_unlisted() {
        let group = NamespaceGroup::List(vec![1, 3, 5]);
        assert!(group.can_edit_namespace(0)); // Not in list, positive
        assert!(group.can_edit_namespace(2)); // Not in list, positive
        assert!(group.can_edit_namespace(10)); // Not in list, positive
    }

    #[test]
    fn test_namespace_group_list_blocks_listed() {
        let group = NamespaceGroup::List(vec![1, 3, 5]);
        assert!(!group.can_edit_namespace(1)); // In list
        assert!(!group.can_edit_namespace(3)); // In list
        assert!(!group.can_edit_namespace(5)); // In list
    }

    #[test]
    fn test_namespace_group_list_blocks_negative() {
        let group = NamespaceGroup::List(Vec::new());
        assert!(!group.can_edit_namespace(-1)); // Negative always blocked
        assert!(!group.can_edit_namespace(-2)); // Negative always blocked
    }

    #[test]
    fn test_namespace_group_list_allows_zero() {
        let group = NamespaceGroup::List(vec![1, 2, 3]);
        assert!(group.can_edit_namespace(0)); // Main namespace, not in list
    }

    #[test]
    fn test_namespace_group_empty_list_allows_all_positive() {
        let group = NamespaceGroup::List(Vec::new());
        assert!(group.can_edit_namespace(0));
        assert!(group.can_edit_namespace(1));
        assert!(group.can_edit_namespace(100));
        assert!(!group.can_edit_namespace(-1)); // Still blocks negative
    }

    #[test]
    fn test_namespace_group_list_with_duplicates() {
        let group = NamespaceGroup::List(vec![1, 1, 2, 2, 3]);
        assert!(!group.can_edit_namespace(1));
        assert!(!group.can_edit_namespace(2));
        assert!(!group.can_edit_namespace(3));
        assert!(group.can_edit_namespace(4));
    }

    #[test]
    fn test_namespace_group_list_large_numbers() {
        let group = NamespaceGroup::List(vec![1000, 2000, 3000]);
        assert!(!group.can_edit_namespace(1000));
        assert!(!group.can_edit_namespace(2000));
        assert!(group.can_edit_namespace(999));
        assert!(group.can_edit_namespace(1001));
    }

    #[test]
    fn test_namespace_group_list_with_zero() {
        let group = NamespaceGroup::List(vec![0, 1, 2]);
        assert!(!group.can_edit_namespace(0)); // 0 is in the list
        assert!(!group.can_edit_namespace(1));
        assert!(group.can_edit_namespace(3));
    }

    #[test]
    fn test_namespace_group_list_negative_in_list() {
        // Edge case: what if someone adds negative to the list?
        let group = NamespaceGroup::List(vec![-1, 0, 1]);
        assert!(!group.can_edit_namespace(-1)); // Negative always blocked
        assert!(!group.can_edit_namespace(-2)); // Negative always blocked
        assert!(!group.can_edit_namespace(0)); // 0 in list
        assert!(!group.can_edit_namespace(1)); // 1 in list
    }

    // --- validate ---

    fn valid_config() -> Configuration {
        Configuration {
            default_api: "wikidata".to_string(),
            max_sparql_simultaneous: 5,
            max_threads: 4,
            api_timeout: 60,
            max_concurrent_entry_queries: 5,
            page_timeout_sec: 600,
            db_query_timeout_sec: 30,
            ..Default::default()
        }
    }

    #[test]
    fn test_validate_valid_multi_wiki() {
        assert!(valid_config().validate().is_ok());
    }

    #[test]
    fn test_entity_load_semaphore_shared_across_clones() {
        let config = valid_config();
        let clone = config.clone();
        let first = config.entity_load_semaphore();
        let second = clone.entity_load_semaphore();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(first.available_permits(), 5);
    }

    #[test]
    fn test_validate_missing_default_api_in_multi_wiki_mode() {
        let mut config = valid_config();
        config.default_api = String::new();
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_missing_default_api_ok_in_single_wiki_mode() {
        let mut config = valid_config();
        config.default_api = String::new();
        config.is_single_wiki = true;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_zero_sparql_simultaneous() {
        let mut config = valid_config();
        config.max_sparql_simultaneous = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_zero_max_threads() {
        let mut config = valid_config();
        config.max_threads = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_zero_api_timeout() {
        let mut config = valid_config();
        config.api_timeout = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_zero_max_concurrent_entry_queries() {
        // A value of 0 would deadlock the entity-loading semaphore — reject it
        // at config validation time so the bot fails fast on startup.
        let mut config = valid_config();
        config.max_concurrent_entry_queries = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_zero_page_timeout_sec() {
        // A page_timeout of 0 would mean every dispatched page times out
        // instantly. Reject it at config validation time.
        let mut config = valid_config();
        config.page_timeout_sec = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_zero_db_query_timeout_sec() {
        // Similarly, a DB-query timeout of 0 would cancel every DB op
        // instantly. Reject it at config validation time.
        let mut config = valid_config();
        config.db_query_timeout_sec = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_zero_maxlag_retry_attempts() {
        // A zero budget would give up on the first `maxlag` response, which
        // is exactly what the retry budget exists to avoid.
        let mut config = valid_config();
        config.maxlag_retry_attempts = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_zero_maxlag_retry_delay_sec() {
        // A zero delay would put the page straight back at the front of the
        // queue, a hot loop against the lagging wiki.
        let mut config = valid_config();
        config.maxlag_retry_delay_sec = 0;
        assert!(config.validate().is_err());
    }

    // ── check_for_shadow_images ────────────────────────────────────────────

    #[test]
    fn test_check_for_shadow_images_found() {
        let config = Configuration {
            shadow_images_check: vec!["enwiki".to_string(), "dewiki".to_string()],
            ..Default::default()
        };
        assert!(config.check_for_shadow_images("enwiki"));
        assert!(config.check_for_shadow_images("dewiki"));
    }

    #[test]
    fn test_check_for_shadow_images_not_found() {
        let config = Configuration {
            shadow_images_check: vec!["enwiki".to_string()],
            ..Default::default()
        };
        assert!(!config.check_for_shadow_images("frwiki"));
        assert!(!config.check_for_shadow_images(""));
    }

    #[test]
    fn test_check_for_shadow_images_empty_list() {
        let config = Configuration::default();
        assert!(!config.check_for_shadow_images("enwiki"));
    }

    // ── get_location_template ──────────────────────────────────────────────

    #[test]
    fn test_get_location_template_specific_wiki() {
        let mut config = Configuration::default();
        config
            .location_templates
            .insert("enwiki".to_string(), "{{Coord|$1|$2}}".to_string());
        assert_eq!(config.get_location_template("enwiki"), "{{Coord|$1|$2}}");
    }

    #[test]
    fn test_get_location_template_falls_back_to_default() {
        let mut config = Configuration::default();
        config
            .location_templates
            .insert("default".to_string(), "{{Coord|$1|$2|default}}".to_string());
        assert_eq!(
            config.get_location_template("frwiki"),
            "{{Coord|$1|$2|default}}"
        );
    }

    #[test]
    fn test_get_location_template_specific_overrides_default() {
        let mut config = Configuration::default();
        config
            .location_templates
            .insert("default".to_string(), "default_tmpl".to_string());
        config
            .location_templates
            .insert("enwiki".to_string(), "enwiki_tmpl".to_string());
        assert_eq!(config.get_location_template("enwiki"), "enwiki_tmpl");
        assert_eq!(config.get_location_template("dewiki"), "default_tmpl");
    }

    #[test]
    fn test_get_location_template_none_returns_empty() {
        let config = Configuration::default();
        assert_eq!(config.get_location_template("enwiki"), "");
    }

    // ── can_edit_namespace ─────────────────────────────────────────────────

    #[test]
    fn test_can_edit_namespace_no_block_for_wiki() {
        let config = Configuration::default();
        // No entry for "enwiki" → editing is allowed in all namespaces
        assert!(config.can_edit_namespace("enwiki", 0));
        assert!(config.can_edit_namespace("enwiki", 10));
    }

    #[test]
    fn test_can_edit_namespace_wiki_with_all_block() {
        let mut config = Configuration::default();
        config
            .namespace_blocks
            .insert("enwiki".to_string(), NamespaceGroup::All);
        assert!(!config.can_edit_namespace("enwiki", 0));
        assert!(!config.can_edit_namespace("enwiki", 10));
        // Another wiki is still unrestricted
        assert!(config.can_edit_namespace("frwiki", 0));
    }

    #[test]
    fn test_can_edit_namespace_wiki_with_list_block() {
        let mut config = Configuration::default();
        config
            .namespace_blocks
            .insert("enwiki".to_string(), NamespaceGroup::List(vec![1, 3]));
        assert!(!config.can_edit_namespace("enwiki", 1));
        assert!(!config.can_edit_namespace("enwiki", 3));
        assert!(config.can_edit_namespace("enwiki", 0));
        assert!(config.can_edit_namespace("enwiki", 10));
    }

    // ── get_local_template_title_start / _end ─────────────────────────────

    #[test]
    fn test_get_local_template_title_start_with_namespace_prefix() {
        let mut config = Configuration::default();
        config
            .template_start_sites
            .insert("enwiki".to_string(), "Template:Wikidata list".to_string());
        assert_eq!(
            config.get_local_template_title_start("enwiki").unwrap(),
            "Wikidata list"
        );
    }

    #[test]
    fn test_get_local_template_title_start_missing_wiki_is_err() {
        let config = Configuration::default();
        assert!(config.get_local_template_title_start("enwiki").is_err());
    }

    #[test]
    fn test_get_local_template_title_end_with_namespace_prefix() {
        let mut config = Configuration::default();
        config.template_end_sites.insert(
            "enwiki".to_string(),
            "Template:Wikidata list end".to_string(),
        );
        assert_eq!(
            config.get_local_template_title_end("enwiki").unwrap(),
            "Wikidata list end"
        );
    }

    #[test]
    fn test_get_local_template_title_end_missing_wiki_is_err() {
        let config = Configuration::default();
        assert!(config.get_local_template_title_end("enwiki").is_err());
    }

    #[test]
    fn test_get_local_template_title_end_falls_back_to_start_namespace() {
        // Issue #158: gucwiki links the start template but not the end one.
        let mut config = Configuration::default();
        config.template_start_sites.insert(
            "gucwiki".to_string(),
            "Anouktia sukua'ipa:Wikidata list".to_string(),
        );
        config.template_end_sites.insert(
            "enwiki".to_string(),
            "Template:Wikidata list end".to_string(),
        );
        assert_eq!(
            config.get_local_template_title_end("gucwiki").unwrap(),
            "Wikidata list end"
        );
    }

    #[test]
    fn test_get_local_template_title_no_colon_returns_full_name() {
        let mut config = Configuration::default();
        config
            .template_start_sites
            .insert("enwiki".to_string(), "Wikidata_list".to_string());
        // No colon → split_back gives the whole string
        assert_eq!(
            config.get_local_template_title_start("enwiki").unwrap(),
            "Wikidata_list"
        );
    }

    // ── mysql accessor ─────────────────────────────────────────────────────

    #[test]
    fn test_mysql_config_absent_is_none() {
        assert!(Configuration::default().mysql().is_none());
    }

    #[tokio::test]
    async fn test_mysql_config_requires_port() {
        let mut config = Configuration::default();
        let error = config
            .new_from_json_wikibase_apis(&serde_json::json!({
                "mysql": {"host": "localhost", "user": "u", "password": "p", "schema": "s"}
            }))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("port"), "{error}");
    }

    #[tokio::test]
    async fn test_mysql_config_parses() {
        let mut config = Configuration::default();
        config
            .new_from_json_wikibase_apis(&serde_json::json!({
                "mysql": {
                    "host": "localhost",
                    "port": 3306,
                    "user": "u",
                    "password": "p",
                    "schema": "s"
                }
            }))
            .await
            .unwrap();
        let mysql = config.mysql().unwrap();
        assert_eq!(mysql.host, "localhost");
        assert_eq!(mysql.port, 3306);
        assert_eq!(mysql.password.expose(), "p");
        assert_eq!(mysql.max_connections, 8);
    }

    #[test]
    fn test_config_debug_redacts_secrets() {
        let config = Configuration {
            oauth2_token: Secret::new("oauth-secret"),
            mysql: Some(MysqlConfig {
                host: "localhost".to_string(),
                port: 3306,
                user: "u".to_string(),
                password: Secret::new("db-secret"),
                schema: "s".to_string(),
                max_connections: 8,
            }),
            telemetry: TelemetryConfig {
                url: Some("https://dash.example/ingest".to_string()),
                token: Some(Secret::new("telemetry-secret")),
            },
            ..Default::default()
        };
        let debug = format!("{config:?}");
        assert!(!debug.contains("oauth-secret"), "{debug}");
        assert!(!debug.contains("db-secret"), "{debug}");
        assert!(!debug.contains("telemetry-secret"), "{debug}");
        assert!(debug.contains("Secret(<redacted>)"), "{debug}");
    }

    // ── pool accessor ──────────────────────────────────────────────────────

    #[test]
    fn test_pool_accessor_no_pool_is_err() {
        let config = Configuration::default();
        assert!(config.pool().is_err());
    }

    // ── default_thumbnail_size ─────────────────────────────────────────────

    #[test]
    fn test_default_thumbnail_size_uses_default_128() {
        let config = Configuration::default();
        assert_eq!(config.default_thumbnail_size(), 128);
    }

    #[test]
    fn test_default_thumbnail_size_custom() {
        let config = Configuration {
            default_thumbnail_size: Some(256),
            ..Default::default()
        };
        assert_eq!(config.default_thumbnail_size(), 256);
    }

    // ── api_timeout ────────────────────────────────────────────────────────

    #[test]
    fn test_api_timeout_as_duration() {
        let config = Configuration {
            api_timeout: 60,
            ..Default::default()
        };
        assert_eq!(config.api_timeout(), Duration::from_secs(60));
    }

    // ── get_default_wbapi ──────────────────────────────────────────────────

    #[test]
    fn test_get_default_wbapi_no_api_is_err() {
        let config = Configuration::default();
        assert!(config.get_default_wbapi().is_err());
    }

    // ── set_wikis / get_wiki ───────────────────────────────────────────────

    #[test]
    fn test_set_and_get_wiki() {
        let mut config = Configuration::default();
        let w = Wiki::from_row((
            1,
            "enwiki".to_string(),
            "active".to_string(),
            "20240101".to_string(),
            true,
            true,
        ))
        .unwrap();
        config.set_wikis([("enwiki".to_string(), w.clone())].into());
        assert!(config.get_wiki("enwiki").is_some());
        assert!(config.get_wiki("dewiki").is_none());
    }

    // ── is_single_wiki detection ───────────────────────────────────────────

    #[test]
    fn test_is_single_wiki_false_by_default() {
        let config = Configuration::default();
        assert!(!config.is_single_wiki());
    }

    // ── new_from_json_misc defaults ────────────────────────────────────────

    #[test]
    fn test_new_from_json_misc_fills_defaults() {
        let mut config = Configuration::default();
        config.new_from_json_misc(&serde_json::json!({}));
        // All optional fields absent → use hard-coded defaults
        assert_eq!(config.max_sparql_simultaneous, 10);
        assert_eq!(config.api_timeout, 360);
        assert_eq!(config.max_threads, 8);
        assert_eq!(config.max_local_cached_entities, 5000);
        assert_eq!(config.maxlag_retry_attempts, 15);
        assert_eq!(config.maxlag_retry_delay_sec, 300);
    }

    #[test]
    fn test_new_from_json_misc_reads_maxlag_retry_settings() {
        let mut config = Configuration::default();
        config.new_from_json_misc(&serde_json::json!({
            "maxlag_retry_attempts": 30,
            "maxlag_retry_delay_sec": 900,
        }));
        assert_eq!(config.maxlag_retry_attempts(), 30);
        assert_eq!(config.maxlag_retry_delay_sec(), 900);
    }

    #[test]
    fn test_new_from_json_misc_reads_provided_values() {
        let mut config = Configuration::default();
        config.new_from_json_misc(&serde_json::json!({
            "max_sparql_simultaneous": 3,
            "api_timeout": 120,
            "max_threads": 16,
            "default_language": "fr",
            "quiet": true,
            "profiling": true,
        }));
        assert_eq!(config.max_sparql_simultaneous, 3);
        assert_eq!(config.api_timeout, 120);
        assert_eq!(config.max_threads, 16);
        assert_eq!(config.default_language, "fr");
        assert!(config.quiet);
        assert!(config.profiling);
    }

    // ── fix_wiki_name ──────────────────────────────────────────────────────

    #[test]
    fn test_fix_wiki_name_be_x_oldwiki_spellings() {
        let config = Configuration::default();
        // All four historical spellings collapse to be_x_oldwiki (T11216).
        assert_eq!(config.fix_wiki_name("be-taraskwiki"), "be_x_oldwiki");
        assert_eq!(config.fix_wiki_name("be_taraskwiki"), "be_x_oldwiki");
        assert_eq!(config.fix_wiki_name("be-x-oldwiki"), "be_x_oldwiki");
        assert_eq!(config.fix_wiki_name("be_x_oldwiki"), "be_x_oldwiki");
    }

    #[test]
    fn test_fix_wiki_name_no_alias_replaces_hyphens() {
        let config = Configuration::default();
        assert_eq!(config.fix_wiki_name("dewiki"), "dewiki");
        assert_eq!(config.fix_wiki_name("zh-yuewiki"), "zh_yuewiki");
        assert_eq!(config.fix_wiki_name("simple-en-wiki"), "simple_en_wiki");
    }

    #[test]
    fn test_fix_wiki_name_lowercases_and_strips_p_suffix() {
        let config = Configuration::default();
        assert_eq!(config.fix_wiki_name("enwiki_p"), "enwiki");
        assert_eq!(config.fix_wiki_name("DeWiki"), "dewiki");
    }

    #[test]
    fn test_fix_wiki_name_empty_string() {
        let config = Configuration::default();
        assert_eq!(config.fix_wiki_name(""), "");
    }

    #[test]
    fn test_fix_wiki_name_user_alias() {
        let mut config = Configuration::default();
        config.new_from_json_misc(&serde_json::json!({
            "wiki_name_aliases": { "fake-old": "newname" }
        }));
        // The user-supplied alias resolves
        assert_eq!(config.fix_wiki_name("fake-old"), "newname");
        // The be_x_oldwiki normalisation still applies
        assert_eq!(config.fix_wiki_name("be-taraskwiki"), "be_x_oldwiki");
        // Unrelated wikis still hyphen-replace
        assert_eq!(config.fix_wiki_name("dewiki"), "dewiki");
    }

    #[test]
    fn test_fix_wiki_name_user_alias_overrides_normalisation() {
        let mut config = Configuration::default();
        config.new_from_json_misc(&serde_json::json!({
            "wiki_name_aliases": { "be_x_oldwiki": "be_overridden" }
        }));
        // The user's entry wins over normalisation
        assert_eq!(config.fix_wiki_name("be_x_oldwiki"), "be_overridden");
        // Other spellings are still normalised
        assert_eq!(config.fix_wiki_name("be-taraskwiki"), "be_x_oldwiki");
    }

    // ── is_wiki_case_sensitive ─────────────────────────────────────────────

    #[test]
    fn test_is_wiki_case_sensitive_wiktionary_by_suffix() {
        let config = Configuration::default();
        // Every wiktionary project is case-sensitive without needing explicit
        // config entries.
        assert!(config.is_wiki_case_sensitive("enwiktionary"));
        assert!(config.is_wiki_case_sensitive("dewiktionary"));
        assert!(config.is_wiki_case_sensitive("zh_min_nanwiktionary"));
    }

    #[test]
    fn test_is_wiki_case_sensitive_non_wiktionary_default_false() {
        let config = Configuration::default();
        // The vast majority of Wikimedia projects are first-letter; default
        // must not flag them as case-sensitive.
        assert!(!config.is_wiki_case_sensitive("enwiki"));
        assert!(!config.is_wiki_case_sensitive("wikidatawiki"));
        assert!(!config.is_wiki_case_sensitive("commonswiki"));
        assert!(!config.is_wiki_case_sensitive("dewiki"));
    }

    #[test]
    fn test_is_wiki_case_sensitive_reads_explicit_list_from_json() {
        let mut config = Configuration::default();
        config.new_from_json_misc(&serde_json::json!({
            "case_sensitive_wikis": ["customwiki", "another-wiki"]
        }));
        assert!(config.is_wiki_case_sensitive("customwiki"));
        assert!(config.is_wiki_case_sensitive("another-wiki"));
        // wiktionary heuristic still applies after explicit list parses
        assert!(config.is_wiki_case_sensitive("frwiktionary"));
        // Unrelated wiki stays false
        assert!(!config.is_wiki_case_sensitive("frwiki"));
    }

    // ── new_from_json_locations ────────────────────────────────────────────

    #[test]
    fn test_new_from_json_locations_skips_non_string_regions() {
        // Bad config (a number in location_regions) used to panic at startup.
        // Now it's silently skipped so the rest of the array parses fine.
        let mut config = Configuration::default();
        config.new_from_json_locations(&serde_json::json!({
            "location_regions": ["US", 42, "DE", null]
        }));
        assert_eq!(config.location_regions, vec!["US", "DE"]);
    }

    #[test]
    fn test_new_from_json_misc_skips_non_string_shadow_images_check() {
        let mut config = Configuration::default();
        config.new_from_json_misc(&serde_json::json!({
            "shadow_images_check": ["enwiki", 7, "dewiki"]
        }));
        assert_eq!(config.shadow_images_check, vec!["enwiki", "dewiki"]);
    }

    #[test]
    fn test_new_from_json_locations_reads_templates() {
        let mut config = Configuration::default();
        config.new_from_json_locations(&serde_json::json!({
            "location_templates": {
                "default": "{{Coord|$1|$2}}",
                "enwiki": "{{Coord|$1|$2|display=title}}"
            },
            "location_regions": ["US", "DE"]
        }));
        assert_eq!(
            config.location_templates.get("default").unwrap(),
            "{{Coord|$1|$2}}"
        );
        assert_eq!(
            config.location_templates.get("enwiki").unwrap(),
            "{{Coord|$1|$2|display=title}}"
        );
        assert_eq!(config.location_regions, vec!["US", "DE"]);
    }

    // ── get_edit_summary (codeberg #50) ────────────────────────────────────

    #[test]
    fn test_get_edit_summary_falls_back_to_historic_default() {
        // With no config provided, behaviour must match pre-#50 code so we
        // don't change the on-wiki edit summary of any wiki by accident.
        let config = Configuration::default();
        assert_eq!(
            config.get_edit_summary("enwiki"),
            "Wikidata list updated [V2]"
        );
    }

    #[test]
    fn test_get_edit_summary_specific_wiki() {
        let mut config = Configuration::default();
        config.new_from_json_locations(&serde_json::json!({
            "edit_summaries": {
                "default": "Wikidata-Liste aktualisiert",
                "dewiki": "Wikidata-Liste aktualisiert (dewiki)",
                "frwiki": "Liste Wikidata mise à jour"
            }
        }));
        assert_eq!(
            config.get_edit_summary("dewiki"),
            "Wikidata-Liste aktualisiert (dewiki)"
        );
        assert_eq!(
            config.get_edit_summary("frwiki"),
            "Liste Wikidata mise à jour"
        );
    }

    #[test]
    fn test_get_edit_summary_default_fallback() {
        // Wikis without a specific summary use the "default" entry.
        let mut config = Configuration::default();
        config.new_from_json_locations(&serde_json::json!({
            "edit_summaries": {
                "default": "Wikidata-Liste aktualisiert"
            }
        }));
        assert_eq!(
            config.get_edit_summary("enwiki"),
            "Wikidata-Liste aktualisiert"
        );
    }

    // ── new_from_json_namespace_blocks ─────────────────────────────────────

    #[test]
    fn test_new_from_json_namespace_blocks_star_means_all() {
        let mut config = Configuration::default();
        let j = serde_json::json!({ "namespace_blocks": { "enwiki": "*" } });
        config.new_from_json_namespace_blocks(&j).unwrap();
        assert!(matches!(
            config.namespace_blocks.get("enwiki").unwrap(),
            NamespaceGroup::All
        ));
    }

    #[test]
    fn test_new_from_json_namespace_blocks_array_means_list() {
        let mut config = Configuration::default();
        let j = serde_json::json!({ "namespace_blocks": { "enwiki": [1, 3] } });
        config.new_from_json_namespace_blocks(&j).unwrap();
        assert!(matches!(
            config.namespace_blocks.get("enwiki").unwrap(),
            NamespaceGroup::List(_)
        ));
    }

    #[test]
    fn test_new_from_json_namespace_blocks_unrecognised_string_is_err() {
        let mut config = Configuration::default();
        let j = serde_json::json!({ "namespace_blocks": { "enwiki": "bad_value" } });
        assert!(config.new_from_json_namespace_blocks(&j).is_err());
    }

    // ── consuming builder (with_*) ─────────────────────────────────────────

    #[test]
    fn test_replica_credentials_are_kept_and_redacted() {
        let path =
            std::env::temp_dir().join(format!("listeria_replica_{}.my.cnf", std::process::id()));
        std::fs::write(&path, "[client]\nuser=u12345\npassword=verysecret\n").unwrap();
        let credentials = Credentials::from_my_cnf(&path).expect("parse test credentials");
        let _ = std::fs::remove_file(&path);

        assert!(Configuration::default().replica_credentials().is_none());
        let config = Configuration::default().with_replica_credentials(Some(credentials));
        assert_eq!(
            config.replica_credentials().map(|c| c.user()),
            Some("u12345")
        );
        let debug = format!("{config:?}");
        assert!(!debug.contains("verysecret"));
        assert!(!debug.contains("u12345"));
    }

    #[test]
    fn test_with_profiling_returns_updated_config() {
        let config = Configuration::default().with_profiling(true);
        assert!(config.profiling());
    }

    #[test]
    fn test_with_profiling_false() {
        let config = Configuration {
            profiling: true,
            ..Default::default()
        };
        let config = config.with_profiling(false);
        assert!(!config.profiling());
    }

    #[test]
    fn test_with_max_local_cached_entities() {
        let config = Configuration::default().with_max_local_cached_entities(42);
        assert_eq!(config.max_local_cached_entities(), 42);
    }

    // ── FeatureFlags ──────────────────────────────────────────────────────

    #[test]
    fn test_feature_flags_default_all_enabled() {
        // Defaults preserve pre-flag behaviour: every stage runs.
        let flags = FeatureFlags::default();
        assert!(flags.enable_autodesc);
        assert!(flags.enable_shadow_check);
        assert!(flags.enable_references);
        assert!(flags.enable_regions);
    }

    #[test]
    fn test_feature_flags_from_json_overrides_named_fields() {
        let flags = FeatureFlags::from_json(&serde_json::json!({
            "enable_autodesc": false,
            "enable_regions": false,
        }));
        assert!(!flags.enable_autodesc);
        assert!(
            flags.enable_shadow_check,
            "unmentioned flag must keep its default"
        );
        assert!(
            flags.enable_references,
            "unmentioned flag must keep its default"
        );
        assert!(!flags.enable_regions);
    }

    #[test]
    fn test_feature_flags_from_json_ignores_unknown_keys() {
        // Unknown keys don't crash and don't affect known flags.
        let flags = FeatureFlags::from_json(&serde_json::json!({
            "enable_autodesc": false,
            "garbage": 42,
        }));
        assert!(!flags.enable_autodesc);
        assert!(flags.enable_shadow_check);
    }

    #[test]
    fn test_new_from_json_misc_picks_up_feature_flags() {
        let mut config = Configuration::default();
        config.new_from_json_misc(&serde_json::json!({
            "feature_flags": { "enable_references": false }
        }));
        assert!(!config.feature_flags().enable_references);
        // Other flags untouched.
        assert!(config.feature_flags().enable_autodesc);
    }

    // ── telemetry ──────────────────────────────────────────────────────────

    #[test]
    fn test_telemetry_config_absent_is_default() {
        let mut config = Configuration::default();
        config.new_from_json_misc(&serde_json::json!({}));
        assert!(config.telemetry().url.is_none());
        assert!(config.telemetry().token.is_none());
    }

    #[test]
    fn test_telemetry_config_parsed() {
        let mut config = Configuration::default();
        config.new_from_json_misc(&serde_json::json!({
            "telemetry": { "url": "https://dash.example/ingest", "token": "secret" }
        }));
        assert_eq!(
            config.telemetry().url.as_deref(),
            Some("https://dash.example/ingest")
        );
        assert_eq!(
            config.telemetry().token.as_ref().map(Secret::expose),
            Some("secret")
        );
    }

    #[test]
    fn test_telemetry_config_malformed_is_ignored() {
        // Telemetry must never keep the bot from starting.
        let mut config = Configuration::default();
        config.new_from_json_misc(&serde_json::json!({ "telemetry": "yes please" }));
        assert!(config.telemetry().token.is_none());
    }

    // ── bot_username (codeberg #84) ────────────────────────────────────────

    #[tokio::test]
    async fn test_bot_username_reads_wiki_login_user() {
        // The `freq=` guard filters revisions by the bot's account name.
        // It must be picked up from the existing `wiki_login.user` field
        // so deployments don't need a config change to get the fix.
        let mut config = Configuration::default();
        config
            .new_from_json_wikibase_apis(&serde_json::json!({
                "wiki_login": { "user": "ListeriaBot", "token": "tok" }
            }))
            .await
            .unwrap();
        assert_eq!(config.bot_username(), "ListeriaBot");
    }

    #[tokio::test]
    async fn test_bot_username_falls_back_to_username_key() {
        let mut config = Configuration::default();
        config
            .new_from_json_wikibase_apis(&serde_json::json!({
                "wiki_login": { "username": "MyBot", "token": "tok" }
            }))
            .await
            .unwrap();
        assert_eq!(config.bot_username(), "MyBot");
    }

    #[tokio::test]
    async fn test_bot_username_empty_when_absent() {
        // No wiki_login.user → empty string. The freq guard then disables
        // itself rather than filtering by an empty username (which would
        // match anonymous edits on MediaWiki).
        let mut config = Configuration::default();
        config
            .new_from_json_wikibase_apis(&serde_json::json!({}))
            .await
            .unwrap();
        assert_eq!(config.bot_username(), "");
    }

    #[test]
    fn test_sparql_limiter_for_returns_same_handle_per_endpoint() {
        // Two callers asking for the limiter for the same endpoint must get
        // the same one — otherwise the cap would be per-caller, not
        // per-endpoint.
        let config = Configuration {
            max_sparql_simultaneous: 5,
            ..Default::default()
        };
        let l1 = config.sparql_limiter_for("https://example.org/sparql");
        let l2 = config.sparql_limiter_for("https://example.org/sparql");
        assert!(Arc::ptr_eq(&l1, &l2));
        assert_eq!(l1.limit(), 5);
    }

    #[test]
    fn test_sparql_limiter_for_isolates_distinct_endpoints() {
        // Distinct endpoints must get distinct limiters so a slow one can't
        // starve a healthy one.
        let config = Configuration {
            max_sparql_simultaneous: 5,
            ..Default::default()
        };
        let l1 = config.sparql_limiter_for("https://wcqs.example.org/sparql");
        let l2 = config.sparql_limiter_for("https://wdqs.example.org/sparql");
        assert!(!Arc::ptr_eq(&l1, &l2));
    }

    #[test]
    fn test_max_concurrent_is_read_and_checked() {
        let mut config = Configuration::default();
        let j = serde_json::json!({"sparql_endpoints": {"v2": {
            "url": "https://v2.example/sparql",
            "max_concurrent": 12
        }}});
        config.new_from_json_sparql_endpoints(&j).unwrap();
        assert_eq!(
            config.sparql_endpoint_settings["https://v2.example/sparql"].max_concurrent,
            Some(12)
        );
        for bad in [
            serde_json::json!(0),
            serde_json::json!(-1),
            serde_json::json!("8"),
        ] {
            let bad_config = serde_json::json!({"sparql_endpoints": {"v2": {
                "url": "https://v2.example/sparql",
                "max_concurrent": bad
            }}});
            assert!(
                Configuration::default()
                    .new_from_json_sparql_endpoints(&bad_config)
                    .is_err()
            );
        }
    }

    #[test]
    fn test_with_wikis_adds_wikis() {
        use crate::wiki::Wiki;
        let w = Wiki::from_row((
            1,
            "enwiki".to_string(),
            "active".to_string(),
            "20240101".to_string(),
            true,
            true,
        ))
        .unwrap();
        let config = Configuration::default().with_wikis([("enwiki".to_string(), w)].into());
        assert!(config.get_wiki("enwiki").is_some());
    }

    // ── SPARQL endpoints ───────────────────────────────────────────────────

    #[test]
    fn test_sparql_endpoints_absent_by_default() {
        // Existing configs have neither key; nothing may change for them.
        let mut config = Configuration::default();
        config
            .new_from_json_sparql_endpoints(&serde_json::json!({}))
            .unwrap();
        assert!(config.sparql_endpoint("qlever").is_none());
        assert!(config.default_sparql_endpoint("wikidata").is_none());
    }

    #[test]
    fn test_sparql_endpoints_parse_url_and_prefixes() {
        let mut config = Configuration::default();
        config
            .new_from_json_sparql_endpoints(&serde_json::json!({
                "sparql_endpoints": {
                    "QLever": {
                        "url": "https://qlever.example/api/wikidata",
                        "wikidata_prefixes": true,
                        "prefixes": { "ex": "http://example.org/" }
                    },
                    "plain": { "url": "https://plain.example/sparql" }
                },
                "default_sparql_endpoints": { "Wikidata": "qlever" }
            }))
            .unwrap();

        // Names are case-insensitive.
        let qlever = config.sparql_endpoint("qlever").unwrap();
        assert_eq!(config.sparql_endpoint("QLEVER"), Some(qlever));
        assert_eq!(qlever.url(), "https://qlever.example/api/wikidata");
        let prepared = qlever.prepare_query("ASK {}");
        assert!(prepared.contains("PREFIX wdt: <http://www.wikidata.org/prop/direct/>\n"));
        assert!(prepared.contains("PREFIX ex: <http://example.org/>\n"));

        let plain = config.sparql_endpoint("plain").unwrap();
        assert_eq!(plain.prepare_query("ASK {}"), "ASK {}");

        assert_eq!(config.default_sparql_endpoint("wikidata"), Some(qlever));
        assert!(config.default_sparql_endpoint("commons").is_none());
    }

    #[test]
    fn test_sparql_endpoint_without_url_is_rejected() {
        let mut config = Configuration::default();
        let result = config.new_from_json_sparql_endpoints(&serde_json::json!({
            "sparql_endpoints": { "broken": { "wikidata_prefixes": true } }
        }));
        assert!(result.unwrap_err().to_string().contains("broken"));
    }

    #[test]
    fn test_default_sparql_endpoint_must_exist() {
        // A typo here would otherwise silently send every list to the
        // wikibase's own endpoint.
        let mut config = Configuration::default();
        let result = config.new_from_json_sparql_endpoints(&serde_json::json!({
            "sparql_endpoints": { "qlever": { "url": "https://qlever.example/" } },
            "default_sparql_endpoints": { "wikidata": "qlevr" }
        }));
        assert!(result.unwrap_err().to_string().contains("qlevr"));
    }

    #[test]
    fn test_qlever_endpoint_is_parsed_and_must_exist() {
        let mut config = Configuration::default();
        config
            .new_from_json_sparql_endpoints(&serde_json::json!({
                "sparql_endpoints": { "qlever": { "url": "https://qlever.example/" } },
                "qlever_endpoint": "QLever"
            }))
            .unwrap();
        assert_eq!(config.qlever_endpoint_name(), Some("qlever"));
        assert_eq!(config.qlever_endpoint().unwrap().0, "qlever");

        let result = config.new_from_json_sparql_endpoints(&serde_json::json!({
            "sparql_endpoints": { "qlever": { "url": "https://qlever.example/" } },
            "qlever_endpoint": "qlevr"
        }));
        assert!(result.unwrap_err().to_string().contains("qlevr"));
    }

    #[test]
    fn test_qlever_endpoint_is_found_by_url_when_not_configured() {
        let mut config = Configuration::default();
        config
            .new_from_json_sparql_endpoints(&serde_json::json!({
                "sparql_endpoints": {
                    "wdqs-v2-scholarly": {
                        "url": "https://query-scholarly-next.wikidata.org/sparql"
                    },
                    "wdqs-v2": { "url": "https://query-next.wikidata.org/sparql" }
                }
            }))
            .unwrap();
        // The main v2 endpoint, not the scholarly one.
        assert_eq!(config.qlever_endpoint_name(), Some("wdqs-v2"));
        assert_eq!(
            config.qlever_endpoint().unwrap().1.url(),
            "https://query-next.wikidata.org/sparql"
        );
    }

    #[test]
    fn test_qlever_endpoint_is_none_without_a_main_qlever_graph() {
        let mut config = Configuration::default();
        config
            .new_from_json_sparql_endpoints(&serde_json::json!({
                "sparql_endpoints": {
                    "scholarly": { "url": "https://query-scholarly-next.wikidata.org/sparql" }
                }
            }))
            .unwrap();
        assert!(config.qlever_endpoint_name().is_none());
    }

    #[test]
    fn test_sparql_endpoint_label_prefers_configured_name() {
        let mut config = Configuration::default();
        config
            .new_from_json_sparql_endpoints(&serde_json::json!({
                "sparql_endpoints": {
                    "my-v2": { "url": "https://query-next.wikidata.org/sparql" }
                }
            }))
            .unwrap();
        assert_eq!(
            config.sparql_endpoint_label("https://query-next.wikidata.org/sparql"),
            "my-v2"
        );
        for (url, label) in [
            ("https://query.wikidata.org/sparql", "wdqs-v1"),
            (
                "https://query-scholarly.wikidata.org/sparql",
                "wdqs-v1-scholarly",
            ),
            (
                "https://query-scholarly-next.wikidata.org/sparql",
                "wdqs-v2-scholarly",
            ),
            ("https://qlever.dev/api/wikidata", "qlever"),
            ("https://example.org/sparql", "example.org"),
            ("http://localhost:1234/query", "localhost:1234"),
        ] {
            assert_eq!(config.sparql_endpoint_label(url), label, "{url}");
        }
    }

    #[test]
    fn test_sparql_user_agent_per_endpoint_url() {
        let mut config = Configuration {
            api_timeout: 10,
            ..Default::default()
        };
        config
            .new_from_json_sparql_endpoints(&serde_json::json!({
                "sparql_endpoints": {
                    "pilot": {
                        "url": "https://pilot.example/sparql",
                        "user_agent": "ListeriaBot/pilot"
                    },
                    "plain": { "url": "https://plain.example/sparql" }
                }
            }))
            .unwrap();
        assert_eq!(
            config.sparql_user_agent("https://pilot.example/sparql"),
            "ListeriaBot/pilot"
        );
        // Every other endpoint, configured or not, gets the bot's own.
        for url in [
            "https://plain.example/sparql",
            "https://query.wikidata.org/sparql",
        ] {
            assert_eq!(config.sparql_user_agent(url), crate::LISTERIA_USER_AGENT);
        }

        // One client per user agent, reused across calls.
        config
            .sparql_http_client("https://pilot.example/sparql")
            .unwrap();
        config
            .sparql_http_client("https://plain.example/sparql")
            .unwrap();
        config
            .sparql_http_client("https://query.wikidata.org/sparql")
            .unwrap();
        assert_eq!(config.sparql_http_clients.len(), 2);
    }

    #[test]
    fn test_conflicting_sparql_user_agents_are_rejected() {
        let mut config = Configuration::default();
        let result = config.new_from_json_sparql_endpoints(&serde_json::json!({
            "sparql_endpoints": {
                "a": { "url": "https://same.example/sparql", "user_agent": "A" },
                "b": { "url": "https://same.example/sparql", "user_agent": "B" }
            }
        }));
        assert!(result.unwrap_err().to_string().contains("user_agent"));
    }

    #[test]
    fn test_blazegraph_rewrite_is_opt_in_per_endpoint_url() {
        let mut config = Configuration::default();
        config
            .new_from_json_sparql_endpoints(&serde_json::json!({
                "sparql_endpoints": {
                    "v2": { "url": "https://v2.example/sparql", "rewrite_blazegraph": true },
                    "other": { "url": "https://other.example/sparql" }
                }
            }))
            .unwrap();
        assert!(config.rewrites_blazegraph_queries("https://v2.example/sparql"));
        for url in [
            "https://other.example/sparql",
            "https://query.wikidata.org/sparql",
        ] {
            assert!(!config.rewrites_blazegraph_queries(url), "{url}");
        }
    }

    #[test]
    fn test_config_template_sparql_endpoints_parse() {
        // The template documents the WDQS v2 endpoints as opt-in only: they
        // must parse, and must not become any wikibase's default.
        let j: Value =
            serde_json::from_str(&std::fs::read_to_string("config.json.template").unwrap())
                .unwrap();
        let mut config = Configuration::default();
        config.new_from_json_sparql_endpoints(&j).unwrap();
        let v2 = config.sparql_endpoint("wdqs-v2").unwrap();
        assert_eq!(v2.url(), "https://query-next.wikidata.org/sparql");
        assert!(
            config
                .sparql_user_agent(v2.url())
                .starts_with("ListeriaBot/v2pilot")
        );
        assert!(config.rewrites_blazegraph_queries(v2.url()));
        assert!(config.sparql_endpoint("wdqs-v2-scholarly").is_some());
        assert!(config.default_sparql_endpoint("wikidata").is_none());
        assert_eq!(config.qlever_endpoint_name(), Some("wdqs-v2"));
    }

    #[test]
    fn test_max_sparql_response_size() {
        let mut config = Configuration::default();
        assert_eq!(config.max_sparql_response_bytes(), 50 * 1024 * 1024);
        config.new_from_json_misc(&serde_json::json!({ "max_sparql_response_mb": 3 }));
        assert_eq!(config.max_sparql_response_bytes(), 3 * 1024 * 1024);
        config.new_from_json_misc(&serde_json::json!({}));
        assert_eq!(config.max_sparql_response_bytes(), 50 * 1024 * 1024);
    }

    #[test]
    fn test_max_list_items() {
        let mut config = Configuration::default();
        assert_eq!(config.max_list_items(), DEFAULT_MAX_LIST_ITEMS);
        config.new_from_json_misc(&serde_json::json!({ "max_list_items": 7 }));
        assert_eq!(config.max_list_items(), 7);
        config.new_from_json_misc(&serde_json::json!({}));
        assert_eq!(config.max_list_items(), DEFAULT_MAX_LIST_ITEMS);
    }

    #[test]
    fn test_validate_zero_max_list_items() {
        let config = valid_config().with_max_list_items(0);
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_max_list_cells() {
        let mut config = Configuration::default();
        assert_eq!(config.max_list_cells(), DEFAULT_MAX_LIST_CELLS);
        config.new_from_json_misc(&serde_json::json!({ "max_list_cells": 7 }));
        assert_eq!(config.max_list_cells(), 7);
        config.new_from_json_misc(&serde_json::json!({}));
        assert_eq!(config.max_list_cells(), DEFAULT_MAX_LIST_CELLS);
    }

    #[test]
    fn test_validate_zero_max_list_cells() {
        let config = valid_config().with_max_list_cells(0);
        assert!(config.validate().is_err());
    }
}
