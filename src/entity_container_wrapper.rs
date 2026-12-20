//! Wrapper for entity container with caching and batch loading.

use crate::circuit_breaker::{CircuitBreaker, with_breaker};
use crate::entity_projection::EntityProjection;
use crate::my_entity::MyEntity;
use crate::render_context::RenderContext;

/// A handle to a cached [`MyEntity`]; derefs transparently to [`MyEntity`].
pub type EntityEntry = Arc<MyEntity>;
use crate::result_cell_part::{LinkTarget, LocalLinkInfo, PartWithReference, ResultCellPart};
use crate::result_row::ResultRow;
use crate::template_params::LinksType;
use anyhow::{Result, anyhow};
use dashmap::DashMap;
use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};

/// Characters that must be percent-encoded when an external-id value is
/// substituted into a formatter URL's `$1` placeholder. Keeps characters
/// that are generally safe inside a URL path/query value (alphanumerics,
/// `-_.~/:`) unencoded, encodes everything else — in particular `&`, `=`,
/// `?`, `#`, `+`, `%` and spaces — so an id like `base&id=2352486` cannot
/// inject extra query parameters into the resulting link.
const EXTERNAL_ID_ESCAPE: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'<')
    .add(b'>')
    .add(b'`')
    .add(b'#')
    .add(b'?')
    .add(b'{')
    .add(b'}')
    .add(b'[')
    .add(b']')
    .add(b'|')
    .add(b'\\')
    .add(b'^')
    .add(b'&')
    .add(b'=')
    .add(b'+')
    .add(b'%');
use rand::seq::SliceRandom;
#[cfg(test)]
use std::fs::File;
#[cfg(test)]
use std::io::BufReader;
use std::sync::Arc;
use tokio::sync::Semaphore;
use wikimisc::labels;
use wikimisc::mediawiki::api::Api;
use wikimisc::sparql_table_vec::SparqlTableVec;
use wikimisc::wikibase::Entity;
use wikimisc::wikibase::EntityTrait;
use wikimisc::wikibase::StatementRank;
use wikimisc::wikibase::Value;
use wikimisc::wikibase::entity_container::EntityContainer;
use wikimisc::wikibase::snak::SnakDataType;

/// Maximum number of ids to hand to a single upstream `load_entities` call,
/// which fetches them with one `wbgetentities` request (the upstream would
/// split larger chunks into requests of 100, or 50 when not logged in as a
/// bot).
///
/// Kept small for memory: the response is parsed into a JSON tree several
/// times its size before entities are built and pruned, and large items
/// (countries, cities) run to megabytes each, so a 100-entity response alone
/// could take a gigabyte. `max_concurrent_entry_queries` runs chunks in
/// parallel, so throughput comes from concurrency rather than chunk size.
const LOAD_CHUNK_SIZE: usize = 20;
/// Number of times to retry the subset of ids that the upstream silently
/// omitted from a chunk's response (see [`Self::load_chunk_with_retries`]).
const MAX_LOAD_RETRIES: usize = 3;
/// Initial wait between retries — gives the upstream API a moment to recover
/// from a transient overload. Doubles each attempt for consistency with the
/// MediaWiki API retry policy in `page_operations`.
const RETRY_INITIAL_BACKOFF_MS: u64 = 200;
/// Wikidata property holding a unit's symbol as monolingual text, e.g. "km"
/// for kilometre (Q828224).
const UNIT_SYMBOL_PROPERTY: &str = "P5061";
/// Property holding an external-ID property's formatter URL, read by
/// [`EntityContainerWrapper::external_id_url`].
const FORMATTER_URL_PROPERTY: &str = "P1630";
/// Languages whose labels [`EntityContainerWrapper::label_with_fallback_from_entity`]
/// falls back to, in order, when an entity has none in the language asked for.
const LABEL_FALLBACK_LANGUAGES: [&str; 8] = ["mul", "en", "de", "fr", "es", "it", "el", "nl"];

/// Per-page in-memory entity store.
///
/// Earlier revisions used a foyer hybrid (RAM + disk) cache here. That
/// turned out to be the root cause of the persistent label-loss reported in
/// issue #167: under load, foyer would silently fail to return entries that
/// had been inserted (eviction-without-disk-promotion or bloom-filter-style
/// false-positives in the membership check), and the renderer fell back to
/// bare `[[Qxxx]]`. Since the bot processes one page at a time and the
/// working set per page comfortably fits in memory, a plain non-evicting
/// [`DashMap`] is the simplest correct choice.
#[derive(Clone, Debug)]
pub struct EntityContainerWrapper {
    entities: Arc<DashMap<String, Arc<MyEntity>>>,
    /// Caps the number of outer `LOAD_CHUNK_SIZE` batches that may be in flight
    /// concurrently against the upstream entity API. Configured from
    /// `Configuration::max_concurrent_entry_queries` (default 5). A value of 1
    /// preserves the historical sequential behaviour. `new` creates a private
    /// semaphore from it (one list, tests); production shares
    /// `Configuration::entity_load_semaphore` across all pages so the cap is
    /// process-wide.
    semaphore: Arc<Semaphore>,
    /// Optional circuit breaker for the upstream entity API. When `None` the
    /// wrapper behaves exactly as before (useful in tests). In production the
    /// caller wires this from `Configuration::mw_api_circuit_breaker(MW_API_ENTITIES_KEY)`
    /// so a flapping Wikidata API doesn't keep hammering every entity load.
    circuit_breaker: Option<Arc<CircuitBreaker>>,
    /// If set, loaded entities keep only what it names; see [`Self::keep_only`].
    projection: Option<Arc<EntityProjection>>,
}

/// Parses `test_entities.json` exactly once for the entire test run.
/// Each `EntityContainerWrapper::new()` call in test mode clones `Arc` pointers
/// from this map into a fresh `DashMap`, avoiding repeated 8 MB JSON parsing.
#[cfg(test)]
static TEST_ENTITIES_CACHE: std::sync::LazyLock<DashMap<String, Arc<MyEntity>>> =
    std::sync::LazyLock::new(|| {
        let file =
            File::open("test_data/test_entities.json").expect("test_data/test_entities.json");
        let reader = BufReader::new(file);
        let test_items: serde_json::Value =
            serde_json::from_reader(reader).expect("test entities JSON parse");
        let map = DashMap::new();
        for (_key, j) in test_items
            .as_object()
            .expect("test entities JSON should be an object")
        {
            let q = j["id"].as_str().expect("entity should have an id field");
            let entity = Entity::new_from_json(j).expect("entity JSON should be valid");
            map.insert(q.to_string(), Arc::new(MyEntity(entity)));
        }
        map
    });

impl EntityContainerWrapper {
    /// Constructs a wrapper.
    ///
    /// `max_concurrent_entry_queries` caps how many `LOAD_CHUNK_SIZE` batches
    /// may be in flight against the upstream API at once. Pass `1` to keep the
    /// sequential pre-2026-05 behaviour; the value is clamped to a minimum of
    /// `1` to prevent the semaphore from deadlocking on a misconfigured `0`.
    pub async fn new(max_concurrent_entry_queries: usize) -> Result<Self> {
        let max_concurrent_entry_queries = max_concurrent_entry_queries.max(1);
        let ret = Self {
            entities: Arc::new(DashMap::new()),
            semaphore: Arc::new(Semaphore::new(max_concurrent_entry_queries)),
            circuit_breaker: None,
            projection: None,
        };
        // Pre-cache test entities — clones Arc pointers from the once-parsed
        // static rather than re-reading the 8 MB JSON file.
        #[cfg(test)]
        Self::load_test_entities(&ret.entities);

        Ok(ret)
    }

    /// Attaches a circuit breaker so a flapping upstream API trips into the
    /// OPEN state after sustained failures and rejects new requests for the
    /// recovery window. Builder-style so tests can omit it.
    #[must_use]
    pub fn with_circuit_breaker(mut self, breaker: Arc<CircuitBreaker>) -> Self {
        self.circuit_breaker = Some(breaker);
        self
    }

    /// Shares `semaphore` with other pages instead of using this wrapper's
    /// private one, so concurrent entity loads across pages are capped
    /// process-wide (see [`Configuration::entity_load_semaphore`]).
    #[must_use]
    pub fn with_shared_semaphore(mut self, semaphore: Arc<Semaphore>) -> Self {
        self.semaphore = semaphore;
        self
    }

    /// From now on, the cached entities keep only what `projection` names
    /// (and what this cache reads itself: unit symbols, formatter URLs and
    /// fallback labels); everything else is dropped, from the entities
    /// already cached and from those loaded later.
    ///
    /// An entity is mostly data a list never reads — a country has thousands
    /// of statements, and labels and sitelinks in hundreds of languages and
    /// wikis. Keeping all of it made a list of ~9,000 airports, with their
    /// countries and regions, take over 3 GiB (enough to get the bot
    /// OOM-killed).
    pub fn keep_only(&mut self, projection: EntityProjection) {
        let projection = Arc::new(
            projection
                .with_properties([UNIT_SYMBOL_PROPERTY, FORMATTER_URL_PROPERTY].map(String::from))
                .with_label_languages(LABEL_FALLBACK_LANGUAGES.map(String::from)),
        );
        // Entities are shared (see `EntityEntry`), so replace rather than
        // change them. There are none yet in production: lists set this up
        // before loading anything; tests preload entities, though.
        for mut entry in self.entities.iter_mut() {
            let mut entity = MyEntity::clone(entry.value());
            projection.apply(&mut entity);
            *entry.value_mut() = Arc::new(entity);
        }
        self.projection = Some(projection);
    }

    #[cfg(test)]
    fn load_test_entities(entities: &DashMap<String, Arc<MyEntity>>) {
        for entry in TEST_ENTITIES_CACHE.iter() {
            entities.insert(entry.key().clone(), entry.value().clone());
        }
    }

    pub fn set_entity_from_json(&self, json: &serde_json::Value) -> Result<()> {
        let q = json["id"]
            .as_str()
            .ok_or_else(|| anyhow!("Missing 'id' field"))?;
        let entity = Entity::new_from_json(json)?;
        self.entities
            .insert(q.to_string(), Arc::new(MyEntity(entity)));
        Ok(())
    }

    async fn load_entities_into_entity_cache(&self, api: &Api, ids: &[String]) -> Result<()> {
        let chunks: Vec<Vec<String>> = ids
            .chunks(LOAD_CHUNK_SIZE)
            .map(<[String]>::to_vec)
            .collect();

        // Every chunk goes through the semaphore, including a page with only
        // one chunk: in production the semaphore is shared across pages, and
        // a single-chunk page must still count against that global cap.
        let semaphore = Arc::clone(&self.semaphore);
        let futures = chunks.into_iter().map(|chunk| {
            let semaphore = Arc::clone(&semaphore);
            let this = self.clone();
            async move {
                let _permit = semaphore
                    .acquire_owned()
                    .await
                    .map_err(|e| anyhow!("semaphore closed: {e}"))?;
                this.load_chunk_with_retries(api, &chunk).await
            }
        });
        futures::future::try_join_all(futures).await?;
        Ok(())
    }

    /// Loads a single chunk via the upstream entity container, then verifies
    /// every requested id was actually inserted into our cache. Any ids that
    /// are missing are retried (with progressively smaller batches, since the
    /// most common failure mode is a large response timing out or being
    /// truncated). After [`MAX_LOAD_RETRIES`] attempts, persistently missing
    /// ids are logged and skipped — better to render a single bare `[[Q…]]`
    /// than to abort the whole page edit.
    ///
    /// This addresses the deterministic label-loss reported in #167: the
    /// upstream `wikibase::EntityContainer::load_entities` returns `Ok` even
    /// when some ids in a chunk silently never appear in the response (e.g.
    /// because the chunk's combined JSON was too large), and our previous
    /// code accepted that silent partial result.
    async fn load_chunk_with_retries(&self, api: &Api, chunk: &[String]) -> Result<()> {
        let mut to_load: Vec<String> = chunk.to_vec();
        let mut backoff = std::time::Duration::from_millis(RETRY_INITIAL_BACKOFF_MS);
        for attempt in 0..=MAX_LOAD_RETRIES {
            if attempt > 0 {
                tokio::time::sleep(backoff).await;
                backoff *= 2;
            }
            let entity_container = EntityContainer::new();
            if let Err(e) = entity_container.load_entities(api, &to_load).await {
                if attempt == MAX_LOAD_RETRIES {
                    return Err(anyhow!(
                        "Error loading entities after {MAX_LOAD_RETRIES} retries: {e}"
                    ));
                }
                continue;
            }
            self.store_entity_chunk(&to_load, entity_container);

            let missing: Vec<String> = to_load
                .iter()
                .filter(|id| !self.entities.contains_key(*id))
                .cloned()
                .collect();
            if missing.is_empty() {
                return Ok(());
            }
            if attempt == MAX_LOAD_RETRIES {
                log::warn!(
                    "Could not load {} entities after {} retries: {:?}",
                    missing.len(),
                    MAX_LOAD_RETRIES,
                    missing
                );
                return Ok(());
            }
            to_load = missing;
        }
        Ok(())
    }

    /// Moves the loaded entities out of `entity_container` into the cache.
    /// Taking them out (rather than cloning, or round-tripping through JSON)
    /// means each entity exists once: a large item such as a country can
    /// take tens of megabytes, and a chunk holds hundreds of them.
    fn store_entity_chunk(&self, chunk: &[String], entity_container: EntityContainer) {
        for entity_id in chunk {
            if let Some(mut entity) = entity_container.remove_entity(entity_id) {
                if let Some(projection) = &self.projection {
                    projection.apply(&mut entity);
                }
                self.entities
                    .insert(entity_id.to_owned(), Arc::new(MyEntity(entity)));
            }
        }
    }

    /// Removes IDs that are already loaded, removes duplicates, and shuffles
    /// the remaining IDs to average load times.
    async fn filter_ids(&self, original_ids: &[String]) -> Result<Vec<String>> {
        let new_ids: Vec<String> = original_ids
            .iter()
            .filter(|id| !self.entities.contains_key(*id))
            .map(|id| id.to_owned())
            .collect();
        tokio::task::spawn_blocking(move || Self::unique_shuffle_entity_ids(&new_ids))
            .await
            .map_err(|e| anyhow!("spawn_blocking join error: {e}"))?
    }

    fn unique_shuffle_entity_ids(ids: &[String]) -> Result<Vec<String>> {
        let mut ids = ids.to_vec();
        ids.sort_unstable();
        ids.dedup();
        ids.shuffle(&mut rand::rng());
        Ok(ids)
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.entities.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Loads the entities for the given IDs
    pub async fn load_entities(&self, api: &Api, ids: &[String]) -> Result<()> {
        let ids = self.filter_ids(ids).await?;
        if ids.is_empty() {
            return Ok(());
        }
        if cfg!(test) {
            log::warn!("ATTENTION: Trying to load items {ids:?}");
        }

        // Gate the whole batch on the circuit breaker (if attached). Recording
        // outcomes at the batch boundary — rather than per-chunk — matches how
        // callers experience failures and avoids double-counting flakes that
        // the chunk-level retry loop already absorbs.
        match &self.circuit_breaker {
            Some(breaker) => {
                with_breaker(
                    breaker,
                    || anyhow!("entity-loading circuit open"),
                    || async { self.load_entities_into_entity_cache(api, &ids).await },
                )
                .await
            }
            None => self.load_entities_into_entity_cache(api, &ids).await,
        }
    }

    pub async fn get_entity(&self, entity_id: &str) -> Option<EntityEntry> {
        if cfg!(test) {
            println!("{entity_id}\tentity_loaded");
        }
        self.entities.get(entity_id).map(|e| e.value().clone())
    }

    pub async fn get_local_entity_label(
        &self,
        entity: &MyEntity,
        language: &str,
    ) -> Option<String> {
        entity.label_in_locale(language).map(|s| s.to_string())
    }

    pub async fn get_entity_label_with_fallback(&self, entity_id: &str, language: &str) -> String {
        let Some(entity) = self.get_entity(entity_id).await else {
            return entity_id.to_string();
        };
        Self::label_with_fallback_from_entity(&entity, language, entity_id)
    }

    /// Returns an entity's label, falling back through `language` → `mul` →
    /// a built-in language list → any available label → the entity id.
    ///
    /// Takes an already-resolved entity so callers in synchronous contexts
    /// (e.g. [`ct_label`]) can avoid the async round-trip.
    pub fn label_with_fallback_from_entity(
        entity: &MyEntity,
        language: &str,
        entity_id: &str,
    ) -> String {
        labels::label_in(&entity.0, &[language])
            .or_else(|| labels::label_in(&entity.0, &LABEL_FALLBACK_LANGUAGES))
            .or_else(|| entity.labels().first().map(|label| label.value()))
            .unwrap_or(entity_id)
            .to_string()
    }

    pub async fn entity_to_local_link(
        &self,
        item: &str,
        wiki: &str,
        language: &str,
    ) -> Option<ResultCellPart> {
        let entity = self.get_entity(item).await?;
        let page = entity
            .sitelinks()
            .as_ref()?
            .iter()
            .find(|s| *s.site() == wiki)
            .map(|s| s.title().to_string())?;

        let label = self
            .get_local_entity_label(&entity, language)
            .await
            .unwrap_or_else(|| page.to_string());

        Some(ResultCellPart::LocalLink(LocalLinkInfo::new(
            page,
            label,
            LinkTarget::Page,
        )))
    }

    pub async fn get_result_row(
        &self,
        entity_id: &str,
        sparql_table: &SparqlTableVec,
        list: &impl RenderContext,
    ) -> Option<ResultRow> {
        if sparql_table.is_empty() {
            return None;
        }
        self.use_local_links(list, entity_id).await?;

        let mut row = ResultRow::new(entity_id);
        row.from_columns(list, sparql_table).await;
        Some(row)
    }

    async fn use_local_links(&self, list: &impl RenderContext, entity_id: &str) -> Option<()> {
        if LinksType::Local == *list.template_params().links() {
            let entity = self.get_entity(entity_id).await?;
            entity
                .sitelinks()
                .as_ref()?
                .iter()
                .find(|s| *s.site() == *list.wiki())?;
        }
        Some(())
    }

    /// Resolves a Wikidata formatter URL (property P1630) to a concrete external
    /// URL by substituting `$1` with the percent-encoded `id`.
    ///
    /// When the property entity carries any Preferred-rank formatter claims,
    /// they win over Normal-rank ones; Deprecated claims are always skipped.
    /// Returns the first matching string-valued formatter — the upstream
    /// Wikidata model permits multiple formatters but list rendering can only
    /// use one, so the iteration short-circuits via `find_map`.
    pub async fn external_id_url(&self, prop: &str, id: &str) -> Option<String> {
        let pi = self.get_entity(prop).await?;
        let claims = pi.claims_with_property(FORMATTER_URL_PROPERTY);
        let candidates: Vec<_> = claims
            .iter()
            .filter(|s| *s.rank() != StatementRank::Deprecated)
            .collect();
        let has_preferred = candidates
            .iter()
            .any(|s| *s.rank() == StatementRank::Preferred);

        let encoded_id = utf8_percent_encode(id, EXTERNAL_ID_ESCAPE).to_string();
        candidates
            .into_iter()
            .filter(|s| !has_preferred || *s.rank() == StatementRank::Preferred)
            .find_map(|s| {
                let data_value = s.main_snak().data_value().to_owned()?;
                match data_value.value() {
                    Value::StringValue(s2) => Some(s2.replace("$1", &encoded_id)),
                    Value::Coordinate(_)
                    | Value::MonoLingual(_)
                    | Value::Entity(_)
                    | Value::EntitySchema(_)
                    | Value::Quantity(_)
                    | Value::Time(_) => None,
                }
            })
    }

    /// Returns a unit's symbol (property P5061), preferring `language`, then
    /// the language-agnostic `mul` value, then English.
    ///
    /// Symbols ("km") read more naturally than unit labels ("kilometre") and
    /// sidestep the plural/grammar problems labels have in many languages
    /// (issue #174). Callers fall back to the label when this returns `None`.
    pub async fn get_unit_symbol(&self, unit_id: &str, language: &str) -> Option<String> {
        let unit = self.get_entity(unit_id).await?;
        let claims = unit.claims_with_property(UNIT_SYMBOL_PROPERTY);
        let candidates: Vec<_> = claims
            .iter()
            .filter(|s| *s.rank() != StatementRank::Deprecated)
            .collect();
        let has_preferred = candidates
            .iter()
            .any(|s| *s.rank() == StatementRank::Preferred);

        let symbols: Vec<(&str, &str)> = candidates
            .into_iter()
            .filter(|s| !has_preferred || *s.rank() == StatementRank::Preferred)
            .filter_map(|s| match s.main_snak().data_value().as_ref()?.value() {
                Value::MonoLingual(m) => Some((m.language(), m.text())),
                Value::StringValue(_)
                | Value::Coordinate(_)
                | Value::Entity(_)
                | Value::EntitySchema(_)
                | Value::Quantity(_)
                | Value::Time(_) => None,
            })
            .collect();

        [language, "mul", "en"].iter().find_map(|wanted| {
            symbols
                .iter()
                .find(|(lang, _)| lang == wanted)
                .map(|(_, text)| (*text).to_string())
        })
    }

    pub async fn get_datatype_for_property(&self, prop: &str) -> SnakDataType {
        #[allow(clippy::collapsible_match)]
        match self.get_entity(prop).await {
            Some(entity) => match &entity.0 {
                Entity::Property(p) => match p.datatype() {
                    Some(t) => t.to_owned(),
                    None => SnakDataType::String,
                },
                _ => SnakDataType::String,
            },
            None => SnakDataType::String,
        }
    }

    #[must_use]
    pub fn gather_entities_and_external_properties(parts: &[PartWithReference]) -> Vec<String> {
        let mut entities_to_load = Vec::new();
        Self::gather_entities_and_external_properties_into(parts, &mut entities_to_load);
        entities_to_load
    }

    fn gather_entities_and_external_properties_into(
        parts: &[PartWithReference],
        out: &mut Vec<String>,
    ) {
        for part_with_reference in parts {
            match part_with_reference.part() {
                ResultCellPart::Entity(entity_info) if entity_info.try_localize => {
                    out.push(entity_info.id.to_owned());
                }
                ResultCellPart::ExternalId(ext_id_info) => {
                    out.push(ext_id_info.property.to_owned());
                }
                ResultCellPart::SnakList(v) => {
                    Self::gather_entities_and_external_properties_into(v, out);
                }
                ResultCellPart::Quantity(_, Some(unit_id)) => {
                    out.push(unit_id.to_owned());
                }
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_new_clamps_zero_concurrency_to_one() {
        // A misconfigured 0 would deadlock the semaphore — the constructor
        // must clamp it to a working minimum rather than trust the caller.
        let ecw = EntityContainerWrapper::new(0).await.unwrap();
        assert_eq!(ecw.semaphore.available_permits(), 1);
    }

    #[tokio::test]
    #[ignore = "requires live Wikidata API access"]
    async fn test_entity_caching() {
        let ecw = EntityContainerWrapper::new(5).await.unwrap();
        let api = Api::new("https://www.wikidata.org/w/api.php")
            .await
            .unwrap();
        let ids: Vec<String> = ["Q1", "Q2", "Q3", "Q4", "Q5"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        ecw.load_entities(&api, &ids).await.unwrap();

        let e2 = ecw.get_entity("Q2").await.unwrap();
        assert_eq!(e2.id(), "Q2");
    }

    /// Regression test for #167: `filter_ids` must skip already-loaded
    /// entities while preserving unloaded ones. The previous foyer-backed
    /// implementation could falsely report unloaded entities as cached
    /// (hash-collision false positives), causing them to be silently dropped
    /// from the fetch list and rendered as bare `[[Qxxx]]` in the output.
    #[tokio::test]
    async fn test_filter_ids_only_skips_actually_inserted_entities() {
        let ecw = EntityContainerWrapper::new(5).await.unwrap();

        // Insert one entity directly via the JSON path (no network).
        let json = serde_json::json!({
            "type": "item",
            "id": "Q42",
            "labels": {},
            "descriptions": {},
            "aliases": {},
            "claims": {},
            "sitelinks": {}
        });
        ecw.set_entity_from_json(&json).unwrap();

        let ids = vec![
            "Q42".to_string(),      // already loaded → must be filtered out
            "Q188451".to_string(),  // never inserted → must remain
            "Q7777573".to_string(), // never inserted → must remain
        ];
        let mut filtered = ecw.filter_ids(&ids).await.unwrap();
        filtered.sort();
        assert_eq!(
            filtered,
            vec!["Q188451".to_string(), "Q7777573".to_string()]
        );
    }

    #[tokio::test]
    async fn test_len_grows_with_inserts() {
        let ecw = EntityContainerWrapper::new(5).await.unwrap();
        // `new()` pre-seeds the cache with test fixtures under cfg(test);
        // assert deltas from that baseline rather than absolute sizes.
        let baseline = ecw.len();

        // Use IDs that are not in the test fixtures.
        for id in ["Q9999991", "Q9999992", "Q9999993"] {
            let json = serde_json::json!({
                "type": "item",
                "id": id,
                "labels": {},
                "descriptions": {},
                "aliases": {},
                "claims": {},
                "sitelinks": {}
            });
            ecw.set_entity_from_json(&json).unwrap();
        }
        assert_eq!(ecw.len(), baseline + 3);

        // Re-inserting an existing ID does not double-count.
        let json = serde_json::json!({
            "type": "item",
            "id": "Q9999991",
            "labels": {},
            "descriptions": {},
            "aliases": {},
            "claims": {},
            "sitelinks": {}
        });
        ecw.set_entity_from_json(&json).unwrap();
        assert_eq!(ecw.len(), baseline + 3);
    }

    /// Regression test for #167: an entity inserted via `set_entity_from_json`
    /// must be retrievable via `get_entity` afterwards, indefinitely. The
    /// previous foyer-backed implementation evicted entries from RAM under
    /// load and the disk-fallback path silently failed to return them,
    /// causing the renderer to fall back to bare `[[Qxxx]]`.
    /// Regression test for #40: `gather_entities_and_external_properties` can
    /// return many duplicate IDs when the same entity appears in multiple rows
    /// (e.g. a popular subject "depicts" value shared by hundreds of paintings).
    /// The caller (`gather_and_load_items`) must deduplicate before loading so
    /// the API is not flooded with thousands of identical IDs.
    #[test]
    fn test_gather_entities_returns_duplicates_caller_must_dedup() {
        use crate::result_cell_part::{EntityInfo, PartWithReference, ResultCellPart};

        // Build three parts that all reference the same entity (e.g. a shared "depicts" subject).
        let parts: Vec<PartWithReference> = vec![
            PartWithReference::new(
                ResultCellPart::Entity(EntityInfo::new("Q100".to_string(), true)),
                None,
            ),
            PartWithReference::new(
                ResultCellPart::Entity(EntityInfo::new("Q100".to_string(), true)),
                None,
            ),
            PartWithReference::new(
                ResultCellPart::Entity(EntityInfo::new("Q200".to_string(), true)),
                None,
            ),
        ];

        let ids = EntityContainerWrapper::gather_entities_and_external_properties(&parts);
        // The raw gather returns duplicates — the caller is responsible for dedup.
        assert_eq!(ids, vec!["Q100", "Q100", "Q200"]);

        // After sort+dedup (as gather_and_load_items now does), duplicates are gone.
        let mut deduped = ids;
        deduped.sort_unstable();
        deduped.dedup();
        assert_eq!(deduped, vec!["Q100", "Q200"]);
    }

    #[tokio::test]
    async fn test_inserted_entity_is_retrievable() {
        let ecw = EntityContainerWrapper::new(5).await.unwrap();
        let json = serde_json::json!({
            "type": "item",
            "id": "Q12345",
            "labels": {"en": {"language": "en", "value": "test entity"}},
            "descriptions": {},
            "aliases": {},
            "claims": {},
            "sitelinks": {}
        });
        ecw.set_entity_from_json(&json).unwrap();

        let got = ecw
            .get_entity("Q12345")
            .await
            .expect("entity must be present");
        assert_eq!(got.id(), "Q12345");
        assert_eq!(
            got.label_in_locale("en"),
            Some("test entity"),
            "label must be readable from the cached entity"
        );
    }

    /// Builds a unit entity carrying one P5061 symbol statement per
    /// `(language, symbol, rank)` triple.
    fn unit_symbol_json(id: &str, symbols: &[(&str, &str, &str)]) -> serde_json::Value {
        let claims: Vec<serde_json::Value> = symbols
            .iter()
            .enumerate()
            .map(|(i, (language, text, rank))| {
                serde_json::json!({
                    "id": format!("{id}$symbol-{i}"),
                    "type": "statement",
                    "rank": rank,
                    "mainsnak": {
                        "snaktype": "value",
                        "property": UNIT_SYMBOL_PROPERTY,
                        "datatype": "monolingualtext",
                        "datavalue": {
                            "type": "monolingualtext",
                            "value": {"language": language, "text": text}
                        }
                    }
                })
            })
            .collect();
        serde_json::json!({
            "type": "item",
            "id": id,
            "labels": {"en": {"language": "en", "value": "kilometre"}},
            "descriptions": {},
            "aliases": {},
            "claims": {UNIT_SYMBOL_PROPERTY: claims},
            "sitelinks": {}
        })
    }

    #[tokio::test]
    async fn test_get_unit_symbol_prefers_requested_language() {
        let ecw = EntityContainerWrapper::new(5).await.unwrap();
        ecw.set_entity_from_json(&unit_symbol_json(
            "Q828224",
            &[
                ("en", "km", "normal"),
                ("ru", "км", "normal"),
                ("mul", "KM", "normal"),
            ],
        ))
        .unwrap();

        assert_eq!(
            ecw.get_unit_symbol("Q828224", "ru").await,
            Some("км".to_string())
        );
    }

    #[tokio::test]
    async fn test_get_unit_symbol_falls_back_to_mul_then_english() {
        let ecw = EntityContainerWrapper::new(5).await.unwrap();
        ecw.set_entity_from_json(&unit_symbol_json(
            "Q828224",
            &[("en", "km", "normal"), ("mul", "KM", "normal")],
        ))
        .unwrap();
        ecw.set_entity_from_json(&unit_symbol_json("Q11573", &[("en", "m", "normal")]))
            .unwrap();

        // No `ca` symbol, so `mul` wins over English.
        assert_eq!(
            ecw.get_unit_symbol("Q828224", "ca").await,
            Some("KM".to_string())
        );
        // Neither `ca` nor `mul`, so English is the last resort.
        assert_eq!(
            ecw.get_unit_symbol("Q11573", "ca").await,
            Some("m".to_string())
        );
    }

    #[tokio::test]
    async fn test_get_unit_symbol_respects_rank() {
        let ecw = EntityContainerWrapper::new(5).await.unwrap();
        ecw.set_entity_from_json(&unit_symbol_json(
            "Q828224",
            &[
                ("en", "deprecated", "deprecated"),
                ("en", "km", "preferred"),
            ],
        ))
        .unwrap();

        assert_eq!(
            ecw.get_unit_symbol("Q828224", "en").await,
            Some("km".to_string())
        );
    }

    #[tokio::test]
    async fn test_get_unit_symbol_absent_without_p5061() {
        let ecw = EntityContainerWrapper::new(5).await.unwrap();
        ecw.set_entity_from_json(&unit_symbol_json("Q828224", &[]))
            .unwrap();

        assert_eq!(ecw.get_unit_symbol("Q828224", "en").await, None);
        assert_eq!(ecw.get_unit_symbol("Q999999", "en").await, None);
    }

    /// An item with one statement for each of `properties`.
    fn item_with_statements(id: &str, properties: &[&str]) -> serde_json::Value {
        let claims: serde_json::Map<String, serde_json::Value> = properties
            .iter()
            .map(|p| {
                let statement = serde_json::json!({
                    "type": "statement", "rank": "normal", "id": format!("{id}${p}"),
                    "mainsnak": { "snaktype": "value", "property": p, "datatype": "string",
                                  "datavalue": { "type": "string", "value": "x" } }
                });
                ((*p).to_string(), serde_json::json!([statement]))
            })
            .collect();
        serde_json::json!({
            "type": "item", "id": id, "labels": {}, "descriptions": {}, "aliases": {},
            "sitelinks": {}, "claims": claims
        })
    }

    fn container_with(items: &[serde_json::Value]) -> EntityContainer {
        let container = EntityContainer::new();
        for item in items {
            container.set_entity_from_json(item).unwrap();
        }
        container
    }

    fn properties_of(entity: &MyEntity) -> Vec<String> {
        let mut properties: Vec<String> = entity
            .claims()
            .iter()
            .map(|s| s.property().to_string())
            .collect();
        properties.sort();
        properties
    }

    #[tokio::test]
    async fn test_entities_keep_all_statements_by_default() {
        // Without a property list (e.g. `load-test-entities`) nothing is dropped.
        let ecw = EntityContainerWrapper::new(1).await.unwrap();
        let item = item_with_statements("Q1000001", &["P17", "P31"]);
        ecw.store_entity_chunk(&["Q1000001".to_string()], container_with(&[item]));
        let entity = ecw.get_entity("Q1000001").await.unwrap();
        assert_eq!(properties_of(&entity), ["P17", "P31"]);
    }

    #[tokio::test]
    async fn test_entities_keep_only_statements_that_are_read() {
        let mut ecw = EntityContainerWrapper::new(1).await.unwrap();
        ecw.keep_only(EntityProjection::default().with_properties(["P17".to_string()]));
        let item = item_with_statements("Q1000002", &["P17", "P31", "P1630", "P5061"]);
        ecw.store_entity_chunk(&["Q1000002".to_string()], container_with(&[item]));
        let entity = ecw.get_entity("Q1000002").await.unwrap();
        // P1630 and P5061 are read by the cache itself, so they stay too.
        assert_eq!(properties_of(&entity), ["P1630", "P17", "P5061"]);
        assert_eq!(entity.id(), "Q1000002");
    }

    #[tokio::test]
    async fn test_keep_only_keeps_the_fallback_labels() {
        let mut ecw = EntityContainerWrapper::new(1).await.unwrap();
        ecw.keep_only(EntityProjection::default().with_label_languages(["ja".to_string()]));
        let labels: serde_json::Map<String, serde_json::Value> = ["ar", "ja", "nl", "xx"]
            .iter()
            .map(|l| {
                (
                    (*l).to_string(),
                    serde_json::json!({ "language": l, "value": l }),
                )
            })
            .collect();
        let mut item = item_with_statements("Q1000003", &[]);
        item["labels"] = labels.into();
        ecw.store_entity_chunk(&["Q1000003".to_string()], container_with(&[item]));
        let entity = ecw.get_entity("Q1000003").await.unwrap();
        // "ar" is the first label, "nl" a fallback language, "ja" was asked for.
        let languages: Vec<&str> = entity.labels().iter().map(|l| l.language()).collect();
        assert_eq!(languages, ["ar", "ja", "nl"]);
        assert_eq!(
            EntityContainerWrapper::label_with_fallback_from_entity(&entity, "en", "Q1000003"),
            "nl"
        );
    }

    #[tokio::test]
    async fn test_keep_only_applies_to_cached_entities_without_changing_shared_ones() {
        // Test entities are preloaded from a shared cache (Q42 among them).
        let mut ecw = EntityContainerWrapper::new(1).await.unwrap();
        let before = ecw.get_entity("Q42").await.unwrap();
        assert!(before.claims().len() > 1);
        ecw.keep_only(EntityProjection::default());
        assert!(ecw.get_entity("Q42").await.unwrap().claims().is_empty());
        // The entity handed out before, and other caches, are untouched.
        assert!(before.claims().len() > 1);
        let other = EntityContainerWrapper::new(1).await.unwrap();
        assert!(other.get_entity("Q42").await.unwrap().claims().len() > 1);
    }
}
