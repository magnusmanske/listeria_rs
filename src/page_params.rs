//! Page-level parameter handling and API resolution.

use crate::{ApiArc, configuration::Configuration};
use anyhow::Result;
use dashmap::DashMap;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use wikimisc::mediawiki::api::Api;

/// Page language lookups, keyed by `wiki|page`. The language of a page rarely
/// changes and the lookup costs an API round-trip, so it is shared across all
/// pages processed in the same run and across tests. Bounded because every
/// processed page adds an entry and the bot runs for weeks.
static PAGE_LANGUAGE_CACHE: LazyLock<DashMap<String, Option<String>>> = LazyLock::new(DashMap::new);

/// Cap on [`PAGE_LANGUAGE_CACHE`]; when full, the cache is cleared rather than
/// growing with every page the long-lived bot processes.
const MAX_PAGE_LANGUAGE_CACHE_ENTRIES: usize = 10_000;
/// Cap on [`IMAGE_CENTER_KEYWORD_CACHE`], in case a long run meets many wikis
/// or API hosts.
const MAX_IMAGE_CENTER_KEYWORD_CACHE_ENTRIES: usize = 1_000;

/// Inserts into a cache, clearing it first when `max_entries` is reached and
/// `key` is new. Updating an existing key never clears the cache.
fn cache_insert<K, V>(cache: &DashMap<K, V>, key: K, value: V, max_entries: usize)
where
    K: Eq + std::hash::Hash,
{
    if cache.len() >= max_entries && !cache.contains_key(&key) {
        cache.clear();
    }
    cache.insert(key, value);
}

/// The English spelling of the image-alignment magic word, used when a wiki's
/// own spelling cannot be determined.
const DEFAULT_IMAGE_CENTER_KEYWORD: &str = "center";

/// Each wiki's localized spelling of the `img_center` magic word, keyed by API
/// URL. Arabic, for instance, writes it `مركز`; hardcoding `center` made the
/// bot revert local bots that arabize the keyword. The lookup costs an API
/// round-trip, so it is shared across all pages processed in the same run.
static IMAGE_CENTER_KEYWORD_CACHE: LazyLock<DashMap<String, String>> = LazyLock::new(DashMap::new);

#[derive(Debug, Clone)]
pub struct PageParams {
    language: String,
    wiki: String,
    page: String,
    mw_api: ApiArc,
    wb_api: Arc<Api>,
    simulate: bool,
    simulated_text: Option<String>,
    simulated_sparql_results: Option<String>,
    simulated_autodesc: Option<Vec<String>>,
    config: Arc<Configuration>,
    local_file_namespace_prefix: String,
    image_center_keyword: String,
}

impl PageParams {
    pub async fn new(config: Arc<Configuration>, mw_api: ApiArc, page: String) -> Result<Self> {
        let wiki_name = if config.is_single_wiki() {
            "wiki".to_string()
        } else {
            mw_api
                .get_site_info_string("general", "wikiid")?
                .to_string()
        };
        // Use the page's own language, not the wiki's content language: on
        // multilingual wikis (Wikidata in particular) they differ, and labels
        // used to come out in the wrong language (issue #127). The template's
        // `language=` parameter still overrides this per list.
        let content_language = mw_api.get_site_info_string("general", "lang")?.to_string();
        let language = Self::page_language(&mw_api, &wiki_name, &page)
            .await
            .unwrap_or(content_language);
        let local_file_namespace_prefix = mw_api
            .get_local_namespace_name(6)
            .unwrap_or("File")
            .to_string();
        let image_center_keyword = Self::fetch_image_center_keyword(&mw_api).await;
        Ok(Self {
            wiki: wiki_name,
            page,
            language,
            mw_api,
            wb_api: config.get_default_wbapi()?.clone(),
            simulate: false,
            simulated_text: None,
            simulated_sparql_results: None,
            simulated_autodesc: None,
            config,
            local_file_namespace_prefix,
            image_center_keyword,
        })
    }

    /// The language of `page`, from the `pagelanguage` field of
    /// `action=query&prop=info`. Falls back to `None` when the API is
    /// unreachable or the page does not exist yet.
    async fn page_language(api: &Api, wiki: &str, page: &str) -> Option<String> {
        let key = format!("{wiki}|{page}");
        if let Some(language) = PAGE_LANGUAGE_CACHE.get(&key) {
            return language.clone();
        }
        let params: HashMap<String, String> =
            [("action", "query"), ("prop", "info"), ("titles", page)]
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
        let result = match api.get_query_api_json(&params).await {
            Ok(result) => result,
            Err(e) => {
                log::debug!("Could not look up language for {page} on {wiki}: {e}");
                return None;
            }
        };
        let language = result["query"]["pages"]
            .as_object()
            .and_then(|pages| pages.values().next())
            .and_then(|page_info| page_info.get("pagelanguage"))
            .and_then(|lang| lang.as_str())
            .map(str::to_string);
        cache_insert(
            &PAGE_LANGUAGE_CACHE,
            key,
            language.clone(),
            MAX_PAGE_LANGUAGE_CACHE_ENTRIES,
        );
        language
    }

    pub fn local_file_namespace_prefix(&self) -> &str {
        &self.local_file_namespace_prefix
    }

    /// The wiki's own spelling of the `img_center` magic word (e.g. `مركز` on
    /// Arabic Wikipedia), falling back to `center`.
    pub fn image_center_keyword(&self) -> &str {
        &self.image_center_keyword
    }

    /// Looks up the localized `img_center` magic word in the wiki's siteinfo.
    /// MediaWiki lists the localized spelling first among the aliases, with
    /// the English spellings appended, so the first alias is the one to use.
    async fn fetch_image_center_keyword(api: &Api) -> String {
        let cache_key = api.api_url().to_string();
        if let Some(keyword) = IMAGE_CENTER_KEYWORD_CACHE.get(&cache_key) {
            return keyword.clone();
        }
        let params: HashMap<String, String> = [
            ("action", "query"),
            ("meta", "siteinfo"),
            ("siprop", "magicwords"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let response = match api.get_query_api_json(&params).await {
            Ok(response) => response,
            Err(e) => {
                log::debug!("Could not look up img_center for {}: {e}", api.api_url());
                return DEFAULT_IMAGE_CENTER_KEYWORD.to_string();
            }
        };
        let keyword = Self::parse_image_center_keyword(&response);
        // A transient lookup failure is not cached, so the next page retries
        // instead of being stuck with the English keyword for the whole run.
        let Some(keyword) = keyword else {
            return DEFAULT_IMAGE_CENTER_KEYWORD.to_string();
        };
        cache_insert(
            &IMAGE_CENTER_KEYWORD_CACHE,
            cache_key,
            keyword.clone(),
            MAX_IMAGE_CENTER_KEYWORD_CACHE_ENTRIES,
        );
        keyword
    }

    /// Extracts the first (localized) `img_center` alias from a
    /// `meta=siteinfo&siprop=magicwords` response.
    fn parse_image_center_keyword(siteinfo: &Value) -> Option<String> {
        siteinfo["query"]["magicwords"]
            .as_array()?
            .iter()
            .find(|word| word["name"].as_str() == Some("img_center"))?
            .get("aliases")?
            .as_array()?
            .first()?
            .as_str()
            .filter(|alias| !alias.is_empty())
            .map(str::to_string)
    }

    pub const fn simulate(&self) -> bool {
        self.simulate
    }

    pub fn wiki(&self) -> &str {
        &self.wiki
    }

    pub fn page(&self) -> &str {
        &self.page
    }

    pub fn language(&self) -> &str {
        &self.language
    }

    pub const fn config(&self) -> &Arc<Configuration> {
        &self.config
    }

    pub const fn mw_api(&self) -> &ApiArc {
        &self.mw_api
    }

    pub fn wb_api(&self) -> Arc<Api> {
        self.wb_api.clone()
    }

    pub const fn simulated_text(&self) -> &Option<String> {
        &self.simulated_text
    }

    pub const fn simulated_sparql_results(&self) -> &Option<String> {
        &self.simulated_sparql_results
    }

    pub const fn simulated_autodesc(&self) -> &Option<Vec<String>> {
        &self.simulated_autodesc
    }

    pub fn set_simulation(
        &mut self,
        text: Option<String>,
        sparql_results: Option<String>,
        autodesc: Option<Vec<String>>,
    ) {
        self.simulate = true;
        self.simulated_text = text;
        self.simulated_sparql_results = sparql_results;
        self.simulated_autodesc = autodesc;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn make_page_params() -> PageParams {
        let api = crate::test_utils::cached_api("https://www.wikidata.org/w/api.php").await;
        let config = crate::test_utils::cached_config().await;
        PageParams::new(config, api, "Test:Page".to_string())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn test_simulate_default_false() {
        let pp = make_page_params().await;
        assert!(!pp.simulate());
    }

    #[tokio::test]
    async fn test_set_simulation_enables_flag() {
        let mut pp = make_page_params().await;
        pp.set_simulation(None, None, None);
        assert!(pp.simulate());
    }

    #[tokio::test]
    async fn test_set_simulation_stores_text() {
        let mut pp = make_page_params().await;
        pp.set_simulation(Some("page text".to_string()), None, None);
        assert_eq!(pp.simulated_text(), &Some("page text".to_string()));
        assert_eq!(pp.simulated_sparql_results(), &None);
        assert_eq!(pp.simulated_autodesc(), &None);
    }

    #[tokio::test]
    async fn test_set_simulation_stores_sparql_results() {
        let mut pp = make_page_params().await;
        pp.set_simulation(None, Some("sparql json".to_string()), None);
        assert_eq!(pp.simulated_text(), &None);
        assert_eq!(
            pp.simulated_sparql_results(),
            &Some("sparql json".to_string())
        );
        assert_eq!(pp.simulated_autodesc(), &None);
    }

    #[tokio::test]
    async fn test_set_simulation_stores_autodesc() {
        let mut pp = make_page_params().await;
        let autodesc = vec!["desc1".to_string(), "desc2".to_string()];
        pp.set_simulation(None, None, Some(autodesc.clone()));
        assert_eq!(pp.simulated_autodesc(), &Some(autodesc));
    }

    #[tokio::test]
    async fn test_set_simulation_all_fields() {
        let mut pp = make_page_params().await;
        let autodesc = vec!["desc".to_string()];
        pp.set_simulation(
            Some("text".to_string()),
            Some("sparql".to_string()),
            Some(autodesc.clone()),
        );
        assert!(pp.simulate());
        assert_eq!(pp.simulated_text(), &Some("text".to_string()));
        assert_eq!(pp.simulated_sparql_results(), &Some("sparql".to_string()));
        assert_eq!(pp.simulated_autodesc(), &Some(autodesc));
    }

    #[tokio::test]
    async fn test_page_accessor() {
        let pp = make_page_params().await;
        assert_eq!(pp.page(), "Test:Page");
    }

    #[tokio::test]
    async fn test_local_file_namespace_prefix_nonempty() {
        let pp = make_page_params().await;
        assert!(!pp.local_file_namespace_prefix().is_empty());
    }

    #[tokio::test]
    async fn test_image_center_keyword_nonempty() {
        let pp = make_page_params().await;
        assert!(!pp.image_center_keyword().is_empty());
    }

    // --- image_center_keyword parsing ---

    #[test]
    fn test_parse_image_center_keyword_uses_localized_alias() {
        let siteinfo = serde_json::json!({
            "query": {
                "magicwords": [
                    { "name": "img_left", "aliases": ["يسار", "left"] },
                    { "name": "img_center", "aliases": ["مركز", "center", "centre"] }
                ]
            }
        });
        assert_eq!(
            PageParams::parse_image_center_keyword(&siteinfo),
            Some("مركز".to_string())
        );
    }

    #[test]
    fn test_parse_image_center_keyword_falls_back_to_english_alias() {
        let siteinfo = serde_json::json!({
            "query": { "magicwords": [{ "name": "img_center", "aliases": ["center"] }] }
        });
        assert_eq!(
            PageParams::parse_image_center_keyword(&siteinfo),
            Some("center".to_string())
        );
    }

    #[test]
    fn test_parse_image_center_keyword_missing_entry() {
        let siteinfo = serde_json::json!({
            "query": { "magicwords": [{ "name": "img_left", "aliases": ["left"] }] }
        });
        assert_eq!(PageParams::parse_image_center_keyword(&siteinfo), None);
    }

    #[test]
    fn test_parse_image_center_keyword_empty_aliases() {
        let siteinfo = serde_json::json!({
            "query": { "magicwords": [{ "name": "img_center", "aliases": [] }] }
        });
        assert_eq!(PageParams::parse_image_center_keyword(&siteinfo), None);
    }

    #[test]
    fn test_parse_image_center_keyword_malformed_response() {
        assert_eq!(
            PageParams::parse_image_center_keyword(&serde_json::json!({})),
            None
        );
    }

    #[test]
    fn test_cache_insert_bounds_memory() {
        let cache: DashMap<u32, u32> = DashMap::new();
        for i in 0..3 {
            cache_insert(&cache, i, i, 3);
        }
        assert_eq!(cache.len(), 3);
        // Updating an existing key keeps the cache.
        cache_insert(&cache, 1, 10, 3);
        assert_eq!(cache.len(), 3);
        assert_eq!(cache.get(&1).map(|v| *v), Some(10));
        // A new key at the cap clears the cache first, so it stays bounded.
        cache_insert(&cache, 99, 99, 3);
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.get(&99).map(|v| *v), Some(99));
    }
}
