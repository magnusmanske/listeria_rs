//! Page-level parameter handling and API resolution.

use crate::{ApiArc, configuration::Configuration};
use anyhow::Result;
use dashmap::DashMap;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use wikimisc::mediawiki::api::Api;

/// Page language lookups, keyed by `wiki|page`. The language of a page rarely
/// changes and the lookup costs an API round-trip, so it is shared across all
/// pages processed in the same run and across tests.
static PAGE_LANGUAGE_CACHE: LazyLock<DashMap<String, Option<String>>> = LazyLock::new(DashMap::new);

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
}

impl PageParams {
    pub async fn new(config: Arc<Configuration>, mw_api: ApiArc, page: String) -> Result<Self> {
        let api = mw_api.clone();
        let wiki_name = if config.is_single_wiki() {
            "wiki".to_string()
        } else {
            api.get_site_info_string("general", "wikiid")?.to_string()
        };
        // Use the page's own language, not the wiki's content language: on
        // multilingual wikis (Wikidata in particular) they differ, and labels
        // used to come out in the wrong language (issue #127). The template's
        // `language=` parameter still overrides this per list.
        let content_language = api.get_site_info_string("general", "lang")?.to_string();
        let language = Self::page_language(&api, &wiki_name, &page)
            .await
            .unwrap_or(content_language);
        let ret = Self {
            wiki: wiki_name,
            page,
            language,
            mw_api: mw_api.clone(),
            wb_api: config.get_default_wbapi()?.clone(),
            simulate: false,
            simulated_text: None,
            simulated_sparql_results: None,
            simulated_autodesc: None,
            config: config.clone(),
            local_file_namespace_prefix: api
                .get_local_namespace_name(6)
                .unwrap_or("File")
                .to_string(),
        };
        Ok(ret)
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
        let language = api
            .get_query_api_json(&params)
            .await
            .ok()
            .and_then(|result| {
                result["query"]["pages"]
                    .as_object()?
                    .values()
                    .next()?
                    .get("pagelanguage")?
                    .as_str()
                    .map(str::to_string)
            });
        PAGE_LANGUAGE_CACHE.insert(key, language.clone());
        language
    }

    pub fn local_file_namespace_prefix(&self) -> &str {
        &self.local_file_namespace_prefix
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
}
