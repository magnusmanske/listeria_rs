//! Single-wiki bot implementation for dedicated wiki installations.

use crate::configuration::Configuration;
use crate::listeria_bot::ListeriaBot;
use crate::listeria_bot_wiki::ListeriaBotWiki;
use crate::page_to_process::PageToProcess;
use crate::wiki_page_result::WikiPageResult;
use anyhow::{Result, anyhow};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{Mutex, OnceCell};

/// Cursor over the template's transclusions: the continuation token, the
/// loaded page cache and whether the last batch was the end.
#[derive(Debug, Default)]
struct Paging {
    ticontinue: Option<String>,
    page_cache: Vec<PageToProcess>,
    end_reached: bool,
}

#[derive(Debug, Clone)]
pub struct ListeriaBotSingle {
    config: Arc<Configuration>,
    paging: Arc<Mutex<Paging>>,
    the_bot: OnceCell<Arc<ListeriaBotWiki>>,
    running: usize,
}

impl ListeriaBot for ListeriaBotSingle {
    async fn new(config_file: &str) -> Result<Self> {
        let config = Arc::new(Configuration::new_from_file(config_file).await?);
        Self::new_from_config(config).await
    }

    async fn new_from_config(config: Arc<Configuration>) -> Result<Self> {
        Ok(Self {
            config,
            paging: Arc::new(Mutex::new(Paging::default())),
            the_bot: OnceCell::new(),
            running: 0,
        })
    }
    fn config(&self) -> &Configuration {
        &self.config
    }
    async fn reset_running(&self) -> Result<()> {
        // No need
        Ok(())
    }
    async fn clear_deleted(&self) -> Result<()> {
        // No need
        Ok(())
    }
    async fn clear_deferred(&self) -> Result<()> {
        // No DB-backed queue in single-wiki mode; nothing to clear.
        Ok(())
    }
    async fn set_runtime(&self, _pagestatus_id: u64, _seconds: u64) -> Result<()> {
        // No need
        Ok(())
    }
    async fn run_single_bot(&self, page: PageToProcess) -> Result<WikiPageResult> {
        let bot = match self.create_bot_for_wiki(page.wiki()).await {
            Some(bot) => bot.clone(),
            None => {
                return Err(anyhow!(
                    "ListeriaBot::run_single_bot: No such wiki '{}'",
                    page.wiki()
                ));
            }
        };
        if !self.config().quiet() {
            log::info!("Running bot on {}", page.title());
        }
        let mut wpr = bot.process_page(page.title(), None).await;
        wpr.standardize_message();
        Ok(wpr)
    }

    /// Removed a pagestatus ID from the running list
    async fn release_running(&self, _pagestatus_id: u64) {
        // No need
    }

    /// Returns how many pages are running
    async fn get_running_count(&self) -> usize {
        self.running
    }

    /// Returns a page to be processed.
    async fn prepare_next_single_page(&self) -> Result<PageToProcess> {
        let mut paging = self.paging.lock().await;
        if paging.page_cache.is_empty() {
            if paging.end_reached {
                // Throw an error but only once, so the caller knows the list has been processed
                paging.end_reached = false;
                return Err(anyhow!("End of template inclusion reached"));
            }
            self.load_more_pages(&mut paging).await?;
        }
        paging
            .page_cache
            .pop()
            .ok_or_else(|| anyhow!("No pages available"))
    }
}

impl ListeriaBotSingle {
    async fn create_bot_for_wiki(&self, wiki: &str) -> Option<Arc<ListeriaBotWiki>> {
        if let Some(bot) = self.the_bot.get() {
            return Some(Arc::clone(bot));
        }
        let mw_api = self.config.get_default_wbapi().ok()?.clone();
        let wiki = wiki.to_string();
        let config = self.config.clone();
        let bot = self
            .the_bot
            .get_or_init(|| async move {
                Arc::new(ListeriaBotWiki::new_with_direct_api(&wiki, mw_api, config))
            })
            .await;
        Some(Arc::clone(bot))
    }

    fn get_start_template(&self) -> Result<String> {
        self.config.get_local_template_title_start("wiki")
    }

    async fn load_more_pages(&self, paging: &mut Paging) -> Result<()> {
        let api = self.config.get_default_wbapi()?;
        let mut params: HashMap<String, String> = [
            ("action", "query"),
            ("prop", "transcludedin"),
            ("tishow", "!redirect"),
            ("tilimit", "500"),
            (
                "titles",
                &format!("Template:{}", self.get_start_template()?),
            ),
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        if let Some(ticontinue) = &paging.ticontinue {
            params.insert("ticontinue".to_string(), ticontinue.clone());
        }
        let result = api.get_query_api_json(&params).await?;
        let templates = result["query"]["pages"]
            .as_object()
            .ok_or_else(|| anyhow!("'query.pages' not an object in API response"))?;
        for (_template_id, template) in templates {
            let pages = template["transcludedin"]
                .as_array()
                .ok_or_else(|| anyhow!("'transcludedin' not an array in API response"))?;
            let pages: Vec<PageToProcess> = pages
                .iter()
                .filter_map(|page| {
                    let parts = (
                        page["pageid"].as_u64()?,
                        page["title"].as_str()?.to_string(),
                        "dummy".to_string(),
                        "wiki".to_string(),
                    );
                    Some(PageToProcess::from_parts(parts))
                })
                .collect();
            paging.page_cache = pages;
        }
        if let Some(s) = result["continue"]["ticontinue"].as_str() {
            paging.ticontinue = Some(s.to_string());
        } else {
            paging.ticontinue = None;
            paging.end_reached = true;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::listeria_bot::ListeriaBot;
    use serde_json::json;
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    async fn bot_with_mock_server(response: serde_json::Value) -> (MockServer, ListeriaBotSingle) {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/w/api.php"))
            .and(query_param("meta", "siteinfo"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "query": {"general": {"wikiid": "wiki", "lang": "en"}}
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/w/api.php"))
            .and(query_param("prop", "transcludedin"))
            .respond_with(ResponseTemplate::new(200).set_body_json(response))
            .mount(&server)
            .await;
        let mut j = crate::test_utils::test_config_json();
        j["apis"]["wikidata"] = json!(format!("{}/w/api.php", server.uri()));
        j["template_start"] = json!("Wikidata list");
        j["template_end"] = json!("Wikidata list end");
        let config = Arc::new(Configuration::new_from_json(j).await.unwrap());
        let bot = ListeriaBotSingle::new_from_config(config).await.unwrap();
        (server, bot)
    }

    fn page_response(continue_token: Option<&str>) -> serde_json::Value {
        let mut response = json!({
            "query": {
                "pages": {
                    "1": {
                        "transcludedin": [
                            {"pageid": 10, "title": "Page:One"},
                            {"pageid": 11, "title": "Page:Two"}
                        ]
                    }
                }
            }
        });
        if let Some(token) = continue_token {
            response["continue"] = json!({"ticontinue": token});
        }
        response
    }

    #[tokio::test]
    async fn test_load_more_pages_continues() {
        let (_server, bot) = bot_with_mock_server(page_response(Some("next"))).await;
        let mut paging = bot.paging.lock().await;
        bot.load_more_pages(&mut paging).await.unwrap();
        assert_eq!(paging.page_cache.len(), 2);
        assert_eq!(paging.ticontinue.as_deref(), Some("next"));
        assert!(!paging.end_reached);
    }

    #[tokio::test]
    async fn test_load_more_pages_end_reached() {
        let (_server, bot) = bot_with_mock_server(page_response(None)).await;
        let mut paging = bot.paging.lock().await;
        bot.load_more_pages(&mut paging).await.unwrap();
        assert_eq!(paging.page_cache.len(), 2);
        assert_eq!(paging.ticontinue, None);
        assert!(paging.end_reached);
    }
}
