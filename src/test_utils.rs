//! Shared test utilities — only compiled in test builds.
//!
//! Provides an in-process mock MediaWiki API, a process-global cache for the
//! expensive-to-construct `Configuration`, and builders for the common test
//! page and list. Nothing here needs the network or a local `config.json`.

use crate::configuration::Configuration;
use crate::listeria_list::ListeriaList;
use crate::page_params::PageParams;
use crate::template::Template;
use serde_json::{Value, json};
use std::sync::{Arc, LazyLock};
use tokio::sync::OnceCell;
use wikimisc::mediawiki::api::Api;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

static MOCK_BASE_URL: LazyLock<String> = LazyLock::new(|| {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("mock server runtime");
        let server = rt.block_on(async {
            let server = MockServer::start().await;
            Mock::given(wiremock::matchers::any())
                .respond_with(MockWikiApi)
                .mount(&server)
                .await;
            server
        });
        tx.send(server.uri()).expect("send mock server URI");
        rt.block_on(std::future::pending::<()>());
    });
    rx.recv().expect("receive mock server URI")
});

fn mock_base_url() -> &'static str {
    &MOCK_BASE_URL
}

/// Maps a production wiki API URL to a path on the mock server carrying the
/// same wiki id, so siteinfo reflects the fixture's wiki.
fn mock_api_url(original: &str) -> String {
    let host = original
        .split("://")
        .nth(1)
        .and_then(|rest| rest.split('/').next())
        .unwrap_or("");
    let wiki = match host {
        "commons.wikimedia.org" => "commonswiki".to_string(),
        "www.wikidata.org" | "wikidata.org" => "wikidatawiki".to_string(),
        h if h.ends_with(".wikipedia.org") => {
            format!("{}wiki", h.split('.').next().unwrap_or("en"))
        }
        _ => "testwiki".to_string(),
    };
    format!("{}/{wiki}/w/api.php", mock_base_url())
}

/// Returns an `Arc<Api>` for `url` backed by the in-process mock server.
///
/// Not cached across tests: each test runs on its own Tokio runtime, and a
/// pooled connection left over from another runtime would be dead.
///
/// # Panics
///
/// Panics if the mock API cannot be initialised.
pub async fn cached_api(url: &str) -> Arc<Api> {
    let mock_url = mock_api_url(url);
    let api = Api::new(&mock_url).await.expect("Api::new failed in test");
    Arc::new(api)
}

/// A configuration based on the tracked template, with its wiki API URLs
/// pointing at the mock server.
///
/// # Panics
///
/// Panics if `config.json.template` is not valid JSON.
pub fn test_config_json() -> Value {
    let mut j: Value = serde_json::from_str(include_str!("../config.json.template"))
        .expect("config.json.template is valid JSON");
    j["apis"]["wikidata"] = json!(mock_api_url("https://www.wikidata.org/w/api.php"));
    j["apis"]["commons"] = json!(mock_api_url("https://commons.wikimedia.org/w/api.php"));
    j
}

/// Cached raw `Configuration` loaded from [`test_config_json`].
static RAW_CONFIG: OnceCell<Arc<Configuration>> = OnceCell::const_new();

/// Returns a cached `Arc<Configuration>` built from [`test_config_json`].
///
/// # Panics
///
/// Panics if the test configuration cannot be built.
pub async fn cached_config() -> Arc<Configuration> {
    RAW_CONFIG
        .get_or_init(|| async {
            Arc::new(
                Configuration::new_from_json(test_config_json())
                    .await
                    .expect("Configuration should be created from the test config"),
            )
        })
        .await
        .clone()
}

/// A clone of [`cached_config`], for tests that adjust the configuration.
pub async fn cached_config_clone() -> Configuration {
    (*cached_config().await).clone()
}

/// `PageParams` for the test page `Test:Page`, backed by the mock API.
///
/// # Panics
///
/// Panics if the test page parameters cannot be built.
pub async fn test_page_params() -> PageParams {
    let api = cached_api("https://www.wikidata.org/w/api.php").await;
    PageParams::new(cached_config().await, api, "Test:Page".to_string())
        .await
        .expect("test page params")
}

/// A `ListeriaList` whose template text is `template_text`.
///
/// # Panics
///
/// Panics if the template or list cannot be built.
pub async fn test_list_with_template(template_text: &str) -> ListeriaList {
    let page_params = Arc::new(test_page_params().await);
    let template = Template::new_from_params(template_text).expect("test template");
    ListeriaList::new(template, page_params).expect("test list")
}

/// A `ListeriaList` with the default item-only test template.
///
/// # Panics
///
/// Panics if the test list cannot be built.
pub async fn test_list() -> ListeriaList {
    test_list_with_template(
        "{{Wikidata list|columns=item|sparql=SELECT ?item WHERE { ?item wdt:P31 wd:Q5 }}}",
    )
    .await
}

fn language_for_wiki(wiki: &str) -> &'static str {
    match wiki {
        "dewiki" => "de",
        "trwiki" => "tr",
        _ => "en",
    }
}

fn siteinfo(wiki: &str) -> Value {
    let lang = language_for_wiki(wiki);
    let mut general = json!({
        "wikiid": wiki,
        "lang": lang,
        "sitename": wiki,
        "wikibase-conceptbaseuri": "http://www.wikidata.org/entity/",
    });
    if wiki == "wikidatawiki" {
        general["wikibase-sparql"] = json!("https://query.wikidata.org/sparql");
    }
    json!({
        "query": {
            "general": general,
            "namespaces": {
                "0": {"id": 0, "*": "", "canonical": "", "case": "first-letter", "name": ""},
                "6": {"id": 6, "*": "File", "canonical": "File", "case": "first-letter", "name": "File"},
                "14": {"id": 14, "*": "Category", "canonical": "Category", "case": "first-letter", "name": "Category"},
            },
            "magicwords": [
                {"name": "img_center", "aliases": ["center"]}
            ],
        }
    })
}

/// The two Wikidata items that carry the per-wiki template names.
fn template_entities() -> Value {
    let sites = ["commonswiki", "dewiki", "enwiki", "trwiki", "wikidatawiki"];
    let entity = |id: &str, title: &str| {
        let sitelinks: serde_json::Map<String, Value> = sites
            .iter()
            .map(|site| {
                (
                    (*site).to_string(),
                    json!({"site": site, "title": title, "badges": []}),
                )
            })
            .collect();
        json!({
            "type": "item",
            "id": id,
            "labels": {},
            "descriptions": {},
            "aliases": {},
            "claims": {},
            "sitelinks": sitelinks,
        })
    };
    json!({
        "entities": {
            "Q19860885": entity("Q19860885", "Wikidata list"),
            "Q19860887": entity("Q19860887", "Wikidata list end"),
        }
    })
}

fn decode_form_value(value: &str) -> String {
    percent_encoding::percent_decode_str(&value.replace('+', " "))
        .decode_utf8_lossy()
        .into_owned()
}

fn form_params(request: &Request) -> Vec<(String, String)> {
    let query = request.url.query().unwrap_or("");
    let body = String::from_utf8_lossy(&request.body);
    query
        .split('&')
        .chain(body.split('&'))
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            Some((decode_form_value(key), decode_form_value(value)))
        })
        .collect()
}

fn param<'a>(params: &'a [(String, String)], key: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
}

/// Answers the handful of MediaWiki API queries that the tests reach.
struct MockWikiApi;

impl Respond for MockWikiApi {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let wiki = request
            .url
            .path()
            .trim_start_matches('/')
            .split('/')
            .next()
            .unwrap_or("testwiki");
        let params = form_params(request);
        let action = param(&params, "action").unwrap_or("");
        if action == "wbgetentities" {
            return ResponseTemplate::new(200).set_body_json(template_entities());
        }
        if action == "expandtemplates" {
            let text = param(&params, "text")
                .unwrap_or_default()
                .replace("{{!}}", "|");
            return ResponseTemplate::new(200)
                .set_body_json(json!({"expandtemplates": {"wikitext": text}}));
        }
        if action == "query" && param(&params, "prop") == Some("imageinfo") {
            let titles = param(&params, "titles").unwrap_or_default();
            let pages: serde_json::Map<String, Value> = titles
                .split('|')
                .filter(|title| !title.is_empty())
                .enumerate()
                .map(|(index, title)| {
                    // Flag of Japan.svg exists locally on enwiki and shadows
                    // the Commons file; every other test file is shared.
                    let repository = if title == "File:Flag of Japan.svg" {
                        "local"
                    } else {
                        "shared"
                    };
                    (
                        index.to_string(),
                        json!({"title": title, "imagerepository": repository}),
                    )
                })
                .collect();
            return ResponseTemplate::new(200).set_body_json(json!({"query": {"pages": pages}}));
        }
        if action == "query" && param(&params, "meta") == Some("siteinfo") {
            return ResponseTemplate::new(200).set_body_json(siteinfo(wiki));
        }
        if action == "query" && param(&params, "prop") == Some("info") {
            let title = param(&params, "titles").unwrap_or("Test");
            return ResponseTemplate::new(200).set_body_json(json!({
                "query": {
                    "pages": {
                        "1": {"title": title, "pagelanguage": language_for_wiki(wiki)}
                    }
                }
            }));
        }
        ResponseTemplate::new(200).set_body_json(json!({"query": {}}))
    }
}

/// The `query` field of a form-encoded SPARQL request received by a mock.
pub fn sent_sparql_query(request: &wiremock::Request) -> String {
    String::from_utf8_lossy(&request.body)
        .split('&')
        .find_map(|pair| pair.strip_prefix("query="))
        .map(|value| {
            // `+` is a space in form encoding; a literal `+` arrives as `%2B`.
            percent_encoding::percent_decode_str(&value.replace('+', " "))
                .decode_utf8_lossy()
                .into_owned()
        })
        .unwrap_or_default()
}
