//! Listeria bot for generating dynamic lists on wikis from SPARQL queries.
//!
//! This bot processes Wikidata list templates on MediaWiki wikis, executes SPARQL queries,
//! and renders results as wikitext tables or tabbed data.

#[macro_use]
extern crate serde_json;

pub mod adaptive_limiter;
pub mod circuit_breaker;
pub mod column;
pub mod column_type;
pub mod configuration;
mod coop;
pub mod database_pool;
pub mod entity_container_wrapper;
pub mod entity_projection;
pub mod list_processor;
pub mod listeria_bot;
pub mod listeria_bot_single;
pub mod listeria_bot_wiki;
pub mod listeria_bot_wikidata;
pub mod listeria_error;
pub mod listeria_list;
pub mod listeria_page;
pub mod main_commands;
pub mod my_entity;
pub mod page_element;
pub mod page_operations;
pub mod page_params;
pub mod page_to_process;
pub mod pagestatus_repository;
pub mod profiling_service;
pub mod qlever_migration;
pub mod reference;
pub mod render_context;
pub mod render_tabbed_data;
pub mod render_wikitext;
pub mod renderer;
pub mod replica_db;
pub mod result_cell;
pub mod result_cell_part;
pub mod result_generator;
pub mod result_row;
pub mod sandbox;
pub mod secret;
pub mod sparql_results;
pub mod sparql_server_repository;
pub mod status_server;
pub mod telemetry;
pub mod template;
pub mod template_params;
pub mod webserver;
pub mod wiki;
pub mod wiki_apis;
pub mod wiki_page_result;
pub mod wiki_repository;

#[cfg(test)]
pub mod test_utils;

use std::collections::HashMap;
use std::sync::Arc;
use wikimisc::mediawiki::api::Api;

type ApiArc = Arc<Api>;

pub const LISTERIA_USER_AGENT: &str = wikimisc::user_agent!(
    name = "ListeriaBot",
    "https://listeria.toolforge.org/; magnusmanske@googlemail.com"
);

/// A MediaWiki API parameter map from `(key, value)` pairs.
pub(crate) fn api_params(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect()
}
