//! Listeria bot for generating dynamic lists on wikis from SPARQL queries.
//!
//! This bot processes Wikidata list templates on MediaWiki wikis, executes SPARQL queries,
//! and renders results as wikitext tables or tabbed data.

#![forbid(unsafe_code)]
#![warn(
    clippy::cognitive_complexity,
    clippy::dbg_macro,
    clippy::debug_assert_with_mut_call,
    clippy::doc_link_with_quotes,
    // clippy::doc_markdown,
    clippy::empty_line_after_outer_attr,
    clippy::empty_structs_with_brackets,
    clippy::float_cmp,
    clippy::float_cmp_const,
    clippy::float_equality_without_abs,
    keyword_idents,
    clippy::missing_const_for_fn,
    missing_copy_implementations,
    missing_debug_implementations,
    // clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::mod_module_files,
    non_ascii_idents,
    noop_method_call,
    // clippy::option_if_let_else,
    clippy::print_stderr,
    // clippy::print_stdout,
    clippy::semicolon_if_nothing_returned,
    clippy::unseparated_literal_suffix,
    clippy::shadow_unrelated,
    clippy::similar_names,
    clippy::suspicious_operation_groupings,
    // unused_crate_dependencies,
    unused_extern_crates,
    unused_import_braces,
    clippy::unused_self,
    clippy::use_debug,
    clippy::used_underscore_binding,
    // clippy::wildcard_enum_match_arm,
    clippy::useless_let_if_seq,
    clippy::wildcard_dependencies,
    clippy::wildcard_imports,
    // clippy::must_use_candidate,
    clippy::fallible_impl_from,
    clippy::unneeded_field_pattern,
    clippy::fn_params_excessive_bools,
    // clippy::indexing_slicing
)]

#[macro_use]
extern crate serde_json;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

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

use std::sync::Arc;
use wikimisc::mediawiki::api::Api;

type ApiArc = Arc<Api>;

pub const LISTERIA_USER_AGENT: &str = wikimisc::user_agent!(
    name = "ListeriaBot",
    "https://listeria.toolforge.org/; magnusmanske@googlemail.com"
);
