//! Typed error variants for the Listeria pipeline.
//!
//! These errors appear in the SPARQL and entity-loading layers.
//! They implement `std::error::Error` via `thiserror` and convert
//! into `anyhow::Error` automatically, so existing `?` call-sites
//! keep working unchanged.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum ListeriaError {
    #[error("No wikibase setup configured for '{0}'")]
    SparqlNoConfig(String),

    #[error("SPARQL query must include the ?item variable — do not rename it")]
    SparqlNoItemVariable,

    #[error("No 'sparql' parameter found in template")]
    MissingSparqlParam,

    #[error("No items to show")]
    NoItemsToShow,

    #[error(
        "The query returned {count} items, more than the {max} a list can have; add a LIMIT or narrow the query"
    )]
    TooManyItems { count: usize, max: usize },

    #[error(
        "The query returned {rows} rows in {columns} columns ({cells} cells), more than the {max} cells a list can have; add a LIMIT or narrow the query"
    )]
    TooManyCells {
        rows: usize,
        columns: usize,
        cells: usize,
        max: usize,
    },

    #[error("{kind} circuit open for {target}")]
    CircuitOpen { kind: &'static str, target: String },

    #[error("MAXLAG: the wiki reports replication lag")]
    MaxLag,

    #[error("NON_JSON_RESPONSE: {0}")]
    NonJsonResponse(String),

    #[error("Unknown SPARQL endpoint '{0}' — it is not configured for this bot")]
    SparqlUnknownEndpoint(String),

    #[error("No SPARQL endpoint known for wikibase '{0}'")]
    SparqlNoEndpoint(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sparql_no_config_message() {
        let e = ListeriaError::SparqlNoConfig("enwiki".to_string());
        assert_eq!(e.to_string(), "No wikibase setup configured for 'enwiki'");
    }

    #[test]
    fn test_sparql_no_item_variable_message_contains_item() {
        let e = ListeriaError::SparqlNoItemVariable;
        assert!(e.to_string().contains("?item"));
    }

    #[test]
    fn test_missing_sparql_param_message() {
        let e = ListeriaError::MissingSparqlParam;
        assert!(e.to_string().contains("sparql"));
    }

    #[test]
    fn test_no_items_to_show_message() {
        let e = ListeriaError::NoItemsToShow;
        assert_eq!(e.to_string(), "No items to show");
    }

    #[test]
    fn test_too_many_items_message() {
        let e = ListeriaError::TooManyItems {
            count: 432_628,
            max: 50_000,
        };
        let msg = e.to_string();
        assert!(msg.contains("432628 items"), "{msg}");
        assert!(msg.contains("50000"), "{msg}");
    }

    #[test]
    fn test_too_many_cells_message() {
        let e = ListeriaError::TooManyCells {
            rows: 48_668,
            columns: 22,
            cells: 1_070_696,
            max: 200_000,
        };
        let msg = e.to_string();
        assert!(msg.contains("48668 rows"), "{msg}");
        assert!(msg.contains("22 columns"), "{msg}");
        assert!(msg.contains("1070696 cells"), "{msg}");
        assert!(msg.contains("200000"), "{msg}");
    }

    #[test]
    fn test_error_converts_to_anyhow() {
        let e: anyhow::Error = ListeriaError::SparqlNoItemVariable.into();
        assert!(e.to_string().contains("?item"));
    }

    #[test]
    fn test_circuit_open_message_names_kind_and_target() {
        let e = ListeriaError::CircuitOpen {
            kind: "MW API",
            target: "enwiki".to_string(),
        };
        assert_eq!(e.to_string(), "MW API circuit open for enwiki");
    }

    #[test]
    fn test_non_json_response_message_keeps_detail() {
        let e = ListeriaError::NonJsonResponse("HTTP 502".to_string());
        assert_eq!(e.to_string(), "NON_JSON_RESPONSE: HTTP 502");
    }
}
