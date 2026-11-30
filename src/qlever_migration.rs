//! Automatic migration of Wikidata lists to a QLever endpoint.
//!
//! While QLever (WDQS v2) is opt-in, a list without `sparql_endpoint=` keeps
//! using the wikibase's default (WDQS v1, Blazegraph). When its query is
//! already standard SPARQL, or only uses features the rewriters in
//! [`wikimisc::sparql_rewrite`] translate, the bot can move the list over on
//! its own: it writes the rewritten query back into the template and adds
//! `sparql_endpoint=<qlever name>`.
//!
//! [`translate`] is deliberately conservative. It refuses a query it cannot
//! rewrite *and* store in a template, and any query still using a
//! Blazegraph-only feature QLever rejects. A query that is refused simply
//! stays on its current endpoint; the reason is recorded in the
//! `sparql_server` table's `note` column.

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::LazyLock;

use regex::Regex;
use wikimisc::sparql_rewrite::{
    LabelServiceRewrite, NamedSubqueryRewrite, rewrite_label_service, rewrite_named_subqueries,
};

/// A query that is safe to send to the configured QLever endpoint, plus the
/// name to write into the template's `sparql_endpoint=` parameter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QleverMigration {
    pub endpoint_name: String,
    pub query: String,
}

/// Rewrites `query` for QLever, or explains why that is not safe.
///
/// `used_variables` are the result variables the list reads (in any case);
/// the label-service rewrite keeps the outputs among them and may discard
/// the others.
pub fn translate(query: &str, used_variables: &HashSet<String>) -> Result<String, String> {
    // A template parameter cannot contain a literal pipe (it would split the
    // parameter) or an unexpanded template call. The fixed query the bot runs
    // has `{{!}}` already turned into `|`, so either means writing the query
    // back verbatim is unsafe.
    if query.contains("{{") {
        return Err("the query uses MediaWiki template syntax".to_string());
    }
    if query.contains('|') {
        return Err(
            "the query contains a pipe, which a template parameter cannot store literally"
                .to_string(),
        );
    }

    let query = match rewrite_named_subqueries(query) {
        NamedSubqueryRewrite::Rewritten(query) => Cow::Owned(query),
        NamedSubqueryRewrite::Unchanged => Cow::Borrowed(query),
        NamedSubqueryRewrite::Unsupported(reason) => {
            return Err(format!("named subqueries: {reason}"));
        }
    };

    let is_used = |variable: &str| used_variables.contains(&variable.to_uppercase());
    let query = match rewrite_label_service(&query, is_used) {
        LabelServiceRewrite::Rewritten(query) => Cow::Owned(query),
        LabelServiceRewrite::Unchanged => query,
        LabelServiceRewrite::Unsupported(reason) => {
            return Err(format!("label service: {reason}"));
        }
    };

    if let Some(feature) = unsupported_feature(&query) {
        return Err(format!(
            "the query uses {feature}, which QLever does not support"
        ));
    }
    if DATE_ONLY_AS_DATETIME.is_match(&query) {
        return Err(
            "the query casts a date without a time to xsd:dateTime, which QLever parses strictly"
                .to_string(),
        );
    }
    if PLAIN_DURATION.is_match(&query) {
        return Err(
            "the query uses a plain xsd:duration, which QLever does not support in date arithmetic"
                .to_string(),
        );
    }
    // A rewrite can splice text, but none of them introduce a pipe; check the
    // result rather than trusting that.
    if query.contains('|') {
        return Err(
            "rewriting the query produced a pipe, which a template parameter cannot store literally"
                .to_string(),
        );
    }

    Ok(query.into_owned())
}

/// Blazegraph-only features that QLever rejects and that the two rewriters do
/// not remove. Each entry is `(needle, human-readable name)`; matching is a
/// case-insensitive substring search, so a hit inside a comment or string
/// only costs a skipped migration.
fn unsupported_feature(query: &str) -> Option<&'static str> {
    const FEATURES: &[(&str, &str)] = &[
        ("wikibase:mwapi", "the MediaWiki API service"),
        ("wikiba.se/ontology#mwapi", "the MediaWiki API service"),
        ("wikibase:around", "the geospatial `around` service"),
        (
            "wikiba.se/ontology#around",
            "the geospatial `around` service",
        ),
        ("wikibase:box", "the geospatial `box` service"),
        ("wikiba.se/ontology#box", "the geospatial `box` service"),
        ("geof:distance", "the geospatial `distance` function"),
        (
            "opengis.net/def/geosparql/function/distance",
            "the geospatial `distance` function",
        ),
        ("bd:slice", "`bd:slice`"),
        ("bigdata.com/rdf#slice", "`bd:slice`"),
        ("bd:sample", "`bd:sample`"),
        ("bigdata.com/rdf#sample", "`bd:sample`"),
        ("wikibase:decodeuri", "`wikibase:decodeURI()`"),
        ("wikiba.se/ontology#decodeuri", "`wikibase:decodeURI()`"),
        ("wikibase:issomevalue", "`wikibase:isSomeValue()`"),
        ("wikiba.se/ontology#issomevalue", "`wikibase:isSomeValue()`"),
        ("wikibase:gas", "the GAS service"),
        ("wikiba.se/ontology#gas", "the GAS service"),
    ];
    let query = query.to_ascii_lowercase();
    FEATURES
        .iter()
        .find_map(|(needle, name)| query.contains(needle).then_some(*name))
}

/// A date-only literal cast to `xsd:dateTime`; Blazegraph accepts it, QLever's
/// strict parser does not.
static DATE_ONLY_AS_DATETIME: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#""\d{4}-\d{1,2}-\d{1,2}"\s*\^\^\s*(?:xsd:dateTime|<http://www\.w3\.org/2001/XMLSchema#dateTime>)"#,
    )
    .unwrap()
});

/// A plain `xsd:duration`; QLever needs `dayTimeDuration` or
/// `yearMonthDuration` for date arithmetic.
static PLAIN_DURATION: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\^\^\s*(?:xsd:duration|<http://www\.w3\.org/2001/XMLSchema#duration>)").unwrap()
});

#[cfg(test)]
mod tests {
    use super::*;

    fn used(variables: &[&str]) -> HashSet<String> {
        variables.iter().map(|v| v.to_uppercase()).collect()
    }

    #[test]
    fn test_standard_query_is_unchanged() {
        let query = "SELECT ?item WHERE { ?item wdt:P31 wd:Q5 }";
        assert_eq!(translate(query, &used(&[])), Ok(query.to_string()));
    }

    #[test]
    fn test_label_service_is_rewritten_when_used() {
        let query = "SELECT ?item ?itemLabel WHERE {\n  ?item wdt:P31 wd:Q5 .\n  SERVICE wikibase:label { bd:serviceParam wikibase:language \"en\" . }\n}";
        let rewritten = translate(query, &used(&["itemLabel"])).unwrap();
        assert!(
            !rewritten.to_lowercase().contains("wikibase:label"),
            "{rewritten}"
        );
        assert!(rewritten.contains("rdfs:label"), "{rewritten}");
    }

    #[test]
    fn test_named_subqueries_are_inlined() {
        let query = "SELECT ?item\nWITH { SELECT ?item WHERE { ?item wdt:P31 wd:Q5 } } AS %x\nWHERE { INCLUDE %x }";
        let rewritten = translate(query, &used(&[])).unwrap();
        assert!(!rewritten.contains("INCLUDE %x"), "{rewritten}");
        assert!(!rewritten.contains("AS %x"), "{rewritten}");
        assert!(rewritten.contains("wdt:P31"), "{rewritten}");
    }

    #[test]
    fn test_query_templates_are_refused() {
        let query = "SELECT ?item { ?item wdt:P31 {{SomeTemplate}} }";
        let error = translate(query, &used(&[])).unwrap_err();
        assert!(error.contains("template"), "{error}");
    }

    #[test]
    fn test_pipe_is_refused() {
        // The fixed query has `{{!}}` already replaced by `|`.
        let query = "SELECT ?item { ?item wdt:P31|wdt:P279 wd:Q5 }";
        let error = translate(query, &used(&[])).unwrap_err();
        assert!(error.contains("pipe"), "{error}");
    }

    #[test]
    fn test_mwapi_is_refused() {
        let query = "SELECT ?item ?title { SERVICE wikibase:mwapi { bd:serviceParam wikibase:api \"Search\" . } }";
        let error = translate(query, &used(&[])).unwrap_err();
        assert!(error.contains("MediaWiki API"), "{error}");
    }

    #[test]
    fn test_geo_services_are_refused() {
        for feature in [
            "SERVICE wikibase:around { ?item wdt:P625 ?loc . }",
            "SERVICE wikibase:box { ?item wdt:P625 ?loc . }",
            "BIND(geof:distance(?a, ?b) AS ?d)",
        ] {
            let query = format!("SELECT ?item WHERE {{ {feature} }}");
            assert!(translate(&query, &used(&[])).is_err(), "{query}");
        }
    }

    #[test]
    fn test_bd_sample_and_slice_are_refused() {
        for feature in ["bd:sample", "bd:slice"] {
            let query = format!("SELECT ?item WHERE {{ SERVICE {feature} {{ ?item ?p ?o }} }}");
            assert!(translate(&query, &used(&[])).is_err(), "{query}");
        }
    }

    #[test]
    fn test_decode_uri_and_is_some_value_are_refused() {
        for function in ["wikibase:decodeURI(?url)", "wikibase:isSomeValue(?value)"] {
            let query = format!("SELECT ?item WHERE {{ BIND({function} AS ?x) }}");
            assert!(translate(&query, &used(&[])).is_err(), "{query}");
        }
    }

    #[test]
    fn test_date_only_cast_to_datetime_is_refused() {
        let query = r#"SELECT ?item WHERE { BIND("2001-08-25"^^xsd:dateTime AS ?x) }"#;
        let error = translate(query, &used(&[])).unwrap_err();
        assert!(error.contains("dateTime"), "{error}");
    }

    #[test]
    fn test_full_datetime_is_allowed() {
        let query = r#"SELECT ?item WHERE { BIND("2001-08-25T00:00:00"^^xsd:dateTime AS ?x) }"#;
        assert!(translate(query, &used(&[])).is_ok());
    }

    #[test]
    fn test_plain_duration_is_refused() {
        let query = r#"SELECT ?item WHERE { BIND("P60D"^^xsd:duration AS ?x) }"#;
        let error = translate(query, &used(&[])).unwrap_err();
        assert!(error.contains("duration"), "{error}");
    }

    #[test]
    fn test_day_time_duration_is_allowed() {
        let query = r#"SELECT ?item WHERE { BIND("P60D"^^xsd:dayTimeDuration AS ?x) }"#;
        assert!(translate(query, &used(&[])).is_ok());
    }

    #[test]
    fn test_unsupported_label_service_is_refused_with_its_reason() {
        // Alias outputs cannot be rewritten.
        let query = "SELECT ?item ?itemAltLabel WHERE { ?item wdt:P31 wd:Q5 . SERVICE wikibase:label { bd:serviceParam wikibase:language \"en\" . } }";
        let error = translate(query, &used(&["itemAltLabel"])).unwrap_err();
        assert!(error.contains("label service"), "{error}");
    }
}
