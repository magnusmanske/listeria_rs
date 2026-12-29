//! Automatic migration of Wikidata lists to a QLever endpoint.
//!
//! While QLever (WDQS v2) is opt-in, a list without `sparql_endpoint=` keeps
//! using the wikibase's default (WDQS v1, Blazegraph). When its query is
//! already standard SPARQL, or only uses features the rewriters in
//! [`wikimisc::sparql_rewrite`] translate, the bot can move the list over on
//! its own: it adds `sparql_endpoint=<qlever name>` to the template and, if
//! the query had to be rewritten, writes the rewritten query back as well.
//!
//! [`translate`] is deliberately conservative. It refuses any query still
//! using a Blazegraph-only feature QLever rejects, or one that QLever would
//! silently answer differently. [`QleverMigration::plan`] then decides what
//! goes into the template. A query that is refused simply stays on its
//! current endpoint; the reason is recorded in the `sparql_server` table's
//! `note` column.

use std::collections::HashSet;
use std::sync::LazyLock;

use regex::Regex;
use thiserror::Error;
use wikimisc::sparql_rewrite::{QleverRewrite, rewrite_for_qlever};

/// Why a query cannot be migrated to QLever.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum MigrationBlocked {
    #[error("query uses template syntax that does not expand")]
    UnexpandedTemplate,

    #[error("query uses template syntax and needs rewriting")]
    TemplateNeedsRewrite,

    #[error("rewritten query cannot be stored in a template")]
    CannotStoreInTemplate,

    #[error("the QLever rewriter cannot handle this query: {0}")]
    Rewriter(String),

    #[error("QLever cannot run {0}")]
    UnsupportedFeature(&'static str),

    #[error("malformed xsd:dateTime literal {0}")]
    MalformedDateTime(String),

    #[error("plain xsd:duration value")]
    PlainDuration,
}

/// A query that is safe to send to the configured QLever endpoint, plus the
/// name to write into the template's `sparql_endpoint=` parameter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QleverMigration {
    pub endpoint_name: String,
    /// The query to run on QLever: templates expanded, Blazegraph features
    /// rewritten.
    pub query: String,
    /// The new value of the template's `sparql=` parameter, or `None` to
    /// keep the query as written: it already runs on QLever as it is, or it
    /// uses templates and the endpoint rewrites it on the fly.
    pub template_query: Option<String>,
}

impl QleverMigration {
    /// The migration of a list whose template has the query `stored` (with
    /// `{{!}}` already turned into `|`), which is `expanded` once its
    /// templates are expanded. `endpoint_rewrites` says whether the QLever
    /// endpoint rewrites Blazegraph features on the fly, as the bot will then
    /// send it the stored query on every run.
    pub fn plan(
        endpoint_name: &str,
        stored: &str,
        expanded: &str,
        used_variables: &HashSet<String>,
        endpoint_rewrites: bool,
    ) -> Result<Self, MigrationBlocked> {
        if expanded.contains("{{") {
            return Err(MigrationBlocked::UnexpandedTemplate);
        }
        let query = translate(expanded, used_variables)?;
        let template_query = if query == expanded {
            // Runs as written; nothing to store.
            None
        } else if stored != expanded {
            // A rewrite of the expanded query would freeze the templates'
            // current output into the page.
            if !endpoint_rewrites {
                return Err(MigrationBlocked::TemplateNeedsRewrite);
            }
            None
        } else {
            Some(for_template(&query)?)
        };
        Ok(Self {
            endpoint_name: endpoint_name.to_string(),
            query,
            template_query,
        })
    }
}

/// `query` as the value of a template parameter: a pipe would end the
/// parameter, so it is written as `{{!}}`, which the bot turns back into `|`
/// when it reads the template. Any other `{{` or `}}` could open or close a
/// template, so a query containing one is refused.
fn for_template(query: &str) -> Result<String, MigrationBlocked> {
    if query.contains("{{") || query.contains("}}") {
        return Err(MigrationBlocked::CannotStoreInTemplate);
    }
    Ok(query.replace('|', "{{!}}"))
}

/// Rewrites `query` (templates already expanded) for QLever, or explains why
/// that is not safe.
///
/// `used_variables` are the result variables the list reads (in any case);
/// the label-service rewrite keeps the outputs among them and may discard
/// the others.
pub fn translate(
    query: &str,
    used_variables: &HashSet<String>,
) -> Result<String, MigrationBlocked> {
    let is_used = |variable: &str| used_variables.contains(&variable.to_uppercase());
    let query = match rewrite_for_qlever(query, is_used) {
        QleverRewrite::Rewritten(query) => query,
        QleverRewrite::Unchanged => query.to_string(),
        QleverRewrite::Unsupported(reason) => {
            return Err(MigrationBlocked::Rewriter(reason.to_string()));
        }
    };

    if let Some(feature) = unsupported_feature(&query) {
        return Err(MigrationBlocked::UnsupportedFeature(feature));
    }
    if let Some(literal) = malformed_date_time(&query) {
        return Err(MigrationBlocked::MalformedDateTime(literal.to_string()));
    }
    if PLAIN_DURATION.is_match(&query) {
        return Err(MigrationBlocked::PlainDuration);
    }

    Ok(query)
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
        ("bd:slice", "`bd:slice`"),
        ("bigdata.com/rdf#slice", "`bd:slice`"),
        ("bd:sample", "`bd:sample`"),
        ("bigdata.com/rdf#sample", "`bd:sample`"),
        ("wikibase:decodeuri", "`wikibase:decodeURI()`"),
        ("wikiba.se/ontology#decodeuri", "`wikibase:decodeURI()`"),
        ("wikibase:issomevalue", "`wikibase:isSomeValue()`"),
        ("wikiba.se/ontology#issomevalue", "`wikibase:isSomeValue()`"),
        ("gas:service", "the GAS service"),
        ("bigdata.com/rdf/gas#", "the GAS service"),
    ];
    let query = query.to_ascii_lowercase();
    FEATURES
        .iter()
        .find_map(|(needle, name)| query.contains(needle).then_some(*name))
}

/// An `xsd:dateTime` literal, with its value.
static DATE_TIME_LITERAL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#""([^"]*)"\s*\^\^\s*(?:xsd:dateTime|<http://www\.w3\.org/2001/XMLSchema#dateTime>)"#,
    )
    .expect("DATE_TIME_LITERAL is a valid regex")
});

/// A well-formed `xsd:dateTime` value.
static DATE_TIME_VALUE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^-?\d{4,}-(0[1-9]|1[0-2])-(0[1-9]|[12]\d|3[01])T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})?$",
    )
    .expect("DATE_TIME_VALUE is a valid regex")
});

/// The first `xsd:dateTime` literal in `query` that QLever cannot read.
/// Blazegraph accepts the likes of `"2016-00-00"` or `"+1964-00-00T00:00:00Z"`;
/// QLever silently never matches them, so a list would lose rows.
fn malformed_date_time(query: &str) -> Option<&str> {
    DATE_TIME_LITERAL
        .captures_iter(query)
        .filter_map(|captures| captures.get(1))
        .map(|value| value.as_str())
        .find(|value| !DATE_TIME_VALUE.is_match(value))
}

/// A plain `xsd:duration`; QLever needs `dayTimeDuration` or
/// `yearMonthDuration` for date arithmetic.
static PLAIN_DURATION: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\^\^\s*(?:xsd:duration|<http://www.w3\.org/2001/XMLSchema#duration>)")
        .expect("PLAIN_DURATION is a valid regex")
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

    const ENDPOINT: &str = "wdqs-v2";
    const LABELLED: &str = "SELECT ?item ?itemLabel WHERE { ?item wdt:P31 wd:Q5 . SERVICE wikibase:label { bd:serviceParam wikibase:language \"en\" . } }";

    fn plan(
        stored: &str,
        expanded: &str,
        endpoint_rewrites: bool,
    ) -> Result<QleverMigration, MigrationBlocked> {
        QleverMigration::plan(
            ENDPOINT,
            stored,
            expanded,
            &used(&["itemLabel"]),
            endpoint_rewrites,
        )
    }

    #[test]
    fn test_plan_keeps_a_query_that_runs_as_written() {
        let query = "SELECT ?item { ?item wdt:P31|wdt:P279 wd:Q5 }";
        let migration = plan(query, query, false).unwrap();
        assert_eq!(migration.endpoint_name, ENDPOINT);
        assert_eq!(migration.query, query);
        assert_eq!(migration.template_query, None);
    }

    #[test]
    fn test_plan_stores_a_rewritten_query() {
        let migration = plan(LABELLED, LABELLED, false).unwrap();
        assert_ne!(migration.query, LABELLED);
        assert_eq!(
            migration.template_query.as_deref(),
            Some(migration.query.as_str())
        );
    }

    #[test]
    fn test_plan_stores_pipes_as_template_syntax() {
        let stored = LABELLED.replace("wdt:P31", "wdt:P31|wdt:P279");
        let migration = plan(&stored, &stored, false).unwrap();
        assert!(migration.query.contains("wdt:P31|wdt:P279"));
        let template_query = migration.template_query.unwrap();
        assert!(
            template_query.contains("wdt:P31{{!}}wdt:P279"),
            "{template_query}"
        );
        assert!(!template_query.contains('|'), "{template_query}");
    }

    #[test]
    fn test_plan_keeps_templates_that_need_no_rewrite() {
        let stored = "SELECT ?item { ?item wdt:P31 {{Class}} }";
        let expanded = "SELECT ?item { ?item wdt:P31 wd:Q5 }";
        let migration = plan(stored, expanded, false).unwrap();
        assert_eq!(migration.query, expanded);
        assert_eq!(migration.template_query, None);
    }

    #[test]
    fn test_plan_leaves_rewriting_a_template_query_to_the_endpoint() {
        let stored = LABELLED.replace("wd:Q5", "{{Class}}");
        let migration = plan(&stored, LABELLED, true).unwrap();
        assert_ne!(migration.query, LABELLED);
        assert_eq!(migration.template_query, None);
    }

    #[test]
    fn test_plan_refuses_a_template_query_the_endpoint_cannot_rewrite() {
        let stored = LABELLED.replace("wd:Q5", "{{Class}}");
        let error = plan(&stored, LABELLED, false).unwrap_err();
        assert_eq!(error, MigrationBlocked::TemplateNeedsRewrite);
    }

    #[test]
    fn test_plan_refuses_templates_that_do_not_expand() {
        let stored = "SELECT ?item { ?item wdt:P31 {{Class}} }";
        let error = plan(stored, stored, true).unwrap_err();
        assert_eq!(error, MigrationBlocked::UnexpandedTemplate);
    }

    #[test]
    fn test_braces_that_could_close_the_template_are_not_stored() {
        assert_eq!(
            for_template("SELECT ?x { ?x ?p ?o }"),
            Ok("SELECT ?x { ?x ?p ?o }".to_string())
        );
        assert_eq!(
            for_template("SELECT ?x { { ?x ?p ?o }}"),
            Err(MigrationBlocked::CannotStoreInTemplate)
        );
        assert_eq!(
            for_template("SELECT ?x {{ ?x ?p ?o } }"),
            Err(MigrationBlocked::CannotStoreInTemplate)
        );
    }

    #[test]
    fn test_mwapi_is_refused() {
        let query = "SELECT ?item ?title { SERVICE wikibase:mwapi { bd:serviceParam wikibase:api \"Search\" . } }";
        let error = translate(query, &used(&[])).unwrap_err();
        assert_eq!(
            error,
            MigrationBlocked::UnsupportedFeature("the MediaWiki API service")
        );
    }

    #[test]
    fn test_geo_services_are_refused() {
        for feature in [
            "SERVICE wikibase:around { ?item wdt:P625 ?loc . }",
            "SERVICE wikibase:box { ?item wdt:P625 ?loc . }",
        ] {
            let query = format!("SELECT ?item WHERE {{ {feature} }}");
            assert!(
                matches!(
                    translate(&query, &used(&[])),
                    Err(MigrationBlocked::UnsupportedFeature(_))
                ),
                "{query}"
            );
        }
    }

    #[test]
    fn test_bd_sample_and_slice_are_refused() {
        for feature in ["bd:sample", "bd:slice"] {
            let query = format!("SELECT ?item WHERE {{ SERVICE {feature} {{ ?item ?p ?o }} }}");
            assert!(
                matches!(
                    translate(&query, &used(&[])),
                    Err(MigrationBlocked::UnsupportedFeature(_))
                ),
                "{query}"
            );
        }
    }

    #[test]
    fn test_around_service_is_rewritten() {
        let query = "SELECT ?item WHERE { wd:Q1 wdt:P625 ?c . SERVICE wikibase:around { ?item wdt:P625 ?loc . bd:serviceParam wikibase:center ?c . bd:serviceParam wikibase:radius \"5\" . } }";
        let rewritten = translate(query, &used(&[])).unwrap();
        assert!(!rewritten.contains("wikibase:around"), "{rewritten}");
        assert!(
            rewritten.contains("distance>(?c, ?loc) <= 5"),
            "{rewritten}"
        );
    }

    #[test]
    fn test_gas_service_is_refused() {
        let query = "PREFIX gas: <http://www.bigdata.com/rdf/gas#> SELECT ?item WHERE { SERVICE gas:service { gas:program gas:gasClass \"com.bigdata.rdf.graph.analytics.SSSP\" . } }";
        let error = translate(query, &used(&[])).unwrap_err();
        assert_eq!(
            error,
            MigrationBlocked::UnsupportedFeature("the GAS service")
        );
    }

    #[test]
    fn test_decode_uri_and_complex_is_some_value_are_refused() {
        for function in [
            "wikibase:decodeURI(?url)",
            "wikibase:isSomeValue(STR(?value))",
        ] {
            let query = format!("SELECT ?item WHERE {{ BIND({function} AS ?x) }}");
            assert!(
                matches!(
                    translate(&query, &used(&[])),
                    Err(MigrationBlocked::UnsupportedFeature(_))
                ),
                "{query}"
            );
        }
    }

    #[test]
    fn test_date_only_datetime_is_completed() {
        let query = r#"SELECT ?item WHERE { BIND("2001-08-25"^^xsd:dateTime AS ?x) }"#;
        let rewritten = translate(query, &used(&[])).unwrap();
        assert!(
            rewritten.contains(r#""2001-08-25T00:00:00Z"^^xsd:dateTime"#),
            "{rewritten}"
        );
    }

    #[test]
    fn test_malformed_datetime_is_refused() {
        for value in [
            "2016-00-00T00:00:00Z",
            "+1964-00-00T00:00:00Z",
            "2016-12-32",
            "200-01-01T00:00:00",
        ] {
            let query = format!(r#"SELECT ?item WHERE {{ FILTER(?d < "{value}"^^xsd:dateTime) }}"#);
            let error = translate(&query, &used(&[])).unwrap_err();
            assert_eq!(
                error,
                MigrationBlocked::MalformedDateTime(value.to_string())
            );
        }
    }

    #[test]
    fn test_full_datetime_is_allowed() {
        let query = r#"SELECT ?item WHERE { BIND("2001-08-25T00:00:00"^^xsd:dateTime AS ?x) }"#;
        assert!(translate(query, &used(&[])).is_ok());
    }

    #[test]
    fn test_day_duration_is_retyped() {
        let query = r#"SELECT ?item WHERE { BIND("P60D"^^xsd:duration AS ?x) }"#;
        let rewritten = translate(query, &used(&[])).unwrap();
        assert!(
            rewritten.contains(r#""P60D"^^xsd:dayTimeDuration"#),
            "{rewritten}"
        );
    }

    #[test]
    fn test_plain_duration_is_refused() {
        let query = r#"SELECT ?item WHERE { BIND("P2M"^^xsd:duration AS ?x) }"#;
        let error = translate(query, &used(&[])).unwrap_err();
        assert_eq!(error, MigrationBlocked::PlainDuration);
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
        assert!(
            matches!(error, MigrationBlocked::Rewriter(ref reason) if reason.contains("label service")),
            "{error}"
        );
    }
}
