//! Template parsing and parameter extraction.

use anyhow::{Result, anyhow};
use std::collections::HashMap;

#[derive(Debug, Clone, Default)]
pub struct Template {
    params: HashMap<String, String>,
}

impl Template {
    pub fn new_from_params(text: &str) -> Result<Self> {
        let mut curly_braces: i32 = 0;
        let mut parts: Vec<String> = Vec::new();
        let mut part = String::new();
        let mut quoted = false;
        let mut quote_char: char = ' ';
        for c in text.chars() {
            match c {
                '\'' | '"' => {
                    if quoted {
                        if quote_char == c {
                            quoted = false;
                        }
                    } else {
                        quoted = true;
                        quote_char = c;
                    }
                    part.push(c);
                }
                '{' => {
                    curly_braces += 1;
                    part.push(c);
                }
                '}' => {
                    curly_braces -= 1;
                    part.push(c);
                }
                '|' if curly_braces == 0 && !quoted => {
                    parts.push(std::mem::take(&mut part));
                }
                _ => {
                    part.push(c);
                }
            }
        }
        parts.push(part);
        if quoted {
            return Err(anyhow!("Unclosed quote: {quote_char}"));
        }

        let params: HashMap<String, String> = parts
            .iter()
            .filter_map(|part_tmp| {
                let pos = part_tmp.find('=')?;
                let k = part_tmp.get(0..pos)?.trim().to_string();
                let v = part_tmp.get(pos + 1..)?.trim().to_string();
                Some((k, v))
            })
            .collect();
        Ok(Self { params })
    }

    pub const fn params(&self) -> &HashMap<String, String> {
        &self.params
    }

    pub fn fix_values(&mut self) {
        for v in self.params.values_mut() {
            if v.contains("{{!}}") {
                *v = v.replace("{{!}}", "|");
            }
        }
        // TODO proper template replacement
    }

    /// Get a template parameter value by key (case-insensitive).
    pub fn get_value(&self, key: &str) -> Option<String> {
        self.params
            .iter()
            .find(|(k, _v)| k.eq_ignore_ascii_case(key))
            .map(|(_k, v)| v.clone())
    }

    /// Rewrites the full template invocation `text` so that its `sparql=`
    /// parameter has `query` as its value (unless `query` is `None`) and its
    /// `endpoint_key=` parameter is `endpoint` (added if absent, replaced if
    /// present).
    ///
    /// `text` must include the outer `{{`/`}}`. Everything outside the two
    /// parameters is preserved byte for byte, so a page edit does not
    /// reformat the user's query or parameter layout. Returns `None` when
    /// `text` is not a template invocation, has no `sparql=` parameter, or
    /// has several (which the parser would silently collapse, so it is not
    /// clear which one the bot read).
    pub fn with_sparql_and_endpoint(
        text: &str,
        query: Option<&str>,
        endpoint_key: &str,
        endpoint: &str,
    ) -> Option<String> {
        let body = text.strip_prefix("{{")?.strip_suffix("}}")?;
        let parts = Self::top_level_segments(body);
        let mut sparql_indices = Vec::new();
        let mut endpoint_indices = Vec::new();
        for (index, (start, end)) in parts.iter().enumerate().skip(1) {
            let part = body.get(*start..*end)?;
            let Some(equals) = part.find('=') else {
                continue;
            };
            let key = part.get(..equals)?.trim();
            if key.eq_ignore_ascii_case("sparql") {
                sparql_indices.push(index);
            } else if key.eq_ignore_ascii_case(endpoint_key) {
                endpoint_indices.push(index);
            }
        }
        if sparql_indices.len() != 1 || endpoint_indices.len() > 1 {
            return None;
        }

        let sparql_index = sparql_indices[0];
        let endpoint_index = endpoint_indices.first().copied();
        let query_len = query.map_or(0, str::len);
        let mut new_body = String::with_capacity(body.len() + query_len + endpoint.len() + 32);
        for (index, (start, end)) in parts.iter().enumerate() {
            let part = body.get(*start..*end)?;
            let value = if index == sparql_index {
                query
            } else if Some(index) == endpoint_index {
                Some(endpoint)
            } else {
                None
            };
            match value {
                Some(value) => {
                    let equals = part.find('=')?;
                    new_body.push_str(part.get(..=equals)?);
                    new_body.push_str(&Self::replacing_value(part.get(equals + 1..)?, value));
                }
                None => new_body.push_str(part),
            }
            if index + 1 < parts.len() {
                new_body.push('|');
            }
        }

        if endpoint_index.is_none() {
            // Keep a multi-line template's closing `\n}}` shape: add the new
            // parameter on its own line when the body ends with a newline.
            let trimmed_length = new_body.trim_end_matches(char::is_whitespace).len();
            let trailing = new_body.split_off(trimmed_length);
            if trailing.contains('\n') {
                new_body.push('\n');
            }
            new_body.push('|');
            new_body.push_str(endpoint_key);
            new_body.push('=');
            new_body.push_str(endpoint);
            new_body.push_str(&trailing);
        }

        let mut ret = String::with_capacity(new_body.len() + 4);
        ret.push_str("{{");
        ret.push_str(&new_body);
        ret.push_str("}}");
        Some(ret)
    }

    /// `value` with its leading and trailing whitespace kept and everything
    /// in between replaced by `replacement` (trimmed). Keeps a value that
    /// starts on the line after `=` and ends before the next `|` looking the
    /// same.
    fn replacing_value(value: &str, replacement: &str) -> String {
        let leading_length = value.len() - value.trim_start().len();
        let trailing_start = value.trim_end().len();
        let leading = value.get(..leading_length).unwrap_or_default();
        let trailing = value.get(trailing_start..).unwrap_or_default();
        format!("{leading}{}{trailing}", replacement.trim())
    }

    /// Byte ranges of the top-level `|`-separated segments of `body`, using
    /// the same brace/quote rules as [`Self::new_from_params`].
    fn top_level_segments(body: &str) -> Vec<(usize, usize)> {
        let mut parts = Vec::new();
        let mut curly_braces: i32 = 0;
        let mut quoted = false;
        let mut quote_char = ' ';
        let mut start = 0;
        for (index, character) in body.char_indices() {
            match character {
                '\'' | '"' => {
                    if quoted {
                        if quote_char == character {
                            quoted = false;
                        }
                    } else {
                        quoted = true;
                        quote_char = character;
                    }
                }
                '{' => curly_braces += 1,
                '}' => curly_braces -= 1,
                '|' if curly_braces == 0 && !quoted => {
                    parts.push((start, index));
                    start = index + character.len_utf8();
                }
                _ => {}
            }
        }
        parts.push((start, body.len()));
        parts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fix_values() {
        let mut t = Template {
            params: HashMap::from([("foo".to_string(), "bar{{!}}baz".to_string())]),
        };
        t.fix_values();
        assert_eq!(t.params.get("foo"), Some(&"bar|baz".to_string()));
    }

    #[test]
    fn test_new_from_params_simple() {
        let t = Template::new_from_params("param1=value1|param2=value2").unwrap();
        assert_eq!(t.params.get("param1"), Some(&"value1".to_string()));
        assert_eq!(t.params.get("param2"), Some(&"value2".to_string()));
    }

    #[test]
    fn test_new_from_params_with_spaces() {
        let t = Template::new_from_params("  param1  =  value1  |  param2  =  value2  ").unwrap();
        assert_eq!(t.params.get("param1"), Some(&"value1".to_string()));
        assert_eq!(t.params.get("param2"), Some(&"value2".to_string()));
    }

    #[test]
    fn test_new_from_params_nested_curly_braces() {
        let t = Template::new_from_params("param1={{template|value}}|param2=value2").unwrap();
        assert_eq!(
            t.params.get("param1"),
            Some(&"{{template|value}}".to_string())
        );
        assert_eq!(t.params.get("param2"), Some(&"value2".to_string()));
    }

    #[test]
    fn test_new_from_params_quoted_pipe() {
        let t = Template::new_from_params("param1=\"value|with|pipes\"|param2=value2").unwrap();
        assert_eq!(
            t.params.get("param1"),
            Some(&"\"value|with|pipes\"".to_string())
        );
        assert_eq!(t.params.get("param2"), Some(&"value2".to_string()));
    }

    #[test]
    fn test_new_from_params_single_quoted_pipe() {
        let t = Template::new_from_params("param1='value|with|pipes'|param2=value2").unwrap();
        assert_eq!(
            t.params.get("param1"),
            Some(&"'value|with|pipes'".to_string())
        );
        assert_eq!(t.params.get("param2"), Some(&"value2".to_string()));
    }

    #[test]
    fn test_new_from_params_unclosed_quote() {
        let result = Template::new_from_params("param1=\"unclosed");
        assert!(result.is_err());
    }

    #[test]
    fn test_new_from_params_empty() {
        let t = Template::new_from_params("").unwrap();
        assert_eq!(t.params.len(), 0);
    }

    #[test]
    fn test_new_from_params_no_equals() {
        let t = Template::new_from_params("value1|value2|param1=value3").unwrap();
        // Parameters without '=' are ignored in the filter_map
        assert_eq!(t.params.len(), 1);
        assert_eq!(t.params.get("param1"), Some(&"value3".to_string()));
    }

    #[test]
    fn test_new_from_params_complex_nested() {
        let t = Template::new_from_params(
            "p1={{cite web|url=http://example.com|title=Test}}|p2=simple",
        )
        .unwrap();
        assert_eq!(
            t.params.get("p1"),
            Some(&"{{cite web|url=http://example.com|title=Test}}".to_string())
        );
        assert_eq!(t.params.get("p2"), Some(&"simple".to_string()));
    }

    #[test]
    fn test_fix_values_multiple_replacements() {
        let mut t = Template {
            params: HashMap::from([
                ("p1".to_string(), "a{{!}}b{{!}}c".to_string()),
                ("p2".to_string(), "no replacement".to_string()),
                ("p3".to_string(), "{{!}}start".to_string()),
            ]),
        };
        t.fix_values();
        assert_eq!(t.params.get("p1"), Some(&"a|b|c".to_string()));
        assert_eq!(t.params.get("p2"), Some(&"no replacement".to_string()));
        assert_eq!(t.params.get("p3"), Some(&"|start".to_string()));
    }

    // --- get_value (case-insensitive lookup) ---

    #[test]
    fn test_get_value_exact_case() {
        let t = Template::new_from_params("sort=P31|links=ALL").unwrap();
        assert_eq!(t.get_value("sort"), Some("P31".to_string()));
        assert_eq!(t.get_value("links"), Some("ALL".to_string()));
    }

    #[test]
    fn test_get_value_case_insensitive() {
        let t = Template::new_from_params("Sort=P31|LINKS=all").unwrap();
        assert_eq!(t.get_value("sort"), Some("P31".to_string()));
        assert_eq!(t.get_value("links"), Some("all".to_string()));
        assert_eq!(t.get_value("SORT"), Some("P31".to_string()));
    }

    #[test]
    fn test_get_value_missing_key() {
        let t = Template::new_from_params("sort=P31").unwrap();
        assert_eq!(t.get_value("missing"), None);
    }

    #[test]
    fn test_get_value_empty_template() {
        let t = Template::new_from_params("").unwrap();
        assert_eq!(t.get_value("anything"), None);
    }

    #[test]
    fn test_params_getter() {
        let t = Template::new_from_params("a=1|b=2").unwrap();
        assert_eq!(t.params().len(), 2);
        assert_eq!(t.params().get("a"), Some(&"1".to_string()));
    }

    #[test]
    fn test_new_from_params_value_with_equals() {
        // Values containing '=' should use the first '=' as the separator
        let t = Template::new_from_params("url=http://example.com?a=1&b=2").unwrap();
        assert_eq!(
            t.params.get("url"),
            Some(&"http://example.com?a=1&b=2".to_string())
        );
    }

    #[test]
    fn test_new_from_params_duplicate_keys() {
        // HashMap semantics: last one wins
        let t = Template::new_from_params("key=first|key=second").unwrap();
        // Due to HashMap collect, either value could win, but typically last
        assert!(t.params.contains_key("key"));
    }

    // --- with_sparql_and_endpoint ---

    #[test]
    fn test_migration_replaces_query_and_adds_endpoint() {
        let text = "{{Wikidata list\n|sparql=SELECT ?item { ?item wdt:P31 wd:Q5 }\n|columns=label:name\n}}";
        let query = "SELECT ?item WHERE { ?item wdt:P31 wd:Q5 }";
        let result =
            Template::with_sparql_and_endpoint(text, Some(query), "sparql_endpoint", "wdqs-v2")
                .unwrap();
        assert_eq!(
            result,
            "{{Wikidata list\n|sparql=SELECT ?item WHERE { ?item wdt:P31 wd:Q5 }\n|columns=label:name\n|sparql_endpoint=wdqs-v2\n}}"
        );
    }

    #[test]
    fn test_migration_can_keep_the_query() {
        let text = "{{Wikidata list\n|sparql=SELECT ?item { ?item wdt:P31{{!}}wdt:P279 wd:Q5 }\n|columns=item\n}}";
        let result =
            Template::with_sparql_and_endpoint(text, None, "sparql_endpoint", "wdqs-v2").unwrap();
        assert_eq!(
            result,
            "{{Wikidata list\n|sparql=SELECT ?item { ?item wdt:P31{{!}}wdt:P279 wd:Q5 }\n|columns=item\n|sparql_endpoint=wdqs-v2\n}}"
        );
    }

    #[test]
    fn test_migration_replaces_existing_endpoint() {
        let text = "{{Wikidata list|sparql=OLD|sparql_endpoint=|columns=item}}";
        let result =
            Template::with_sparql_and_endpoint(text, Some("NEW"), "sparql_endpoint", "qlever")
                .unwrap();
        assert_eq!(
            result,
            "{{Wikidata list|sparql=NEW|sparql_endpoint=qlever|columns=item}}"
        );
    }

    #[test]
    fn test_migration_preserves_single_line_layout() {
        let text = "{{Wikidata list|sparql=OLD|columns=item}}";
        let result =
            Template::with_sparql_and_endpoint(text, Some("NEW"), "sparql_endpoint", "qlever")
                .unwrap();
        assert_eq!(
            result,
            "{{Wikidata list|sparql=NEW|columns=item|sparql_endpoint=qlever}}"
        );
    }

    #[test]
    fn test_migration_is_case_insensitive_about_the_query_parameter() {
        let text = "{{Wikidata list|SPARQL=OLD|columns=item}}";
        let result =
            Template::with_sparql_and_endpoint(text, Some("NEW"), "sparql_endpoint", "qlever")
                .unwrap();
        assert!(result.contains("|SPARQL=NEW|"));
        assert!(result.ends_with("|sparql_endpoint=qlever}}"));
    }

    #[test]
    fn test_migration_keeps_nested_and_quoted_pipes() {
        let text = "{{Wikidata list|sparql=OLD|row_template={{T|a|b}}|header=\"x|y\"}}";
        let result =
            Template::with_sparql_and_endpoint(text, Some("NEW"), "sparql_endpoint", "qlever")
                .unwrap();
        assert_eq!(
            result,
            "{{Wikidata list|sparql=NEW|row_template={{T|a|b}}|header=\"x|y\"|sparql_endpoint=qlever}}"
        );
    }

    #[test]
    fn test_migration_requires_exactly_one_sparql_parameter() {
        let no_sparql = "{{Wikidata list|columns=item}}";
        assert!(
            Template::with_sparql_and_endpoint(no_sparql, Some("NEW"), "sparql_endpoint", "q")
                .is_none()
        );
        let duplicate_sparql = "{{Wikidata list|sparql=A|sparql=B|columns=item}}";
        assert!(
            Template::with_sparql_and_endpoint(
                duplicate_sparql,
                Some("NEW"),
                "sparql_endpoint",
                "q"
            )
            .is_none()
        );
        let duplicate_endpoint = "{{Wikidata list|sparql=A|sparql_endpoint=a|sparql_endpoint=b}}";
        assert!(
            Template::with_sparql_and_endpoint(
                duplicate_endpoint,
                Some("NEW"),
                "sparql_endpoint",
                "q"
            )
            .is_none()
        );
    }

    #[test]
    fn test_migration_rejects_text_without_outer_braces() {
        assert!(
            Template::with_sparql_and_endpoint(
                "Wikidata list|sparql=A",
                Some("NEW"),
                "sparql_endpoint",
                "q"
            )
            .is_none()
        );
    }

    #[test]
    fn test_migration_result_parses_back_to_the_new_values() {
        let text = "{{Wikidata list\n|sparql=OLD\n|columns=item\n}}";
        let result =
            Template::with_sparql_and_endpoint(text, Some("NEW ?x"), "sparql_endpoint", "qlever")
                .unwrap();
        let body = result
            .strip_prefix("{{")
            .unwrap()
            .strip_suffix("}}")
            .unwrap();
        let parsed = Template::new_from_params(body).unwrap();
        assert_eq!(parsed.get_value("sparql").as_deref(), Some("NEW ?x"));
        assert_eq!(
            parsed.get_value("sparql_endpoint").as_deref(),
            Some("qlever")
        );
        assert_eq!(parsed.get_value("columns").as_deref(), Some("item"));
    }
}
