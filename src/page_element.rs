//! Wiki page parsing to extract Listeria template blocks.

use crate::listeria_list::ListeriaList;
use crate::listeria_page::ListeriaPage;
use crate::render_tabbed_data::RendererTabbedData;
use crate::render_wikitext::RendererWikitext;
use crate::renderer::Renderer;
use crate::template::Template;
use anyhow::{Result, anyhow};
use regex::Regex;
use regex::RegexBuilder;

/// Marker around the generated block of a start-only list. The block is
/// inserted after the template and replaced on later runs, so the output does
/// not accumulate (page parsing no longer needs an end template).
const LIST_START_MARKER: &str = "<!-- listeria-list-start -->";
const LIST_END_MARKER: &str = "<!-- listeria-list-end -->";

#[derive(Debug, Clone)]
pub struct PageElement {
    before: String,
    template_start: String,
    _inside: String,
    template_end: String,
    after: String,
    list: ListeriaList,
    is_just_text: bool,
    wrote_tabbed_data: bool,
    /// Whether a pending QLever migration was written into `template_start`.
    migration_applied: bool,
}

impl PageElement {
    fn extract_text_segment(text: &str, start: usize, end: usize) -> Option<String> {
        // Regex match offsets are always UTF-8 char boundaries, but use `get`
        // defensively so that unexpected inputs return None instead of panicking.
        text.get(start..end).map(str::to_owned)
    }

    fn extract_template_text(
        text: &str,
        match_start: &regex::Match<'_>,
        template_start_end_bytes: usize,
    ) -> Option<String> {
        Self::extract_text_segment(text, match_start.end(), template_start_end_bytes - 2)
    }

    fn create_template_from_text(template_text: &str) -> Option<Template> {
        Template::new_from_params(template_text).ok()
    }

    fn extract_inside_text(
        text: &str,
        single_template: bool,
        template_start_end_bytes: usize,
        match_end: &regex::Match<'_>,
    ) -> Option<String> {
        if single_template {
            Some(String::new())
        } else {
            Self::extract_text_segment(text, template_start_end_bytes, match_end.start())
        }
    }

    fn extract_template_end_text(
        text: &str,
        single_template: bool,
        match_end: &regex::Match<'_>,
    ) -> Option<String> {
        if single_template {
            Some(String::new())
        } else {
            Self::extract_text_segment(text, match_end.start(), match_end.end())
        }
    }

    fn build_page_element(
        text: &str,
        match_start: regex::Match<'_>,
        match_end: regex::Match<'_>,
        template_start_end_bytes: usize,
        single_template: bool,
        template: Template,
        page: &ListeriaPage,
    ) -> Option<Self> {
        Some(Self {
            before: Self::extract_text_segment(text, 0, match_start.start())?,
            template_start: Self::extract_text_segment(
                text,
                match_start.start(),
                template_start_end_bytes,
            )?,
            _inside: Self::extract_inside_text(
                text,
                single_template,
                template_start_end_bytes,
                &match_end,
            )?,
            template_end: Self::extract_template_end_text(text, single_template, &match_end)?,
            after: if single_template {
                Self::extract_text_segment(text, template_start_end_bytes, text.len())?
            } else {
                Self::extract_text_segment(text, match_end.end(), text.len())?
            },
            list: ListeriaList::new(template, page.page_params()).ok()?,
            is_just_text: false,
            wrote_tabbed_data: false,
            migration_applied: false,
        })
    }

    pub fn new_from_text(text: &str, page: &ListeriaPage) -> Option<Self> {
        let (seperator_start, seperator_end) = Self::get_start_stop_separators(page)?;

        let (match_start, match_end, single_template) =
            match Self::matches_from_separators(&seperator_start, text, &seperator_end) {
                Ok(value) => value,
                Err(value) => return value,
            };

        let remaining =
            Self::new_from_text_remaining(single_template, text, match_start, match_end)?;
        let template_start_end_bytes = Self::get_template_end(&remaining)? + match_start.end();

        let template_text =
            Self::extract_template_text(text, &match_start, template_start_end_bytes)?;
        let template = Self::create_template_from_text(&template_text)?;

        Self::build_page_element(
            text,
            match_start,
            match_end,
            template_start_end_bytes,
            single_template,
            template,
            page,
        )
    }

    pub fn new_just_text(text: &str, page: &ListeriaPage) -> Result<Self> {
        let template = Template::default();
        Ok(Self {
            before: text.to_string(),
            template_start: String::new(),
            _inside: String::new(),
            template_end: String::new(),
            after: String::new(),
            list: ListeriaList::new(template, page.page_params())?,
            is_just_text: true,
            wrote_tabbed_data: false,
            migration_applied: false,
        })
    }

    pub fn get_and_clean_after(&mut self) -> String {
        if self.is_just_text || !self.template_end.is_empty() {
            return std::mem::take(&mut self.after);
        }
        // Start-only list: the rest of the page follows its generated block,
        // so keep it here (to preserve trailing content and to replace the
        // block on the next run) and stop splitting the page into elements.
        String::new()
    }

    pub async fn new_inside(&mut self) -> Result<String> {
        if self.is_just_text {
            return Ok(String::new());
        }
        let mut renderer = RendererWikitext::new();
        renderer.render(&self.list).await
    }

    pub async fn as_wikitext(&mut self) -> Result<String> {
        if self.is_just_text {
            return Ok(self.before.clone());
        }
        let new_inside = self.new_inside().await?;
        if self.template_end.is_empty() {
            // Start-only list: keep the generated block marked so a later run
            // can replace it instead of appending a duplicate.
            let block = Self::marked_block(&new_inside);
            let after = Self::replace_marked_block(&self.after, &block);
            return Ok(format!("{}{}\n{}", self.before, self.template_start, after));
        }
        Ok(format!(
            "{}{}\n{}\n{}{}",
            self.before, self.template_start, new_inside, self.template_end, self.after
        ))
    }

    fn marked_block(content: &str) -> String {
        format!("{LIST_START_MARKER}\n{content}\n{LIST_END_MARKER}")
    }

    /// Replaces the marked block in `after`, or prepends one if it is not
    /// there yet, preserving everything around it.
    fn replace_marked_block(after: &str, block: &str) -> String {
        if let Some(start) = after.find(LIST_START_MARKER)
            && let Some(end_offset) = after[start..].find(LIST_END_MARKER)
        {
            let end = start + end_offset + LIST_END_MARKER.len();
            return format!("{}{}{}", &after[..start], block, &after[end..]);
        }
        if after.is_empty() {
            block.to_string()
        } else {
            format!("{block}\n{after}")
        }
    }

    pub async fn process(&mut self) -> Result<()> {
        if self.is_just_text {
            return Ok(());
        }
        self.list.process().await?;
        self.apply_qlever_migration();
        self.write_tabbed_data().await
    }

    /// Writes a migration decided by [`ListeriaList::run_query`] into this
    /// element's template: the `sparql_endpoint=` parameter and, if the query
    /// had to be rewritten, the rewritten query. Only called after the list processed successfully, so a
    /// failed page is never rewritten.
    fn apply_qlever_migration(&mut self) {
        let Some(migration) = self.list.migration().cloned() else {
            return;
        };
        match Template::with_sparql_and_endpoint(
            &self.template_start,
            migration.template_query.as_deref(),
            "sparql_endpoint",
            &migration.endpoint_name,
        ) {
            Some(template_start) => {
                self.template_start = template_start;
                self.migration_applied = true;
            }
            None => log::warn!(
                "Could not write the QLever endpoint into the template on {}/{}",
                self.list.page_params().wiki(),
                self.list.page_params().page()
            ),
        }
    }

    /// The SPARQL server this element's list used, and a note for the
    /// `sparql_server` table; `None` for text-only elements or when the query
    /// never produced a result.
    pub fn sparql_server_decision(&self) -> Option<(String, String)> {
        if self.is_just_text {
            return None;
        }
        self.list.sparql_server_decision(self.migration_applied)
    }

    /// Saves this list's data as tabular JSON in the Commons `Data:` namespace
    /// when the template has `tabbed_data=` (issue #96).
    async fn write_tabbed_data(&mut self) -> Result<()> {
        if !self.list.template_params().tabbed_data() || self.list.page_params().simulate() {
            return Ok(());
        }
        let Some(commons_api) = self
            .list
            .page_params()
            .config()
            .get_wbapi("commons")
            .cloned()
        else {
            return Err(anyhow!(
                "tabbed_data= needs an 'apis.commons' entry in the config"
            ));
        };
        let mut renderer = RendererTabbedData::new();
        let document = renderer.render(&self.list).await?;
        let json: serde_json::Value = serde_json::from_str(&document)?;
        renderer
            .write_tabbed_data(json, commons_api.as_ref(), &self.list)
            .await?;
        self.wrote_tabbed_data = true;
        Ok(())
    }

    /// Whether this element wrote a data page during processing.
    #[must_use]
    pub const fn wrote_tabbed_data(&self) -> bool {
        self.wrote_tabbed_data
    }

    #[must_use]
    pub const fn is_just_text(&self) -> bool {
        self.is_just_text
    }

    #[must_use]
    pub const fn freq(&self) -> u64 {
        self.list.template_params().freq()
    }

    const fn get_template_end(text: &str) -> Option<usize> {
        let mut pos: usize = 0;
        let mut curly_braces_open: usize = 2;
        let tv = text.as_bytes();
        while pos < tv.len() && curly_braces_open > 0 {
            match tv[pos] as char {
                '{' => curly_braces_open += 1,
                '}' => curly_braces_open -= 1,
                _ => {}
            }
            pos += 1;
        }
        if curly_braces_open == 0 {
            Some(pos)
        } else {
            None
        }
    }

    fn get_start_stop_separators(page: &ListeriaPage) -> Option<(Regex, Regex)> {
        let start_template = page
            .config()
            .get_local_template_title_start(page.wiki())
            .ok()?;
        let end_template = page
            .config()
            .get_local_template_title_end(page.wiki())
            .ok()?;
        let mut pattern_string_start = page.config().pattern_string_start().to_string();
        pattern_string_start.push_str(&start_template.replace(' ', "[ _]"));
        //+ r#")\s*\|"#; // New version
        pattern_string_start.push_str(r#"[^\|]*)"#);
        let mut pattern_string_end = page.config().pattern_string_end().to_string();
        pattern_string_end.push_str(&end_template.replace(' ', "[ _]"));
        pattern_string_end.push_str(r#")(\s*\}\})"#);
        let seperator_start: Regex = RegexBuilder::new(&pattern_string_start)
            .multi_line(true)
            .dot_matches_new_line(true)
            .case_insensitive(true)
            .build()
            .ok()?;
        let seperator_end: Regex = RegexBuilder::new(&pattern_string_end)
            .multi_line(true)
            .dot_matches_new_line(true)
            .case_insensitive(true)
            .build()
            .ok()?;
        Some((seperator_start, seperator_end))
    }

    #[allow(clippy::result_large_err)]
    fn matches_from_separators<'a>(
        seperator_start: &Regex,
        text: &'a str,
        seperator_end: &Regex,
    ) -> Result<(regex::Match<'a>, regex::Match<'a>, bool), Option<PageElement>> {
        let match_start = seperator_start.find(text).ok_or(None)?;
        let (match_end, single_template) = seperator_end
            .find_at(text, match_start.start())
            .map_or((match_start, true), |m| (m, false));
        Ok((match_start, match_end, single_template))
    }

    fn new_from_text_remaining(
        single_template: bool,
        text: &str,
        match_start: regex::Match<'_>,
        match_end: regex::Match<'_>,
    ) -> Option<String> {
        if single_template {
            text.get(match_start.end()..).map(str::to_owned)
        } else {
            if match_end.start() < match_start.end() {
                return None;
            }
            text.get(match_start.end()..match_end.start())
                .map(str::to_owned)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_replace_marked_block_replaces_existing() {
        let old = format!("before\n{LIST_START_MARKER}\nold\n{LIST_END_MARKER}\nafter");
        let new = PageElement::marked_block("new");
        let result = PageElement::replace_marked_block(&old, &new);
        assert_eq!(
            result,
            "before\n<!-- listeria-list-start -->\nnew\n<!-- listeria-list-end -->\nafter"
        );
    }

    #[test]
    fn test_replace_marked_block_prepends_without_markers() {
        let block = PageElement::marked_block("new");
        let result = PageElement::replace_marked_block("\n[[Category:Foo]]", &block);
        assert!(result.starts_with("<!-- listeria-list-start -->"));
        assert!(result.ends_with("[[Category:Foo]]"), "{result}");
    }

    #[test]
    fn test_replace_marked_block_empty_after() {
        let block = PageElement::marked_block("new");
        assert_eq!(PageElement::replace_marked_block("", &block), block);
    }

    #[test]
    fn test_get_template_end_simple() {
        let text = "param1|param2}}".to_string();
        let result = PageElement::get_template_end(&text);
        assert_eq!(result, Some(15));
    }

    #[test]
    fn test_get_template_end_nested_single() {
        let text = "param1|{{nested}}|param2}}".to_string();
        let result = PageElement::get_template_end(&text);
        assert_eq!(result, Some(26));
    }

    #[test]
    fn test_get_template_end_nested_multiple() {
        let text = "param1|{{nested1|{{nested2}}}}|param2}}".to_string();
        let result = PageElement::get_template_end(&text);
        assert_eq!(result, Some(39));
    }

    #[test]
    fn test_get_template_end_deep_nesting() {
        let text = "a|{{b|{{c|{{d}}}}}}|e}}".to_string();
        let result = PageElement::get_template_end(&text);
        assert_eq!(result, Some(23));
    }

    #[test]
    fn test_get_template_end_unbalanced_missing_close() {
        let text = "param1|{{nested|param2".to_string();
        let result = PageElement::get_template_end(&text);
        assert_eq!(result, None);
    }

    #[test]
    fn test_get_template_end_unbalanced_extra_open() {
        let text = "param1|{{{extra}}".to_string();
        let result = PageElement::get_template_end(&text);
        assert_eq!(result, None);
    }

    #[test]
    fn test_get_template_end_empty() {
        let text = "}}".to_string();
        let result = PageElement::get_template_end(&text);
        assert_eq!(result, Some(2));
    }

    #[test]
    fn test_get_template_end_complex_with_pipes() {
        let text =
            "sparql=SELECT ?item WHERE { ?item wdt:P31 wd:Q5 }|columns=label,P31}}".to_string();
        let result = PageElement::get_template_end(&text);
        assert_eq!(result, Some(69));
    }

    #[test]
    fn test_get_template_end_with_triple_braces() {
        let text = "param|{{{variable}}}}}".to_string();
        let result = PageElement::get_template_end(&text);
        assert_eq!(result, Some(22));
    }

    #[test]
    fn test_get_template_end_consecutive_opens_and_closes() {
        let text = "a|{{{{b}}}}|c}}".to_string();
        let result = PageElement::get_template_end(&text);
        assert_eq!(result, Some(15));
    }

    #[test]
    fn test_new_from_text_remaining_single_template() {
        let text = "Some text {{template|param1|param2}} more text";
        let match_start = regex::Regex::new(r"\{\{template")
            .unwrap()
            .find(text)
            .unwrap();
        let match_end = match_start; // Single template uses same match

        let result = PageElement::new_from_text_remaining(true, text, match_start, match_end);
        assert_eq!(result, Some("|param1|param2}} more text".to_string()));
    }

    #[test]
    fn test_new_from_text_remaining_paired_template() {
        let text = "{{start|params}}content here{{end}}";
        let match_start = regex::Regex::new(r"\{\{start").unwrap().find(text).unwrap();
        let match_end = regex::Regex::new(r"\{\{end").unwrap().find(text).unwrap();

        let result = PageElement::new_from_text_remaining(false, text, match_start, match_end);
        assert_eq!(result, Some("|params}}content here".to_string()));
    }

    #[test]
    fn test_new_from_text_remaining_invalid_order() {
        let text = "{{end}}content{{start}}";
        let match_start = regex::Regex::new(r"\{\{start").unwrap().find(text).unwrap();
        let match_end = regex::Regex::new(r"\{\{end").unwrap().find(text).unwrap();

        let result = PageElement::new_from_text_remaining(false, text, match_start, match_end);
        assert_eq!(result, None); // End comes before start
    }

    #[test]
    fn test_new_from_text_remaining_empty_between() {
        let text = "{{start}}{{end}}";
        let match_start = regex::Regex::new(r"\{\{start").unwrap().find(text).unwrap();
        let match_end = regex::Regex::new(r"\{\{end").unwrap().find(text).unwrap();

        let result = PageElement::new_from_text_remaining(false, text, match_start, match_end);
        assert_eq!(result, Some("}}".to_string()));
    }

    #[test]
    fn test_new_from_text_remaining_unicode() {
        let text = "{{template|param=日本語}}{{end}}";
        let match_start = regex::Regex::new(r"\{\{template")
            .unwrap()
            .find(text)
            .unwrap();
        let match_end = regex::Regex::new(r"\{\{end").unwrap().find(text).unwrap();

        let result = PageElement::new_from_text_remaining(false, text, match_start, match_end);
        assert!(result.is_some());
        assert!(result.unwrap().contains("日本語"));
    }

    #[test]
    fn test_new_from_text_remaining_multiline() {
        let text = "{{start|p1=value1\n|p2=value2}}\ncontent\n{{end}}";
        let match_start = regex::Regex::new(r"\{\{start").unwrap().find(text).unwrap();
        let match_end = regex::Regex::new(r"\{\{end").unwrap().find(text).unwrap();

        let result = PageElement::new_from_text_remaining(false, text, match_start, match_end);
        assert!(result.is_some());
        assert!(result.unwrap().contains("content"));
    }

    #[test]
    fn test_matches_from_separators_both_found() {
        let text = "prefix {{Wikidata list|sparql=SELECT}} content {{Wikidata list end}} suffix";
        let sep_start = RegexBuilder::new(r"\{\{Wikidata[ _]list")
            .case_insensitive(true)
            .build()
            .unwrap();
        let sep_end = RegexBuilder::new(r"\{\{Wikidata[ _]list[ _]end")
            .case_insensitive(true)
            .build()
            .unwrap();

        let result = PageElement::matches_from_separators(&sep_start, text, &sep_end);
        assert!(result.is_ok());
        let (match_start, match_end, single) = result.unwrap();
        assert_eq!(match_start.start(), 7);
        assert_eq!(match_end.start(), 47);
        assert!(!single);
    }

    #[test]
    fn test_matches_from_separators_no_start() {
        let text = "just some text without templates";
        let sep_start = RegexBuilder::new(r"\{\{Wikidata[ _]list")
            .case_insensitive(true)
            .build()
            .unwrap();
        let sep_end = RegexBuilder::new(r"\{\{Wikidata[ _]list[ _]end")
            .case_insensitive(true)
            .build()
            .unwrap();

        let result = PageElement::matches_from_separators(&sep_start, text, &sep_end);
        assert!(result.is_err());
        assert!(result.unwrap_err().is_none());
    }

    #[test]
    fn test_matches_from_separators_single_template() {
        let text = "prefix {{Wikidata list|sparql=SELECT}} suffix";
        let sep_start = RegexBuilder::new(r"\{\{Wikidata[ _]list")
            .case_insensitive(true)
            .build()
            .unwrap();
        let sep_end = RegexBuilder::new(r"\{\{Wikidata[ _]list[ _]end")
            .case_insensitive(true)
            .build()
            .unwrap();

        let result = PageElement::matches_from_separators(&sep_start, text, &sep_end);
        assert!(result.is_ok());
        let (match_start, match_end, single) = result.unwrap();
        assert_eq!(match_start.start(), match_end.start());
        assert!(single);
    }

    #[test]
    fn test_matches_from_separators_case_insensitive() {
        let text = "{{WIKIDATA_LIST|params}}content{{wikidata_list_end}}";
        let sep_start = RegexBuilder::new(r"\{\{Wikidata[ _]list")
            .case_insensitive(true)
            .build()
            .unwrap();
        let sep_end = RegexBuilder::new(r"\{\{Wikidata[ _]list[ _]end")
            .case_insensitive(true)
            .build()
            .unwrap();

        let result = PageElement::matches_from_separators(&sep_start, text, &sep_end);
        assert!(result.is_ok());
        let (_, _, single) = result.unwrap();
        assert!(!single);
    }

    #[test]
    fn test_matches_from_separators_space_vs_underscore() {
        let text = "{{Wikidata_list|params}}content{{Wikidata list end}}";
        let sep_start = RegexBuilder::new(r"\{\{Wikidata[ _]list")
            .case_insensitive(true)
            .build()
            .unwrap();
        let sep_end = RegexBuilder::new(r"\{\{Wikidata[ _]list[ _]end")
            .case_insensitive(true)
            .build()
            .unwrap();

        let result = PageElement::matches_from_separators(&sep_start, text, &sep_end);
        assert!(result.is_ok());
    }

    #[test]
    fn test_matches_from_separators_missing_end_is_single_template() {
        // When the end template is absent, single_template should be true.
        let text = "prefix {{Wikidata list|sparql=SELECT}} content without end";
        let sep_start = RegexBuilder::new(r"\{\{Wikidata[ _]list")
            .case_insensitive(true)
            .build()
            .unwrap();
        let sep_end = RegexBuilder::new(r"\{\{Wikidata[ _]list[ _]end")
            .case_insensitive(true)
            .build()
            .unwrap();

        let result = PageElement::matches_from_separators(&sep_start, text, &sep_end);
        assert!(result.is_ok());
        let (_, _, single) = result.unwrap();
        assert!(
            single,
            "missing end template must produce single_template=true"
        );
    }
}
