//! Table rows containing cells with formatted data.

use crate::{
    render_context::RenderContext, result_cell::ResultCell, result_cell_part::ResultCellPart,
};
use futures::future::join_all;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::LazyLock;
use wikimisc::{
    entity_id::EntityId,
    sparql_table_vec::SparqlTableVec,
    wikibase::{Snak, SnakDataType, entity::EntityTrait},
};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ResultRow {
    entity_id: String,
    cells: Vec<ResultCell>,
    section: usize,
    sortkey: String,
    keep: bool,
}

impl ResultRow {
    pub fn new(entity_id: &str) -> Self {
        Self {
            entity_id: entity_id.to_owned(),
            ..Default::default()
        }
    }

    pub const fn set_keep(&mut self, keep: bool) {
        self.keep = keep;
    }

    pub const fn keep(&self) -> bool {
        self.keep
    }

    pub fn entity_id(&self) -> &str {
        &self.entity_id
    }

    pub const fn cells(&self) -> &Vec<ResultCell> {
        &self.cells
    }

    pub const fn cells_mut(&mut self) -> &mut Vec<ResultCell> {
        &mut self.cells
    }

    pub const fn section(&self) -> usize {
        self.section
    }

    pub const fn set_section(&mut self, section: usize) {
        self.section = section;
    }

    pub fn sortkey(&self) -> &str {
        &self.sortkey
    }

    pub fn set_cells(&mut self, cells: Vec<ResultCell>) {
        self.cells = cells;
    }

    /// Remove all but the first part of each cell
    pub fn remove_excess_files(&mut self) {
        self.cells.iter_mut().for_each(|cell| {
            if let Some(part) = cell.parts().first() {
                let has_files = matches!(*part.part(), ResultCellPart::File(_));
                if has_files {
                    let first_part = part.clone();
                    cell.set_parts(vec![first_part]);
                }
            }
        });
    }

    /// Remove shadow files from cells
    pub fn remove_shadow_files(&mut self, shadow_files: &HashSet<String>) {
        for cell in self.cells.iter_mut() {
            cell.parts_mut()
                .retain(|part_with_reference| match part_with_reference.part() {
                    ResultCellPart::File(file) => !shadow_files.contains(file),
                    _ => true,
                });
        }
    }

    pub async fn from_columns(&mut self, list: &impl RenderContext, sparql_table: &SparqlTableVec) {
        // Clone entity_id so futures can borrow it without conflicting with &mut self
        let entity_id = self.entity_id.clone();
        let futures: Vec<_> = list
            .columns()
            .iter()
            .map(|column| ResultCell::new(list, &entity_id, sparql_table, column))
            .collect();
        self.cells = join_all(futures).await;
    }

    pub fn set_sortkey(&mut self, sortkey: String) {
        self.sortkey = sortkey;
    }

    /// Get the sortkey for the label of the entity
    pub async fn get_sortkey_label(&self, list: &impl RenderContext) -> String {
        if list.get_entity(self.entity_id()).await.is_some() {
            list.get_label_with_fallback_lang(self.entity_id(), list.language())
                .await
        } else {
            String::new()
        }
    }

    /// Get the sortkey for the family name of the entity
    pub async fn get_sortkey_family_name(&self, page: &impl RenderContext) -> String {
        static RE_SR_JR: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r", [JS]r\.$").expect("RE_SR_JR does not parse"));
        static RE_BRACES: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"\s+\(.+\)$").expect("RE_BRACES does not parse"));
        static RE_LAST_FIRST: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"^(?P<f>.+) (?P<l>\S+)$").expect("RE_LAST_FIRST does not parse")
        });
        match page.get_entity(&self.entity_id).await {
            Some(entity) => match entity.label_in_locale(page.language()) {
                Some(label) => {
                    let ret = RE_SR_JR.replace_all(label, "");
                    let ret = RE_BRACES.replace_all(&ret, "");
                    let ret = RE_LAST_FIRST.replace_all(&ret, "$l, $f");
                    ret.to_string()
                }
                None => entity.id().to_string(),
            },
            None => "".to_string(),
        }
    }

    fn no_value(datatype: &SnakDataType) -> String {
        match *datatype {
            SnakDataType::Time => "no time",
            SnakDataType::MonolingualText => "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
            _ => "",
        }
        .to_string()
    }

    /// Get the sortkey for a property
    pub async fn get_sortkey_prop(
        &self,
        prop: &str,
        list: &impl RenderContext,
        datatype: &SnakDataType,
    ) -> String {
        let Some(entity) = list.get_entity(&self.entity_id).await else {
            return Self::no_value(datatype);
        };
        // get_filtered_claims already restricts to `prop`, so no extra filter.
        match list.get_filtered_claims(&entity, prop).first() {
            Some(statement) => {
                self.get_sortkey_from_snak(statement.main_snak(), list)
                    .await
            }
            None => Self::no_value(datatype),
        }
    }

    /// Get the sortkey for a sparql value
    pub fn get_sortkey_sparql(&self, variable: &str, list: &impl RenderContext) -> String {
        // `Field` and `file/?…` columns store their variable name upper-cased
        // (see `ColumnType::new`), and `SortMode::SparqlVariable` does the same
        // when parsing `sort=?foo`. Match the two representations so that
        // `sort=?variable` lines up with either kind of column.
        let variable = variable.to_uppercase();
        match list
            .columns()
            .iter()
            .enumerate()
            .find(|(_colnum, col)| col.obj().field_variable() == Some(variable.as_str()))
        {
            Some((colnum, _col)) => match self.cells.get(colnum) {
                Some(cell) => cell.get_sortkey(),
                None => String::new(),
            },
            None => String::new(),
        }
    }

    /// Get the sortkey from a snak
    async fn get_sortkey_from_snak(&self, snak: &Snak, list: &impl RenderContext) -> String {
        match snak.data_value() {
            Some(data_value) => match data_value.value() {
                wikimisc::wikibase::value::Value::Coordinate(c) => format!(
                    "{}/{}/{}",
                    c.latitude(),
                    c.longitude(),
                    c.precision().unwrap_or(0.0)
                ),
                wikimisc::wikibase::value::Value::MonoLingual(m) => {
                    format!("{}:{}", m.language(), m.text())
                }
                wikimisc::wikibase::value::Value::Entity(entity) => {
                    list.get_label_with_fallback_lang(entity.id(), list.language())
                        .await
                }
                wikimisc::wikibase::value::Value::Quantity(q) => format!("{}", q.amount()),
                wikimisc::wikibase::value::Value::StringValue(s) => s.to_owned(),
                wikimisc::wikibase::value::Value::Time(t) => {
                    // Extract the year from the ISO time string for numeric sorting.
                    // Format: +YYYY-MM-DDT... or -YYYY-MM-DDT...
                    ResultCellPart::time_sort_year(t.time())
                        .map(|y| y.to_string())
                        .unwrap_or_default()
                }
                wikimisc::wikibase::value::Value::EntitySchema(v) => v.id().to_owned(),
            },
            None => "".to_string(),
        }
    }

    /// Orders rows by the number of their entity ID (`Q2` before `Q10`); a
    /// row whose ID does not parse counts as 0.
    pub(crate) fn compare_entity_ids(&self, other: &ResultRow) -> Ordering {
        let number = |id: &str| EntityId::parse_lenient(id).map_or(0, EntityId::number);
        number(&self.entity_id).cmp(&number(&other.entity_id))
    }

    /// Compares two sort keys of the same datatype. Multi-key sorting reuses
    /// this for each key, then falls back to the entity ID.
    pub(crate) fn compare_values(a: &str, b: &str, datatype: &SnakDataType) -> Ordering {
        match datatype {
            // Quantity sort keys are amounts and can be fractional ("2327.8"),
            // so compare them as floats; an integer parse would fail on the
            // fraction and lump every decimal value together (issue #182).
            // Keys that do not parse (no value) count as 0, as before.
            SnakDataType::Quantity => {
                let parse = |s: &str| s.parse::<f64>().unwrap_or(0.0);
                parse(a).total_cmp(&parse(b))
            }
            // Time sort keys are numeric years (can be negative for BC dates).
            // Lexicographic comparison of year strings ("33" vs "1900") gives
            // wrong order, so parse as i64 for correct chronological sorting.
            // Non-parseable keys (e.g. "no time" sentinel for missing values)
            // use i64::MAX so they sort after all real dates.
            SnakDataType::Time => {
                let parse_year = |s: &str| s.parse::<i64>().unwrap_or(i64::MAX);
                parse_year(a).cmp(&parse_year(b))
            }
            _ => a.to_lowercase().cmp(&b.to_lowercase()),
        }
    }

    pub fn compare_to(&self, other: &ResultRow, datatype: &SnakDataType) -> Ordering {
        match Self::compare_values(&self.sortkey, &other.sortkey, datatype) {
            Ordering::Equal => self.compare_entity_ids(other),
            ordering => ordering,
        }
    }

    /// Get the cells as tabbed data
    pub async fn as_tabbed_data(&self, list: &impl RenderContext, rownum: usize) -> Value {
        let mut ret = Vec::with_capacity(self.cells.len() + 1);
        ret.push(json!(self.section));
        for (colnum, cell) in self.cells.iter().enumerate() {
            ret.push(cell.as_tabbed_data(list, rownum, colnum).await);
        }
        json!(ret)
    }

    /// Get the cells as template parameters for a row template.
    ///
    /// When `raw_cells` is given, a non-empty raw value that differs from the
    /// rendered one is emitted as `<key>_raw` next to `<key>`, so a template
    /// can use either the formatted or the underlying value (issue #100).
    fn cells_as_wikitext(
        list: &impl RenderContext,
        cells: &[String],
        raw_cells: Option<&[String]>,
    ) -> String {
        let mut params: Vec<String> = Vec::with_capacity(cells.len() * 2);
        for (colnum, cell) in cells.iter().enumerate() {
            let Some(column) = list.column(colnum) else {
                continue;
            };
            let value = cell.trim();
            if value.is_empty() {
                continue;
            }
            params.push(format!("{} = {}", column.obj().as_key(), value));

            let raw = raw_cells
                .and_then(|raw| raw.get(colnum))
                .map(|raw| raw.trim())
                .unwrap_or_default();
            if !raw.is_empty() && raw != value {
                params.push(format!("{}_raw = {}", column.obj().as_key(), raw));
            }
        }
        params.join("\n| ")
    }

    /// Get the row as wikitext
    pub async fn as_wikitext(&self, list: &impl RenderContext, rownum: usize) -> String {
        let futures: Vec<_> = self
            .cells
            .iter()
            .enumerate()
            .map(|(colnum, cell)| cell.as_wikitext(list, rownum, colnum))
            .collect();
        let cells = join_all(futures).await;
        match list.get_row_template() {
            Some(t) => {
                // Issue #100: raw values are opt-in (`raw_values=yes`), so
                // existing templates keep their exact output.
                let raw_cells: Option<Vec<String>> =
                    list.template_params().raw_values().then(|| {
                        self.cells
                            .iter()
                            .map(|cell| cell.as_raw_wikitext(rownum))
                            .collect()
                    });
                format!(
                    "{{{{{}\n| {}\n}}}}",
                    t,
                    Self::cells_as_wikitext(list, &cells, raw_cells.as_deref())
                )
            }
            None => "|".to_string() + &cells.join("\n|"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::result_cell_part::{PartWithReference, ResultCellPart};
    use std::cmp::Ordering;

    // --- ResultRow basic construction and getters ---

    #[test]
    fn test_new_row() {
        let row = ResultRow::new("Q42");
        assert_eq!(row.entity_id(), "Q42");
        assert!(row.cells().is_empty());
        assert_eq!(row.section(), 0);
        assert_eq!(row.sortkey(), "");
        assert!(!row.keep());
    }

    #[test]
    fn test_set_keep() {
        let mut row = ResultRow::new("Q1");
        assert!(!row.keep());
        row.set_keep(true);
        assert!(row.keep());
        row.set_keep(false);
        assert!(!row.keep());
    }

    #[test]
    fn test_set_section() {
        let mut row = ResultRow::new("Q1");
        assert_eq!(row.section(), 0);
        row.set_section(5);
        assert_eq!(row.section(), 5);
    }

    #[test]
    fn test_set_sortkey() {
        let mut row = ResultRow::new("Q1");
        row.set_sortkey("abc".to_string());
        assert_eq!(row.sortkey(), "abc");
    }

    // --- no_value ---

    #[test]
    fn test_no_value_time() {
        assert_eq!(ResultRow::no_value(&SnakDataType::Time), "no time");
    }

    #[test]
    fn test_no_value_monolingual() {
        let result = ResultRow::no_value(&SnakDataType::MonolingualText);
        assert_eq!(result, "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz");
    }

    #[test]
    fn test_no_value_string() {
        assert_eq!(ResultRow::no_value(&SnakDataType::String), "");
    }

    #[test]
    fn test_no_value_quantity() {
        assert_eq!(ResultRow::no_value(&SnakDataType::Quantity), "");
    }

    #[test]
    fn test_no_value_wikibase_item() {
        assert_eq!(ResultRow::no_value(&SnakDataType::WikibaseItem), "");
    }

    // --- compare_entity_ids ---

    #[test]
    fn test_compare_entity_ids_less() {
        let r1 = ResultRow::new("Q1");
        let r2 = ResultRow::new("Q100");
        assert_eq!(r1.compare_entity_ids(&r2), Ordering::Less);
    }

    #[test]
    fn test_compare_entity_ids_greater() {
        let r1 = ResultRow::new("Q500");
        let r2 = ResultRow::new("Q10");
        assert_eq!(r1.compare_entity_ids(&r2), Ordering::Greater);
    }

    #[test]
    fn test_compare_entity_ids_empty_or_invalid_counts_as_zero() {
        let r1 = ResultRow::new("");
        let r2 = ResultRow::new("Q1");
        assert_eq!(r1.compare_entity_ids(&r2), Ordering::Less);
        assert_eq!(
            ResultRow::new("é").compare_entity_ids(&ResultRow::new("")),
            Ordering::Equal
        );
    }

    #[test]
    fn test_compare_entity_ids_equal() {
        let r1 = ResultRow::new("Q42");
        let r2 = ResultRow::new("Q42");
        assert_eq!(r1.compare_entity_ids(&r2), Ordering::Equal);
    }

    // --- compare_to ---

    #[test]
    fn test_compare_to_string_different_keys() {
        let mut r1 = ResultRow::new("Q1");
        r1.set_sortkey("apple".to_string());
        let mut r2 = ResultRow::new("Q2");
        r2.set_sortkey("banana".to_string());
        assert_eq!(r1.compare_to(&r2, &SnakDataType::String), Ordering::Less);
    }

    #[test]
    fn test_compare_to_string_same_keys_falls_back_to_entity_id() {
        let mut r1 = ResultRow::new("Q10");
        r1.set_sortkey("same".to_string());
        let mut r2 = ResultRow::new("Q20");
        r2.set_sortkey("same".to_string());
        assert_eq!(r1.compare_to(&r2, &SnakDataType::String), Ordering::Less);
    }

    #[test]
    fn test_compare_to_quantity() {
        let mut r1 = ResultRow::new("Q1");
        r1.set_sortkey("100".to_string());
        let mut r2 = ResultRow::new("Q2");
        r2.set_sortkey("200".to_string());
        assert_eq!(r1.compare_to(&r2, &SnakDataType::Quantity), Ordering::Less);
    }

    #[test]
    fn test_compare_to_quantity_reverse() {
        let mut r1 = ResultRow::new("Q1");
        r1.set_sortkey("999".to_string());
        let mut r2 = ResultRow::new("Q2");
        r2.set_sortkey("1".to_string());
        assert_eq!(
            r1.compare_to(&r2, &SnakDataType::Quantity),
            Ordering::Greater
        );
    }

    #[test]
    fn test_compare_to_quantity_both_zero_falls_back_to_entity_id() {
        let mut r1 = ResultRow::new("Q5");
        r1.set_sortkey("0".to_string());
        let mut r2 = ResultRow::new("Q10");
        r2.set_sortkey("0".to_string());
        assert_eq!(r1.compare_to(&r2, &SnakDataType::Quantity), Ordering::Less);
    }

    #[test]
    fn test_compare_to_quantity_unparseable_falls_back_to_entity_id() {
        let mut r1 = ResultRow::new("Q1");
        r1.set_sortkey("not_a_number".to_string());
        let mut r2 = ResultRow::new("Q2");
        r2.set_sortkey("also_not".to_string());
        // Both parse to 0, so falls back to entity id comparison
        assert_eq!(r1.compare_to(&r2, &SnakDataType::Quantity), Ordering::Less);
    }

    #[test]
    fn test_compare_to_quantity_decimals() {
        // Issue #182: fractional amounts must sort numerically, not as 0
        let mut r1 = ResultRow::new("Q1");
        r1.set_sortkey("2327.8".to_string());
        let mut r2 = ResultRow::new("Q2");
        r2.set_sortkey("2518.4".to_string());
        assert_eq!(r1.compare_to(&r2, &SnakDataType::Quantity), Ordering::Less);
        assert_eq!(
            r2.compare_to(&r1, &SnakDataType::Quantity),
            Ordering::Greater
        );
    }

    #[test]
    fn test_compare_to_quantity_decimal_vs_integer() {
        let mut r1 = ResultRow::new("Q1");
        r1.set_sortkey("2327.8".to_string());
        let mut r2 = ResultRow::new("Q2");
        r2.set_sortkey("2328".to_string());
        assert_eq!(r1.compare_to(&r2, &SnakDataType::Quantity), Ordering::Less);
    }

    #[test]
    fn test_compare_to_quantity_negative_decimals() {
        let mut r1 = ResultRow::new("Q1");
        r1.set_sortkey("-3.5".to_string());
        let mut r2 = ResultRow::new("Q2");
        r2.set_sortkey("-2".to_string());
        assert_eq!(r1.compare_to(&r2, &SnakDataType::Quantity), Ordering::Less);
    }

    // --- compare_to with Time datatype ---

    #[test]
    fn test_compare_to_time_numeric() {
        // Year 33 < 1900: without numeric comparison, "1900" < "33" lexicographically
        let mut r1 = ResultRow::new("Q1");
        r1.set_sortkey("33".to_string());
        let mut r2 = ResultRow::new("Q2");
        r2.set_sortkey("1900".to_string());
        assert_eq!(r1.compare_to(&r2, &SnakDataType::Time), Ordering::Less);
    }

    #[test]
    fn test_compare_to_time_negative_before_positive() {
        // BC year sorts before AD year
        let mut r1 = ResultRow::new("Q1");
        r1.set_sortkey("-100".to_string());
        let mut r2 = ResultRow::new("Q2");
        r2.set_sortkey("33".to_string());
        assert_eq!(r1.compare_to(&r2, &SnakDataType::Time), Ordering::Less);
    }

    #[test]
    fn test_compare_to_time_no_value_sorts_last() {
        // Items without a birth date should sort after those with one
        let mut r1 = ResultRow::new("Q1");
        r1.set_sortkey("no time".to_string()); // sentinel from no_value()
        let mut r2 = ResultRow::new("Q2");
        r2.set_sortkey("1900".to_string());
        assert_eq!(r1.compare_to(&r2, &SnakDataType::Time), Ordering::Greater);
    }

    // --- case-insensitive string comparison (issue #61) ---

    #[test]
    fn test_compare_to_string_case_insensitive_mixed() {
        // "apple" < "BANANA" alphabetically (a < b), regardless of case
        let mut r1 = ResultRow::new("Q1");
        r1.set_sortkey("apple".to_string());
        let mut r2 = ResultRow::new("Q2");
        r2.set_sortkey("BANANA".to_string());
        assert_eq!(r1.compare_to(&r2, &SnakDataType::String), Ordering::Less);
    }

    #[test]
    fn test_compare_to_string_uppercase_sorts_with_lowercase() {
        // "Zoom" must sort AFTER "alpha" when case-insensitive (z > a).
        // With the old byte-order comparison "Zoom" (Z=90) < "alpha" (a=97),
        // placing uppercase labels before all lowercase ones — the bug.
        let mut r1 = ResultRow::new("Q1");
        r1.set_sortkey("Zoom".to_string());
        let mut r2 = ResultRow::new("Q2");
        r2.set_sortkey("alpha".to_string());
        assert_eq!(r1.compare_to(&r2, &SnakDataType::String), Ordering::Greater);
    }

    #[test]
    fn test_compare_to_string_same_value_different_case_falls_back_to_entity_id() {
        // "Apple" and "apple" are equal case-insensitively → tiebreak by entity ID
        let mut r1 = ResultRow::new("Q1");
        r1.set_sortkey("Apple".to_string());
        let mut r2 = ResultRow::new("Q2");
        r2.set_sortkey("apple".to_string());
        assert_eq!(
            r1.compare_to(&r2, &SnakDataType::String),
            Ordering::Less // Q1 < Q2
        );
    }

    // --- remove_excess_files ---

    fn make_cell_with_parts(parts: Vec<ResultCellPart>) -> ResultCell {
        let pwrs: Vec<PartWithReference> = parts
            .into_iter()
            .map(|p| PartWithReference::new(p, None))
            .collect();
        serde_json::from_value(serde_json::json!({
            "parts": serde_json::to_value(&pwrs).unwrap(),
            "wdedit_class": null,
            "deduplicate_parts": true
        }))
        .unwrap()
    }

    #[test]
    fn test_remove_excess_files_keeps_first_file() {
        let mut row = ResultRow::new("Q1");
        let cell = make_cell_with_parts(vec![
            ResultCellPart::File("a.jpg".to_string()),
            ResultCellPart::File("b.jpg".to_string()),
            ResultCellPart::File("c.jpg".to_string()),
        ]);
        row.set_cells(vec![cell]);
        row.remove_excess_files();
        assert_eq!(row.cells()[0].parts().len(), 1);
        assert_eq!(
            row.cells()[0].parts()[0].part(),
            &ResultCellPart::File("a.jpg".to_string())
        );
    }

    #[test]
    fn test_remove_excess_files_leaves_non_files_alone() {
        let mut row = ResultRow::new("Q1");
        let cell = make_cell_with_parts(vec![
            ResultCellPart::Text("hello".to_string()),
            ResultCellPart::Text("world".to_string()),
        ]);
        row.set_cells(vec![cell]);
        row.remove_excess_files();
        assert_eq!(row.cells()[0].parts().len(), 2);
    }

    #[test]
    fn test_remove_excess_files_empty_cell() {
        let mut row = ResultRow::new("Q1");
        let cell = make_cell_with_parts(vec![]);
        row.set_cells(vec![cell]);
        row.remove_excess_files();
        assert!(row.cells()[0].parts().is_empty());
    }

    // --- remove_shadow_files ---

    #[test]
    fn test_remove_shadow_files_removes_matching() {
        let mut row = ResultRow::new("Q1");
        let cell = make_cell_with_parts(vec![
            ResultCellPart::File("shadow.jpg".to_string()),
            ResultCellPart::File("good.jpg".to_string()),
        ]);
        row.set_cells(vec![cell]);
        let shadow: HashSet<String> = ["shadow.jpg".to_string()].into();
        row.remove_shadow_files(&shadow);
        assert_eq!(row.cells()[0].parts().len(), 1);
        assert_eq!(
            row.cells()[0].parts()[0].part(),
            &ResultCellPart::File("good.jpg".to_string())
        );
    }

    #[test]
    fn test_remove_shadow_files_preserves_non_files() {
        let mut row = ResultRow::new("Q1");
        let cell = make_cell_with_parts(vec![
            ResultCellPart::Text("text".to_string()),
            ResultCellPart::File("shadow.jpg".to_string()),
        ]);
        row.set_cells(vec![cell]);
        let shadow: HashSet<String> = ["shadow.jpg".to_string()].into();
        row.remove_shadow_files(&shadow);
        assert_eq!(row.cells()[0].parts().len(), 1);
        assert_eq!(
            row.cells()[0].parts()[0].part(),
            &ResultCellPart::Text("text".to_string())
        );
    }

    #[test]
    fn test_remove_shadow_files_empty_shadow_set() {
        let mut row = ResultRow::new("Q1");
        let cell = make_cell_with_parts(vec![ResultCellPart::File("keep.jpg".to_string())]);
        row.set_cells(vec![cell]);
        let shadow: HashSet<String> = HashSet::new();
        row.remove_shadow_files(&shadow);
        assert_eq!(row.cells()[0].parts().len(), 1);
    }

    // --- Default trait ---

    #[test]
    fn test_default_row() {
        let row = ResultRow::default();
        assert_eq!(row.entity_id(), "");
        assert!(row.cells().is_empty());
        assert_eq!(row.section(), 0);
        assert_eq!(row.sortkey(), "");
        assert!(!row.keep());
    }

    // --- Clone trait ---

    #[test]
    fn test_clone_row() {
        let mut row = ResultRow::new("Q42");
        row.set_sortkey("key".to_string());
        row.set_section(3);
        row.set_keep(true);
        let cloned = row.clone();
        assert_eq!(cloned.entity_id(), "Q42");
        assert_eq!(cloned.sortkey(), "key");
        assert_eq!(cloned.section(), 3);
        assert!(cloned.keep());
    }

    // --- cells_mut ---

    #[test]
    fn test_cells_mut() {
        let mut row = ResultRow::new("Q1");
        row.set_cells(vec![make_cell_with_parts(vec![ResultCellPart::Number])]);
        assert_eq!(row.cells().len(), 1);
        row.cells_mut().clear();
        assert!(row.cells().is_empty());
    }
}
