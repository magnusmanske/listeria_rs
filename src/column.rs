//! Column definitions for result tables.

use crate::{
    column_type::{ColumnType, FileSource},
    listeria_list::ListeriaList,
};
use regex::Regex;
use std::sync::LazyLock;

#[derive(Debug, Clone)]
pub struct Column {
    obj: ColumnType,
    label: String,
    has_label: bool,
}

impl Column {
    #[must_use]
    pub fn new(s: &str) -> Option<Self> {
        static RE_COLUMN_LABEL: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r#"^\s*(.+?)\s*:\s*(.+?)\s*$"#).expect("RE_COLUMN_LABEL does not parse")
        });
        match RE_COLUMN_LABEL.captures(s) {
            Some(caps) => Some(Self {
                obj: ColumnType::new(caps.get(1)?.as_str()),
                label: caps.get(2)?.as_str().to_string(),
                has_label: !caps.get(2)?.as_str().is_empty(),
            }),
            None => Some(Self {
                obj: ColumnType::new(s.trim()),
                label: s.trim().to_string(),
                has_label: false,
            }),
        }
    }

    #[must_use]
    pub fn label(&self) -> &str {
        &self.label
    }

    #[must_use]
    pub const fn obj(&self) -> &ColumnType {
        &self.obj
    }

    pub async fn generate_label(&mut self, list: &ListeriaList) {
        if self.has_label {
            return;
        }
        match &self.obj {
            ColumnType::Property(prop) => {
                self.label = list.get_label_with_fallback(prop).await;
            }
            ColumnType::PropertyQualifier((prop, qual)) => {
                let prop_label = list.get_label_with_fallback(prop).await;
                let qual_label = list.get_label_with_fallback(qual).await;
                self.label = format!("{prop_label}/{qual_label}");
            }
            ColumnType::PropertyQualifierValue((prop1, _qual, prop2)) => {
                let prop1_label = list.get_label_with_fallback(prop1).await;
                let prop2_label = list.get_label_with_fallback(prop2).await;
                self.label = format!("{prop1_label}/{prop2_label}");
            }
            ColumnType::Sitelink(wiki) => {
                self.label = wiki.clone();
            }
            ColumnType::File(FileSource::Property(prop)) => {
                self.label = list.get_label_with_fallback(prop).await;
            }
            // All other variants keep the label that was parsed from the column spec.
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_column_type_new_number() {
        assert_eq!(ColumnType::new("number"), ColumnType::Number);
        assert_eq!(ColumnType::new("NUMBER"), ColumnType::Number);
        assert_eq!(ColumnType::new("Number"), ColumnType::Number);
    }

    #[test]
    fn test_column_type_new_label() {
        assert_eq!(ColumnType::new("label"), ColumnType::Label);
        assert_eq!(ColumnType::new("LABEL"), ColumnType::Label);
    }

    #[test]
    fn test_column_type_new_description() {
        assert_eq!(
            ColumnType::new("description"),
            ColumnType::Description(Vec::new())
        );
        assert_eq!(
            ColumnType::new("DESCRIPTION"),
            ColumnType::Description(Vec::new())
        );
    }

    #[test]
    fn test_column_type_new_item() {
        assert_eq!(ColumnType::new("item"), ColumnType::Item);
        assert_eq!(ColumnType::new("ITEM"), ColumnType::Item);
    }

    #[test]
    fn test_column_type_new_qid() {
        assert_eq!(ColumnType::new("qid"), ColumnType::Qid);
        assert_eq!(ColumnType::new("QID"), ColumnType::Qid);
    }

    #[test]
    fn test_column_type_new_label_lang() {
        assert_eq!(
            ColumnType::new("label/de"),
            ColumnType::LabelLang("de".to_string())
        );
        assert_eq!(
            ColumnType::new("LABEL/FR"),
            ColumnType::LabelLang("fr".to_string())
        );
        assert_eq!(
            ColumnType::new("Label/en-GB"),
            ColumnType::LabelLang("en-gb".to_string())
        );
    }

    #[test]
    fn test_column_type_new_alias_lang() {
        assert_eq!(
            ColumnType::new("alias/es"),
            ColumnType::AliasLang("es".to_string())
        );
        assert_eq!(
            ColumnType::new("ALIAS/IT"),
            ColumnType::AliasLang("it".to_string())
        );
        assert_eq!(
            ColumnType::new("Alias/zh-Hans"),
            ColumnType::AliasLang("zh-hans".to_string())
        );
    }

    #[test]
    fn test_column_type_new_property() {
        assert_eq!(
            ColumnType::new("P31"),
            ColumnType::Property("P31".to_string())
        );
        assert_eq!(
            ColumnType::new("p123"),
            ColumnType::Property("P123".to_string())
        );
        assert_eq!(
            ColumnType::new("P1"),
            ColumnType::Property("P1".to_string())
        );
    }

    #[test]
    fn test_column_type_new_property_qualifier() {
        assert_eq!(
            ColumnType::new("P31/P580"),
            ColumnType::PropertyQualifier(("P31".to_string(), "P580".to_string()))
        );
        assert_eq!(
            ColumnType::new("p569/p1319"),
            ColumnType::PropertyQualifier(("P569".to_string(), "P1319".to_string()))
        );
        assert_eq!(
            ColumnType::new("P123 / P456"),
            ColumnType::PropertyQualifier(("P123".to_string(), "P456".to_string()))
        );
    }

    #[test]
    fn test_column_type_new_property_qualifier_value() {
        assert_eq!(
            ColumnType::new("P39/Q41582/P580"),
            ColumnType::PropertyQualifierValue((
                "P39".to_string(),
                "Q41582".to_string(),
                "P580".to_string()
            ))
        );
        assert_eq!(
            ColumnType::new("p108/q95/p580"),
            ColumnType::PropertyQualifierValue((
                "P108".to_string(),
                "Q95".to_string(),
                "P580".to_string()
            ))
        );
        assert_eq!(
            ColumnType::new("P1 / Q2 / P3"),
            ColumnType::PropertyQualifierValue((
                "P1".to_string(),
                "Q2".to_string(),
                "P3".to_string()
            ))
        );
    }

    #[test]
    fn test_column_type_new_field() {
        assert_eq!(
            ColumnType::new("?birthDate"),
            ColumnType::Field("BIRTHDATE".to_string())
        );
        assert_eq!(
            ColumnType::new("?name"),
            ColumnType::Field("NAME".to_string())
        );
    }

    #[test]
    fn test_column_type_new_sitelink() {
        assert_eq!(
            ColumnType::new("sitelink/enwiki"),
            ColumnType::Sitelink("enwiki".to_string())
        );
        assert_eq!(
            ColumnType::new("SITELINK/dewiki"),
            ColumnType::Sitelink("dewiki".to_string())
        );
        // With a user-supplied column label parsed by Column::new
        let col = Column::new("sitelink/enwiki:English Wikipedia").unwrap();
        assert_eq!(col.obj(), &ColumnType::Sitelink("enwiki".to_string()));
        assert_eq!(col.label(), "English Wikipedia");
    }

    #[test]
    fn test_column_type_new_file() {
        assert_eq!(
            ColumnType::new("file/P18"),
            ColumnType::File(FileSource::Property("P18".to_string()))
        );
        assert_eq!(
            ColumnType::new("FILE/p18"),
            ColumnType::File(FileSource::Property("P18".to_string()))
        );
        assert_eq!(
            ColumnType::new("file/?image"),
            ColumnType::File(FileSource::Field("IMAGE".to_string()))
        );
        assert_eq!(
            ColumnType::new("file/image"),
            ColumnType::File(FileSource::Field("IMAGE".to_string()))
        );
        let col = Column::new("file/?image:image").unwrap();
        assert_eq!(
            col.obj(),
            &ColumnType::File(FileSource::Field("IMAGE".to_string()))
        );
        assert_eq!(col.label(), "image");
    }

    #[test]
    fn test_column_type_new_bare_variable() {
        // Undocumented but widespread: a SPARQL result variable without the `?`
        // (issue #184).
        assert_eq!(
            ColumnType::new("image"),
            ColumnType::Field("IMAGE".to_string())
        );
        assert_eq!(
            ColumnType::new("IMAGE"),
            ColumnType::Field("IMAGE".to_string())
        );
        assert_eq!(
            ColumnType::new("street_number"),
            ColumnType::Field("STREET_NUMBER".to_string())
        );
        let col = Column::new("image:Image").unwrap();
        assert_eq!(col.obj(), &ColumnType::Field("IMAGE".to_string()));
        assert_eq!(col.label(), "Image");
    }

    #[test]
    fn test_column_type_new_unknown() {
        assert_eq!(ColumnType::new("Q123"), ColumnType::Unknown);
        assert_eq!(ColumnType::new("q123"), ColumnType::Unknown);
        assert_eq!(ColumnType::new(""), ColumnType::Unknown);
        // Not a valid SPARQL variable name
        assert_eq!(ColumnType::new("not a variable"), ColumnType::Unknown);
        assert_eq!(ColumnType::new("some/thing/else"), ColumnType::Unknown);
    }

    #[test]
    fn test_column_type_as_key() {
        assert_eq!(ColumnType::Number.as_key(), "number");
        assert_eq!(ColumnType::Label.as_key(), "label");
        assert_eq!(ColumnType::Description(Vec::new()).as_key(), "desc");
        assert_eq!(ColumnType::Item.as_key(), "item");
        assert_eq!(ColumnType::Qid.as_key(), "qid");
        assert_eq!(
            ColumnType::LabelLang("de".to_string()).as_key(),
            "language:de"
        );
        assert_eq!(ColumnType::AliasLang("fr".to_string()).as_key(), "alias:fr");
        assert_eq!(ColumnType::Property("P31".to_string()).as_key(), "p31");
        assert_eq!(
            ColumnType::PropertyQualifier(("P31".to_string(), "P580".to_string())).as_key(),
            "p31_p580"
        );
        assert_eq!(
            ColumnType::PropertyQualifierValue((
                "P39".to_string(),
                "Q41582".to_string(),
                "P580".to_string()
            ))
            .as_key(),
            "p39_q41582_p580"
        );
        assert_eq!(ColumnType::Field("NAME".to_string()).as_key(), "name");
        assert_eq!(
            ColumnType::File(FileSource::Property("P18".to_string())).as_key(),
            "p18"
        );
        assert_eq!(
            ColumnType::File(FileSource::Field("IMAGE".to_string())).as_key(),
            "image"
        );
        assert_eq!(
            ColumnType::Sitelink("enwiki".to_string()).as_key(),
            "sitelink/enwiki"
        );
        assert_eq!(ColumnType::Unknown.as_key(), "unknown");
    }

    #[test]
    fn test_column_new_without_label() {
        let col = Column::new("P31").unwrap();
        assert_eq!(col.obj(), &ColumnType::Property("P31".to_string()));
        assert_eq!(col.label(), "P31");
        assert!(!col.has_label);
    }

    #[test]
    fn test_column_new_with_label() {
        let col = Column::new("P31:instance of").unwrap();
        assert_eq!(col.obj(), &ColumnType::Property("P31".to_string()));
        assert_eq!(col.label(), "instance of");
        assert!(col.has_label);
    }

    #[test]
    fn test_column_new_with_whitespace() {
        let col = Column::new("  P569  :  date of birth  ").unwrap();
        assert_eq!(col.obj(), &ColumnType::Property("P569".to_string()));
        assert_eq!(col.label(), "date of birth");
        assert!(col.has_label);
    }

    #[test]
    fn test_column_new_label_lang_with_custom_label() {
        let col = Column::new("label/de:Beschreibung").unwrap();
        assert_eq!(col.obj(), &ColumnType::LabelLang("de".to_string()));
        assert_eq!(col.label(), "Beschreibung");
        assert!(col.has_label);
    }

    #[test]
    fn test_column_new_number_without_label() {
        let col = Column::new("number").unwrap();
        assert_eq!(col.obj(), &ColumnType::Number);
        assert_eq!(col.label(), "number");
        assert!(!col.has_label);
    }

    #[test]
    fn test_column_new_description_with_label() {
        let col = Column::new("description:Info").unwrap();
        assert_eq!(col.obj(), &ColumnType::Description(Vec::new()));
        assert_eq!(col.label(), "Info");
        assert!(col.has_label);
    }

    #[test]
    fn test_column_type_new_description_with_single_lang() {
        assert_eq!(
            ColumnType::new("description/de"),
            ColumnType::Description(vec!["de".to_string()])
        );
        assert_eq!(
            ColumnType::new("DESCRIPTION/FR"),
            ColumnType::Description(vec!["fr".to_string()])
        );
        assert_eq!(
            ColumnType::new("Description/en-GB"),
            ColumnType::Description(vec!["en-gb".to_string()])
        );
    }

    #[test]
    fn test_column_type_new_description_with_multiple_langs() {
        assert_eq!(
            ColumnType::new("description/de/en"),
            ColumnType::Description(vec!["de".to_string(), "en".to_string()])
        );
        assert_eq!(
            ColumnType::new("DESCRIPTION/fr/es/it"),
            ColumnType::Description(vec!["fr".to_string(), "es".to_string(), "it".to_string()])
        );
        assert_eq!(
            ColumnType::new("Description/en-GB/de-CH"),
            ColumnType::Description(vec!["en-gb".to_string(), "de-ch".to_string()])
        );
    }

    #[test]
    fn test_column_type_new_description_with_langs_and_spaces() {
        assert_eq!(
            ColumnType::new("description/de/ en/ fr"),
            ColumnType::Description(vec!["de".to_string(), "en".to_string(), "fr".to_string()])
        );
        assert_eq!(
            ColumnType::new("description/  zh  /  ja  "),
            ColumnType::Description(vec!["zh".to_string(), "ja".to_string()])
        );
    }

    #[test]
    fn test_column_type_new_description_with_trailing_slash() {
        assert_eq!(
            ColumnType::new("description/de/en/"),
            ColumnType::Description(vec!["de".to_string(), "en".to_string()])
        );
    }

    #[test]
    fn test_column_type_new_description_with_empty_entries() {
        assert_eq!(
            ColumnType::new("description/de//en"),
            ColumnType::Description(vec!["de".to_string(), "en".to_string()])
        );
    }

    #[test]
    fn test_column_new_description_with_lang_and_label() {
        let col = Column::new("description/de/en:Info").unwrap();
        assert_eq!(
            col.obj(),
            &ColumnType::Description(vec!["de".to_string(), "en".to_string()])
        );
        assert_eq!(col.label(), "Info");
        assert!(col.has_label);
    }

    #[test]
    fn test_column_type_description_as_key_with_langs() {
        assert_eq!(
            ColumnType::Description(vec!["de".to_string()]).as_key(),
            "desc"
        );
        assert_eq!(
            ColumnType::Description(vec!["de".to_string(), "en".to_string()]).as_key(),
            "desc"
        );
    }

    #[test]
    fn test_all_description_formats() {
        // "description" - plain, no label
        let col1 = Column::new("description").unwrap();
        assert_eq!(col1.obj(), &ColumnType::Description(Vec::new()));
        assert_eq!(col1.label(), "description");
        assert!(!col1.has_label);

        // "description:Column heading" - plain with label
        let col2 = Column::new("description:Column heading").unwrap();
        assert_eq!(col2.obj(), &ColumnType::Description(Vec::new()));
        assert_eq!(col2.label(), "Column heading");
        assert!(col2.has_label);

        // "description/de" - single language
        let col3 = Column::new("description/de").unwrap();
        assert_eq!(col3.obj(), &ColumnType::Description(vec!["de".to_string()]));
        assert_eq!(col3.label(), "description/de");
        assert!(!col3.has_label);

        // "description/en/de" - multiple languages
        let col4 = Column::new("description/en/de").unwrap();
        assert_eq!(
            col4.obj(),
            &ColumnType::Description(vec!["en".to_string(), "de".to_string()])
        );
        assert_eq!(col4.label(), "description/en/de");
        assert!(!col4.has_label);

        // "description/en/de:Column heading" - multiple languages with label
        let col5 = Column::new("description/en/de:Column heading").unwrap();
        assert_eq!(
            col5.obj(),
            &ColumnType::Description(vec!["en".to_string(), "de".to_string()])
        );
        assert_eq!(col5.label(), "Column heading");
        assert!(col5.has_label);
    }
}
