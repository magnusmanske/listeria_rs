//! Result sorting.

use crate::coop::ITEMS_PER_YIELD;
use crate::listeria_list::ListeriaList;
use crate::result_row::ResultRow;
use crate::template_params::{SortMode, SortOrder};
use anyhow::{Result, anyhow};
use futures::future::join_all;
use std::cmp::Ordering;
use std::future::Future;
use wikimisc::wikibase::SnakDataType;

impl super::ListProcessor {
    pub async fn process_sort_results(list: &mut ListeriaList) -> Result<()> {
        let modes = list.template_params().sort().to_vec();
        if modes.is_empty() {
            return Ok(());
        }

        list.profile("BEFORE process_sort_results SORTKEYS").await;
        // One key list per sort key, in priority order (`sort=fonction,start`).
        let mut sortkeys: Vec<Vec<String>> = Vec::with_capacity(modes.len());
        let mut datatypes: Vec<SnakDataType> = Vec::with_capacity(modes.len());
        for mode in &modes {
            let (keys, datatype) = match mode {
                SortMode::Label => {
                    list.load_row_entities().await?;
                    (
                        Self::collect_sortkeys(list, |row| row.get_sortkey_label(list)).await,
                        SnakDataType::String,
                    )
                }
                SortMode::FamilyName => (
                    Self::collect_sortkeys(list, |row| row.get_sortkey_family_name(list)).await,
                    SnakDataType::String,
                ),
                SortMode::Property(prop) => {
                    let datatype = list.ecw().get_datatype_for_property(prop).await;
                    (
                        Self::collect_sortkeys(list, |row| {
                            row.get_sortkey_prop(prop, list, &datatype)
                        })
                        .await,
                        datatype,
                    )
                }
                SortMode::SparqlVariable(variable) => (
                    list.results()
                        .iter()
                        .map(|row| row.get_sortkey_sparql(variable, list))
                        .collect(),
                    SnakDataType::String,
                ),
                SortMode::None => continue,
            };
            sortkeys.push(keys);
            datatypes.push(datatype);
        }
        if sortkeys.is_empty() {
            return Ok(());
        }
        list.profile("AFTER process_sort_results SORTKEYS").await;

        let descending = *list.template_params().sort_order() == SortOrder::Descending;
        list.profile("BEFORE process_sort_results_finish sort of items")
            .await;
        Self::apply_multi_sort(list.results_mut(), sortkeys, datatypes, descending).await?;
        list.profile("AFTER process_sort_results_finish sort").await;

        Ok(())
    }

    /// The sort key of every row, built in chunks with a yield between them.
    ///
    /// Building a key reads the entity cache and formats strings, so it is
    /// CPU work with no real await point: one `join_all` over every row would
    /// hold a runtime worker (and the telemetry push) for the whole list.
    async fn collect_sortkeys<'a, F, Fut>(list: &'a ListeriaList, build: F) -> Vec<String>
    where
        F: Fn(&'a ResultRow) -> Fut,
        Fut: Future<Output = String> + 'a,
    {
        let mut sortkeys = Vec::with_capacity(list.results().len());
        for chunk in list.results().chunks(ITEMS_PER_YIELD) {
            sortkeys.extend(join_all(chunk.iter().map(&build)).await);
            tokio::task::yield_now().await;
        }
        sortkeys
    }

    /// Applies one sort key and order to a result set — no list dependency.
    ///
    /// `results` and `sortkeys` must have the same length.
    #[cfg(test)]
    pub(crate) async fn apply_sort(
        results: &mut Vec<ResultRow>,
        sortkeys: Vec<String>,
        descending: bool,
        datatype: SnakDataType,
    ) -> Result<()> {
        Self::apply_multi_sort(results, vec![sortkeys], vec![datatype], descending).await
    }

    /// Sorts by several keys in priority order: each key list must have one
    /// entry per result, and `datatypes` one type per key.
    pub(crate) async fn apply_multi_sort(
        results: &mut Vec<ResultRow>,
        sortkeys: Vec<Vec<String>>,
        datatypes: Vec<SnakDataType>,
        descending: bool,
    ) -> Result<()> {
        let Some(result_count) = sortkeys.first().map(Vec::len) else {
            return Ok(());
        };
        if sortkeys.len() != datatypes.len()
            || sortkeys.iter().any(|keys| keys.len() != result_count)
        {
            return Err(anyhow!("process_sort_results: sortkeys length mismatch"));
        }
        if results.len() != result_count {
            return Err(anyhow!("process_sort_results: sortkeys length mismatch"));
        }

        // Keep the primary key in each row for callers that read it later.
        if let Some(primary) = sortkeys.first() {
            for (row, key) in results.iter_mut().zip(primary.iter()) {
                row.set_sortkey(key.to_owned());
            }
        }

        // Rearrange into one key vector per row so the comparator can walk the
        // keys in priority order without looking anything up.
        let mut row_keys: Vec<Vec<String>> =
            vec![Vec::with_capacity(datatypes.len()); result_count];
        for key_set in sortkeys {
            for (rownum, key) in key_set.into_iter().enumerate() {
                row_keys[rownum].push(key);
            }
        }

        let mut owned = std::mem::take(results);
        owned = tokio::task::spawn_blocking(move || {
            let mut rows: Vec<(ResultRow, Vec<String>)> = owned.into_iter().zip(row_keys).collect();
            rows.sort_by(|(a, a_keys), (b, b_keys)| {
                for (colnum, datatype) in datatypes.iter().enumerate() {
                    let ordering =
                        ResultRow::compare_values(&a_keys[colnum], &b_keys[colnum], datatype);
                    if ordering != Ordering::Equal {
                        return ordering;
                    }
                }
                a.compare_entity_ids(b)
            });
            if descending {
                rows.reverse();
            }
            rows.into_iter().map(|(row, _keys)| row).collect()
        })
        .await
        .map_err(|e| anyhow!("spawn_blocking join error: {e}"))?;
        *results = owned;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    // Tests reference items by full path (`super::super::ListProcessor::…`)
    // and the SnakDataType / ResultRow types imported below, so there's no
    // need to glob-import the enclosing module.
    use crate::result_row::ResultRow;
    use wikimisc::wikibase::SnakDataType;

    fn rows_with_keys(keys: &[&str]) -> Vec<ResultRow> {
        keys.iter()
            .enumerate()
            .map(|(i, k)| {
                let mut r = ResultRow::new(&format!("Q{i}"));
                r.set_sortkey(k.to_string());
                r
            })
            .collect()
    }

    #[tokio::test]
    async fn test_apply_sort_ascending_string() {
        let keys = vec![
            "banana".to_string(),
            "apple".to_string(),
            "cherry".to_string(),
        ];
        let mut results = rows_with_keys(&["banana", "apple", "cherry"]);
        super::super::ListProcessor::apply_sort(&mut results, keys, false, SnakDataType::String)
            .await
            .unwrap();
        assert_eq!(results[0].sortkey(), "apple");
        assert_eq!(results[1].sortkey(), "banana");
        assert_eq!(results[2].sortkey(), "cherry");
    }

    #[tokio::test]
    async fn test_apply_sort_descending_string() {
        let keys = vec![
            "banana".to_string(),
            "apple".to_string(),
            "cherry".to_string(),
        ];
        let mut results = rows_with_keys(&["banana", "apple", "cherry"]);
        super::super::ListProcessor::apply_sort(&mut results, keys, true, SnakDataType::String)
            .await
            .unwrap();
        assert_eq!(results[0].sortkey(), "cherry");
        assert_eq!(results[1].sortkey(), "banana");
        assert_eq!(results[2].sortkey(), "apple");
    }

    #[tokio::test]
    async fn test_apply_sort_length_mismatch_returns_err() {
        let keys = vec!["a".to_string(), "b".to_string()];
        let mut results = rows_with_keys(&["a"]);
        let err = super::super::ListProcessor::apply_sort(
            &mut results,
            keys,
            false,
            SnakDataType::String,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("sortkeys length mismatch"));
    }

    #[tokio::test]
    async fn test_apply_sort_empty() {
        let mut results: Vec<ResultRow> = vec![];
        super::super::ListProcessor::apply_sort(&mut results, vec![], false, SnakDataType::String)
            .await
            .unwrap();
        assert!(results.is_empty());
    }

    #[tokio::test]
    async fn test_apply_sort_quantity_decimals() {
        // Issue #182: fractional amounts ("2327.8") used to fail the integer
        // parse and ended up in arbitrary order at the end of a descending sort.
        let keys: Vec<String> = ["3073", "2327.8", "3143.45", "2518.4"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let mut results = rows_with_keys(&["3073", "2327.8", "3143.45", "2518.4"]);
        super::super::ListProcessor::apply_sort(&mut results, keys, true, SnakDataType::Quantity)
            .await
            .unwrap();
        let sorted: Vec<&str> = results.iter().map(|r| r.sortkey()).collect();
        assert_eq!(sorted, ["3143.45", "3073", "2518.4", "2327.8"]);
    }

    #[tokio::test]
    async fn test_apply_sort_time_numeric() {
        let keys = vec!["1900".to_string(), "33".to_string()];
        let mut results = rows_with_keys(&["1900", "33"]);
        super::super::ListProcessor::apply_sort(&mut results, keys, false, SnakDataType::Time)
            .await
            .unwrap();
        assert_eq!(results[0].sortkey(), "33");
        assert_eq!(results[1].sortkey(), "1900");
    }

    #[tokio::test]
    async fn test_apply_multi_sort_uses_second_key_as_tiebreak() {
        // Issue #79: `sort=fonction,start` sorts by function first, then start.
        let mut results = vec![
            ResultRow::new("Q10"),
            ResultRow::new("Q20"),
            ResultRow::new("Q30"),
        ];
        let keys = vec![
            vec!["a".to_string(), "a".to_string(), "b".to_string()],
            vec!["2".to_string(), "1".to_string(), "0".to_string()],
        ];
        super::super::ListProcessor::apply_multi_sort(
            &mut results,
            keys,
            vec![SnakDataType::String, SnakDataType::String],
            false,
        )
        .await
        .unwrap();
        let ids: Vec<&str> = results.iter().map(ResultRow::entity_id).collect();
        assert_eq!(ids, ["Q20", "Q10", "Q30"]);
    }
}
