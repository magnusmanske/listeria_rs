//! Geographic region detection and location name assignment.

use crate::listeria_list::ListeriaList;
use crate::result_cell_part::ResultCellPart;
use anyhow::Result;
use futures::StreamExt;
use std::collections::HashMap;
use wikimisc::sparql_value::SparqlValue;

/// Region lookups in flight at once for one list. Every lookup is a SPARQL
/// query; a list of thousands of located items must not queue thousands of
/// queries and their future state at once.
const MAX_CONCURRENT_REGION_QUERIES: usize = 4;

impl super::ListProcessor {
    pub async fn process_regions(list: &mut ListeriaList) -> Result<()> {
        if !list.do_get_regions() {
            return Ok(());
        }

        let entity_ids = list.process_regions_get_entity_ids();
        let entity_id2region = Self::process_regions_get_entity_id2region(list, entity_ids).await;

        for row in list.results_mut().iter_mut() {
            let the_region = match entity_id2region.get(row.entity_id()) {
                Some(r) => r,
                None => continue,
            };
            for cell in row.cells_mut().iter_mut() {
                for part in cell.parts_mut().iter_mut() {
                    if let ResultCellPart::Location(loc_info) = part.part_mut() {
                        loc_info.region = Some(the_region.clone());
                    }
                }
            }
        }

        Ok(())
    }

    /// Walks every result row and assigns a page-unique anchor name to each
    /// `ResultCellPart::Location`.
    ///
    /// The first occurrence of an item's id (e.g. `Q123`) keeps that id as
    /// its name; subsequent occurrences receive a numeric suffix
    /// (`Q123_2`, `Q123_3`, …). This guarantees that the rendered
    /// `{{Coordinate|...|name=...}}` (or equivalent per-wiki) templates do
    /// not collide as HTML anchor IDs (GitHub issue #136).
    pub fn process_assign_location_names(list: &mut ListeriaList) {
        let mut counts: HashMap<String, usize> = HashMap::new();
        for row in list.results_mut().iter_mut() {
            let entity_id = row.entity_id().to_string();
            for cell in row.cells_mut().iter_mut() {
                for part in cell.parts_mut().iter_mut() {
                    Self::assign_location_name_in_part(part.part_mut(), &entity_id, &mut counts);
                }
            }
        }
    }

    fn assign_location_name_in_part(
        part: &mut ResultCellPart,
        entity_id: &str,
        counts: &mut HashMap<String, usize>,
    ) {
        match part {
            ResultCellPart::Location(loc_info) => {
                let count = counts.entry(entity_id.to_string()).or_insert(0);
                *count += 1;
                loc_info.name = Some(if *count == 1 {
                    entity_id.to_string()
                } else {
                    format!("{entity_id}_{}", *count)
                });
            }
            ResultCellPart::SnakList(parts) => {
                for nested in parts.iter_mut() {
                    Self::assign_location_name_in_part(nested.part_mut(), entity_id, counts);
                }
            }
            _ => {}
        }
    }

    async fn get_region_for_entity_id(list: &ListeriaList, entity_id: &str) -> Option<String> {
        let sparql = format!("SELECT ?q ?x {{ wd:{entity_id} wdt:P131* ?q . ?q wdt:P300 ?x }}");
        // Places are in the main graph, whatever graph the list queries.
        let mut sparql_results = list.new_wikibase_sparql_results();
        sparql_results.set_simulate(false);
        let mut region = String::new();
        let sparql_table = sparql_results.run_query(sparql).await.ok()?;
        let x_idx = sparql_table.get_var_index("x")?;
        for row_id in 0..sparql_table.len() {
            match sparql_table.get_row_col(row_id, x_idx) {
                Some(SparqlValue::Literal(r)) => {
                    if r.len() > region.len() {
                        region = r.to_string();
                    }
                }
                _ => continue,
            }
        }
        if region.is_empty() {
            None
        } else {
            Some(region)
        }
    }

    async fn process_regions_get_entity_id2region(
        list: &ListeriaList,
        entity_ids: std::collections::HashSet<String>,
    ) -> HashMap<String, String> {
        let mut entity_id2region = HashMap::new();
        let stream = futures::stream::iter(entity_ids).map(|entity_id| async move {
            let region = Self::get_region_for_entity_id(list, &entity_id).await;
            (entity_id, region)
        });
        let mut stream = stream.buffer_unordered(MAX_CONCURRENT_REGION_QUERIES);
        while let Some((entity_id, region)) = stream.next().await {
            if let Some(region) = region {
                entity_id2region.insert(entity_id, region);
            }
        }
        entity_id2region
    }
}
