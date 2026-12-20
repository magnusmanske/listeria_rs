//! Shadow-file and excess-file processing.

use crate::ApiArc;
use crate::listeria_list::ListeriaList;
use crate::result_cell_part::ResultCellPart;
use anyhow::Result;
use futures::StreamExt;
use serde_json::Value;
use std::collections::{HashMap, HashSet};

/// File titles per `action=query` request. MediaWiki accepts 50 titles for
/// anonymous clients and 500 for bots; 50 keeps the POST body and response
/// small. A list can reference thousands of distinct images, so querying them
/// one by one and awaiting all at once kept as many requests and responses in
/// memory as rows.
const FILES_PER_REQUEST: usize = 50;
/// File-info requests in flight at once for one list.
const MAX_CONCURRENT_FILE_REQUESTS: usize = 4;

impl super::ListProcessor {
    pub async fn process_remove_shadow_files(list: &mut ListeriaList) -> Result<()> {
        if !Self::check_this_wiki_for_shadow_images(list) {
            return Ok(());
        }
        let files_to_check = Self::get_files_to_check(list);
        list.shadow_files_mut().clear();
        let total = files_to_check.len();
        list.profile(&format!(
            "ListProcessor::process_remove_shadow_files checking {total} files"
        ))
        .await;
        let api_read = list.page_params().mw_api().clone();
        let prefix = list.page_params().local_file_namespace_prefix().to_string();
        let shadow_files = Self::fetch_shadow_files(api_read, &prefix, &files_to_check).await;
        Self::remove_shadow_files_from_rows(list, &shadow_files);

        *list.shadow_files_mut() = shadow_files;

        Ok(())
    }

    pub fn process_excess_files(list: &mut ListeriaList) -> Result<()> {
        for row in list.results_mut().iter_mut() {
            row.remove_excess_files();
        }
        Ok(())
    }

    fn check_this_wiki_for_shadow_images(list: &ListeriaList) -> bool {
        list.page_params()
            .config()
            .check_for_shadow_images(list.wiki())
    }

    /// Checks `files` on the local wiki in bounded batches.
    ///
    /// Requests are batched and only [`MAX_CONCURRENT_FILE_REQUESTS`] run at
    /// once, so memory and upstream request rate scale with batches rather
    /// than with the number of files on the list.
    async fn fetch_shadow_files(api: ApiArc, prefix: &str, files: &[String]) -> HashSet<String> {
        if files.is_empty() {
            return HashSet::new();
        }
        let prefix = prefix.to_string();
        let stream = futures::stream::iter(files.chunks(FILES_PER_REQUEST).map(<[String]>::to_vec))
            .map(|chunk| {
                let api = api.clone();
                let prefix = prefix.clone();
                async move {
                    let titles = chunk
                        .iter()
                        .map(|file| format!("{prefix}:{file}"))
                        .collect::<Vec<_>>()
                        .join("|");
                    let params: HashMap<String, String> = [
                        ("action", "query"),
                        ("prop", "imageinfo"),
                        ("titles", titles.as_str()),
                    ]
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect();
                    match api.post_query_api_json(&params).await {
                        Ok(response) => Self::shadow_files_in_batch(&chunk, &prefix, &response),
                        Err(e) => {
                            log::warn!("Could not check files for shadowing: {e}");
                            Vec::new()
                        }
                    }
                }
            })
            .buffer_unordered(MAX_CONCURRENT_FILE_REQUESTS);
        stream
            .collect::<Vec<Vec<String>>>()
            .await
            .into_iter()
            .flatten()
            .collect()
    }

    /// The files of one batch that could be local uploads shadowing Commons,
    /// from a batched `prop=imageinfo` reply.
    pub(crate) fn shadow_files_in_batch(
        files: &[String],
        prefix: &str,
        response: &Value,
    ) -> Vec<String> {
        let Some(pages) = response["query"]["pages"].as_object() else {
            // No page data at all: keep the historical assumption that the
            // files could be local (the single-file request did the same).
            return files.to_vec();
        };
        let normalized: HashMap<&str, &str> = response["query"]["normalized"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| Some((entry["from"].as_str()?, entry["to"].as_str()?)))
            .collect();
        let by_title: HashMap<&str, &Value> = pages
            .values()
            .filter_map(|page| Some((page["title"].as_str()?, page)))
            .collect();
        files
            .iter()
            .filter(|file| {
                let prefixed = format!("{prefix}:{file}");
                let title = normalized
                    .get(prefixed.as_str())
                    .copied()
                    .unwrap_or(prefixed.as_str());
                match by_title.get(title) {
                    Some(page) => page["imagerepository"]
                        .as_str()
                        .is_some_and(|repository| repository != "shared"),
                    // A file absent from the reply may be local; the same
                    // conservative assumption as a reply with no pages.
                    None => true,
                }
            })
            .cloned()
            .collect()
    }

    fn remove_shadow_files_from_rows(list: &mut ListeriaList, shadow_files: &HashSet<String>) {
        for row_id in 0..list.results().len() {
            let row = match list.results_mut().get_mut(row_id) {
                Some(row) => row,
                None => continue,
            };
            row.remove_shadow_files(shadow_files);
        }
    }

    fn get_files_to_check(list: &ListeriaList) -> Vec<String> {
        let mut files_to_check = Vec::new();
        for row in list.results().iter() {
            for cell in row.cells() {
                for part in cell.parts() {
                    if let ResultCellPart::File(file) = part.part() {
                        files_to_check.push(file.to_owned());
                    }
                }
            }
        }
        files_to_check.sort_unstable();
        files_to_check.dedup();
        files_to_check
    }
}
