// SPDX-License-Identifier: Apache-2.0

//! Workspace-scoped text/file rubric resolution for outcome evaluation.

use ma_store::StoreError;
use ma_store::harness::HarnessLease;
use serde_json::Value;

use super::super::{HarnessError, HarnessRuntime};

const MAX_RUBRIC_FILE_BYTES: i64 = 1_048_576;
const MAX_RUBRIC_CHARS: usize = 262_144;

impl HarnessRuntime {
    pub(super) async fn resolve_outcome_rubric(
        &self,
        lease: &HarnessLease,
        rubric: &Value,
    ) -> Result<Result<String, String>, HarnessError> {
        let Some(object) = rubric.as_object() else {
            return Ok(Err("no rubric provided".to_owned()));
        };
        match object.get("type").and_then(Value::as_str) {
            Some("text") => {
                let content = object
                    .get("content")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if content.trim().is_empty() {
                    Ok(Err("rubric.content is empty".to_owned()))
                } else {
                    Ok(Ok(content.to_owned()))
                }
            }
            Some("file") => {
                let file_id = object
                    .get("file_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if file_id.is_empty() {
                    return Ok(Err("rubric.file_id is empty".to_owned()));
                }
                let row = match self.store.get_file(&lease.workspace_id, file_id).await {
                    Ok(row) => row,
                    Err(StoreError::NotFound) => {
                        return Ok(Err(format!(
                            "rubric file fetch failed: not found (file_id={file_id})"
                        )));
                    }
                    Err(error) => return Err(error.into()),
                };
                if !row.downloadable {
                    return Ok(Err(format!(
                        "rubric file fetch failed: file is not downloadable (file_id={file_id})"
                    )));
                }
                if row.size_bytes < 0 || row.size_bytes > MAX_RUBRIC_FILE_BYTES {
                    return Ok(Err(format!(
                        "rubric file fetch failed: exceeds size limit (file_id={file_id})"
                    )));
                }
                let Some(blob) = &self.blob else {
                    return Ok(Err(
                        "rubric file fetch failed: file rubrics are not configured".to_owned(),
                    ));
                };
                let bytes = match blob.get(&row.blob_key).await {
                    Ok(bytes) => bytes,
                    Err(_) => {
                        return Ok(Err(format!(
                            "rubric file fetch failed: content unavailable (file_id={file_id})"
                        )));
                    }
                };
                if i64::try_from(bytes.len()).unwrap_or(i64::MAX) > MAX_RUBRIC_FILE_BYTES {
                    return Ok(Err(format!(
                        "rubric file fetch failed: exceeds size limit (file_id={file_id})"
                    )));
                }
                let Ok(content) = std::str::from_utf8(&bytes) else {
                    return Ok(Err(format!(
                        "rubric file fetch failed: not valid UTF-8 (file_id={file_id})"
                    )));
                };
                if content.trim().is_empty() {
                    return Ok(Err(format!(
                        "rubric file fetch failed: empty body (file_id={file_id})"
                    )));
                }
                if content.chars().count() > MAX_RUBRIC_CHARS {
                    return Ok(Err(format!(
                        "rubric file fetch failed: exceeds {MAX_RUBRIC_CHARS} characters (file_id={file_id})"
                    )));
                }
                Ok(Ok(content.to_owned()))
            }
            _ => Ok(Err("no rubric provided".to_owned())),
        }
    }
}
