// SPDX-License-Identifier: Apache-2.0

//! Bounded JSON response reading for the worker HTTP client.

use futures_util::StreamExt;
use reqwest::Response;
use serde_json::Value;

use super::WorkerError;

const DEFAULT_JSON_READ_LIMIT_BYTES: usize = 4 * 1024 * 1024;
/// Memory list page size: keeps a `view=full` page within the bounded read budget even when
/// every entry approaches `MAX_MEMORY_CONTENT_BYTES` and JSON escaping inflates its content.
pub(super) const MEMORY_LIST_PAGE_LIMIT: &str = "20";
const MEMORY_LIST_READ_LIMIT_BYTES: usize = 16 * 1024 * 1024;

pub(super) async fn read_json(response: Response) -> Result<Value, WorkerError> {
    read_json_limited(response, DEFAULT_JSON_READ_LIMIT_BYTES).await
}

async fn read_json_limited(response: Response, max_bytes: usize) -> Result<Value, WorkerError> {
    let bytes = read_limited(response, max_bytes).await?;
    serde_json::from_slice(&bytes)
        .map_err(|error| WorkerError::InvalidResponse(format!("invalid JSON: {error}")))
}

pub(super) async fn read_memory_list_json(response: Response) -> Result<Value, WorkerError> {
    match read_json_limited(response, MEMORY_LIST_READ_LIMIT_BYTES).await {
        Ok(value) => Ok(value),
        Err(WorkerError::InvalidResponse(message)) if message.contains("exceeds") => {
            Err(WorkerError::InvalidResponse(format!(
                "memory list page exceeds {MEMORY_LIST_READ_LIMIT_BYTES} bytes; reduce the memory store size"
            )))
        }
        Err(error) => Err(error),
    }
}

pub(super) async fn read_limited(
    response: Response,
    max_bytes: usize,
) -> Result<Vec<u8>, WorkerError> {
    if let Some(length) = response.content_length()
        && length > max_bytes as u64
    {
        return Err(WorkerError::InvalidResponse(format!(
            "response exceeds {max_bytes} bytes"
        )));
    }
    let mut stream = response.bytes_stream();
    let mut buffer = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if buffer.len().saturating_add(chunk.len()) > max_bytes {
            return Err(WorkerError::InvalidResponse(format!(
                "response exceeds {max_bytes} bytes"
            )));
        }
        buffer.extend_from_slice(&chunk);
    }
    Ok(buffer)
}
