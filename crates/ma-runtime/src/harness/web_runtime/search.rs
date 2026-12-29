// SPDX-License-Identifier: Apache-2.0

//! Configurable Tavily-compatible JSON web search with typed errors.

use ma_harness::truncation::utf8_prefix;
use reqwest::header::{ACCEPT, AUTHORIZATION};
use secrecy::ExposeSecret;
use serde_json::{Value, json};
use url::Url;

use super::outbound::{read_body, search_request_error};
use super::{WebExecutionLimits, WebRuntime, WebToolError, WebToolErrorCode};

const MAX_QUERY_CHARS: usize = 1_024;
const MAX_SEARCH_RESULTS: usize = 5;
const MAX_SEARCH_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_SEARCH_TITLE_CHARS: usize = 512;
const MAX_SEARCH_SNIPPET_CHARS: usize = 2_048;

impl WebRuntime {
    pub(super) async fn search(
        &self,
        input: &Value,
        limits: &WebExecutionLimits,
    ) -> Result<Vec<Value>, WebToolError> {
        let query = input
            .get("query")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                WebToolError::new(
                    WebToolErrorCode::InvalidToolInput,
                    "web_search requires a string query",
                )
            })?;
        if query.chars().count() > MAX_QUERY_CHARS {
            return Err(WebToolError::new(
                WebToolErrorCode::QueryTooLong,
                format!("query exceeds {MAX_QUERY_CHARS} characters"),
            ));
        }
        let Some(endpoint) = &self.config.search_endpoint else {
            return Err(WebToolError::new(
                WebToolErrorCode::Unavailable,
                "web search backend is not configured",
            ));
        };
        let endpoint = Url::parse(endpoint).map_err(|_| {
            WebToolError::new(
                WebToolErrorCode::Unavailable,
                "web search endpoint is invalid",
            )
        })?;
        let blocks = tokio::time::timeout(
            limits.timeout,
            self.search_request(&endpoint, query, limits),
        )
        .await
        .map_err(|_| {
            WebToolError::new(
                WebToolErrorCode::Unavailable,
                "web search request timed out",
            )
        })??;
        if blocks.is_empty() {
            return Ok(vec![
                json!({"type": "text", "text": "No web search results found."}),
            ]);
        }
        Ok(blocks)
    }

    async fn search_request(
        &self,
        endpoint: &Url,
        query: &str,
        limits: &WebExecutionLimits,
    ) -> Result<Vec<Value>, WebToolError> {
        let target = self.resolve_target(endpoint, limits.timeout).await?;
        let client = self.build_client(&target, limits.timeout)?;
        let mut request = client
            .post(target.url.clone())
            .header(ACCEPT, "application/json")
            .json(&json!({"query": query, "max_results": MAX_SEARCH_RESULTS}));
        if let Some(key) = &self.config.search_api_key {
            let header =
                reqwest::header::HeaderValue::from_str(&format!("Bearer {}", key.expose_secret()))
                    .map_err(|_| {
                        WebToolError::new(
                            WebToolErrorCode::Unavailable,
                            "web search API key is invalid",
                        )
                    })?;
            request = request.header(AUTHORIZATION, header);
        }
        let mut response = request.send().await.map_err(search_request_error)?;
        let status = response.status();
        if status.as_u16() == 429 {
            return Err(WebToolError::new(
                WebToolErrorCode::TooManyRequests,
                "search backend rate limited the request",
            ));
        }
        if !status.is_success() {
            return Err(WebToolError::new(
                WebToolErrorCode::Unavailable,
                format!("search backend returned HTTP {}", status.as_u16()),
            ));
        }
        let (body, truncated) = read_body(&mut response, MAX_SEARCH_RESPONSE_BYTES)
            .await
            .map_err(search_request_error)?;
        if truncated {
            return Err(WebToolError::new(
                WebToolErrorCode::RequestTooLarge,
                "search response exceeds size limit",
            ));
        }
        let payload: Value = serde_json::from_slice(&body).map_err(|_| {
            WebToolError::new(
                WebToolErrorCode::Unavailable,
                "search backend returned invalid JSON",
            )
        })?;
        parse_search_results(&payload, &limits.domain_filter)
    }
}

fn parse_search_results(
    payload: &Value,
    domain_filter: &super::WebDomainFilter,
) -> Result<Vec<Value>, WebToolError> {
    let Some(entries) = payload.get("results").and_then(Value::as_array) else {
        return Err(WebToolError::new(
            WebToolErrorCode::Unavailable,
            "search backend response is missing results",
        ));
    };
    let had_entries = !entries.is_empty();
    let mut blocks = Vec::new();
    for entry in entries.iter().take(MAX_SEARCH_RESULTS) {
        let Some(source) = entry
            .get("url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
        else {
            continue;
        };
        let Ok(parsed) = Url::parse(source) else {
            continue;
        };
        if !matches!(parsed.scheme(), "http" | "https") {
            continue;
        }
        if !domain_filter.allows_host(parsed.host_str().unwrap_or_default()) {
            continue;
        }
        let title = entry
            .get("title")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or(source);
        let snippet = ["content", "snippet", "description"]
            .iter()
            .find_map(|field| {
                entry
                    .get(*field)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
            })
            .unwrap_or(title);
        let title = utf8_prefix(title, MAX_SEARCH_TITLE_CHARS);
        let snippet = utf8_prefix(snippet, MAX_SEARCH_SNIPPET_CHARS);
        blocks.push(json!({
            "type": "search_result",
            "source": source,
            "title": title,
            "content": [{"type": "text", "text": snippet}],
            "citations": {"enabled": false}
        }));
    }
    if had_entries && blocks.is_empty() {
        return Err(WebToolError::new(
            WebToolErrorCode::Unavailable,
            "search backend returned no valid results",
        ));
    }
    Ok(blocks)
}
