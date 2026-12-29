// SPDX-License-Identifier: Apache-2.0

//! Bounded HTTP(S) fetch with manual redirects and typed errors.

use reqwest::header::{ACCEPT, ACCEPT_ENCODING, CONTENT_TYPE, LOCATION, USER_AGENT};
use serde_json::{Value, json};
use url::Url;

use super::outbound::{fetch_request_error, is_supported_content_type, read_body};
use super::{WebExecutionLimits, WebRuntime, WebToolError, WebToolErrorCode};

const MAX_URL_CHARS: usize = 2_048;
const FETCH_USER_AGENT: &str = "runtide-web-fetch/0.1";
const FETCH_ACCEPT: &str = "text/html, application/xhtml+xml, text/plain;q=0.9, */*;q=0.5";

#[derive(Debug)]
struct FetchedPage {
    final_url: String,
    status: u16,
    content_type: String,
    truncated: bool,
    body: String,
}

impl WebRuntime {
    pub(super) async fn fetch(
        &self,
        input: &Value,
        limits: &WebExecutionLimits,
    ) -> Result<Vec<Value>, WebToolError> {
        let raw = input
            .get("url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                WebToolError::new(
                    WebToolErrorCode::InvalidToolInput,
                    "web_fetch requires a string url",
                )
            })?;
        if raw.chars().count() > MAX_URL_CHARS {
            return Err(WebToolError::new(
                WebToolErrorCode::UrlTooLong,
                format!("url exceeds {MAX_URL_CHARS} characters"),
            ));
        }
        let mut url = Url::parse(raw).map_err(|_| {
            WebToolError::new(
                WebToolErrorCode::InvalidToolInput,
                "url must be a valid absolute URL",
            )
        })?;
        url.set_fragment(None);
        let page = tokio::time::timeout(limits.timeout, self.fetch_with_redirects(url, limits))
            .await
            .map_err(|_| {
                WebToolError::new(WebToolErrorCode::UrlNotAccessible, "web fetch timed out")
            })??;
        let mut text = format!(
            "URL: {}\nStatus: {}\nContent-Type: {}\nTruncated: {}\n\n",
            page.final_url, page.status, page.content_type, page.truncated
        );
        if page.body.is_empty() {
            text.push_str("(empty response body)");
        } else {
            text.push_str(&page.body);
        }
        Ok(vec![json!({"type": "text", "text": text})])
    }

    async fn fetch_with_redirects(
        &self,
        start: Url,
        limits: &WebExecutionLimits,
    ) -> Result<FetchedPage, WebToolError> {
        let mut current = start;
        let mut redirects = 0usize;
        loop {
            let host = current.host_str().unwrap_or_default();
            if !limits.domain_filter.allows_host(host) {
                return Err(WebToolError::new(
                    WebToolErrorCode::UrlNotAllowed,
                    "target domain is not allowed by tool configuration",
                ));
            }
            let target = self.resolve_target(&current, limits.timeout).await?;
            let client = self.build_client(&target, limits.timeout)?;
            let mut response = client
                .get(target.url.clone())
                .header(ACCEPT, FETCH_ACCEPT)
                .header(ACCEPT_ENCODING, "identity")
                .header(USER_AGENT, FETCH_USER_AGENT)
                .send()
                .await
                .map_err(fetch_request_error)?;
            let status = response.status();
            if status.is_redirection() {
                let Some(location) = response.headers().get(LOCATION) else {
                    return Err(WebToolError::new(
                        WebToolErrorCode::UrlNotAccessible,
                        format!("upstream returned HTTP {}", status.as_u16()),
                    ));
                };
                if redirects >= limits.fetch_max_redirects {
                    return Err(WebToolError::new(
                        WebToolErrorCode::UrlNotAccessible,
                        "too many redirects",
                    ));
                }
                let location = location.to_str().map_err(|_| {
                    WebToolError::new(
                        WebToolErrorCode::UrlNotAccessible,
                        "redirect location is not valid",
                    )
                })?;
                let mut next = target.url.join(location).map_err(|_| {
                    WebToolError::new(
                        WebToolErrorCode::UrlNotAccessible,
                        "redirect location is not valid",
                    )
                })?;
                next.set_fragment(None);
                redirects += 1;
                current = next;
                continue;
            }
            if status.as_u16() == 429 {
                return Err(WebToolError::new(
                    WebToolErrorCode::TooManyRequests,
                    "upstream rate limited the request",
                ));
            }
            if !status.is_success() {
                return Err(WebToolError::new(
                    WebToolErrorCode::UrlNotAccessible,
                    format!("upstream returned HTTP {}", status.as_u16()),
                ));
            }
            let content_type = response
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .map_or_else(|| "text/plain".to_owned(), str::to_owned);
            if !is_supported_content_type(&content_type) {
                return Err(WebToolError::new(
                    WebToolErrorCode::UnsupportedContentType,
                    format!("unsupported content type {content_type}"),
                ));
            }
            let (body, truncated) = read_body(&mut response, limits.fetch_max_bytes)
                .await
                .map_err(fetch_request_error)?;
            let body = String::from_utf8_lossy(&body).into_owned();
            return Ok(FetchedPage {
                final_url: target.url.to_string(),
                status: status.as_u16(),
                content_type,
                truncated,
                body,
            });
        }
    }
}
