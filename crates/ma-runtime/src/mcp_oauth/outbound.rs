// SPDX-License-Identifier: Apache-2.0

//! Pinned outbound HTTP probes and scrubbed response capture.

use ma_harness::{mcp, outbound};
use serde_json::json;

use super::parse::scrub_text;
use super::{CapturedHttpResponse, MAX_CAPTURE_CHARS, MAX_PROBE_READ_BYTES, McpOAuthService};

impl McpOAuthService {
    /// Sends one MCP `initialize` JSON-RPC probe with the supplied bearer.
    ///
    /// Returns `None` for transport, DNS, timeout, or egress failures; HTTP
    /// responses are captured and scrubbed with `secrets`.
    pub async fn probe_mcp_initialize(
        &self,
        mcp_server_url: &str,
        bearer: Option<&str>,
        secrets: &[String],
    ) -> Option<CapturedHttpResponse> {
        let body = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": "credential-validation",
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {
                    "name": "runtide",
                    "version": "credential-validation"
                }
            }
        }))
        .ok()?;
        let mut headers = vec![
            ("content-type", "application/json".to_owned()),
            ("accept", "application/json, text/event-stream".to_owned()),
        ];
        if let Some(token) = bearer.filter(|value| !value.is_empty()) {
            headers.push(("authorization", format!("Bearer {token}")));
        }
        let response = self
            .guarded_post(
                mcp_server_url,
                "MCP server URL",
                &headers,
                &body,
                MAX_PROBE_READ_BYTES,
            )
            .await?;
        Some(self.capture_response(&response, secrets))
    }

    pub(super) async fn guarded_post(
        &self,
        raw_url: &str,
        subject: &str,
        headers: &[(&str, String)],
        body: &str,
        max_read_bytes: usize,
    ) -> Option<HttpResponseData> {
        let parsed =
            mcp::validate_outbound_url(raw_url, subject, self.production, &self.allowed_hosts)
                .ok()?;
        let (addrs, override_host) = mcp::resolve_outbound_addrs(
            &parsed,
            subject,
            self.production,
            &self.allowed_hosts,
            self.timeout,
        )
        .await
        .ok()?;
        let client = outbound::build_pinned_http_client(
            override_host.as_deref(),
            &addrs,
            outbound::PinnedClientTimeouts {
                timeout: Some(self.timeout),
                connect_timeout: None,
            },
        )
        .ok()?;
        let mut request = client.post(parsed);
        for (name, value) in headers {
            request = request.header(*name, value.as_str());
        }
        let send = async {
            let response = request.body(body.to_owned()).send().await.ok()?;
            let status_code = response.status().as_u16();
            let content_type = response
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .to_owned();
            let mut response = response;
            let mut bytes = Vec::new();
            let mut read_truncated = false;
            loop {
                match response.chunk().await {
                    Ok(Some(chunk)) => {
                        let remaining = max_read_bytes.saturating_sub(bytes.len());
                        if chunk.len() > remaining {
                            bytes.extend_from_slice(&chunk[..remaining]);
                            read_truncated = true;
                            break;
                        }
                        bytes.extend_from_slice(&chunk);
                    }
                    Ok(None) => break,
                    Err(_) => return None,
                }
            }
            Some(HttpResponseData {
                status_code,
                content_type,
                text: String::from_utf8_lossy(&bytes).into_owned(),
                read_truncated,
            })
        };
        tokio::time::timeout(self.timeout, send).await.ok()?
    }

    pub(super) fn capture_response(
        &self,
        response: &HttpResponseData,
        secrets: &[String],
    ) -> CapturedHttpResponse {
        let scrubbed = scrub_text(&response.text, secrets);
        let body_truncated =
            response.read_truncated || scrubbed.chars().count() > MAX_CAPTURE_CHARS;
        let body: String = scrubbed.chars().take(MAX_CAPTURE_CHARS).collect();
        CapturedHttpResponse {
            status_code: response.status_code,
            content_type: response.content_type.clone(),
            body,
            body_truncated,
        }
    }
}

pub(super) struct HttpResponseData {
    pub(super) status_code: u16,
    pub(super) content_type: String,
    pub(super) text: String,
    pub(super) read_truncated: bool,
}
