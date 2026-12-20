// SPDX-License-Identifier: Apache-2.0

//! HTTP client for the official environment worker protocol.

use std::time::Duration;

use base64::Engine;
use futures_util::StreamExt;
use ma_api::{MANAGED_AGENTS_BETA, SUPPORTED_ANTHROPIC_VERSION};
use ma_tls::ensure_crypto_provider;
use reqwest::{Method, Response};
use secrecy::{ExposeSecret, SecretString};
use serde_json::{Value, json};
use thiserror::Error;

/// Worker client errors.
#[derive(Debug, Error)]
pub enum WorkerError {
    /// Transport or HTTP client failure.
    #[error("worker request failed: {0}")]
    Transport(#[from] reqwest::Error),
    /// Server returned an error envelope.
    #[error("server returned HTTP {status} ({kind}): {message}")]
    Api {
        /// HTTP status code.
        status: u16,
        /// Server error type.
        kind: String,
        /// Server error message.
        message: String,
    },
    /// Response body was not the expected shape.
    #[error("invalid worker response: {0}")]
    InvalidResponse(String),
    /// Poll secret was invalid.
    #[error("invalid work secret: {0}")]
    InvalidSecret(String),
    /// Sandbox setup or cleanup failed.
    #[error(transparent)]
    Sandbox(#[from] crate::sandbox::SandboxError),
    /// Repository hydration or checkout failed.
    #[error("repository setup failed: {0}")]
    Repository(String),
    /// Memory write-back failed.
    #[error("memory sync failed: {0}")]
    MemorySync(String),
}

impl WorkerError {
    /// Whether this error means the claimed session/token is no longer usable.
    #[must_use]
    pub fn is_session_fatal(&self) -> bool {
        matches!(
            self,
            Self::Api { status, .. } if matches!(*status, 401 | 403 | 404 | 412)
        )
    }

    /// Whether a tool-result POST was permanently rejected (do not retry).
    #[must_use]
    pub fn is_permanent_tool_result_rejection(&self) -> bool {
        matches!(
            self,
            Self::Api { status, .. }
                if matches!(*status, 400 | 401 | 403 | 404 | 409 | 412 | 413 | 422)
        )
    }

    /// HTTP status if this was an API error.
    #[must_use]
    pub fn status(&self) -> Option<u16> {
        match self {
            Self::Api { status, .. } => Some(*status),
            _ => None,
        }
    }
}

/// One claimed work item decoded from poll.
#[derive(Clone)]
pub struct WorkItem {
    /// Work id.
    pub id: String,
    /// Bound session id.
    pub session_id: String,
    /// Claim-bound session token.
    pub session_token: SecretString,
}

impl std::fmt::Debug for WorkItem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkItem")
            .field("id", &self.id)
            .field("session_id", &self.session_id)
            .field("session_token", &"<redacted>")
            .finish()
    }
}

/// Heartbeat response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkHeartbeat {
    /// Current work state (`starting`, `active`, `stopping`, `stopped`).
    pub state: String,
    /// Lease TTL in seconds.
    pub ttl_seconds: i32,
    /// Whether the lease was extended.
    pub lease_extended: bool,
}

/// Git credential returned for one GitHub repository resource.
#[derive(Clone)]
pub struct GitCredential {
    /// Git username (`x-access-token`).
    pub username: String,
    /// Git password/token.
    pub password: SecretString,
}

impl std::fmt::Debug for GitCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitCredential")
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .finish()
    }
}

/// One page of memories.
#[derive(Debug, Clone)]
pub struct MemoryPage {
    /// Memory objects.
    pub data: Vec<Value>,
    /// Next page cursor.
    pub next_page: Option<String>,
}

/// HTTP client for one worker process.
#[derive(Debug, Clone)]
pub struct WorkerClient {
    base_url: String,
    http: reqwest::Client,
}

impl WorkerClient {
    /// Creates a client for `base_url`.
    pub fn new(base_url: &str) -> Result<Self, WorkerError> {
        ensure_crypto_provider();
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_owned(),
            http,
        })
    }

    fn request_base(&self, method: Method, path: &str, bearer: &str) -> reqwest::RequestBuilder {
        self.http
            .request(method, format!("{}{path}", self.base_url))
            .header("anthropic-beta", MANAGED_AGENTS_BETA)
            .header("anthropic-version", SUPPORTED_ANTHROPIC_VERSION)
            .bearer_auth(bearer)
    }

    fn request(&self, method: Method, path: &str, bearer: &str) -> reqwest::RequestBuilder {
        self.request_base(method, path, bearer)
            .timeout(Duration::from_secs(30))
    }

    async fn send_checked(request: reqwest::RequestBuilder) -> Result<Response, WorkerError> {
        let response = request.send().await?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        let body = read_limited(response, 1024 * 1024)
            .await
            .unwrap_or_default();
        let text = String::from_utf8_lossy(&body);
        let parsed: Option<Value> = serde_json::from_str(&text).ok();
        let kind = parsed
            .as_ref()
            .and_then(|value| value.pointer("/error/type"))
            .and_then(Value::as_str)
            .unwrap_or("api_error")
            .to_owned();
        let message = parsed
            .as_ref()
            .and_then(|value| value.pointer("/error/message"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| {
                if text.is_empty() {
                    status
                        .canonical_reason()
                        .unwrap_or("request failed")
                        .to_owned()
                } else {
                    text.into_owned()
                }
            });
        Err(WorkerError::Api {
            status: status.as_u16(),
            kind,
            message,
        })
    }

    /// Polls one environment for claimable work.
    pub async fn poll_work(
        &self,
        environment_id: &str,
        environment_key: &str,
        worker_id: &str,
        block_ms: u64,
        reclaim_older_than_ms: i64,
    ) -> Result<Option<WorkItem>, WorkerError> {
        let mut query: Vec<(&str, String)> =
            vec![("reclaim_older_than_ms", reclaim_older_than_ms.to_string())];
        if block_ms > 0 {
            query.push(("block_ms", block_ms.to_string()));
        }
        let response = Self::send_checked(
            self.request(
                Method::GET,
                &format!(
                    "/v1/environments/{}/work/poll",
                    encode_path_segment(environment_id)
                ),
                environment_key,
            )
            .query(&query)
            .header("anthropic-worker-id", worker_id),
        )
        .await?;
        let value = read_json(response).await?;
        if value.is_null() {
            return Ok(None);
        }
        let id = value
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| WorkerError::InvalidResponse("work id is missing".to_owned()))?
            .to_owned();
        let data_type = value
            .pointer("/data/type")
            .and_then(Value::as_str)
            .ok_or_else(|| WorkerError::InvalidResponse("work data.type is missing".to_owned()))?;
        if data_type != "session" {
            return Err(WorkerError::InvalidResponse(format!(
                "unsupported work data type {data_type:?}"
            )));
        }
        let session_id = value
            .pointer("/data/id")
            .and_then(Value::as_str)
            .ok_or_else(|| WorkerError::InvalidResponse("work data.id is missing".to_owned()))?
            .to_owned();
        let secret = value
            .get("secret")
            .and_then(Value::as_str)
            .ok_or_else(|| WorkerError::InvalidSecret("secret is missing".to_owned()))?;
        let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(secret)
            .map_err(|error| WorkerError::InvalidSecret(error.to_string()))?;
        let parsed: Value = serde_json::from_slice(&decoded)
            .map_err(|error| WorkerError::InvalidSecret(error.to_string()))?;
        let session_token = parsed
            .get("sessions_token")
            .and_then(Value::as_str)
            .filter(|token| !token.is_empty())
            .ok_or_else(|| WorkerError::InvalidSecret("sessions_token is missing".to_owned()))?
            .to_owned();
        Ok(Some(WorkItem {
            id,
            session_id,
            session_token: session_token.into(),
        }))
    }

    /// Acknowledges a claimed work item, fencing the ack to `worker_id`.
    pub async fn ack_work(
        &self,
        environment_id: &str,
        environment_key: &str,
        worker_id: &str,
        work_id: &str,
    ) -> Result<(), WorkerError> {
        Self::send_checked(
            self.request(
                Method::POST,
                &format!(
                    "/v1/environments/{}/work/{}/ack",
                    encode_path_segment(environment_id),
                    encode_path_segment(work_id)
                ),
                environment_key,
            )
            .header("anthropic-worker-id", worker_id),
        )
        .await?;
        Ok(())
    }

    /// Sends a claim-bound heartbeat.
    pub async fn heartbeat_work(
        &self,
        environment_id: &str,
        work_id: &str,
        session_token: &str,
        desired_ttl_seconds: i32,
    ) -> Result<WorkHeartbeat, WorkerError> {
        let response = Self::send_checked(
            self.request(
                Method::POST,
                &format!(
                    "/v1/environments/{}/work/{}/heartbeat",
                    encode_path_segment(environment_id),
                    encode_path_segment(work_id)
                ),
                session_token,
            )
            .query(&[("desired_ttl_seconds", desired_ttl_seconds.to_string())]),
        )
        .await?;
        let value = read_json(response).await?;
        let state = value
            .get("state")
            .and_then(Value::as_str)
            .ok_or_else(|| WorkerError::InvalidResponse("heartbeat state is missing".to_owned()))?
            .to_owned();
        let ttl_seconds = value
            .get("ttl_seconds")
            .and_then(Value::as_i64)
            .and_then(|value| i32::try_from(value).ok())
            .unwrap_or(desired_ttl_seconds);
        let lease_extended = value
            .get("lease_extended")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        Ok(WorkHeartbeat {
            state,
            ttl_seconds,
            lease_extended,
        })
    }

    /// Requests stop for the claimed work item.
    pub async fn stop_work(
        &self,
        environment_id: &str,
        work_id: &str,
        session_token: &str,
        force: bool,
    ) -> Result<(), WorkerError> {
        Self::send_checked(
            self.request(
                Method::POST,
                &format!(
                    "/v1/environments/{}/work/{}/stop",
                    encode_path_segment(environment_id),
                    encode_path_segment(work_id)
                ),
                session_token,
            )
            .json(&json!({"force": force})),
        )
        .await?;
        Ok(())
    }

    /// Fetches the claimed session.
    pub async fn get_session(&self, session_id: &str, token: &str) -> Result<Value, WorkerError> {
        let response = Self::send_checked(self.request(
            Method::GET,
            &format!("/v1/sessions/{}", encode_path_segment(session_id)),
            token,
        ))
        .await?;
        read_json(response).await
    }

    /// Opens the resumable session SSE stream after `last_seq`.
    pub async fn open_event_stream(
        &self,
        session_id: &str,
        token: &str,
        last_seq: i64,
    ) -> Result<Response, WorkerError> {
        Self::send_checked(
            self.request_base(
                Method::GET,
                &format!(
                    "/v1/sessions/{}/events/stream",
                    encode_path_segment(session_id)
                ),
                token,
            )
            .header("last-event-id", last_seq.to_string()),
        )
        .await
    }

    /// Downloads attached file content.
    pub async fn download_file(&self, file_id: &str, token: &str) -> Result<Vec<u8>, WorkerError> {
        let response = Self::send_checked(self.request(
            Method::GET,
            &format!("/v1/files/{}/content", encode_path_segment(file_id)),
            token,
        ))
        .await?;
        read_limited(response, 32 * 1024 * 1024).await
    }

    /// Fetches skill version metadata.
    pub async fn get_skill_version(
        &self,
        skill_id: &str,
        version: &str,
        token: &str,
    ) -> Result<Value, WorkerError> {
        let response = Self::send_checked(self.request(
            Method::GET,
            &format!(
                "/v1/skills/{}/versions/{}",
                encode_path_segment(skill_id),
                encode_path_segment(version)
            ),
            token,
        ))
        .await?;
        read_json(response).await
    }

    /// Downloads a skill version zip bundle.
    pub async fn download_skill_content(
        &self,
        skill_id: &str,
        version: &str,
        token: &str,
    ) -> Result<Vec<u8>, WorkerError> {
        let response = Self::send_checked(self.request(
            Method::GET,
            &format!(
                "/v1/skills/{}/versions/{}/content",
                encode_path_segment(skill_id),
                encode_path_segment(version)
            ),
            token,
        ))
        .await?;
        read_limited(response, 64 * 1024 * 1024).await
    }

    /// Fetches the short-lived git credential for one GitHub resource.
    pub async fn get_git_credential(
        &self,
        resource_id: &str,
        token: &str,
    ) -> Result<GitCredential, WorkerError> {
        let response = Self::send_checked(self.request(
            Method::POST,
            &format!(
                "/v1/runtide/session-resources/{}/git-credential",
                encode_path_segment(resource_id)
            ),
            token,
        ))
        .await?;
        let value = read_json(response).await?;
        let username = value
            .get("username")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                WorkerError::InvalidResponse("git credential username is missing".to_owned())
            })?
            .to_owned();
        let password = value
            .get("password")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                WorkerError::InvalidResponse("git credential password is missing".to_owned())
            })?
            .to_owned();
        Ok(GitCredential {
            username,
            password: password.into(),
        })
    }

    /// Creates a memory entry and returns the server memory object.
    pub async fn create_memory(
        &self,
        memory_store_id: &str,
        token: &str,
        path: &str,
        content: &str,
        idempotency_key: &str,
    ) -> Result<Value, WorkerError> {
        let response = Self::send_checked(
            self.request(
                Method::POST,
                &format!(
                    "/v1/memory_stores/{}/memories",
                    encode_path_segment(memory_store_id)
                ),
                token,
            )
            .header("idempotency-key", idempotency_key)
            .json(&json!({"path": path, "content": content})),
        )
        .await?;
        read_json(response).await
    }

    /// Updates a memory entry with a CAS precondition.
    pub async fn update_memory(
        &self,
        memory_store_id: &str,
        memory_id: &str,
        token: &str,
        content: &str,
        expected_content_sha256: &str,
        idempotency_key: &str,
    ) -> Result<Value, WorkerError> {
        let response = Self::send_checked(
            self.request(
                Method::POST,
                &format!(
                    "/v1/memory_stores/{}/memories/{}",
                    encode_path_segment(memory_store_id),
                    encode_path_segment(memory_id)
                ),
                token,
            )
            .header("idempotency-key", idempotency_key)
            .json(&json!({
                "content": content,
                "precondition": {
                    "type": "content_sha256",
                    "content_sha256": expected_content_sha256,
                },
            })),
        )
        .await?;
        read_json(response).await
    }

    /// Deletes a memory entry with a CAS precondition.
    pub async fn delete_memory(
        &self,
        memory_store_id: &str,
        memory_id: &str,
        token: &str,
        expected_content_sha256: &str,
        idempotency_key: &str,
    ) -> Result<(), WorkerError> {
        Self::send_checked(
            self.request(
                Method::DELETE,
                &format!(
                    "/v1/memory_stores/{}/memories/{}",
                    encode_path_segment(memory_store_id),
                    encode_path_segment(memory_id)
                ),
                token,
            )
            .header("idempotency-key", idempotency_key)
            .query(&[("expected_content_sha256", expected_content_sha256)]),
        )
        .await?;
        Ok(())
    }

    /// Fetches one memory entry with full content.
    pub async fn get_memory(
        &self,
        memory_store_id: &str,
        memory_id: &str,
        token: &str,
    ) -> Result<Value, WorkerError> {
        let response = Self::send_checked(
            self.request(
                Method::GET,
                &format!(
                    "/v1/memory_stores/{}/memories/{}",
                    encode_path_segment(memory_store_id),
                    encode_path_segment(memory_id)
                ),
                token,
            )
            .query(&[("view", "full")]),
        )
        .await?;
        read_json(response).await
    }

    /// Lists one page of memories.
    pub async fn list_memories(
        &self,
        memory_store_id: &str,
        token: &str,
        page: Option<&str>,
    ) -> Result<MemoryPage, WorkerError> {
        let mut request = self
            .request(
                Method::GET,
                &format!(
                    "/v1/memory_stores/{}/memories",
                    encode_path_segment(memory_store_id)
                ),
                token,
            )
            .query(&[("limit", "100"), ("view", "full")]);
        if let Some(page) = page {
            request = request.query(&[("page", page)]);
        }
        let response = Self::send_checked(request).await?;
        let value = read_json(response).await?;
        let data = value
            .get("data")
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| {
                WorkerError::InvalidResponse("memory list data is missing".to_owned())
            })?;
        let next_page = value
            .get("next_page")
            .and_then(Value::as_str)
            .map(str::to_owned);
        Ok(MemoryPage { data, next_page })
    }

    /// Returns the current maximum session event sequence (0 when empty).
    pub async fn latest_event_seq(
        &self,
        session_id: &str,
        token: &str,
    ) -> Result<i64, WorkerError> {
        let response = Self::send_checked(
            self.request(
                Method::GET,
                &format!("/v1/sessions/{}/events", encode_path_segment(session_id)),
                token,
            )
            .query(&[("limit", "1"), ("order", "desc")]),
        )
        .await?;
        let value = read_json(response).await?;
        parse_latest_event_seq(&value)
    }

    /// Posts one `user.tool_result` event, echoing `session_thread_id` when present.
    pub async fn post_tool_result(
        &self,
        work: &WorkItem,
        tool_use_id: &str,
        session_thread_id: Option<&str>,
        event_id: &str,
        content: &str,
        is_error: bool,
    ) -> Result<(), WorkerError> {
        let mut event = json!({
            "type": "user.tool_result",
            "id": event_id,
            "tool_use_id": tool_use_id,
            "content": [{"type": "text", "text": content}],
            "is_error": is_error,
        });
        if let Some(tid) = session_thread_id {
            event["session_thread_id"] = json!(tid);
        }
        let session = encode_path_segment(&work.session_id);
        let req = self.request(
            Method::POST,
            &format!("/v1/sessions/{session}/events"),
            work.session_token.expose_secret(),
        );
        Self::send_checked(req.json(&json!({"events": [event]}))).await?;
        Ok(())
    }
}

fn encode_path_segment(value: &str) -> String {
    let mut output = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            output.push(char::from(byte));
        } else {
            output.push_str(&format!("%{byte:02X}"));
        }
    }
    output
}

async fn read_limited(response: Response, max_bytes: usize) -> Result<Vec<u8>, WorkerError> {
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

async fn read_json(response: Response) -> Result<Value, WorkerError> {
    let bytes = read_limited(response, 4 * 1024 * 1024).await?;
    serde_json::from_slice(&bytes)
        .map_err(|error| WorkerError::InvalidResponse(format!("invalid JSON: {error}")))
}

fn parse_latest_event_seq(value: &Value) -> Result<i64, WorkerError> {
    let Some(data) = value.get("data").and_then(Value::as_array) else {
        return Ok(0);
    };
    if data.is_empty() {
        return Ok(0);
    }
    if let Some(cursor) = value.get("next_page").and_then(Value::as_str) {
        let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(cursor)
            .map_err(|error| WorkerError::InvalidResponse(error.to_string()))?;
        return String::from_utf8(decoded)
            .map_err(|error| WorkerError::InvalidResponse(error.to_string()))?
            .parse::<i64>()
            .map_err(|error| WorkerError::InvalidResponse(error.to_string()));
    }
    if data.len() == 1 {
        // With `limit=1&order=desc`, a single row and no next_page cursor means the
        // session has exactly one event, whose per-session sequence is 1.
        return Ok(1);
    }
    Err(WorkerError::InvalidResponse(
        "event list page cursor is missing".to_owned(),
    ))
}

#[cfg(test)]
pub(crate) mod tests;
