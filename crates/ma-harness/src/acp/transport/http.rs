// SPDX-License-Identifier: Apache-2.0

//! ACP HTTP JSON-RPC transport.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use agent_client_protocol_schema::v1::{SessionId, SessionUpdate};
use async_trait::async_trait;
use futures_util::StreamExt;
use ma_tls::ensure_crypto_provider;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use secrecy::{ExposeSecret, SecretString};

use super::io::response_result;
use super::{
    AcpOpenRequest, AcpStepEvent, AcpStepStream, AcpTransport, AcpTransportError, HttpAcpConfig,
    prompt_outcome_unknown,
};
use crate::acp::protocol::{
    JsonRpcFrame, MAX_STEP_FRAME_BYTES, RequestId, decode_frame, encode_frame,
};
use crate::acp::standard::{
    build_cancel_notification, build_initialize_request, build_new_session_request,
    build_prompt_request, build_set_model_request, parse_initialize_response, parse_new_session,
    parse_prompt_response,
};
use crate::mcp::{resolve_outbound_addrs, validate_outbound_url};

const MAX_HTTP_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const CANCEL_TIMEOUT: Duration = Duration::from_secs(1);

/// HTTP JSON-RPC transport.
#[derive(Debug, Clone)]
pub struct HttpAcpTransport {
    config: HttpAcpConfig,
}

impl HttpAcpTransport {
    /// Creates an HTTP transport after validating the endpoint URL.
    pub fn new(config: HttpAcpConfig) -> Result<Self, AcpTransportError> {
        validate_outbound_url(
            &config.url,
            "ACP HTTP URL",
            config.production,
            &config.allowed_hosts,
        )
        .map_err(|error| AcpTransportError::terminal(error.to_string()))?;
        Ok(Self { config })
    }
}

#[async_trait]
impl AcpTransport for HttpAcpTransport {
    async fn open(
        &self,
        request: AcpOpenRequest,
        timeout: Duration,
    ) -> Result<Box<dyn AcpStepStream>, AcpTransportError> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut stream = self.open_session(request, timeout).await?;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if let Err(error) = stream.start_prompt(remaining).await {
            let _ = stream.close().await;
            return Err(error);
        }
        Ok(stream)
    }

    async fn open_session(
        &self,
        request: AcpOpenRequest,
        timeout: Duration,
    ) -> Result<Box<dyn AcpStepStream>, AcpTransportError> {
        let deadline = tokio::time::Instant::now() + timeout;
        ensure_crypto_provider();
        let parsed = validate_outbound_url(
            &self.config.url,
            "ACP HTTP URL",
            self.config.production,
            &self.config.allowed_hosts,
        )
        .map_err(|error| AcpTransportError::terminal(error.to_string()))?;
        let (addrs, override_host) = resolve_outbound_addrs(
            &parsed,
            "ACP HTTP URL",
            self.config.production,
            &self.config.allowed_hosts,
            timeout,
        )
        .await
        .map_err(|error| AcpTransportError::retryable(error.to_string()))?;
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(0);
        if let Some(host) = override_host {
            builder = builder.resolve_to_addrs(&host, &addrs);
        }
        let client = builder
            .build()
            .map_err(|_| AcpTransportError::terminal("could not configure ACP HTTP client"))?;
        let poster = Arc::new(HttpPoster {
            client,
            url: parsed,
            bearer_token: self.config.bearer_token.clone(),
        });

        let initialize = build_initialize_request(RequestId::Number(1))
            .map_err(AcpTransportError::from_protocol)?;
        let init_response = poster.post(&initialize, setup_remaining(deadline)?).await?;
        let init_result = response_result(&init_response, &RequestId::Number(1), "initialize")?;
        parse_initialize_response(&init_result).map_err(AcpTransportError::from_protocol)?;

        let new_session = build_new_session_request(RequestId::Number(2), &self.config.cwd)
            .map_err(AcpTransportError::from_protocol)?;
        let session_response = poster
            .post(&new_session, setup_remaining(deadline)?)
            .await?;
        let session_result =
            response_result(&session_response, &RequestId::Number(2), "session/new")?;
        let session =
            parse_new_session(&session_result).map_err(AcpTransportError::from_protocol)?;
        let session_id = session.session_id;
        let mut next_id = 3u64;
        if let Some(model) = request.model.as_deref() {
            let options = session.config_options.as_deref().unwrap_or(&[]);
            let model_frame =
                build_set_model_request(RequestId::Number(next_id), &session_id, options, model)
                    .map_err(AcpTransportError::from_protocol)?;
            match model_frame {
                Some(frame) => {
                    let expected = RequestId::Number(next_id);
                    let response = poster.post(&frame, setup_remaining(deadline)?).await?;
                    match response {
                        JsonRpcFrame::Response { id, .. } if id == expected => {}
                        JsonRpcFrame::Error { id, error } if id == expected => {
                            tracing::debug!(
                                code = error.code,
                                message = %error.message,
                                model,
                                "ACP HTTP model configuration not applied; continuing"
                            );
                        }
                        _ => {
                            return Err(AcpTransportError::terminal(
                                "ACP HTTP session/set_config_option response id mismatch",
                            ));
                        }
                    }
                    next_id += 1;
                }
                None => tracing::debug!(
                    model,
                    "ACP HTTP agent did not advertise requested model; continuing with default"
                ),
            }
        }

        let prompt_id = RequestId::Number(next_id);
        let prompt_frame =
            build_prompt_request(prompt_id.clone(), &session_id, request.replay_prompt)
                .map_err(AcpTransportError::from_protocol)?;

        Ok(Box::new(HttpAcpStream {
            poster,
            session_id,
            prompt_id,
            prompt_frame: Some(prompt_frame),
            pending: VecDeque::new(),
            started: false,
        }))
    }
}

fn setup_remaining(deadline: tokio::time::Instant) -> Result<Duration, AcpTransportError> {
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        Err(AcpTransportError::retryable("ACP HTTP setup timed out"))
    } else {
        Ok(remaining)
    }
}

fn inline_updates(result: &serde_json::Value) -> Vec<SessionUpdate> {
    let Some(updates) = result.get("updates").and_then(serde_json::Value::as_array) else {
        return Vec::new();
    };
    updates
        .iter()
        .filter_map(
            |value| match serde_json::from_value::<SessionUpdate>(value.clone()) {
                Ok(update) => Some(update),
                Err(error) => {
                    tracing::debug!(%error, "ignoring malformed inline ACP update");
                    None
                }
            },
        )
        .collect()
}

struct HttpPoster {
    client: reqwest::Client,
    url: url::Url,
    bearer_token: Option<SecretString>,
}

impl HttpPoster {
    async fn post(
        &self,
        frame: &JsonRpcFrame,
        timeout: Duration,
    ) -> Result<JsonRpcFrame, AcpTransportError> {
        let body =
            encode_frame(frame, MAX_STEP_FRAME_BYTES).map_err(AcpTransportError::from_protocol)?;
        let mut request = self
            .client
            .post(self.url.clone())
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "application/json")
            .timeout(timeout)
            .body(body);
        if let Some(token) = &self.bearer_token {
            let header = HeaderValue::from_str(&format!("Bearer {}", token.expose_secret()))
                .map_err(|_| AcpTransportError::terminal("ACP bearer token is invalid"))?;
            request = request.header(AUTHORIZATION, header);
        }
        let response = request.send().await.map_err(|error| {
            let retryable = error.is_timeout() || error.is_connect();
            AcpTransportError::new(
                format!("ACP HTTP request failed: {}", error.without_url()),
                retryable,
            )
        })?;
        let status = response.status();
        if !status.is_success() {
            return Err(AcpTransportError::new(
                format!("ACP HTTP endpoint returned status {}", status.as_u16()),
                status.is_server_error() || status.as_u16() == 429,
            ));
        }
        let bytes = read_limited_body(response, MAX_HTTP_RESPONSE_BYTES).await?;
        decode_frame(&bytes, MAX_HTTP_RESPONSE_BYTES).map_err(AcpTransportError::from_protocol)
    }
}

async fn read_limited_body(
    response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, AcpTransportError> {
    let mut stream = response.bytes_stream();
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| {
            AcpTransportError::retryable(format!("failed to read ACP HTTP response: {error}"))
        })?;
        if body.len().saturating_add(chunk.len()) > limit {
            return Err(AcpTransportError::terminal(
                "ACP HTTP response exceeds size limit",
            ));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

struct HttpAcpStream {
    poster: Arc<HttpPoster>,
    session_id: SessionId,
    prompt_id: RequestId,
    prompt_frame: Option<JsonRpcFrame>,
    pending: VecDeque<AcpStepEvent>,
    started: bool,
}

fn prompt_post_error(error: AcpTransportError) -> AcpTransportError {
    if error.retryable {
        prompt_outcome_unknown(error.message)
    } else {
        AcpTransportError::terminal(error.message)
    }
}

#[async_trait]
impl AcpStepStream for HttpAcpStream {
    async fn next_event(&mut self) -> Result<Option<AcpStepEvent>, AcpTransportError> {
        Ok(self.pending.pop_front())
    }

    async fn start_prompt(&mut self, timeout: Duration) -> Result<(), AcpTransportError> {
        if self.started {
            return Err(AcpTransportError::terminal(
                "ACP HTTP prompt was already started",
            ));
        }
        let Some(prompt_frame) = self.prompt_frame.take() else {
            return Err(AcpTransportError::terminal(
                "ACP HTTP prompt frame is missing",
            ));
        };
        self.started = true;
        let prompt_response = self
            .poster
            .post(&prompt_frame, timeout)
            .await
            .map_err(prompt_post_error)?;
        let prompt_result = response_result(&prompt_response, &self.prompt_id, "session/prompt")
            .map_err(prompt_post_error)?;
        let result = parse_prompt_response(&prompt_result)
            .map_err(AcpTransportError::from_protocol)
            .map_err(prompt_post_error)?;
        let updates = inline_updates(&prompt_result);
        self.pending = updates
            .into_iter()
            .map(|update| AcpStepEvent::Update(Box::new(update)))
            .collect();
        self.pending.push_back(AcpStepEvent::Finished(result));
        Ok(())
    }

    async fn cancel(&mut self) -> Result<(), AcpTransportError> {
        let frame = build_cancel_notification(&self.session_id)
            .map_err(AcpTransportError::from_protocol)?;
        let _ = self.poster.post(&frame, CANCEL_TIMEOUT).await?;
        Ok(())
    }

    async fn close(&mut self) -> Result<(), AcpTransportError> {
        Ok(())
    }
}
