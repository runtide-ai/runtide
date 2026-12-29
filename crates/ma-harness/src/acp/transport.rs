// SPDX-License-Identifier: Apache-2.0

//! ACP stdio subprocess and HTTP JSON-RPC transports.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use agent_client_protocol_schema::v1::{ContentBlock, SessionUpdate};
use async_trait::async_trait;
use secrecy::SecretString;
use thiserror::Error;

use crate::acp::protocol::AcpProtocolError;
use crate::acp::standard::{AcpPermissionMode, AcpPromptResult};

mod http;
pub(super) mod io;
mod pool;
mod pool_lifecycle;
mod pool_process;
mod pool_state;
mod pool_stream;
mod stdio;

pub use http::HttpAcpTransport;
pub use pool::PooledStdioAcpTransport;
pub use stdio::StdioAcpTransport;

/// Default maximum persistent stdio ACP processes per pool key.
pub const DEFAULT_STDIO_MAX_PROCESSES: usize = 1;
/// Default maximum ACP sessions multiplexed per persistent process.
pub const DEFAULT_STDIO_MAX_SESSIONS_PER_PROCESS: usize = 16;
/// Default idle TTL in seconds before pooled sessions/processes are reclaimed.
pub const DEFAULT_STDIO_IDLE_TTL_SECONDS: u64 = 300;

/// Event yielded by a live ACP prompt turn.
#[derive(Debug, Clone, PartialEq)]
pub enum AcpStepEvent {
    /// A standard `session/update` payload.
    Update(Box<SessionUpdate>),
    /// The terminal `session/prompt` response with normalized finish details and optional usage.
    Finished(AcpPromptResult),
}

/// ACP transport failure with retry classification and no secret material.
#[derive(Debug, Clone, Error)]
#[error("{message}")]
pub struct AcpTransportError {
    /// Operator-safe failure message.
    pub message: String,
    /// Whether retrying the transport may succeed.
    pub retryable: bool,
}

impl AcpTransportError {
    /// Creates a transport error.
    #[must_use]
    pub fn new(message: impl Into<String>, retryable: bool) -> Self {
        Self {
            message: message.into(),
            retryable,
        }
    }

    /// Creates a retryable transport error.
    #[must_use]
    pub fn retryable(message: impl Into<String>) -> Self {
        Self::new(message, true)
    }

    /// Creates a terminal transport/protocol error.
    #[must_use]
    pub fn terminal(message: impl Into<String>) -> Self {
        Self::new(message, false)
    }

    fn from_protocol(error: AcpProtocolError) -> Self {
        Self::terminal(error.to_string())
    }
}

pub(super) fn prompt_outcome_unknown(message: impl Into<String>) -> AcpTransportError {
    let message = message.into();
    let message = if message.contains("ACP prompt outcome unknown") {
        message
    } else {
        format!("ACP prompt outcome unknown: {message}")
    };
    AcpTransportError::terminal(message)
}

pub(super) fn trim_line(line: &[u8]) -> &[u8] {
    let mut end = line.len();
    while end > 0 && matches!(line[end - 1], b'\n' | b'\r') {
        end -= 1;
    }
    &line[..end]
}

pub(super) struct AbortOnDrop(pub(super) tokio::task::JoinHandle<()>);

impl AbortOnDrop {
    pub(super) fn abort(&self) {
        self.0.abort();
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Stdio subprocess transport configuration. `env` is the complete child environment.
#[derive(Clone)]
pub struct StdioAcpConfig {
    /// Executable command.
    pub command: String,
    /// Command arguments.
    pub args: Vec<String>,
    /// Explicit child environment variables; parent env is never inherited.
    pub env: BTreeMap<String, String>,
    /// Absolute working directory passed to `session/new`.
    pub cwd: String,
    /// Permission response policy for reverse `session/request_permission` requests.
    pub permission_mode: AcpPermissionMode,
    /// Maximum persistent processes per isolation key.
    pub max_processes: usize,
    /// Maximum ACP sessions multiplexed per process; `0` forces one-shot mode.
    pub max_sessions_per_process: usize,
    /// Idle TTL in seconds for cached session bindings and processes.
    pub idle_ttl_seconds: u64,
    /// Force one-shot per-step subprocess mode.
    pub ephemeral: bool,
    /// Explicitly share one trusted execution domain across workspaces.
    pub shared_trusted_execution_domain: bool,
}

impl StdioAcpConfig {
    /// Returns whether persistent process pooling is enabled.
    #[must_use]
    pub fn pooling_enabled(&self) -> bool {
        !self.ephemeral && self.max_sessions_per_process > 0
    }

    /// Validates transport and capacity configuration.
    pub fn validate(&self) -> Result<(), AcpTransportError> {
        if self.command.trim().is_empty() {
            return Err(AcpTransportError::terminal(
                "ACP stdio command must not be empty",
            ));
        }
        if self.cwd.trim().is_empty() || !std::path::Path::new(&self.cwd).is_absolute() {
            return Err(AcpTransportError::terminal(
                "ACP stdio cwd must be an absolute path",
            ));
        }
        if self.max_processes == 0 {
            return Err(AcpTransportError::terminal(
                "ACP stdio max_processes must be at least 1",
            ));
        }
        if self.pooling_enabled() && self.idle_ttl_seconds == 0 {
            return Err(AcpTransportError::terminal(
                "ACP stdio idle_ttl_seconds must be at least 1 when pooling is enabled",
            ));
        }
        Ok(())
    }
}

impl fmt::Debug for StdioAcpConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StdioAcpConfig")
            .field("command", &self.command)
            .field("args", &self.args)
            .field("env_keys", &self.env.keys().collect::<Vec<_>>())
            .field("cwd", &self.cwd)
            .field("permission_mode", &self.permission_mode)
            .field("max_processes", &self.max_processes)
            .field("max_sessions_per_process", &self.max_sessions_per_process)
            .field("idle_ttl_seconds", &self.idle_ttl_seconds)
            .field("ephemeral", &self.ephemeral)
            .field(
                "shared_trusted_execution_domain",
                &self.shared_trusted_execution_domain,
            )
            .finish()
    }
}

/// HTTP JSON-RPC transport configuration.
#[derive(Clone)]
pub struct HttpAcpConfig {
    /// Endpoint URL.
    pub url: String,
    /// Optional bearer token; never printed by `Debug` or errors.
    pub bearer_token: Option<SecretString>,
    /// Whether production SSRF/TLS restrictions apply.
    pub production: bool,
    /// Optional production host allowlist.
    pub allowed_hosts: Vec<String>,
    /// Absolute working directory passed to `session/new`.
    pub cwd: String,
    /// Permission response policy for reverse `session/request_permission` requests.
    pub permission_mode: AcpPermissionMode,
}

impl fmt::Debug for HttpAcpConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HttpAcpConfig")
            .field("url", &self.url)
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "<redacted>"),
            )
            .field("production", &self.production)
            .field("allowed_hosts", &self.allowed_hosts)
            .field("cwd", &self.cwd)
            .field("permission_mode", &self.permission_mode)
            .finish()
    }
}

/// ACP transport configuration.
#[derive(Clone, Debug)]
pub enum AcpTransportConfig {
    /// Run a pooled (or explicitly ephemeral) stdio subprocess transport.
    Stdio(StdioAcpConfig),
    /// POST JSON-RPC frames to an HTTP endpoint.
    Http(HttpAcpConfig),
}

/// Per-step session context and prompt inputs for one ACP prompt turn.
#[derive(Debug, Clone)]
pub struct AcpOpenRequest {
    /// Owning workspace id; isolates persistent processes unless sharing is explicitly enabled.
    pub workspace_id: String,
    /// Owning Runtide session id; keys persistent ACP session bindings.
    pub session_id: String,
    /// Requested model id from the frozen agent snapshot, when configured.
    pub model: Option<String>,
    /// Shared deterministic replay prompt for fresh or stateless ACP sessions.
    pub replay_prompt: Arc<Vec<ContentBlock>>,
    /// Shared incremental prompt sent only when a live, clean ACP session binding is reused.
    pub incremental_prompt: Option<Arc<Vec<ContentBlock>>>,
}

/// ACP transport that runs a standard `initialize` → `session/new` → `session/prompt` turn.
#[async_trait]
pub trait AcpTransport: Send + Sync {
    /// Opens an ACP session (reusing a pooled binding when allowed) and starts one prompt turn.
    ///
    /// Compatibility wrapper around [`AcpTransport::open_session`] followed by
    /// [`AcpStepStream::start_prompt`] sharing one timeout.
    async fn open(
        &self,
        request: AcpOpenRequest,
        timeout: Duration,
    ) -> Result<Box<dyn AcpStepStream>, AcpTransportError>;

    /// Performs only the session setup phase (`initialize`, `session/new`, optional model
    /// selection). No prompt is dispatched until [`AcpStepStream::start_prompt`] is called.
    ///
    /// The default implementation delegates to [`AcpTransport::open`] for backwards-compatible
    /// test/mock transports that do not dispatch prompts. Production transports MUST override
    /// this method; otherwise an `open` that dispatches a prompt would have its failures
    /// classified as retryable setup failures and could replay the prompt.
    async fn open_session(
        &self,
        request: AcpOpenRequest,
        timeout: Duration,
    ) -> Result<Box<dyn AcpStepStream>, AcpTransportError> {
        self.open(request, timeout).await
    }

    /// Shuts down persistent resources held by this transport (no-op for stateless transports).
    async fn shutdown(&self) -> Result<(), AcpTransportError> {
        Ok(())
    }
}

/// Live ACP prompt stream returned by an [`AcpTransport`].
#[async_trait]
pub trait AcpStepStream: Send {
    /// Returns the next standard update or terminal finish event.
    async fn next_event(&mut self) -> Result<Option<AcpStepEvent>, AcpTransportError>;

    /// Dispatches the prepared prompt for this session within `timeout`.
    ///
    /// The default is a no-op for backwards-compatible test/mock streams whose `open` has
    /// already dispatched the prompt. Transports that override [`AcpTransport::open_session`]
    /// must override this method to dispatch under the prompt-phase deadline.
    async fn start_prompt(&mut self, timeout: Duration) -> Result<(), AcpTransportError> {
        let _ = timeout;
        Ok(())
    }

    /// Sends the standard `session/cancel` notification for this ACP session.
    async fn cancel(&mut self) -> Result<(), AcpTransportError>;

    /// Closes this prompt stream and cleans up its session state; one-shot transports
    /// reap their child process, while pooled transports keep sibling sessions alive.
    async fn close(&mut self) -> Result<(), AcpTransportError>;
}
