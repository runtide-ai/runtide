// SPDX-License-Identifier: Apache-2.0

//! Shared lightweight HTTP/1.1 probe and metrics listener.
//!
//! Runtide worker processes and the environment worker launcher expose small operational
//! HTTP endpoints (`/healthz`, `/readyz`, `/metrics`) on an optional listener. This crate owns
//! the shared server mechanics: bounded request reading, request/response timeouts, connection
//! limits, GET/HEAD method validation, response framing, and listener task shutdown. Callers
//! supply route payloads through [`ProbeHandler`].

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

const MAX_REQUEST_BYTES: usize = 4096;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CONNECTIONS: usize = 64;
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(50);
const TEXT_CONTENT_TYPE: &str = "text/plain; charset=utf-8";
const METRICS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Errors returned when the probe listener cannot start.
#[derive(Debug, Error)]
pub enum ProbeError {
    /// The configured probe address could not be bound.
    #[error("cannot bind probe listener on {addr}: {source}")]
    Bind {
        /// Address that failed to bind.
        addr: SocketAddr,
        /// Underlying bind error.
        #[source]
        source: std::io::Error,
    },
}

/// Response payload returned by a probe route handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeResponse {
    status: u16,
    reason: &'static str,
    content_type: &'static str,
    body: String,
}

impl ProbeResponse {
    /// Creates a `200 OK` text response.
    #[must_use]
    pub fn ok(body: impl Into<String>) -> Self {
        Self::text(200, "OK", body)
    }

    /// Creates a `503 Service Unavailable` text response.
    #[must_use]
    pub fn service_unavailable(body: impl Into<String>) -> Self {
        Self::text(503, "Service Unavailable", body)
    }

    /// Creates a `404 Not Found` text response.
    #[must_use]
    pub fn not_found() -> Self {
        Self::text(404, "Not Found", "not found\n")
    }

    /// Creates a `200 OK` Prometheus text exposition response.
    #[must_use]
    pub fn metrics(body: impl Into<String>) -> Self {
        Self {
            status: 200,
            reason: "OK",
            content_type: METRICS_CONTENT_TYPE,
            body: body.into(),
        }
    }

    fn text(status: u16, reason: &'static str, body: impl Into<String>) -> Self {
        Self {
            status,
            reason,
            content_type: TEXT_CONTENT_TYPE,
            body: body.into(),
        }
    }
}

/// Caller-provided probe route handler.
///
/// The server validates GET/HEAD and strips the query string before calling [`respond`].
///
/// [`respond`]: ProbeHandler::respond
pub trait ProbeHandler: Send + Sync + 'static {
    /// Returns the response payload for a GET or HEAD request to `path`.
    fn respond(&self, path: &str) -> ProbeResponse;
}

/// Bound probe HTTP server.
pub struct ProbeServer {
    listener: TcpListener,
    label: &'static str,
    handler: Arc<dyn ProbeHandler>,
    settings: ProbeSettings,
}

impl fmt::Debug for ProbeServer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProbeServer")
            .field("listener", &self.listener)
            .field("label", &self.label)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy)]
struct ProbeSettings {
    max_request_bytes: usize,
    request_timeout: Duration,
    response_timeout: Duration,
    max_connections: usize,
    accept_retry_delay: Duration,
}

impl Default for ProbeSettings {
    fn default() -> Self {
        Self {
            max_request_bytes: MAX_REQUEST_BYTES,
            request_timeout: REQUEST_TIMEOUT,
            response_timeout: RESPONSE_TIMEOUT,
            max_connections: MAX_CONNECTIONS,
            accept_retry_delay: ACCEPT_RETRY_DELAY,
        }
    }
}

impl ProbeServer {
    /// Creates a server from a bound listener, a tracing label, and a route handler.
    #[must_use]
    pub fn new(listener: TcpListener, label: &'static str, handler: impl ProbeHandler) -> Self {
        Self::with_settings(listener, label, handler, ProbeSettings::default())
    }

    fn with_settings(
        listener: TcpListener,
        label: &'static str,
        handler: impl ProbeHandler,
        settings: ProbeSettings,
    ) -> Self {
        Self {
            listener,
            label,
            handler: Arc::new(handler),
            settings,
        }
    }

    /// Returns the address the listener is bound to.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Spawns the server on the current Tokio runtime.
    ///
    /// Dropping the returned handle aborts the listener task.
    #[must_use]
    pub fn spawn(self) -> ProbeHandle {
        ProbeHandle {
            task: tokio::spawn(self.run()),
        }
    }

    /// Serves probe requests until the task is aborted or accepting fails permanently.
    pub async fn run(self) {
        let connections = Arc::new(Semaphore::new(self.settings.max_connections));
        loop {
            let (stream, _) = match self.listener.accept().await {
                Ok(connection) => connection,
                Err(error) => {
                    tracing::warn!(%error, "{} probe accept failed; retrying", self.label);
                    tokio::time::sleep(self.settings.accept_retry_delay).await;
                    continue;
                }
            };
            let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else {
                tracing::debug!("{} probe connection limit reached", self.label);
                drop(stream);
                continue;
            };
            let handler = Arc::clone(&self.handler);
            let settings = self.settings;
            let label = self.label;
            tokio::spawn(async move {
                let _permit = permit;
                if let Err(error) = handle_connection(stream, handler, settings, label).await {
                    tracing::debug!(%error, "{} probe connection failed", label);
                }
            });
        }
    }
}

/// Running probe listener task; dropping this handle aborts the listener.
#[derive(Debug)]
pub struct ProbeHandle {
    task: tokio::task::JoinHandle<()>,
}

impl Drop for ProbeHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Binds a probe listener and spawns it on the current Tokio runtime.
pub async fn start_probe(
    addr: SocketAddr,
    label: &'static str,
    handler: impl ProbeHandler,
) -> Result<ProbeHandle, ProbeError> {
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|source| ProbeError::Bind { addr, source })?;
    Ok(ProbeServer::new(listener, label, handler).spawn())
}

async fn handle_connection(
    mut stream: TcpStream,
    handler: Arc<dyn ProbeHandler>,
    settings: ProbeSettings,
    label: &'static str,
) -> std::io::Result<()> {
    let request = match tokio::time::timeout(
        settings.request_timeout,
        read_request(&mut stream, settings.max_request_bytes),
    )
    .await
    {
        Ok(Ok(Some(request))) => request,
        Ok(Ok(None)) => return Ok(()),
        Ok(Err(error)) => {
            let response = error_response(400, "Bad Request", &format!("{error}\n"));
            let _ = write_response(&mut stream, &response, settings.response_timeout, label).await;
            return Ok(());
        }
        Err(_) => {
            let response = error_response(408, "Request Timeout", "request timed out\n");
            let _ = write_response(&mut stream, &response, settings.response_timeout, label).await;
            return Ok(());
        }
    };
    let response = response_for(&request, handler.as_ref());
    write_response(&mut stream, &response, settings.response_timeout, label).await
}

#[derive(Debug)]
struct EncodedResponse {
    head: String,
    body: String,
}

async fn write_response(
    stream: &mut TcpStream,
    response: &EncodedResponse,
    timeout: Duration,
    label: &'static str,
) -> std::io::Result<()> {
    tokio::time::timeout(timeout, async {
        stream.write_all(response.head.as_bytes()).await?;
        if !response.body.is_empty() {
            stream.write_all(response.body.as_bytes()).await?;
        }
        stream.shutdown().await
    })
    .await
    .map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!("{label} probe response timed out"),
        )
    })?
}

async fn read_request(
    stream: &mut TcpStream,
    max_request_bytes: usize,
) -> std::io::Result<Option<String>> {
    let mut buffer = Vec::with_capacity(1024);
    let mut scanned: usize = 0;
    loop {
        if buffer.len() >= max_request_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "request headers too large",
            ));
        }
        let mut chunk = [0_u8; 1024];
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Ok(None);
        }
        buffer.extend_from_slice(&chunk[..read]);
        let search_start = scanned.saturating_sub(3);
        if let Some(relative) = buffer[search_start..]
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
        {
            let index = search_start + relative;
            buffer.truncate(index);
            let request = String::from_utf8(buffer).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "request headers are not valid UTF-8",
                )
            })?;
            return Ok(Some(request));
        }
        scanned = buffer.len();
    }
}

fn response_for(request: &str, handler: &dyn ProbeHandler) -> EncodedResponse {
    let request_line = request.lines().next().unwrap_or_default();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default();
    let target = parts.next().unwrap_or_default();
    let version = parts.next().unwrap_or_default();
    if method.is_empty() || target.is_empty() || !version.starts_with("HTTP/1.") {
        return error_response(400, "Bad Request", "malformed request\n");
    }
    if method != "GET" && method != "HEAD" {
        return build_response(
            405,
            "Method Not Allowed",
            TEXT_CONTENT_TYPE,
            "method not allowed\n",
            false,
            "Allow: GET, HEAD\r\n",
        );
    }
    let path = target.split('?').next().unwrap_or(target);
    let response = handler.respond(path);
    build_response(
        response.status,
        response.reason,
        response.content_type,
        &response.body,
        method == "HEAD",
        "",
    )
}

fn error_response(status: u16, reason: &str, body: &str) -> EncodedResponse {
    build_response(status, reason, TEXT_CONTENT_TYPE, body, false, "")
}

fn build_response(
    status: u16,
    reason: &str,
    content_type: &str,
    body: &str,
    head: bool,
    extra_headers: &str,
) -> EncodedResponse {
    EncodedResponse {
        head: format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n{extra_headers}\r\n",
            body.len()
        ),
        body: if head { String::new() } else { body.to_owned() },
    }
}

mod tests;
