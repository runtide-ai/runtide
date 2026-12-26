// SPDX-License-Identifier: Apache-2.0

//! Lightweight HTTP/1.1 liveness and metrics listener for the launcher.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

use crate::metrics::LauncherMetrics;

const MAX_REQUEST_BYTES: usize = 4096;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CONNECTIONS: usize = 64;
const TEXT_CONTENT_TYPE: &str = "text/plain; charset=utf-8";
const METRICS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Errors returned when the launcher probe listener cannot start.
#[derive(Debug, Error)]
pub enum ProbeError {
    /// The configured probe address could not be bound.
    #[error("cannot bind launcher probe listener on {addr}: {source}")]
    Bind {
        /// Address that failed to bind.
        addr: SocketAddr,
        /// Underlying bind error.
        #[source]
        source: std::io::Error,
    },
    /// Accepting a probe connection failed.
    #[error("launcher probe listener I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Shared state exposed by the launcher probe listener.
#[derive(Debug, Clone)]
pub struct ProbeState {
    /// Launcher metrics registry.
    pub metrics: Arc<LauncherMetrics>,
    /// Whether the reconcile loop is currently scheduling.
    pub scheduling: Arc<AtomicBool>,
}

impl ProbeState {
    /// Creates probe state from shared metrics and scheduling flag.
    #[must_use]
    pub fn new(metrics: Arc<LauncherMetrics>, scheduling: Arc<AtomicBool>) -> Self {
        Self {
            metrics,
            scheduling,
        }
    }
}

/// Running launcher probe listener task; dropping this handle aborts it.
#[derive(Debug)]
pub struct ProbeHandle {
    task: tokio::task::JoinHandle<()>,
}

impl Drop for ProbeHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Starts the probe listener when an address is configured.
pub async fn start_probe(
    addr: Option<SocketAddr>,
    state: ProbeState,
) -> Result<Option<ProbeHandle>, ProbeError> {
    let Some(addr) = addr else {
        return Ok(None);
    };
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|source| ProbeError::Bind { addr, source })?;
    let task = tokio::spawn(async move {
        let server = ProbeServer::new(listener, state);
        if let Err(error) = server.run().await {
            tracing::warn!(%error, "launcher probe listener stopped");
        }
    });
    Ok(Some(ProbeHandle { task }))
}

/// Bound launcher probe HTTP server.
#[derive(Debug)]
pub struct ProbeServer {
    listener: TcpListener,
    state: ProbeState,
}

impl ProbeServer {
    /// Creates a server from a bound listener and probe state.
    #[must_use]
    pub fn new(listener: TcpListener, state: ProbeState) -> Self {
        Self { listener, state }
    }

    /// Returns the address the listener is bound to.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Serves probe requests until the task is aborted.
    pub async fn run(self) -> Result<(), ProbeError> {
        let connections = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        loop {
            let (stream, _) = match self.listener.accept().await {
                Ok(connection) => connection,
                Err(error) => {
                    tracing::warn!(%error, "launcher probe accept failed; retrying");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };
            let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else {
                tracing::debug!("launcher probe connection limit reached");
                drop(stream);
                continue;
            };
            let state = self.state.clone();
            tokio::spawn(async move {
                let _permit = permit;
                if let Err(error) = handle_connection(stream, state).await {
                    tracing::debug!(%error, "launcher probe connection failed");
                }
            });
        }
    }
}

async fn handle_connection(mut stream: TcpStream, state: ProbeState) -> std::io::Result<()> {
    let request = match tokio::time::timeout(REQUEST_TIMEOUT, read_request(&mut stream)).await {
        Ok(Ok(Some(request))) => request,
        Ok(Ok(None)) => return Ok(()),
        Ok(Err(error)) => {
            let response = error_response(400, "Bad Request", &format!("{error}\n"));
            let _ = write_response(&mut stream, &response).await;
            return Ok(());
        }
        Err(_) => {
            let response = error_response(408, "Request Timeout", "request timed out\n");
            let _ = write_response(&mut stream, &response).await;
            return Ok(());
        }
    };
    let response = response_for(&request, &state);
    write_response(&mut stream, &response).await
}

async fn write_response(stream: &mut TcpStream, response: &str) -> std::io::Result<()> {
    tokio::time::timeout(RESPONSE_TIMEOUT, async {
        stream.write_all(response.as_bytes()).await?;
        stream.shutdown().await
    })
    .await
    .map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "launcher probe response timed out",
        )
    })?
}

async fn read_request(stream: &mut TcpStream) -> std::io::Result<Option<String>> {
    let mut buffer = Vec::with_capacity(1024);
    loop {
        if buffer.len() >= MAX_REQUEST_BYTES {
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
        if let Some(index) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            buffer.truncate(index);
            let request = String::from_utf8(buffer).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "request headers are not valid UTF-8",
                )
            })?;
            return Ok(Some(request));
        }
    }
}

fn response_for(request: &str, state: &ProbeState) -> String {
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
    let (status, reason, content_type, body) = match path {
        "/healthz" => {
            if state.scheduling.load(Ordering::Relaxed) {
                (200, "OK", TEXT_CONTENT_TYPE, "ok\n".to_owned())
            } else {
                (
                    503,
                    "Service Unavailable",
                    TEXT_CONTENT_TYPE,
                    "not scheduling\n".to_owned(),
                )
            }
        }
        "/metrics" => (200, "OK", METRICS_CONTENT_TYPE, state.metrics.render()),
        _ => (
            404,
            "Not Found",
            TEXT_CONTENT_TYPE,
            "not found\n".to_owned(),
        ),
    };
    build_response(status, reason, content_type, &body, method == "HEAD", "")
}

fn error_response(status: u16, reason: &str, body: &str) -> String {
    build_response(status, reason, TEXT_CONTENT_TYPE, body, false, "")
}

fn build_response(
    status: u16,
    reason: &str,
    content_type: &str,
    body: &str,
    head: bool,
    extra_headers: &str,
) -> String {
    let payload = if head { "" } else { body };
    format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n{extra_headers}\r\n{payload}",
        body.len()
    )
}
