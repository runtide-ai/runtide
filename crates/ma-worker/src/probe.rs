// SPDX-License-Identifier: Apache-2.0

//! Lightweight HTTP/1.1 probe and metrics listener for the worker process.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};

use crate::config::{ConfigError, WorkerConfig};

const ENV_WORKER_PROBE_ADDR: &str = "MA_WORKER_PROBE_ADDR";
const MAX_REQUEST_BYTES: usize = 4096;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CONNECTIONS: usize = 64;
const TEXT_CONTENT_TYPE: &str = "text/plain; charset=utf-8";
const METRICS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Errors returned when the worker probe listener cannot start or serve.
#[derive(Debug, Error)]
pub enum ProbeError {
    /// The configured probe address could not be bound.
    #[error(
        "cannot bind worker probe listener on {addr}: {source}; set {ENV_WORKER_PROBE_ADDR} to an available address such as 0.0.0.0:9090 or unset it to disable the probe listener"
    )]
    Bind {
        /// Address that failed to bind.
        addr: SocketAddr,
        /// Underlying bind error.
        #[source]
        source: std::io::Error,
    },
    /// Accepting or serving a probe connection failed.
    #[error("worker probe listener I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Parses `MA_WORKER_PROBE_ADDR`; an empty value disables the listener.
pub(crate) fn parse_probe_addr(raw: &str) -> Result<Option<SocketAddr>, ConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let addr = trimmed.parse::<SocketAddr>().map_err(|_| {
        ConfigError::Invalid(format!(
            "invalid {ENV_WORKER_PROBE_ADDR} value {trimmed:?}: expected a socket address such as 0.0.0.0:9090"
        ))
    })?;
    if addr.port() == 0 {
        return Err(ConfigError::Invalid(format!(
            "invalid {ENV_WORKER_PROBE_ADDR} value {trimmed:?}: port 0 is not allowed"
        )));
    }
    Ok(Some(addr))
}

/// Metadata and metric values exposed by the worker probe listener.
#[derive(Debug, Clone)]
pub struct WorkerProbe {
    worker_id: String,
    environment_id: String,
    concurrency: usize,
}

impl WorkerProbe {
    /// Builds probe metadata from validated worker configuration.
    #[must_use]
    pub fn new(config: &WorkerConfig) -> Self {
        Self {
            worker_id: config.worker_id.clone(),
            environment_id: config.environment_id.clone(),
            concurrency: config.concurrency,
        }
    }

    /// Renders the Prometheus text exposition.
    #[must_use]
    pub fn render_metrics(&self, active: bool) -> String {
        let active_value = u8::from(active);
        format!(
            "# HELP runtide_worker_up Whether the worker probe listener is serving.\n\
             # TYPE runtide_worker_up gauge\n\
             runtide_worker_up 1\n\
             # HELP runtide_worker_active Whether the worker is accepting and processing work (0 while shutting down).\n\
             # TYPE runtide_worker_active gauge\n\
             runtide_worker_active {active_value}\n\
             # HELP runtide_worker_concurrency Configured concurrent work slots.\n\
             # TYPE runtide_worker_concurrency gauge\n\
             runtide_worker_concurrency {}\n\
             # HELP runtide_worker_info Worker identity metadata.\n\
             # TYPE runtide_worker_info gauge\n\
             runtide_worker_info{{worker_id=\"{}\",environment_id=\"{}\"}} 1\n",
            self.concurrency,
            escape_label_value(&self.worker_id),
            escape_label_value(&self.environment_id),
        )
    }
}

fn escape_label_value(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            other => escaped.push(other),
        }
    }
    escaped
}

/// Running worker probe listener task; dropping this handle aborts the listener.
#[derive(Debug)]
pub struct ProbeHandle {
    task: tokio::task::JoinHandle<()>,
}

impl Drop for ProbeHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Starts the probe listener when `MA_WORKER_PROBE_ADDR` is configured.
pub async fn start_probe(
    config: &WorkerConfig,
    shutdown: watch::Receiver<bool>,
) -> Result<Option<ProbeHandle>, ProbeError> {
    let Some(addr) = config.probe_addr else {
        return Ok(None);
    };
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|source| ProbeError::Bind { addr, source })?;
    let state = Arc::new(WorkerProbe::new(config));
    let task = tokio::spawn(async move {
        let server = ProbeServer::new(listener, state, shutdown);
        if let Err(error) = server.run().await {
            tracing::warn!(%error, "worker probe listener stopped");
        }
    });
    Ok(Some(ProbeHandle { task }))
}

/// Bound worker probe HTTP server.
#[derive(Debug)]
pub struct ProbeServer {
    listener: TcpListener,
    state: Arc<WorkerProbe>,
    shutdown: watch::Receiver<bool>,
}

impl ProbeServer {
    /// Creates a server from a bound listener, probe metadata, and shutdown watch.
    #[must_use]
    pub fn new(
        listener: TcpListener,
        state: Arc<WorkerProbe>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        Self {
            listener,
            state,
            shutdown,
        }
    }

    /// Returns the address the listener is bound to.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Serves probe requests until the task is aborted or accepting fails.
    ///
    /// The shutdown watch marks `/readyz` as unavailable (`503`) while the worker drains; the
    /// listener stays open so Kubernetes observes the unready state before process exit.
    pub async fn run(self) -> Result<(), ProbeError> {
        let connections = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        loop {
            let (stream, _) = match self.listener.accept().await {
                Ok(connection) => connection,
                Err(error) => {
                    tracing::warn!(%error, "worker probe accept failed; retrying");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };
            let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else {
                tracing::debug!("worker probe connection limit reached");
                drop(stream);
                continue;
            };
            let state = Arc::clone(&self.state);
            let shutdown = self.shutdown.clone();
            tokio::spawn(async move {
                let _permit = permit;
                if let Err(error) = handle_connection(stream, state, shutdown).await {
                    tracing::debug!(%error, "worker probe connection failed");
                }
            });
        }
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    state: Arc<WorkerProbe>,
    shutdown: watch::Receiver<bool>,
) -> std::io::Result<()> {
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
    let shutting_down = *shutdown.borrow();
    let response = response_for(&request, &state, shutting_down);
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
            "worker probe response timed out",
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

fn response_for(request: &str, state: &WorkerProbe, shutting_down: bool) -> String {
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
        "/healthz" => (200, "OK", TEXT_CONTENT_TYPE, "ok\n".to_owned()),
        "/readyz" if shutting_down => (
            503,
            "Service Unavailable",
            TEXT_CONTENT_TYPE,
            "shutting down\n".to_owned(),
        ),
        "/readyz" => (200, "OK", TEXT_CONTENT_TYPE, "ready\n".to_owned()),
        "/metrics" => (
            200,
            "OK",
            METRICS_CONTENT_TYPE,
            state.render_metrics(!shutting_down),
        ),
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

mod tests;
