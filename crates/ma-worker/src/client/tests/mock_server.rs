// SPDX-License-Identifier: Apache-2.0

//! Minimal HTTP mock control plane shared by the worker client and worker protocol tests.
//!
//! Replies are recorded per request so tests assert on the wire the worker actually produced,
//! including request bodies and headers, rather than only on return values.
//!
//! Fidelity: this is a hermetic mock. It isolates the worker from a control plane so protocol
//! state machines can be driven deterministically; it is not evidence that a real Anthropic
//! endpoint behaves the same way. Wire shapes for decoding come from the recorded fixtures in
//! `crates/ma-worker/tests/fixtures/work/`, and mock replies carry full wire objects (including
//! fields the client ignores) rather than only the fields a parser happens to read.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

/// Upper bound for any single wait on the mock control plane: a missing request must fail the
/// test instead of hanging it.
pub(crate) const WAIT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug)]
pub(crate) struct CapturedRequest {
    pub(crate) method: String,
    /// Request target without the query string.
    pub(crate) path: String,
    /// Raw query string, without the leading `?`.
    pub(crate) query: String,
    pub(crate) headers: HashMap<String, String>,
    pub(crate) body: String,
}

impl CapturedRequest {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    pub(crate) fn json(&self) -> serde_json::Value {
        serde_json::from_str(&self.body).expect("json request body")
    }
}

#[derive(Clone)]
pub(crate) enum Reply {
    Json(u16, serde_json::Value),
    Body(u16, Vec<u8>),
    /// Server-sent events written in order, then the response ends so the client sees a
    /// disconnect and must resume from its cursor.
    Stream(Vec<Vec<u8>>),
    /// Server-sent events written in order, then the connection stays open.
    KeepOpen(Vec<Vec<u8>>),
    /// Close the connection without writing anything, as a dropped upstream would.
    Disconnect,
    /// Accept the connection and never answer, so callers observe a transport timeout.
    Hang,
    /// Wait on the gate, then write SSE frames and keep the connection open.
    GatedKeepOpen(Arc<Notify>, Vec<Vec<u8>>),
    /// Wait before serving the inner reply, so tests can observe an in-flight request.
    Delayed(Duration, Box<Reply>),
}

impl Reply {
    pub(crate) fn json(status: u16, body: serde_json::Value) -> Self {
        Self::Json(status, body)
    }

    /// The official error envelope: `{"type":"error","error":{...}}`.
    pub(crate) fn envelope(status: u16, error_type: &str, message: &str) -> Self {
        Self::Json(
            status,
            serde_json::json!({
                "type": "error",
                "error": {"type": error_type, "message": message},
            }),
        )
    }
}

/// One `(method, path pattern)` binding with the replies to serve for it. Patterns are exact, or
/// start with `*` to match any path with that suffix, which keeps route declarations readable
/// when the control plane prefixes paths with an environment or session id.
pub(crate) struct Route {
    method: String,
    pattern: String,
    replies: Arc<Mutex<VecDeque<Reply>>>,
}

pub(crate) fn route(
    method: impl Into<String>,
    pattern: impl Into<String>,
    replies: Vec<Reply>,
) -> Route {
    assert!(!replies.is_empty(), "route needs at least one reply");
    Route {
        method: method.into(),
        pattern: pattern.into(),
        replies: Arc::new(Mutex::new(replies.into())),
    }
}

fn pattern_matches(pattern: &str, path: &str) -> bool {
    match pattern.strip_prefix('*') {
        Some(suffix) => path.ends_with(suffix),
        None => path == pattern,
    }
}

/// One SSE frame with a monotonically increasing session event id.
pub(crate) fn frame(seq: i64, event: &str, data: &serde_json::Value) -> Vec<u8> {
    format!("id: {seq}\nevent: {event}\ndata: {data}\n\n").into_bytes()
}

/// Raw SSE bytes, for frames the parser must reject or cannot advance the cursor with.
pub(crate) fn raw_frame(text: &str) -> Vec<u8> {
    text.as_bytes().to_vec()
}

#[derive(Clone)]
struct MockState {
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    routes: Arc<Vec<Route>>,
    fallback: Arc<Vec<Reply>>,
    fallback_index: Arc<AtomicUsize>,
    notifications: Arc<Notify>,
}

impl MockState {
    /// Earlier replies of a queue are consumed one per request; the final reply then repeats, so
    /// a queue describes a sequence without predicting how often a caller retries.
    fn next_reply(&self, path: &str, method: &str) -> Reply {
        for route in self.routes.iter() {
            if route.method != method || !pattern_matches(&route.pattern, path) {
                continue;
            }
            let Ok(mut queue) = route.replies.lock() else {
                continue;
            };
            if queue.len() > 1 {
                if let Some(reply) = queue.pop_front() {
                    return reply;
                }
            } else if let Some(reply) = queue.front() {
                return reply.clone();
            }
        }
        if self.fallback.is_empty() {
            return Reply::envelope(404, "not_found_error", "unrouted");
        }
        let index = self.fallback_index.fetch_add(1, Ordering::SeqCst) % self.fallback.len();
        self.fallback[index].clone()
    }
}

pub(crate) struct MockServer {
    pub(crate) base_url: String,
    state: MockState,
    _task: tokio::task::JoinHandle<()>,
}

impl MockServer {
    pub(crate) async fn start(routes: Vec<Route>) -> MockServer {
        Self::start_with_fallback(
            routes,
            vec![Reply::envelope(404, "not_found_error", "unrouted")],
        )
        .await
    }

    /// Replies served for requests that match no route, consumed in order, then repeating the
    /// last one.
    pub(crate) async fn start_with_fallback(
        routes: Vec<Route>,
        fallback: Vec<Reply>,
    ) -> MockServer {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr: SocketAddr = listener.local_addr().expect("local addr");
        let state = MockState {
            requests: Arc::new(Mutex::new(Vec::new())),
            routes: Arc::new(routes),
            fallback: Arc::new(fallback),
            fallback_index: Arc::new(AtomicUsize::new(0)),
            notifications: Arc::new(Notify::new()),
        };
        let accepted = state.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    return;
                };
                let state = accepted.clone();
                tokio::spawn(async move {
                    let _ = serve_connection(socket, state).await;
                });
            }
        });
        MockServer {
            base_url: format!("http://{addr}"),
            state,
            _task: task,
        }
    }

    pub(crate) fn requests(&self) -> Vec<CapturedRequest> {
        self.state.requests.lock().expect("request lock").clone()
    }

    pub(crate) fn count(&self, method: &str, pattern: &str) -> usize {
        self.matching(method, pattern).len()
    }

    pub(crate) fn matching(&self, method: &str, pattern: &str) -> Vec<CapturedRequest> {
        self.requests()
            .iter()
            .filter(|request| request.method == method && pattern_matches(pattern, &request.path))
            .cloned()
            .collect()
    }

    /// Waits until `predicate` sees a recorded request; fails the test after [`WAIT_TIMEOUT`].
    async fn wait_for(&self, what: &str, predicate: impl Fn(&CapturedRequest) -> bool) {
        let deadline = tokio::time::Instant::now() + WAIT_TIMEOUT;
        loop {
            if self.requests().iter().any(&predicate) {
                return;
            }
            let notified = self.state.notifications.notified();
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                panic!("timed out after {WAIT_TIMEOUT:?} waiting for: {what}");
            }
        }
    }

    pub(crate) async fn await_request(&self, method: &str, pattern: &str) -> CapturedRequest {
        self.await_request_that("", |request| {
            request.method == method && pattern_matches(pattern, &request.path)
        })
        .await
    }

    pub(crate) async fn await_request_that(
        &self,
        what: &str,
        predicate: impl Fn(&CapturedRequest) -> bool,
    ) -> CapturedRequest {
        self.wait_for(what, &predicate).await;
        self.requests()
            .into_iter()
            .rev()
            .find(|request| predicate(request))
            .expect("matching request after wait")
    }

    pub(crate) async fn await_request_count(&self, method: &str, pattern: &str, count: usize) {
        let what = format!("at least {count} {method} {pattern} requests");
        self.wait_for(&what, |_| self.count(method, pattern) >= count)
            .await;
    }
}

async fn serve_connection(
    mut socket: tokio::net::TcpStream,
    state: MockState,
) -> std::io::Result<()> {
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 4096];
    let headers_end = loop {
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break position;
        }
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            return Ok(());
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    let head = String::from_utf8_lossy(&buffer[..headers_end]).to_string();
    let mut lines = head.lines();
    let Some(request_line) = lines.next() else {
        return Ok(());
    };
    let mut parts = request_line.split_whitespace();
    let (Some(method), Some(target)) = (parts.next(), parts.next()) else {
        return Ok(());
    };
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (path.to_owned(), query.to_owned()),
        None => (target.to_owned(), String::new()),
    };
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }
    let declared_body = headers
        .get("content-length")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = buffer[headers_end + 4..].to_vec();
    while body.len() < declared_body {
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..read]);
    }
    let reply = state.next_reply(&path, method);
    state
        .requests
        .lock()
        .expect("request lock")
        .push(CapturedRequest {
            method: method.to_owned(),
            path: path.clone(),
            query,
            headers,
            body: String::from_utf8_lossy(&body).to_string(),
        });
    state.notifications.notify_waiters();
    let mut reply = reply;
    loop {
        match reply {
            Reply::Delayed(delay, inner) => {
                let _ = tokio::time::timeout(delay, std::future::pending::<()>()).await;
                reply = *inner;
            }
            Reply::Disconnect => break,
            Reply::Hang => std::future::pending::<()>().await,
            Reply::GatedKeepOpen(gate, frames) => {
                gate.notified().await;
                write_stream(&mut socket, &frames, true).await?;
                break;
            }
            Reply::Json(status, value) => {
                write_response(&mut socket, status, "application/json", &value.to_string()).await?;
                break;
            }
            Reply::Body(status, bytes) => {
                write_body(
                    &mut socket,
                    status,
                    "application/octet-stream",
                    &bytes,
                    true,
                )
                .await?;
                break;
            }
            Reply::Stream(frames) => {
                write_stream(&mut socket, &frames, false).await?;
                break;
            }
            Reply::KeepOpen(frames) => {
                write_stream(&mut socket, &frames, true).await?;
                break;
            }
        }
    }
    let _ = socket.flush().await;
    Ok(())
}

async fn write_response(
    socket: &mut tokio::net::TcpStream,
    status: u16,
    content_type: &str,
    body: &str,
) -> std::io::Result<()> {
    write_body(socket, status, content_type, body.as_bytes(), true).await
}

async fn write_body(
    socket: &mut tokio::net::TcpStream,
    status: u16,
    content_type: &str,
    body: &[u8],
    close: bool,
) -> std::io::Result<()> {
    let headers = format!(
        "HTTP/1.1 {status} {}\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        reason_phrase(status),
        body.len()
    );
    socket.write_all(headers.as_bytes()).await?;
    socket.write_all(body).await?;
    let _ = close;
    Ok(())
}

/// Streams SSE frames without a content-length; the body ends with the connection. When `hold`
/// is set the connection stays open so the client keeps its stream cursor where it is.
async fn write_stream(
    socket: &mut tokio::net::TcpStream,
    frames: &[Vec<u8>],
    hold: bool,
) -> std::io::Result<()> {
    socket
        .write_all(
            b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n",
        )
        .await?;
    for frame in frames {
        socket.write_all(frame).await?;
        socket.flush().await?;
    }
    if hold {
        std::future::pending::<()>().await;
    }
    Ok(())
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        409 => "Conflict",
        412 => "Precondition Failed",
        422 => "Unprocessable Entity",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        _ => "Status",
    }
}
