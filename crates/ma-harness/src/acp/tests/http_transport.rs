// SPDX-License-Identifier: Apache-2.0

//! HTTP JSON-RPC transport contracts: per-status retry classification, bearer propagation,
//! the response size cap, secret-free failure text, and non-streaming prompt replies.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use secrecy::SecretString;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

use super::driver::{MockHost, step_input, user_event};
use crate::acp::{
    AcpBridgeConfig, AcpBridgeDriver, AcpOpenRequest, AcpPermissionMode, AcpTransport,
    AcpTransportConfig, AcpTransportError, ContentBlock, HttpAcpConfig, HttpAcpTransport,
    JsonRpcError, JsonRpcFrame, MAX_STEP_FRAME_BYTES, RequestId, TextContent, decode_frame,
    encode_frame,
};
use crate::driver::{DriverStepOutcome, HarnessDriver};
use crate::model::FinishReason;

/// Bearer value used to prove transport failures never echo credential material.
const BEARER_TOKEN: &str = "acp-http-bearer-secret-value";
/// Response body cap enforced by the HTTP transport (`MAX_HTTP_RESPONSE_BYTES`).
const MAX_HTTP_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
/// Step timeout generous enough for a scripted multi-request turn on loopback.
const STEP_TIMEOUT: Duration = Duration::from_secs(10);

/// One captured HTTP request: JSON-RPC method plus the `authorization` header value.
#[derive(Clone, Debug)]
struct Captured {
    method: String,
    authorization: Option<String>,
}

/// Scripted HTTP answer for one captured request frame.
struct Reply {
    status: u16,
    body: Vec<u8>,
}

impl Reply {
    /// JSON-RPC success frame with the echoed request id.
    fn result(id: &RequestId, result: Value) -> Self {
        let frame = JsonRpcFrame::Response {
            id: id.clone(),
            result,
        };
        Self {
            status: 200,
            body: encode_frame(&frame, MAX_STEP_FRAME_BYTES).expect("encode result frame"),
        }
    }

    /// JSON-RPC remote-error frame with the echoed request id.
    fn remote_error(id: &RequestId, code: i64, message: &str) -> Self {
        let frame = JsonRpcFrame::Error {
            id: id.clone(),
            error: JsonRpcError {
                code,
                message: message.to_owned(),
                data: None,
            },
        };
        Self {
            status: 200,
            body: encode_frame(&frame, MAX_STEP_FRAME_BYTES).expect("encode error frame"),
        }
    }

    /// Raw payload for a transport-level HTTP status.
    fn status(status: u16, body: Value) -> Self {
        Self {
            status,
            body: serde_json::to_vec(&body).expect("encode status body"),
        }
    }
}

type Responder = Box<dyn Fn(&JsonRpcFrame) -> Reply + Send + Sync + 'static>;

/// Standard `initialize` → `session/new` → `session/prompt` replies.
fn standard_agent(prompt_result: Value) -> Responder {
    Box::new(move |frame| match frame {
        JsonRpcFrame::Request(request) => match request.method.as_str() {
            "initialize" => Reply::result(&request.id, json!({"protocolVersion": 1})),
            "session/new" => Reply::result(&request.id, json!({"sessionId": "acp_http_1"})),
            "session/prompt" => Reply::result(&request.id, prompt_result.clone()),
            other => panic!("unexpected method {other}"),
        },
        other => panic!("expected a request frame, got {other:?}"),
    })
}

/// Endpoint that rejects every request with `status`.
fn refusing(status: u16) -> Responder {
    Box::new(move |_frame| {
        Reply::status(
            status,
            json!({"error": {"message": "upstream rejected the request"}}),
        )
    })
}

async fn read_request(socket: &mut TcpStream) -> (String, Vec<u8>) {
    let mut buffer = Vec::new();
    let header_end = loop {
        let mut chunk = [0u8; 8192];
        let read = socket.read(&mut chunk).await.expect("read headers");
        assert!(read > 0, "unexpected EOF while reading request headers");
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break position;
        }
    };
    let headers = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
    let content_length = headers
        .to_ascii_lowercase()
        .lines()
        .find_map(|line| line.strip_prefix("content-length:").map(str::trim))
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    let body_start = header_end + 4;
    while buffer.len() < body_start + content_length {
        let mut chunk = [0u8; 8192];
        let read = socket
            .read(&mut chunk)
            .await
            .expect("read request body bytes");
        assert!(read > 0, "unexpected EOF while reading request body");
        buffer.extend_from_slice(&chunk[..read]);
    }
    (
        headers,
        buffer[body_start..body_start + content_length].to_vec(),
    )
}

async fn serve(
    listener: TcpListener,
    expected: usize,
    seen: Arc<Mutex<Vec<Captured>>>,
    respond: Responder,
) {
    for _ in 0..expected {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let (headers, body) = read_request(&mut socket).await;
        let frame = decode_frame(&body, MAX_STEP_FRAME_BYTES).expect("decode request frame");
        let method = match &frame {
            JsonRpcFrame::Request(request) => request.method.clone(),
            JsonRpcFrame::Notification { method, .. } => method.clone(),
            other => panic!("expected an outbound frame, got {other:?}"),
        };
        let authorization = headers.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.trim()
                .eq_ignore_ascii_case("authorization")
                .then(|| value.trim().to_owned())
        });
        seen.lock().expect("seen").push(Captured {
            method,
            authorization,
        });
        let reply = respond(&frame);
        let header = format!(
            "HTTP/1.1 {} response\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            reply.status,
            reply.body.len()
        );
        // The client drops the connection mid-write in the oversized-response case.
        let _ = socket.write_all(header.as_bytes()).await;
        let _ = socket.write_all(&reply.body).await;
        let _ = socket.shutdown().await;
    }
}

/// Scripted loopback endpoint plus the requests it captured.
struct Endpoint {
    url: String,
    authority: String,
    seen: Arc<Mutex<Vec<Captured>>>,
    server: Option<JoinHandle<()>>,
}

impl Endpoint {
    fn methods(&self) -> Vec<String> {
        self.seen
            .lock()
            .expect("seen")
            .iter()
            .map(|captured| captured.method.clone())
            .collect()
    }

    /// Waits for the scripted replies to be served so captured requests are complete.
    async fn finish(&mut self) {
        let server = self.server.take().expect("server task");
        server.await.expect("server task");
    }
}

async fn serve_endpoint(expected: usize, respond: Responder) -> Endpoint {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let server = tokio::spawn(serve(listener, expected, Arc::clone(&seen), respond));
    Endpoint {
        authority: addr.to_string(),
        url: format!("http://{addr}"),
        seen,
        server: Some(server),
    }
}

fn http_config(url: String, bearer: Option<&str>) -> HttpAcpConfig {
    HttpAcpConfig {
        url,
        bearer_token: bearer.map(SecretString::from),
        production: false,
        allowed_hosts: Vec::new(),
        cwd: "/tmp".to_owned(),
        permission_mode: AcpPermissionMode::Deny,
    }
}

fn bridge_config(url: String, bearer: Option<&str>) -> AcpBridgeConfig {
    AcpBridgeConfig::new(
        "acp-http-contract",
        1,
        "HTTP contract test driver",
        AcpTransportConfig::Http(http_config(url, bearer)),
        AcpBridgeConfig::default_capabilities(),
    )
}

fn open_request() -> AcpOpenRequest {
    AcpOpenRequest {
        workspace_id: "ws_1".to_owned(),
        session_id: "sesn_1".to_owned(),
        model: None,
        replay_prompt: Arc::new(vec![ContentBlock::Text(TextContent::new("run"))]),
        incremental_prompt: None,
    }
}

/// Extracts a transport failure; the opened stream is not `Debug`, so `expect_err` is unusable.
async fn open_failure(endpoint: &Endpoint) -> AcpTransportError {
    let transport = HttpAcpTransport::new(http_config(endpoint.url.clone(), Some(BEARER_TOKEN)))
        .expect("http transport");
    match transport.open(open_request(), STEP_TIMEOUT).await {
        Ok(_stream) => panic!("expected the open to fail"),
        Err(error) => error,
    }
}

#[tokio::test]
async fn http_status_codes_classify_retryability_without_leaking_endpoint_or_token() {
    // Same status code, different meaning per class: client rejections are terminal (a retry
    // storm on 401 never succeeds), rate limits and server errors stay retryable.
    for (status, retryable) in [
        (400u16, false),
        (401, false),
        (403, false),
        (404, false),
        (409, false),
        (429, true),
        (500, true),
        (502, true),
        (503, true),
    ] {
        let mut endpoint = serve_endpoint(1, refusing(status)).await;
        let error = open_failure(&endpoint).await;
        assert_eq!(
            error.retryable, retryable,
            "retryability for status {status}: {error}"
        );
        assert!(
            error.message.contains(&status.to_string()),
            "status {status} missing from: {error}"
        );
        assert!(
            !error.message.contains(BEARER_TOKEN),
            "bearer token leaked: {error}"
        );
        assert!(
            !error.message.contains(&endpoint.authority),
            "endpoint leaked: {error}"
        );
        endpoint.finish().await;
    }
}

#[tokio::test]
async fn http_bearer_token_is_sent_on_every_request_and_never_echoed() {
    let updates = json!([
        {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "answer"}}
    ]);
    let prompt_result = json!({"stopReason": "end_turn", "updates": updates});
    let mut endpoint = serve_endpoint(3, standard_agent(prompt_result)).await;
    let driver = AcpBridgeDriver::new(bridge_config(endpoint.url.clone(), Some(BEARER_TOKEN)))
        .expect("driver");
    let host = MockHost::new();
    let input = step_input(vec![user_event()], STEP_TIMEOUT);
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    let DriverStepOutcome::Completed(completed) = outcome else {
        panic!("expected completed outcome");
    };
    assert_eq!(completed.output.texts, vec!["answer"]);
    endpoint.finish().await;
    assert_eq!(
        endpoint.methods(),
        vec!["initialize", "session/new", "session/prompt"]
    );
    let expected = format!("Bearer {BEARER_TOKEN}");
    let captured: Vec<Option<String>> = endpoint
        .seen
        .lock()
        .expect("seen")
        .iter()
        .map(|request| request.authorization.clone())
        .collect();
    assert!(
        captured
            .iter()
            .all(|header| header.as_deref() == Some(expected.as_str())),
        "bearer header must be sent on every request: {captured:?}"
    );

    // A rejected credential fails terminally and the failure text stays secret-free.
    let mut rejected = serve_endpoint(1, refusing(401)).await;
    let driver = AcpBridgeDriver::new(bridge_config(rejected.url.clone(), Some(BEARER_TOKEN)))
        .expect("driver");
    let host = MockHost::new();
    let input = step_input(vec![user_event()], STEP_TIMEOUT);
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    let DriverStepOutcome::Failed(failed) = outcome else {
        panic!("expected failed outcome for 401");
    };
    rejected.finish().await;
    assert!(!failed.failure.retryable, "401 must be terminal");
    assert!(
        !failed.failure.message.contains(BEARER_TOKEN),
        "bearer token leaked: {}",
        failed.failure.message
    );
    assert!(
        !failed.failure.message.contains(&rejected.authority),
        "endpoint leaked: {}",
        failed.failure.message
    );
}

#[tokio::test]
async fn http_response_over_the_size_cap_fails_without_leaking_endpoint_or_token() {
    let blob = "x".repeat(MAX_HTTP_RESPONSE_BYTES + 1024);
    let responder: Responder = Box::new(move |frame| {
        let JsonRpcFrame::Request(request) = frame else {
            panic!("expected a request frame");
        };
        Reply::status(
            200,
            json!({"jsonrpc": "2.0", "id": request.id, "result": {
                "protocolVersion": 1,
                "blob": blob
            }}),
        )
    });
    let mut endpoint = serve_endpoint(1, responder).await;
    let error = open_failure(&endpoint).await;
    assert!(
        !error.retryable,
        "size-cap breach must be terminal: {error}"
    );
    assert!(
        error.message.contains("exceeds size limit"),
        "unexpected size error: {error}"
    );
    assert!(
        !error.message.contains(BEARER_TOKEN),
        "bearer token leaked: {error}"
    );
    assert!(
        !error.message.contains(&endpoint.authority),
        "endpoint leaked: {error}"
    );
    endpoint.finish().await;
}

#[tokio::test]
async fn http_prompt_remote_error_is_terminal_and_reports_code_and_message() {
    let responder: Responder = Box::new(|frame| {
        let JsonRpcFrame::Request(request) = frame else {
            panic!("expected a request frame");
        };
        match request.method.as_str() {
            "initialize" => Reply::result(&request.id, json!({"protocolVersion": 1})),
            "session/new" => Reply::result(&request.id, json!({"sessionId": "acp_http_1"})),
            "session/prompt" => {
                Reply::remote_error(&request.id, -32000, "quota exhausted for the account")
            }
            other => panic!("unexpected method {other}"),
        }
    });
    let mut endpoint = serve_endpoint(3, responder).await;
    let driver = AcpBridgeDriver::new(bridge_config(endpoint.url.clone(), None)).expect("driver");
    let host = MockHost::new();
    let mut input = step_input(vec![user_event()], STEP_TIMEOUT);
    input.max_attempts = 2;
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    let DriverStepOutcome::Failed(failed) = outcome else {
        panic!("expected failed outcome for a prompt remote error");
    };
    endpoint.finish().await;
    assert_eq!(
        endpoint.methods(),
        vec!["initialize", "session/new", "session/prompt"],
        "a remote prompt error is never re-POSTed"
    );
    assert!(!failed.failure.retryable, "remote error must be terminal");
    assert!(!failed.exhausted, "terminal failure is not exhaustion");
    assert_eq!(host.attempts.lock().expect("attempts").len(), 1);
    assert!(host.retries.lock().expect("retries").is_empty());
    assert!(
        failed.failure.message.contains("-32000"),
        "code missing from: {}",
        failed.failure.message
    );
    assert!(
        failed.failure.message.contains("quota exhausted"),
        "upstream message missing from: {}",
        failed.failure.message
    );
}

#[tokio::test]
async fn http_setup_remote_error_classifies_transient_and_protocol_codes() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let attempts = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&attempts);
    let responder: Responder = Box::new(move |frame| {
        let JsonRpcFrame::Request(request) = frame else {
            panic!("expected a request frame");
        };
        match request.method.as_str() {
            "initialize" => {
                if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    Reply::remote_error(&request.id, -32603, "agent is starting")
                } else {
                    Reply::result(&request.id, json!({"protocolVersion": 1}))
                }
            }
            "session/new" => Reply::result(&request.id, json!({"sessionId": "acp_http_1"})),
            "session/prompt" => Reply::result(&request.id, json!({"stopReason": "end_turn"})),
            other => panic!("unexpected method {other}"),
        }
    });
    let mut endpoint = serve_endpoint(4, responder).await;
    let driver = AcpBridgeDriver::new(bridge_config(endpoint.url.clone(), None)).expect("driver");
    let host = MockHost::new();
    let mut input = step_input(vec![user_event()], STEP_TIMEOUT);
    input.max_attempts = 2;
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    assert!(
        matches!(outcome, DriverStepOutcome::Completed(_)),
        "a transient setup error must retry to completion"
    );
    endpoint.finish().await;
    assert_eq!(
        endpoint.methods(),
        vec!["initialize", "initialize", "session/new", "session/prompt"]
    );
    assert_eq!(host.retries.lock().expect("retries").len(), 1);

    let responder: Responder = Box::new(|frame| {
        let JsonRpcFrame::Request(request) = frame else {
            panic!("expected a request frame");
        };
        if request.method == "initialize" {
            Reply::remote_error(&request.id, -32601, "Method not found")
        } else {
            panic!("protocol-shape setup errors must not retry");
        }
    });
    let mut endpoint = serve_endpoint(1, responder).await;
    let driver = AcpBridgeDriver::new(bridge_config(endpoint.url.clone(), None)).expect("driver");
    let host = MockHost::new();
    let mut input = step_input(vec![user_event()], STEP_TIMEOUT);
    input.max_attempts = 3;
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    let DriverStepOutcome::Failed(failed) = outcome else {
        panic!("expected failed outcome for a protocol error");
    };
    endpoint.finish().await;
    assert!(
        !failed.failure.retryable,
        "protocol code must stay terminal"
    );
    assert!(!failed.exhausted);
    assert_eq!(host.attempts.lock().expect("attempts").len(), 1);
    assert!(host.retries.lock().expect("retries").is_empty());
    assert!(
        failed.failure.message.contains("-32601"),
        "code missing from: {}",
        failed.failure.message
    );
}

#[tokio::test]
async fn http_stop_reason_only_reply_completes_without_previews_or_fabricated_text() {
    // A standard endpoint returns only `stopReason`: the inline `updates` member is a Runtide
    // preview extension, so a compliant endpoint produces no preview frames and no invented
    // assistant text.
    let mut endpoint = serve_endpoint(3, standard_agent(json!({"stopReason": "end_turn"}))).await;
    let driver = AcpBridgeDriver::new(bridge_config(endpoint.url.clone(), None)).expect("driver");
    let host = MockHost::new();
    let input = step_input(vec![user_event()], STEP_TIMEOUT);
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    let DriverStepOutcome::Completed(completed) = outcome else {
        panic!("expected completed outcome for a stopReason-only reply");
    };
    endpoint.finish().await;
    assert_eq!(
        endpoint.methods(),
        vec!["initialize", "session/new", "session/prompt"]
    );
    assert_eq!(completed.output.finish.reason, FinishReason::Stop);
    assert!(
        completed.output.texts.is_empty(),
        "no text may be invented for a chunk-less reply: {:?}",
        completed.output.texts
    );
    assert!(completed.message_event_id.is_none());
    assert!(completed.thinking_event_id.is_none());
    assert!(
        host.previews.lock().expect("previews").is_empty(),
        "a chunk-less reply must not emit preview events"
    );
}

#[tokio::test]
async fn http_client_error_never_retries_while_server_error_retries_to_exhaustion() {
    let mut denied = serve_endpoint(1, refusing(401)).await;
    let driver = AcpBridgeDriver::new(bridge_config(denied.url.clone(), None)).expect("driver");
    let host = MockHost::new();
    let mut input = step_input(vec![user_event()], STEP_TIMEOUT);
    input.max_attempts = 3;
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    let DriverStepOutcome::Failed(failed) = outcome else {
        panic!("expected failed outcome for 401");
    };
    denied.finish().await;
    assert_eq!(
        denied.methods().len(),
        1,
        "a rejected request must not be re-POSTed"
    );
    assert_eq!(host.attempts.lock().expect("attempts").len(), 1);
    assert!(host.retries.lock().expect("retries").is_empty());
    assert!(!failed.exhausted, "terminal failure is not exhaustion");

    let mut broken = serve_endpoint(2, refusing(503)).await;
    let driver = AcpBridgeDriver::new(bridge_config(broken.url.clone(), None)).expect("driver");
    let host = MockHost::new();
    let mut input = step_input(vec![user_event()], STEP_TIMEOUT);
    input.max_attempts = 2;
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    let DriverStepOutcome::Failed(failed) = outcome else {
        panic!("expected failed outcome for 503");
    };
    broken.finish().await;
    assert_eq!(
        broken.methods().len(),
        2,
        "a server error retries up to max_attempts"
    );
    assert!(
        !broken
            .methods()
            .iter()
            .any(|method| method == "session/prompt"),
        "a setup failure must never dispatch a prompt"
    );
    assert_eq!(host.attempts.lock().expect("attempts").len(), 2);
    assert_eq!(host.retries.lock().expect("retries").len(), 1);
    assert!(failed.failure.retryable, "503 must stay retryable");
    assert!(failed.exhausted, "attempts must end exhausted");
}
