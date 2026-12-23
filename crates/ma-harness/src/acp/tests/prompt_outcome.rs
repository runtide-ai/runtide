// SPDX-License-Identifier: Apache-2.0

//! Prompt-dispatch outcome contracts: once `session/prompt` is dispatched, prompt-phase failures
//! are terminal, never retried by the driver, and honestly report an unknown outcome.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

use super::driver::{MockHost, step_input, user_event};
use crate::acp::{
    AcpBridgeConfig, AcpBridgeDriver, AcpOpenRequest, AcpPermissionMode, AcpStepEvent,
    AcpStepStream, AcpTransport, AcpTransportConfig, AcpTransportError, ContentBlock,
    HttpAcpConfig, JsonRpcFrame, MAX_STEP_FRAME_BYTES, PooledStdioAcpTransport, RequestId,
    StdioAcpConfig, TextContent, decode_frame, encode_frame,
};
use crate::driver::{DriverStepOutcome, HarnessDriver};

const TURN_TIMEOUT: Duration = Duration::from_secs(2);

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_file(label: &str) -> std::path::PathBuf {
    let serial = TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
    std::env::temp_dir().join(format!(
        "runtide-acp-prompt-outcome-{}-{serial}-{label}",
        std::process::id()
    ))
}

fn text(value: &str) -> ContentBlock {
    ContentBlock::Text(TextContent::new(value))
}

fn open_request(session_id: &str, replay: &str, incremental: Option<&str>) -> AcpOpenRequest {
    AcpOpenRequest {
        workspace_id: "ws_1".to_owned(),
        session_id: session_id.to_owned(),
        model: None,
        replay_prompt: vec![text(replay)],
        incremental_prompt: incremental.map(|prompt| vec![text(prompt)]),
    }
}

fn log_methods(path: &std::path::Path) -> Vec<Value> {
    let raw = std::fs::read_to_string(path).unwrap_or_default();
    raw.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("log line JSON"))
        .collect()
}

fn count_method(lines: &[Value], method: &str) -> usize {
    lines
        .iter()
        .filter(|line| line["method"].as_str() == Some(method))
        .count()
}

#[derive(Clone, Copy)]
enum PromptMode {
    Hang,
    Status(u16),
}

struct HttpOutcomeEndpoint {
    url: String,
    seen: Arc<Mutex<Vec<String>>>,
    task: JoinHandle<()>,
}

impl HttpOutcomeEndpoint {
    async fn start(mode: PromptMode) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_for_server = Arc::clone(&seen);
        let task = tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.expect("accept");
                let seen = Arc::clone(&seen_for_server);
                tokio::spawn(async move {
                    handle_http_connection(socket, mode, seen).await;
                });
            }
        });
        Self {
            url: format!("http://{addr}"),
            seen,
            task,
        }
    }

    fn methods(&self) -> Vec<String> {
        self.seen.lock().expect("seen").clone()
    }

    async fn stop(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}

async fn read_http_request(socket: &mut TcpStream) -> Option<(Vec<u8>, Vec<u8>)> {
    let mut buffer = Vec::new();
    let header_end = loop {
        let mut chunk = [0u8; 8192];
        let read = socket.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break position;
        }
    };
    let headers = buffer[..header_end].to_vec();
    let header_text = String::from_utf8_lossy(&headers).to_ascii_lowercase();
    let content_length = header_text
        .lines()
        .find_map(|line| line.strip_prefix("content-length:").map(str::trim))
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    let body_start = header_end + 4;
    while buffer.len() < body_start + content_length {
        let mut chunk = [0u8; 8192];
        let read = socket.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    Some((
        headers,
        buffer[body_start..body_start + content_length].to_vec(),
    ))
}

async fn write_http_reply(socket: &mut TcpStream, status: u16, body: &[u8]) {
    let reason = match status {
        200 => "OK",
        429 => "Too Many Requests",
        503 => "Service Unavailable",
        _ => "Error",
    };
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    let _ = socket.write_all(header.as_bytes()).await;
    let _ = socket.write_all(body).await;
    let _ = socket.shutdown().await;
}

fn frame_body(id: &RequestId, result: Value) -> Vec<u8> {
    let frame = JsonRpcFrame::Response {
        id: id.clone(),
        result,
    };
    encode_frame(&frame, MAX_STEP_FRAME_BYTES).expect("encode response")
}

async fn handle_http_connection(
    mut socket: TcpStream,
    mode: PromptMode,
    seen: Arc<Mutex<Vec<String>>>,
) {
    let Some((_, body)) = read_http_request(&mut socket).await else {
        return;
    };
    let Ok(frame) = decode_frame(&body, MAX_STEP_FRAME_BYTES) else {
        return;
    };
    let (method, id) = match &frame {
        JsonRpcFrame::Request(request) => (request.method.clone(), Some(request.id.clone())),
        JsonRpcFrame::Notification { method, .. } => (method.clone(), None),
        _ => return,
    };
    seen.lock().expect("seen").push(method.clone());
    match method.as_str() {
        "initialize" => {
            let Some(id) = id else { return };
            let body = frame_body(&id, json!({"protocolVersion": 1}));
            write_http_reply(&mut socket, 200, &body).await;
        }
        "session/new" => {
            let Some(id) = id else { return };
            let body = frame_body(&id, json!({"sessionId": "acp_http_outcome_1"}));
            write_http_reply(&mut socket, 200, &body).await;
        }
        "session/prompt" => match mode {
            PromptMode::Hang => {
                std::future::pending::<()>().await;
            }
            PromptMode::Status(status) => {
                let body = serde_json::to_vec(&json!({
                    "error": {"message": "upstream prompt rejected"}
                }))
                .expect("status body");
                write_http_reply(&mut socket, status, &body).await;
            }
        },
        "session/cancel" => {
            let body = frame_body(&RequestId::Number(0), json!({}));
            write_http_reply(&mut socket, 200, &body).await;
        }
        _ => {}
    }
}

fn http_outcome_driver(url: String, turn_timeout: Duration) -> AcpBridgeDriver {
    let config = AcpBridgeConfig::new(
        "acp-http-outcome",
        1,
        "HTTP prompt outcome test driver",
        AcpTransportConfig::Http(HttpAcpConfig {
            url,
            bearer_token: None,
            production: false,
            allowed_hosts: Vec::new(),
            cwd: "/tmp".to_owned(),
            permission_mode: AcpPermissionMode::Deny,
        }),
        AcpBridgeConfig::default_capabilities(),
    )
    .with_turn_timeout(turn_timeout);
    AcpBridgeDriver::new(config).expect("build HTTP driver")
}

async fn assert_http_prompt_failure(mode: PromptMode, expected_fragments: &[&str]) {
    let endpoint = HttpOutcomeEndpoint::start(mode).await;
    let driver = http_outcome_driver(endpoint.url.clone(), TURN_TIMEOUT);
    let host = MockHost::new();
    let mut input = step_input(vec![user_event()], Duration::from_secs(5));
    input.max_attempts = 2;
    let outcome = tokio::time::timeout(Duration::from_secs(10), driver.execute_step(&host, &input))
        .await
        .expect("prompt outcome failure must not hang")
        .expect("step");
    let DriverStepOutcome::Failed(failed) = outcome else {
        panic!("expected failed outcome, got {outcome:?}");
    };
    assert!(!failed.failure.retryable, "{}", failed.failure.message);
    assert!(
        failed
            .failure
            .message
            .contains("ACP prompt outcome unknown"),
        "{}",
        failed.failure.message
    );
    assert!(
        expected_fragments
            .iter()
            .any(|fragment| failed.failure.message.contains(fragment)),
        "missing any of {expected_fragments:?} in {}",
        failed.failure.message
    );
    assert!(
        host.retries.lock().expect("retries").is_empty(),
        "a dispatched prompt failure must not retry"
    );
    assert_eq!(host.attempts.lock().expect("attempts").len(), 1);
    let methods = endpoint.methods();
    endpoint.stop().await;
    assert_eq!(
        count_method_str(&methods, "session/prompt"),
        1,
        "{methods:?}"
    );
    assert_eq!(count_method_str(&methods, "session/new"), 1, "{methods:?}");
}

fn count_method_str(methods: &[String], expected: &str) -> usize {
    methods.iter().filter(|method| *method == expected).count()
}

#[tokio::test]
async fn http_prompt_timeout_is_terminal_and_never_replays() {
    assert_http_prompt_failure(PromptMode::Hang, &["timed out", "error sending request"]).await;
}

#[tokio::test]
async fn http_prompt_5xx_and_429_are_terminal_and_never_replay() {
    for status in [503u16, 429] {
        let expected = status.to_string();
        assert_http_prompt_failure(PromptMode::Status(status), &[expected.as_str()]).await;
    }
}

const HANG_AFTER_PROMPT_MOCK: &str = r#"
import json, os, sys

log_path = os.environ["MOCK_LOG"]
log = open(log_path, "a")

def note(obj):
    log.write(json.dumps(obj) + "\n")
    log.flush()

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def recv():
    line = sys.stdin.readline()
    if not line:
        sys.exit(0)
    return json.loads(line)

init = recv()
note({"method": "initialize"})
send({"jsonrpc": "2.0", "id": init["id"], "result": {"protocolVersion": 1}})
new = recv()
note({"method": "session/new"})
send({"jsonrpc": "2.0", "id": new["id"], "result": {"sessionId": "acp_sess_hang"}})
prompt = recv()
note({"method": "session/prompt"})
for line in sys.stdin:
    try:
        frame = json.loads(line)
    except ValueError:
        continue
    method = frame.get("method")
    if method:
        note({"method": method})
"#;

#[tokio::test]
async fn stdio_and_pool_prompt_timeout_is_terminal_and_never_replays() {
    for ephemeral in [false, true] {
        let log_path = temp_file(&format!("hang-{ephemeral}.jsonl"));
        let mut env = BTreeMap::new();
        env.insert("MOCK_LOG".to_owned(), log_path.display().to_string());
        let config = AcpBridgeConfig::new(
            "acp-stdio-outcome",
            1,
            "stdio prompt outcome test driver",
            AcpTransportConfig::Stdio(StdioAcpConfig {
                command: "/usr/bin/python3".to_owned(),
                args: vec!["-c".to_owned(), HANG_AFTER_PROMPT_MOCK.to_owned()],
                env,
                cwd: "/tmp".to_owned(),
                permission_mode: AcpPermissionMode::Deny,
                max_processes: 1,
                max_sessions_per_process: if ephemeral { 0 } else { 16 },
                idle_ttl_seconds: 300,
                ephemeral,
                shared_trusted_execution_domain: false,
            }),
            AcpBridgeConfig::default_capabilities(),
        )
        .with_turn_timeout(TURN_TIMEOUT);
        let driver = AcpBridgeDriver::new(config).expect("build stdio driver");
        let host = MockHost::new();
        let mut input = step_input(vec![user_event()], Duration::from_secs(5));
        input.max_attempts = 2;
        let outcome =
            tokio::time::timeout(Duration::from_secs(10), driver.execute_step(&host, &input))
                .await
                .expect("prompt timeout must not hang")
                .expect("step");
        let DriverStepOutcome::Failed(failed) = outcome else {
            panic!("expected failed outcome for ephemeral={ephemeral}, got {outcome:?}");
        };
        assert!(
            !failed.failure.retryable,
            "prompt timeout must be terminal (ephemeral={ephemeral}): {}",
            failed.failure.message
        );
        assert!(
            failed
                .failure
                .message
                .contains("ACP prompt outcome unknown"),
            "{}",
            failed.failure.message
        );
        assert!(
            failed.failure.message.contains("timed out"),
            "{}",
            failed.failure.message
        );
        assert!(
            host.retries.lock().expect("retries").is_empty(),
            "a dispatched prompt failure must not retry (ephemeral={ephemeral})"
        );
        assert_eq!(host.attempts.lock().expect("attempts").len(), 1);
        driver.shutdown().await.expect("shutdown ACP pool");
        let lines = log_methods(&log_path);
        let _ = std::fs::remove_file(&log_path);
        assert_eq!(
            count_method(&lines, "session/new"),
            1,
            "only one session/new (ephemeral={ephemeral})"
        );
        assert_eq!(
            count_method(&lines, "session/prompt"),
            1,
            "only one prompt replay (ephemeral={ephemeral})"
        );
    }
}

const SETUP_HANG_MOCK: &str = r#"
import json, os, sys

log = open(os.environ["MOCK_LOG"], "a")

def note(method):
    log.write(json.dumps({"method": method}) + "\n")
    log.flush()

for line in sys.stdin:
    try:
        frame = json.loads(line)
    except ValueError:
        continue
    method = frame.get("method")
    if method:
        note(method)
"#;

#[tokio::test]
async fn stdio_setup_timeout_stays_retryable_and_never_sends_prompt() {
    let log_path = temp_file("setup-timeout.jsonl");
    let mut env = BTreeMap::new();
    env.insert("MOCK_LOG".to_owned(), log_path.display().to_string());
    let config = AcpBridgeConfig::new(
        "acp-stdio-setup-timeout",
        1,
        "stdio setup timeout test driver",
        AcpTransportConfig::Stdio(StdioAcpConfig {
            command: "/usr/bin/python3".to_owned(),
            args: vec!["-c".to_owned(), SETUP_HANG_MOCK.to_owned()],
            env,
            cwd: "/tmp".to_owned(),
            permission_mode: AcpPermissionMode::Deny,
            max_processes: 1,
            max_sessions_per_process: 16,
            idle_ttl_seconds: 300,
            ephemeral: false,
            shared_trusted_execution_domain: false,
        }),
        AcpBridgeConfig::default_capabilities(),
    )
    .with_turn_timeout(Duration::from_secs(1));
    let driver = AcpBridgeDriver::new(config).expect("build stdio driver");
    let host = MockHost::new();
    let mut input = step_input(vec![user_event()], Duration::from_secs(5));
    input.max_attempts = 2;
    let outcome = tokio::time::timeout(Duration::from_secs(10), driver.execute_step(&host, &input))
        .await
        .expect("setup timeout retry must not hang")
        .expect("step");
    let DriverStepOutcome::Failed(failed) = outcome else {
        panic!("expected failed outcome, got {outcome:?}");
    };
    assert!(failed.failure.retryable, "{}", failed.failure.message);
    assert!(
        failed.failure.message.contains("timed out"),
        "{}",
        failed.failure.message
    );
    assert!(failed.exhausted);
    assert_eq!(host.attempts.lock().expect("attempts").len(), 2);
    assert_eq!(host.retries.lock().expect("retries").len(), 1);
    driver.shutdown().await.expect("shutdown stdio pool");
    let lines = log_methods(&log_path);
    let _ = std::fs::remove_file(&log_path);
    assert!(
        count_method(&lines, "initialize") >= 1,
        "setup attempts must have started"
    );
    assert_eq!(count_method(&lines, "session/new"), 0);
    assert_eq!(count_method(&lines, "session/prompt"), 0);
}

const MULTIPLEX_MOCK: &str = r#"
import json, os, sys

log_path = os.environ["MOCK_LOG"]
log = open(log_path, "a")

def note(obj):
    log.write(json.dumps(obj) + "\n")
    log.flush()

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def recv():
    line = sys.stdin.readline()
    if not line:
        sys.exit(0)
    return json.loads(line)

note({"event": "start", "pid": os.getpid()})
sessions = 0
while True:
    frame = recv()
    method = frame.get("method")
    params = frame.get("params") or {}
    if method == "initialize":
        note({"method": "initialize"})
        send({"jsonrpc": "2.0", "id": frame["id"], "result": {"protocolVersion": 1}})
    elif method == "session/new":
        sessions += 1
        note({"method": "session/new"})
        send({"jsonrpc": "2.0", "id": frame["id"], "result": {"sessionId": "acp-%d" % sessions}})
    elif method == "session/prompt":
        sid = params["sessionId"]
        content = "".join(block.get("text", "") for block in params.get("prompt", []))
        note({"method": "session/prompt", "sessionId": sid, "text": content})
        send({"jsonrpc": "2.0", "method": "session/update",
              "params": {"sessionId": sid, "update": {"sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "ok"}}}})
        send({"jsonrpc": "2.0", "id": frame["id"], "result": {"stopReason": "end_turn"}})
    elif method == "session/cancel":
        note({"method": "session/cancel"})
"#;

#[tokio::test]
async fn pooled_unstarted_stream_drop_and_close_release_slot_without_binding() {
    let log_path = temp_file("unstarted.jsonl");
    let mut env = BTreeMap::new();
    env.insert("MOCK_LOG".to_owned(), log_path.display().to_string());
    let transport = PooledStdioAcpTransport::new(
        "acp-pool-unstarted",
        1,
        StdioAcpConfig {
            command: "/usr/bin/python3".to_owned(),
            args: vec!["-c".to_owned(), MULTIPLEX_MOCK.to_owned()],
            env,
            cwd: "/tmp".to_owned(),
            permission_mode: AcpPermissionMode::Deny,
            max_processes: 1,
            max_sessions_per_process: 1,
            idle_ttl_seconds: 300,
            ephemeral: false,
            shared_trusted_execution_domain: false,
        },
    )
    .expect("pooled transport");

    let first = transport
        .open_session(
            open_request("sesn_1", "round-one", None),
            Duration::from_secs(5),
        )
        .await
        .expect("first setup");
    let lines = log_methods(&log_path);
    assert_eq!(count_method(&lines, "session/new"), 1);
    assert_eq!(count_method(&lines, "session/prompt"), 0);
    drop(first);

    let mut second = tokio::time::timeout(
        Duration::from_millis(500),
        transport.open_session(
            open_request("sesn_1", "round-two", Some("incremental-ignored")),
            Duration::from_millis(500),
        ),
    )
    .await
    .expect("drop before start_prompt must release the reservation")
    .expect("second setup");
    let lines = log_methods(&log_path);
    assert_eq!(count_method(&lines, "session/new"), 2);
    assert_eq!(count_method(&lines, "session/prompt"), 0);
    second.close().await.expect("close unstarted stream");

    let mut third = tokio::time::timeout(
        Duration::from_millis(500),
        transport.open_session(
            open_request(
                "sesn_1",
                "full-round-three",
                Some("incremental-should-not-be-used"),
            ),
            Duration::from_millis(500),
        ),
    )
    .await
    .expect("close before start_prompt must release the reservation")
    .expect("third setup");
    let lines = log_methods(&log_path);
    assert_eq!(count_method(&lines, "session/new"), 3);
    third
        .start_prompt(Duration::from_secs(5))
        .await
        .expect("start third prompt");
    loop {
        let event = tokio::time::timeout(Duration::from_secs(2), third.next_event())
            .await
            .expect("third event deadline")
            .expect("third event")
            .expect("third event present");
        if matches!(event, AcpStepEvent::Finished(_)) {
            break;
        }
    }
    third.close().await.expect("close third stream");
    transport.close_pool().await.expect("close pool");

    let lines = log_methods(&log_path);
    let _ = std::fs::remove_file(&log_path);
    assert_eq!(count_method(&lines, "session/new"), 3);
    assert_eq!(count_method(&lines, "session/prompt"), 1);
    let prompt = lines
        .iter()
        .find(|line| line["method"].as_str() == Some("session/prompt"))
        .expect("prompt log line");
    assert_eq!(
        prompt["text"].as_str(),
        Some("full-round-three"),
        "unstarted streams must not create a reusable binding"
    );
    let mut pids: Vec<u64> = lines
        .iter()
        .filter(|line| line["event"].as_str() == Some("start"))
        .filter_map(|line| line["pid"].as_u64())
        .collect();
    pids.sort_unstable();
    pids.dedup();
    assert_eq!(pids.len(), 1, "capacity slot reuse kept the same process");
}

fn transport_driver(config: AcpBridgeConfig, transport: Arc<dyn AcpTransport>) -> AcpBridgeDriver {
    AcpBridgeDriver::with_transport(config, transport)
}

fn probe_config() -> AcpBridgeConfig {
    AcpBridgeConfig::new(
        "acp-prompt-outcome",
        1,
        "prompt outcome mock driver",
        AcpTransportConfig::Stdio(StdioAcpConfig {
            command: "/bin/true".to_owned(),
            args: Vec::new(),
            env: BTreeMap::new(),
            cwd: "/tmp".to_owned(),
            permission_mode: AcpPermissionMode::Deny,
            max_processes: 1,
            max_sessions_per_process: 16,
            idle_ttl_seconds: 300,
            ephemeral: false,
            shared_trusted_execution_domain: false,
        }),
        AcpBridgeConfig::default_capabilities(),
    )
    .with_turn_timeout(Duration::from_secs(5))
}

struct FailingStream {
    error: AcpTransportError,
    canceled: Arc<AtomicUsize>,
    closed: Arc<AtomicUsize>,
}

#[async_trait]
impl AcpStepStream for FailingStream {
    async fn next_event(&mut self) -> Result<Option<AcpStepEvent>, AcpTransportError> {
        Err(self.error.clone())
    }

    async fn cancel(&mut self) -> Result<(), AcpTransportError> {
        self.canceled.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn close(&mut self) -> Result<(), AcpTransportError> {
        self.closed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct FailingTransport {
    error: AcpTransportError,
    canceled: Arc<AtomicUsize>,
    closed: Arc<AtomicUsize>,
}

#[async_trait]
impl AcpTransport for FailingTransport {
    async fn open(
        &self,
        _request: AcpOpenRequest,
        _timeout: Duration,
    ) -> Result<Box<dyn AcpStepStream>, AcpTransportError> {
        Ok(Box::new(FailingStream {
            error: self.error.clone(),
            canceled: Arc::clone(&self.canceled),
            closed: Arc::clone(&self.closed),
        }))
    }
}

#[tokio::test]
async fn stream_transport_error_after_prompt_dispatch_is_terminal_outcome_unknown() {
    let canceled = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(FailingTransport {
        error: AcpTransportError::retryable("temporary stream disconnect"),
        canceled: Arc::clone(&canceled),
        closed: Arc::clone(&closed),
    });
    let driver = transport_driver(probe_config(), transport);
    let host = MockHost::new();
    let mut input = step_input(vec![user_event()], Duration::from_secs(5));
    input.max_attempts = 2;
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    let DriverStepOutcome::Failed(failed) = outcome else {
        panic!("expected failed outcome, got {outcome:?}");
    };
    assert!(!failed.failure.retryable, "{}", failed.failure.message);
    assert!(
        failed
            .failure
            .message
            .contains("ACP prompt outcome unknown"),
        "{}",
        failed.failure.message
    );
    assert!(
        failed
            .failure
            .message
            .contains("temporary stream disconnect"),
        "{}",
        failed.failure.message
    );
    assert!(host.retries.lock().expect("retries").is_empty());
    assert_eq!(host.attempts.lock().expect("attempts").len(), 1);
    assert_eq!(canceled.load(Ordering::SeqCst), 1);
    assert_eq!(closed.load(Ordering::SeqCst), 1);
}
