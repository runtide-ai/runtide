// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use secrecy::SecretString;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::StoredEvent;
use crate::acp::{
    AcpBridgeConfig, AcpBridgeDriver, AcpOpenRequest, AcpPermissionMode, AcpStepEvent,
    AcpStepStream, AcpTransport, AcpTransportConfig, AcpTransportError, HttpAcpConfig,
    JsonRpcFrame, RequestId, StdioAcpConfig, decode_frame, encode_frame,
};
use crate::driver::{
    AttemptStartOutcome, DriverAttemptRef, DriverAttemptRetry, DriverAttemptStart, DriverError,
    DriverStepInput, DriverStepOutcome, HarnessDriver, HarnessHost, HarnessLane,
};
use crate::model::{FinishDetails, FinishReason};
use crate::provider::{ModelProviderRoute, ProviderFailure};
use crate::registry::HarnessRegistry;

pub(super) fn step_input(events: Vec<StoredEvent>, step_timeout: Duration) -> DriverStepInput {
    DriverStepInput {
        workspace_id: "ws_1".to_owned(),
        session_id: "sesn_1".to_owned(),
        thread_id: "thr_1".to_owned(),
        session_status: "running".to_owned(),
        idle_requires_action: false,
        agent_snapshot: json!({
            "system": "system",
            "tools": []
        }),
        events: Arc::from(events),
        attempts: HashMap::new(),
        discovered_mcp: BTreeMap::new(),
        mcp_exposure: crate::policy::McpExposurePlan::default(),
        memory_stores: Vec::new(),
        skills: Vec::new(),
        max_attempts: 1,
        step_timeout,
    }
}

pub(super) fn user_event() -> StoredEvent {
    StoredEvent {
        seq: 1,
        id: "evt_user".to_owned(),
        thread_id: Some("thr_1".to_owned()),
        event_type: "user.message".to_owned(),
        data: json!({"type":"user.message","id":"evt_user","content":[{"type":"text","text":"run"}]}),
    }
}

#[derive(Default)]
pub(super) struct MockHost {
    pub(super) interrupt_after: Option<usize>,
    pub(super) interrupt_checks: Mutex<usize>,
    pub(super) renew_ok: bool,
    pub(super) lease_interval: Duration,
    pub(super) attempts: Mutex<Vec<DriverAttemptStart>>,
    pub(super) retries: Mutex<Vec<DriverAttemptRetry>>,
    pub(super) previews: Mutex<Vec<(String, Value)>>,
}

mod thinking;

impl MockHost {
    pub(super) fn new() -> Self {
        Self {
            renew_ok: true,
            lease_interval: Duration::from_secs(1),
            ..Self::default()
        }
    }
}

#[async_trait]
impl HarnessHost for MockHost {
    fn resolve_model(
        &self,
        _model: &Value,
    ) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Err(ProviderFailure {
            message: "unused".to_owned(),
            retryable: false,
            retry_after: None,
            error_type: "model_request_failed_error".to_owned(),
            context_overflow: false,
        })
    }

    async fn check_interrupt(&self) -> Result<bool, DriverError> {
        let mut checks = self.interrupt_checks.lock().expect("interrupt checks");
        *checks += 1;
        Ok(self
            .interrupt_after
            .is_some_and(|threshold| *checks >= threshold))
    }

    async fn renew_lease(&self) -> Result<bool, DriverError> {
        Ok(self.renew_ok)
    }

    fn lease_renew_interval(&self) -> Duration {
        self.lease_interval
    }

    async fn emit_preview(&self, event: &str, data: Value) {
        self.previews
            .lock()
            .expect("previews")
            .push((event.to_owned(), data));
    }

    async fn begin_attempt(
        &self,
        start: DriverAttemptStart,
    ) -> Result<AttemptStartOutcome, DriverError> {
        let mut attempts = self.attempts.lock().expect("attempts");
        attempts.push(start.clone());
        let index = attempts.len();
        Ok(AttemptStartOutcome::Started(DriverAttemptRef {
            start_id: format!("start_{index}"),
            attempt_id: format!("attempt_{index}"),
            provider_id: start.provider_id,
            wire_model: start.wire_model,
            manifest: json!({}),
        }))
    }

    async fn record_attempt_retry(&self, retry: DriverAttemptRetry) -> Result<(), DriverError> {
        self.retries.lock().expect("retries").push(retry);
        Ok(())
    }
}

struct PendingTransport {
    canceled: Arc<Mutex<usize>>,
    closed: Arc<Mutex<usize>>,
    events: Vec<AcpStepEvent>,
}

struct PendingStream {
    canceled: Arc<Mutex<usize>>,
    closed: Arc<Mutex<usize>>,
    events: VecDeque<AcpStepEvent>,
}

#[async_trait]
impl AcpTransport for PendingTransport {
    async fn open(
        &self,
        _request: AcpOpenRequest,
        _timeout: Duration,
    ) -> Result<Box<dyn AcpStepStream>, AcpTransportError> {
        Ok(Box::new(PendingStream {
            canceled: Arc::clone(&self.canceled),
            closed: Arc::clone(&self.closed),
            events: self.events.clone().into(),
        }))
    }
}

#[async_trait]
impl AcpStepStream for PendingStream {
    async fn next_event(&mut self) -> Result<Option<AcpStepEvent>, AcpTransportError> {
        if let Some(event) = self.events.pop_front() {
            return Ok(Some(event));
        }
        std::future::pending().await
    }

    async fn cancel(&mut self) -> Result<(), AcpTransportError> {
        *self.canceled.lock().expect("canceled") += 1;
        Ok(())
    }

    async fn close(&mut self) -> Result<(), AcpTransportError> {
        *self.closed.lock().expect("closed") += 1;
        Ok(())
    }
}

fn http_config(url: String, permission_mode: AcpPermissionMode) -> AcpBridgeConfig {
    AcpBridgeConfig::new(
        "acp-http",
        1,
        "HTTP ACP test driver",
        AcpTransportConfig::Http(HttpAcpConfig {
            url,
            bearer_token: None,
            production: false,
            allowed_hosts: Vec::new(),
            cwd: "/tmp".to_owned(),
            permission_mode,
        }),
        AcpBridgeConfig::default_capabilities(),
    )
}

fn stdio_config(mode: &str, permission_mode: AcpPermissionMode) -> AcpBridgeConfig {
    let mut env = BTreeMap::new();
    env.insert("ACP_PROBE".to_owned(), "allowed".to_owned());
    env.insert("MOCK_MODE".to_owned(), mode.to_owned());
    AcpBridgeConfig::new(
        "acp-stdio",
        1,
        "stdio ACP test driver",
        AcpTransportConfig::Stdio(StdioAcpConfig {
            command: "/usr/bin/python3".to_owned(),
            args: vec!["-c".to_owned(), STDIO_MOCK.to_owned()],
            env,
            cwd: "/tmp".to_owned(),
            permission_mode,
            max_processes: 1,
            max_sessions_per_process: 16,
            idle_ttl_seconds: 300,
            ephemeral: false,
            shared_trusted_execution_domain: false,
        }),
        AcpBridgeConfig::default_capabilities(),
    )
}

pub(super) fn transport_probe_config(id: &str, description: &str) -> AcpBridgeConfig {
    AcpBridgeConfig::new(
        id,
        1,
        description,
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
}

const STDIO_MOCK: &str = r#"
import json, os, sys
mode = os.environ.get("MOCK_MODE", "standard")
def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
def recv():
    line = sys.stdin.readline()
    if not line:
        sys.exit(0)
    return json.loads(line)
init = recv()
send({"jsonrpc": "2.0", "id": init["id"], "result": {"protocolVersion": 1}})
new = recv()
send({"jsonrpc": "2.0", "id": new["id"], "result": {"sessionId": "acp_sess_1"}})
prompt = recv()
sid = prompt["params"]["sessionId"]
if mode == "env":
    send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": sid, "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "env=%s;home=%s;ma=%s;cwd=%s" % (os.environ.get("ACP_PROBE", "unset"), os.environ.get("HOME", "unset"), os.environ.get("MA_DATABASE_URL", "unset"), os.getcwd())}}}})
    send({"jsonrpc": "2.0", "id": prompt["id"], "result": {"stopReason": "end_turn"}})
else:
    send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": sid, "update": {"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": "thinking"}}}})
    send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": sid, "update": {"sessionUpdate": "plan", "entries": []}}})
    send({"jsonrpc": "2.0", "id": 10, "method": "session/request_permission", "params": {"sessionId": sid, "toolCall": {"toolCallId": "call_1", "title": "run"}, "options": [{"optionId": "allow_1", "name": "Allow", "kind": "allow_once"}, {"optionId": "reject_1", "name": "Reject", "kind": "reject_once"}]}})
    permission = recv()
    outcome = permission["result"]["outcome"]
    selected = outcome.get("optionId") if outcome.get("outcome") == "selected" else outcome.get("outcome")
    send({"jsonrpc": "2.0", "id": 11, "method": "fs/read_text_file", "params": {"sessionId": sid, "path": "/tmp/x"}})
    unsupported = recv()
    code = unsupported.get("error", {}).get("code")
    send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": sid, "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "selected=%s;fs=%s" % (selected, code)}}}})
    send({"jsonrpc": "2.0", "id": prompt["id"], "result": {"stopReason": "end_turn"}})
for line in sys.stdin:
    pass
"#;

async fn serve_http_standard(listener: TcpListener, seen: Arc<Mutex<Vec<String>>>) {
    for index in 0..3 {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let mut buffer = Vec::new();
        let header_end = loop {
            let mut chunk = [0u8; 4096];
            let read = socket.read(&mut chunk).await.expect("read");
            assert!(read > 0, "unexpected EOF");
            buffer.extend_from_slice(&chunk[..read]);
            if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                break position;
            }
        };
        let header = String::from_utf8_lossy(&buffer[..header_end]).to_ascii_lowercase();
        let content_length = header
            .lines()
            .find_map(|line| line.strip_prefix("content-length:").map(str::trim))
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0);
        let body_start = header_end + 4;
        while buffer.len() < body_start + content_length {
            let mut chunk = [0u8; 4096];
            let read = socket.read(&mut chunk).await.expect("read body");
            assert!(read > 0, "unexpected EOF in body");
            buffer.extend_from_slice(&chunk[..read]);
        }
        let frame = decode_frame(
            &buffer[body_start..body_start + content_length],
            4 * 1024 * 1024,
        )
        .expect("decode request");
        let JsonRpcFrame::Request(request) = frame else {
            panic!("expected request");
        };
        seen.lock().expect("seen").push(request.method.clone());
        let result = match request.method.as_str() {
            "initialize" => {
                assert_eq!(
                    request.params.as_ref().expect("params")["protocolVersion"],
                    1
                );
                json!({"protocolVersion": 1})
            }
            "session/new" => {
                let params = request.params.as_ref().expect("params");
                assert_eq!(params["cwd"], "/tmp");
                assert_eq!(params["mcpServers"], json!([]));
                json!({"sessionId": "acp_sess_1"})
            }
            "session/prompt" => {
                let params = request.params.as_ref().expect("params");
                assert_eq!(params["sessionId"], "acp_sess_1");
                json!({"stopReason": "end_turn", "updates": [
                    {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "answer"}}
                ]})
            }
            other => panic!("unexpected method {other} at {index}"),
        };
        let response = JsonRpcFrame::Response {
            id: request.id.clone(),
            result,
        };
        let body = encode_frame(&response, 4 * 1024 * 1024).expect("encode response");
        let header = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        );
        socket
            .write_all(header.as_bytes())
            .await
            .expect("write header");
        socket.write_all(&body).await.expect("write body");
    }
}

#[tokio::test]
async fn http_transport_executes_standard_lifecycle_without_cancel() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let server = tokio::spawn(serve_http_standard(listener, Arc::clone(&seen)));
    let driver = AcpBridgeDriver::new(http_config(
        format!("http://{addr}"),
        AcpPermissionMode::Deny,
    ))
    .expect("build HTTP driver");
    let host = MockHost::new();
    let input = step_input(vec![user_event()], Duration::from_secs(2));
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    let DriverStepOutcome::Completed(completed) = outcome else {
        panic!("expected completed outcome");
    };
    assert_eq!(completed.output.texts, vec!["answer"]);
    assert_eq!(completed.output.finish.reason, FinishReason::Stop);
    {
        let previews = host.previews.lock().expect("previews");
        assert!(previews.iter().any(|(event, _)| event == "event_delta"));
    }
    server.await.expect("server task");
    assert_eq!(
        &*seen.lock().expect("seen"),
        &["initialize", "session/new", "session/prompt"]
    );
}

#[tokio::test]
async fn http_transport_rejects_wrong_initialize_id() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let mut buffer = Vec::new();
        let header_end = loop {
            let mut chunk = [0u8; 4096];
            let read = socket.read(&mut chunk).await.expect("read");
            assert!(read > 0, "unexpected EOF");
            buffer.extend_from_slice(&chunk[..read]);
            if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                break position;
            }
        };
        let header = String::from_utf8_lossy(&buffer[..header_end]).to_ascii_lowercase();
        let content_length = header
            .lines()
            .find_map(|line| line.strip_prefix("content-length:").map(str::trim))
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0);
        let body_start = header_end + 4;
        while buffer.len() < body_start + content_length {
            let mut chunk = [0u8; 4096];
            let read = socket.read(&mut chunk).await.expect("read body");
            assert!(read > 0, "unexpected EOF in body");
            buffer.extend_from_slice(&chunk[..read]);
        }
        let response = JsonRpcFrame::Response {
            id: RequestId::Number(99),
            result: json!({"protocolVersion": 1}),
        };
        let body = encode_frame(&response, 4 * 1024 * 1024).expect("encode response");
        let header = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        );
        socket.write_all(header.as_bytes()).await.expect("write");
        socket.write_all(&body).await.expect("write body");
    });
    let driver = AcpBridgeDriver::new(http_config(
        format!("http://{addr}"),
        AcpPermissionMode::Deny,
    ))
    .expect("build HTTP driver");
    let host = MockHost::new();
    let input = step_input(vec![user_event()], Duration::from_secs(2));
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    let DriverStepOutcome::Failed(failed) = outcome else {
        panic!("expected failed outcome");
    };
    assert!(
        failed.failure.message.contains("initialize response id"),
        "{}",
        failed.failure.message
    );
    server.await.expect("server task");
}

#[tokio::test]
async fn stdio_transport_clears_parent_environment_and_round_trips() {
    let driver = AcpBridgeDriver::new(stdio_config("env", AcpPermissionMode::Deny))
        .expect("build stdio driver");
    let host = MockHost::new();
    let input = step_input(vec![user_event()], Duration::from_secs(2));
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    let DriverStepOutcome::Completed(completed) = outcome else {
        panic!("expected completed outcome");
    };
    let expected_cwd = std::fs::canonicalize("/tmp").expect("canonical /tmp");
    assert_eq!(
        completed.output.texts,
        vec![format!(
            "env=allowed;home=unset;ma=unset;cwd={}",
            expected_cwd.display()
        )]
    );
}

#[tokio::test]
async fn stdio_bidirectional_permission_and_unsupported_reverse_requests() {
    for (mode, expected) in [
        (AcpPermissionMode::Deny, "selected=reject_1;fs=-32601"),
        (AcpPermissionMode::AllowOnce, "selected=allow_1;fs=-32601"),
    ] {
        let driver =
            AcpBridgeDriver::new(stdio_config("standard", mode)).expect("build stdio driver");
        let host = MockHost::new();
        let input = step_input(vec![user_event()], Duration::from_secs(5));
        let outcome = driver.execute_step(&host, &input).await.expect("step");
        let DriverStepOutcome::Completed(completed) = outcome else {
            panic!("expected completed outcome for {mode:?}");
        };
        assert_eq!(completed.output.texts, vec![expected]);
        assert!(completed.output.has_reasoning);
        assert!(completed.output.tool_calls.is_empty());
    }
}

#[tokio::test]
async fn interrupt_during_step_cancels_transport_and_returns_interrupted_attempt() {
    let canceled = Arc::new(Mutex::new(0));
    let closed = Arc::new(Mutex::new(0));
    let transport = Arc::new(PendingTransport {
        canceled: Arc::clone(&canceled),
        closed: Arc::clone(&closed),
        events: Vec::new(),
    });
    let config = transport_probe_config("acp-interrupt", "interrupt test driver");
    let driver = AcpBridgeDriver::with_transport(config, transport);
    let host = MockHost {
        interrupt_after: Some(2),
        ..MockHost::new()
    };
    let input = step_input(vec![user_event()], Duration::from_secs(5));
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    assert!(matches!(outcome, DriverStepOutcome::InterruptedAttempt(_)));
    assert!(*canceled.lock().expect("canceled") > 0);
    assert!(*closed.lock().expect("closed") > 0);
}

#[tokio::test]
async fn lease_loss_during_step_cancels_transport_and_returns_lease_lost() {
    let canceled = Arc::new(Mutex::new(0));
    let closed = Arc::new(Mutex::new(0));
    let transport = Arc::new(PendingTransport {
        canceled: Arc::clone(&canceled),
        closed: Arc::clone(&closed),
        events: Vec::new(),
    });
    let config = transport_probe_config("acp-lease", "lease test driver");
    let driver = AcpBridgeDriver::with_transport(config, transport);
    let host = MockHost {
        renew_ok: false,
        lease_interval: Duration::from_millis(10),
        ..MockHost::new()
    };
    let input = step_input(vec![user_event()], Duration::from_secs(5));
    let error = driver
        .execute_step(&host, &input)
        .await
        .expect_err("lease lost");
    assert!(matches!(error, DriverError::LeaseLost { .. }));
    assert!(*canceled.lock().expect("canceled") > 0);
    assert!(*closed.lock().expect("closed") > 0);
}

#[tokio::test]
async fn idle_requires_action_skips_running_only_pre_attempt_interrupt() {
    let canceled = Arc::new(Mutex::new(0));
    let closed = Arc::new(Mutex::new(0));
    let transport = Arc::new(PendingTransport {
        canceled: Arc::clone(&canceled),
        closed: Arc::clone(&closed),
        events: vec![AcpStepEvent::Finished(
            crate::acp::AcpPromptResult::finish_only(FinishDetails::new(FinishReason::Stop)),
        )],
    });
    let config = transport_probe_config("acp-idle", "idle interrupt test");
    let driver = AcpBridgeDriver::with_transport(config, transport);
    let host = MockHost {
        interrupt_after: Some(1),
        ..MockHost::new()
    };
    let mut input = step_input(vec![user_event()], Duration::from_secs(2));
    input.session_status = "idle".to_owned();
    input.idle_requires_action = true;
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    assert!(matches!(outcome, DriverStepOutcome::Completed(_)));
    assert_eq!(*canceled.lock().expect("canceled"), 0);
    assert!(*closed.lock().expect("closed") > 0);
}

#[test]
fn debug_redacts_bearer_and_registry_accepts_driver() {
    let config = AcpBridgeConfig::new(
        "acp-debug",
        1,
        "debug test",
        AcpTransportConfig::Http(HttpAcpConfig {
            url: "https://example.com/acp".to_owned(),
            bearer_token: Some(SecretString::from("top-secret-token")),
            production: false,
            allowed_hosts: Vec::new(),
            cwd: "/tmp".to_owned(),
            permission_mode: AcpPermissionMode::Deny,
        }),
        AcpBridgeConfig::default_capabilities(),
    );
    let debug = format!("{config:?}");
    assert!(!debug.contains("top-secret-token"));
    assert!(debug.contains("<redacted>"));
    let driver = AcpBridgeDriver::new(config).expect("build driver");
    assert_eq!(driver.descriptor().lane, HarnessLane::ServerLoop);
    assert!(!driver.descriptor().capabilities.worker_tool_dispatch);
    assert!(!driver.descriptor().capabilities.mcp_tools);
    let mut registry = HarnessRegistry::new();
    registry
        .register(Arc::new(driver))
        .expect("register ACP driver");
    assert!(registry.contains("acp-debug", 1));
    let mut config_native = http_config(
        "https://example.com/acp".to_owned(),
        AcpPermissionMode::Deny,
    );
    config_native.id = "native".to_owned();
    assert!(AcpBridgeDriver::new(config_native).is_err());
}

#[test]
fn config_and_transport_debug_do_not_leak_env_values() {
    let mut env = BTreeMap::new();
    env.insert("SECRET".to_owned(), "hidden-value".to_owned());
    let stdio = StdioAcpConfig {
        command: "/bin/true".to_owned(),
        args: Vec::new(),
        env,
        cwd: "/tmp".to_owned(),
        permission_mode: AcpPermissionMode::Deny,
        max_processes: 1,
        max_sessions_per_process: 16,
        idle_ttl_seconds: 300,
        ephemeral: false,
        shared_trusted_execution_domain: false,
    };
    let debug = format!("{stdio:?}");
    assert!(!debug.contains("hidden-value"));
    assert!(debug.contains("SECRET"));
    let http = HttpAcpConfig {
        url: "https://example.com".to_owned(),
        bearer_token: Some(SecretString::from("another-secret")),
        production: true,
        allowed_hosts: vec!["example.com".to_owned()],
        cwd: "/tmp".to_owned(),
        permission_mode: AcpPermissionMode::AllowOnce,
    };
    let debug = format!("{http:?}");
    assert!(!debug.contains("another-secret"));
}

struct NeverOpenTransport;

#[async_trait]
impl AcpTransport for NeverOpenTransport {
    async fn open(
        &self,
        _request: AcpOpenRequest,
        _timeout: Duration,
    ) -> Result<Box<dyn AcpStepStream>, AcpTransportError> {
        std::future::pending().await
    }
}

pub(super) struct RetryableTransport;

#[async_trait]
impl AcpTransport for RetryableTransport {
    async fn open(
        &self,
        _request: AcpOpenRequest,
        _timeout: Duration,
    ) -> Result<Box<dyn AcpStepStream>, AcpTransportError> {
        Err(AcpTransportError::retryable("temporary transport failure"))
    }
}

#[test]
fn bridge_validation_covers_invalid_config_and_transport_shapes() {
    let config = http_config(
        "https://example.com/acp".to_owned(),
        AcpPermissionMode::Deny,
    );
    assert_eq!(config.wire_model(), "acp-http@1");
    let driver = AcpBridgeDriver::new(config.clone()).expect("valid driver");
    assert_eq!(driver.config().id, "acp-http");
    assert!(format!("{driver:?}").contains("AcpBridgeDriver"));

    let mut empty_id = config.clone();
    empty_id.id = " ".to_owned();
    assert!(AcpBridgeDriver::new(empty_id).is_err());
    let mut zero_version = config.clone();
    zero_version.version = 0;
    assert!(AcpBridgeDriver::new(zero_version).is_err());
    let mut no_server_loop = config.clone();
    no_server_loop.capabilities.server_loop = false;
    assert!(AcpBridgeDriver::new(no_server_loop).is_err());
    let mut bad_http = config.clone();
    if let AcpTransportConfig::Http(http) = &mut bad_http.transport {
        http.url = "not a url".to_owned();
    }
    assert!(AcpBridgeDriver::new(bad_http).is_err());
    let mut bad_stdio = stdio_config("env", AcpPermissionMode::Deny);
    if let AcpTransportConfig::Stdio(stdio) = &mut bad_stdio.transport {
        stdio.command = " ".to_owned();
    }
    assert!(AcpBridgeDriver::new(bad_stdio).is_err());
    let mut relative_cwd = stdio_config("env", AcpPermissionMode::Deny);
    if let AcpTransportConfig::Stdio(stdio) = &mut relative_cwd.transport {
        stdio.cwd = "relative".to_owned();
    }
    assert!(AcpBridgeDriver::new(relative_cwd).is_err());

    let empty_command = crate::acp::StdioAcpTransport::new(StdioAcpConfig {
        command: " ".to_owned(),
        args: Vec::new(),
        env: BTreeMap::new(),
        cwd: "/tmp".to_owned(),
        permission_mode: AcpPermissionMode::Deny,
        max_processes: 1,
        max_sessions_per_process: 16,
        idle_ttl_seconds: 300,
        ephemeral: false,
        shared_trusted_execution_domain: false,
    });
    assert!(empty_command.is_err());
    let relative = crate::acp::StdioAcpTransport::new(StdioAcpConfig {
        command: "/bin/true".to_owned(),
        args: Vec::new(),
        env: BTreeMap::new(),
        cwd: "relative".to_owned(),
        permission_mode: AcpPermissionMode::Deny,
        max_processes: 1,
        max_sessions_per_process: 16,
        idle_ttl_seconds: 300,
        ephemeral: false,
        shared_trusted_execution_domain: false,
    });
    assert!(relative.is_err());
    let bad_http_transport = crate::acp::HttpAcpTransport::new(HttpAcpConfig {
        url: "not a url".to_owned(),
        bearer_token: None,
        production: false,
        allowed_hosts: Vec::new(),
        cwd: "/tmp".to_owned(),
        permission_mode: AcpPermissionMode::Deny,
    });
    assert!(bad_http_transport.is_err());
}

#[tokio::test]
async fn open_stream_bounds_timeout_interrupt_and_lease_loss() {
    let config = http_config(
        "https://example.com/acp".to_owned(),
        AcpPermissionMode::Deny,
    )
    .with_turn_timeout(Duration::from_millis(50));
    let driver = AcpBridgeDriver::with_transport(config.clone(), Arc::new(NeverOpenTransport));

    let host = MockHost::new();
    let input = step_input(vec![user_event()], Duration::from_millis(50));
    let outcome = driver.execute_step(&host, &input).await.expect("timeout");
    let DriverStepOutcome::Failed(failed) = outcome else {
        panic!("expected timeout failure");
    };
    assert!(failed.failure.retryable);
    assert!(failed.failure.message.contains("timed out"));

    let interrupt_host = MockHost {
        interrupt_after: Some(1),
        ..MockHost::new()
    };
    let input = step_input(vec![user_event()], Duration::from_secs(2));
    let outcome = driver
        .execute_step(&interrupt_host, &input)
        .await
        .expect("interrupt");
    assert!(matches!(
        outcome,
        DriverStepOutcome::InterruptedBeforeAttempt
    ));

    let lease_host = MockHost {
        renew_ok: false,
        lease_interval: Duration::from_millis(10),
        ..MockHost::new()
    };
    let input = step_input(vec![user_event()], Duration::from_secs(2));
    let error = driver
        .execute_step(&lease_host, &input)
        .await
        .expect_err("lease loss");
    assert!(matches!(error, DriverError::LeaseLost { .. }));
}

#[tokio::test]
async fn retryable_open_failure_exhausts_attempts() {
    let config = http_config(
        "https://example.com/acp".to_owned(),
        AcpPermissionMode::Deny,
    );
    let driver = AcpBridgeDriver::with_transport(config, Arc::new(RetryableTransport));
    let host = MockHost {
        lease_interval: Duration::from_millis(20),
        ..MockHost::new()
    };
    let mut input = step_input(vec![user_event()], Duration::from_secs(5));
    input.max_attempts = 2;
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    let DriverStepOutcome::Failed(failed) = outcome else {
        panic!("expected failed outcome");
    };
    assert!(failed.exhausted);
    assert!(!host.retries.lock().expect("retries").is_empty());
}
