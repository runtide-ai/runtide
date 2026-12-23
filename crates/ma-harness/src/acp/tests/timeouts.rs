// SPDX-License-Identifier: Apache-2.0

//! Timeout and cleanup contracts for ACP transports and the bridge driver: bounded stream
//! cancellation, one-shot stdio `open` deadlines, and independent setup and prompt deadlines.

use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;

use super::driver::{MockHost, step_input, transport_probe_config, user_event};
use crate::acp::driver_support::cleanup_stream;
use crate::acp::{
    AcpBridgeConfig, AcpBridgeDriver, AcpOpenRequest, AcpPermissionMode, AcpPromptResult,
    AcpStepEvent, AcpStepStream, AcpTransport, AcpTransportConfig, AcpTransportError, ContentBlock,
    StdioAcpConfig, StdioAcpTransport, TextContent,
};
use crate::driver::{DriverStepOutcome, HarnessDriver};
use crate::model::{FinishDetails, FinishReason};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_file(label: &str) -> PathBuf {
    let serial = TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
    std::env::temp_dir().join(format!(
        "runtide-acp-timeouts-{}-{serial}-{label}",
        std::process::id()
    ))
}

fn python_stdio_config(
    code: &str,
    env: BTreeMap<String, String>,
    ephemeral: bool,
) -> StdioAcpConfig {
    StdioAcpConfig {
        command: "/usr/bin/python3".to_owned(),
        args: vec!["-c".to_owned(), code.to_owned()],
        env,
        cwd: "/tmp".to_owned(),
        permission_mode: AcpPermissionMode::Deny,
        max_processes: 1,
        max_sessions_per_process: if ephemeral { 0 } else { 16 },
        idle_ttl_seconds: 300,
        ephemeral,
        shared_trusted_execution_domain: false,
    }
}

fn open_request(replay_prompt: Vec<ContentBlock>) -> AcpOpenRequest {
    AcpOpenRequest {
        workspace_id: "ws_1".to_owned(),
        session_id: "sesn_1".to_owned(),
        model: None,
        replay_prompt,
        incremental_prompt: None,
    }
}

fn text(value: &str) -> ContentBlock {
    ContentBlock::Text(TextContent::new(value))
}

/// One-shot stdio mock that completes the handshake, then floods reverse requests without
/// reading stdin again so the client's response writes eventually block on a full stdin pipe.
const NO_STDIN_MOCK: &str = r#"
import json, os, sys, time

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
recv()
with open(os.environ["PID_FILE"], "w") as handle:
    handle.write(str(os.getpid()))
frames = []
for index in range(4000):
    frames.append(json.dumps({
        "jsonrpc": "2.0",
        "id": 1000 + index,
        "method": "session/request_permission",
        "params": {
            "sessionId": "acp_sess_1",
            "toolCall": {"toolCallId": "call_%d" % index, "title": "run"},
            "options": [
                {"optionId": "allow_1", "name": "Allow", "kind": "allow_once"},
                {"optionId": "reject_1", "name": "Reject", "kind": "reject_once"},
            ],
        },
    }) + "\n")
sys.stdout.write("".join(frames))
sys.stdout.flush()
time.sleep(300)
"#;

/// Mock that never reads stdin or answers the initialize handshake.
const SILENT_MOCK: &str = r#"
import time
time.sleep(60)
"#;

/// Mock that finishes setup, records a marker file, then stops reading stdin so the large prompt
/// write blocks on the pipe.
const STOP_READING_MOCK: &str = r#"
import json, os, sys, time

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
with open(os.environ["HANDSHAKE_FILE"], "w") as handle:
    handle.write("ready")
time.sleep(60)
"#;

struct HangingCancelStream {
    canceled: Arc<AtomicUsize>,
    closed: Arc<AtomicUsize>,
}

#[async_trait]
impl AcpStepStream for HangingCancelStream {
    async fn next_event(&mut self) -> Result<Option<AcpStepEvent>, AcpTransportError> {
        std::future::pending().await
    }

    async fn cancel(&mut self) -> Result<(), AcpTransportError> {
        self.canceled.fetch_add(1, Ordering::SeqCst);
        std::future::pending().await
    }

    async fn close(&mut self) -> Result<(), AcpTransportError> {
        self.closed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn cleanup_stream_bounds_cancel_and_always_closes() {
    let canceled = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicUsize::new(0));
    let mut stream = HangingCancelStream {
        canceled: Arc::clone(&canceled),
        closed: Arc::clone(&closed),
    };
    tokio::time::timeout(
        Duration::from_secs(2),
        cleanup_stream(&mut stream, "cancel_bounded"),
    )
    .await
    .expect("cleanup cancellation must be bounded");
    assert_eq!(canceled.load(Ordering::SeqCst), 1);
    assert_eq!(closed.load(Ordering::SeqCst), 1);
}

fn pid_alive(pid: u32) -> bool {
    std::process::Command::new("/bin/kill")
        .args(["-0", &pid.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

#[tokio::test]
async fn timeout_cleanup_kills_child_that_stops_reading_stdin() {
    let pid_file = temp_file("no-stdin.pid");
    let mut env = BTreeMap::new();
    env.insert("PID_FILE".to_owned(), pid_file.display().to_string());
    let config = AcpBridgeConfig::new(
        "acp-stdio-timeouts",
        1,
        "stdio timeout test driver",
        AcpTransportConfig::Stdio(python_stdio_config(NO_STDIN_MOCK, env, true)),
        AcpBridgeConfig::default_capabilities(),
    )
    .with_turn_timeout(Duration::from_secs(2));
    let driver = AcpBridgeDriver::new(config).expect("build stdio driver");
    let host = MockHost::new();
    let input = step_input(vec![user_event()], Duration::from_secs(2));
    let outcome = tokio::time::timeout(Duration::from_secs(10), driver.execute_step(&host, &input))
        .await
        .expect("cleanup must not hang on a child that stops reading stdin")
        .expect("step");
    let DriverStepOutcome::Failed(failed) = outcome else {
        panic!("expected timeout failure");
    };
    assert!(
        !failed.failure.retryable,
        "a dispatched prompt timeout is terminal: {}",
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
    assert_eq!(host.attempts.lock().expect("attempts").len(), 1);
    assert!(host.retries.lock().expect("retries").is_empty());
    let pid: u32 = std::fs::read_to_string(&pid_file)
        .expect("mock wrote its pid before flooding")
        .trim()
        .parse()
        .expect("pid integer");
    assert!(
        !pid_alive(pid),
        "cleanup must kill the unresponsive ACP child after the cancel timeout"
    );
    let _ = std::fs::remove_file(&pid_file);
}

#[tokio::test]
async fn stdio_open_bounds_setup_that_never_responds() {
    let transport = StdioAcpTransport::new(python_stdio_config(SILENT_MOCK, BTreeMap::new(), true))
        .expect("stdio transport");
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        transport.open(open_request(vec![text("run")]), Duration::from_millis(200)),
    )
    .await
    .expect("stdio open must honor its timeout");
    let error = match result {
        Ok(_stream) => panic!("a child that never answers setup must time out"),
        Err(error) => error,
    };
    assert!(error.retryable, "setup timeout is retryable: {error}");
    assert!(
        error.message.contains("timed out"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn stdio_open_bounds_prompt_write_against_child_that_stops_reading() {
    let handshake_file = temp_file("handshake");
    let mut env = BTreeMap::new();
    env.insert(
        "HANDSHAKE_FILE".to_owned(),
        handshake_file.display().to_string(),
    );
    let transport = StdioAcpTransport::new(python_stdio_config(STOP_READING_MOCK, env, true))
        .expect("stdio transport");
    let request = open_request(vec![text(&"x".repeat(1024 * 1024))]);
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        transport.open(request, Duration::from_secs(2)),
    )
    .await
    .expect("stdio open must honor its timeout during the prompt write");
    let error = match result {
        Ok(_stream) => panic!("a blocked prompt write must time out"),
        Err(error) => error,
    };
    assert!(
        !error.retryable,
        "a prompt write timeout must be terminal: {error}"
    );
    assert!(
        error.message.contains("ACP prompt outcome unknown"),
        "unexpected error: {error}"
    );
    assert!(
        error.message.contains("timed out"),
        "unexpected error: {error}"
    );
    assert_eq!(
        std::fs::read_to_string(&handshake_file).expect("mock finished the handshake first"),
        "ready"
    );
    let _ = std::fs::remove_file(&handshake_file);
}

struct ProbeStream {
    events: VecDeque<AcpStepEvent>,
    canceled: Arc<AtomicUsize>,
    closed: Arc<AtomicUsize>,
}

#[async_trait]
impl AcpStepStream for ProbeStream {
    async fn next_event(&mut self) -> Result<Option<AcpStepEvent>, AcpTransportError> {
        if let Some(event) = self.events.pop_front() {
            return Ok(Some(event));
        }
        std::future::pending().await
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

struct DelayedOpenTransport {
    open_delay: Duration,
    events: Vec<AcpStepEvent>,
    canceled: Arc<AtomicUsize>,
    closed: Arc<AtomicUsize>,
    timeouts: Mutex<Vec<Duration>>,
}

#[async_trait]
impl AcpTransport for DelayedOpenTransport {
    async fn open(
        &self,
        _request: AcpOpenRequest,
        timeout: Duration,
    ) -> Result<Box<dyn AcpStepStream>, AcpTransportError> {
        self.timeouts.lock().expect("timeouts").push(timeout);
        if !self.open_delay.is_zero() {
            let _ = tokio::time::timeout(self.open_delay, std::future::pending::<()>()).await;
        }
        Ok(Box::new(ProbeStream {
            events: self.events.clone().into(),
            canceled: Arc::clone(&self.canceled),
            closed: Arc::clone(&self.closed),
        }))
    }
}

fn delayed_transport(
    open_delay: Duration,
    events: Vec<AcpStepEvent>,
) -> (
    Arc<DelayedOpenTransport>,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
) {
    let canceled = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(DelayedOpenTransport {
        open_delay,
        events,
        canceled: Arc::clone(&canceled),
        closed: Arc::clone(&closed),
        timeouts: Mutex::new(Vec::new()),
    });
    (transport, canceled, closed)
}

#[tokio::test]
async fn prompt_phase_uses_its_own_turn_timeout_after_setup() {
    let (transport, canceled, closed) = delayed_transport(Duration::from_millis(500), Vec::new());
    let driver = AcpBridgeDriver::with_transport(
        transport_probe_config("acp-prompt-deadline", "prompt deadline test")
            .with_turn_timeout(Duration::from_millis(600)),
        transport,
    );
    let host = MockHost::new();
    let input = step_input(vec![user_event()], Duration::from_millis(600));
    let outcome = tokio::time::timeout(
        Duration::from_millis(1_600),
        driver.execute_step(&host, &input),
    )
    .await
    .expect("setup and prompt phases each get their own turn timeout")
    .expect("step");
    let DriverStepOutcome::Failed(failed) = outcome else {
        panic!("expected timeout failure, got {outcome:?}");
    };
    assert!(
        !failed.failure.retryable,
        "a prompt timeout must be terminal: {}",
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
    assert_eq!(canceled.load(Ordering::SeqCst), 1);
    assert_eq!(closed.load(Ordering::SeqCst), 1);
    assert_eq!(host.attempts.lock().expect("attempts").len(), 1);
}

#[tokio::test]
async fn open_phase_exhausting_deadline_times_out_without_streaming() {
    let (transport, canceled, closed) = delayed_transport(Duration::from_millis(800), Vec::new());
    let driver = AcpBridgeDriver::with_transport(
        transport_probe_config("acp-open-deadline", "open deadline test")
            .with_turn_timeout(Duration::from_millis(300)),
        transport,
    );
    let host = MockHost::new();
    let input = step_input(vec![user_event()], Duration::from_millis(300));
    let outcome = tokio::time::timeout(
        Duration::from_millis(600),
        driver.execute_step(&host, &input),
    )
    .await
    .expect("an open that exceeds the setup deadline must time out")
    .expect("step");
    let DriverStepOutcome::Failed(failed) = outcome else {
        panic!("expected timeout failure, got {outcome:?}");
    };
    assert!(
        failed.failure.retryable,
        "a setup timeout stays retryable: {}",
        failed.failure.message
    );
    assert!(
        failed.failure.message.contains("timed out"),
        "{}",
        failed.failure.message
    );
    assert_eq!(canceled.load(Ordering::SeqCst), 0);
    assert_eq!(closed.load(Ordering::SeqCst), 0);
    assert_eq!(host.attempts.lock().expect("attempts").len(), 1);
}

#[tokio::test]
async fn attempt_completes_when_open_and_stream_fit_turn_timeout() {
    let events = vec![AcpStepEvent::Finished(AcpPromptResult::finish_only(
        FinishDetails::new(FinishReason::Stop),
    ))];
    let (transport, canceled, closed) = delayed_transport(Duration::from_millis(120), events);
    let driver = AcpBridgeDriver::with_transport(
        transport_probe_config("acp-turn-timeout-ok", "turn timeout success test")
            .with_turn_timeout(Duration::from_millis(400)),
        transport,
    );
    let host = MockHost::new();
    let input = step_input(vec![user_event()], Duration::from_millis(1));
    let outcome = tokio::time::timeout(Duration::from_secs(1), driver.execute_step(&host, &input))
        .await
        .expect("attempt within the independent turn timeout completes")
        .expect("step");
    assert!(matches!(outcome, DriverStepOutcome::Completed(_)));
    assert_eq!(canceled.load(Ordering::SeqCst), 0);
    assert_eq!(closed.load(Ordering::SeqCst), 1);
}
