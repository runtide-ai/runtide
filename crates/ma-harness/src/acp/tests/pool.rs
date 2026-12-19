// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde_json::Value;

use crate::acp::{
    AcpContextUsage, AcpOpenRequest, AcpPermissionMode, AcpStepEvent, AcpStepStream,
    AcpStreamMapper, AcpTransport, AcpTransportError, ContentBlock, DEFAULT_STDIO_IDLE_TTL_SECONDS,
    PooledStdioAcpTransport, SessionUpdate, StdioAcpConfig, TextContent,
};
use crate::model::FinishReason;

#[path = "pool/capacity.rs"]
mod capacity;
#[path = "pool/reliability.rs"]
mod reliability;

const OPEN_TIMEOUT: Duration = Duration::from_secs(20);
const EVENT_TIMEOUT: Duration = Duration::from_secs(20);

static FIXTURE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Standard Zed ACP v1 mock agent over newline-delimited JSON-RPC on stdio.
///
/// Args: `mode`, request-log path, pid-file path. Every inbound frame is appended to the log as a
/// JSON line; sessions are multiplexed in one process and routed by `sessionId`.
const POOL_MOCK: &str = r#"
import json, os, sys

mode, log_path, pid_path = sys.argv[1], sys.argv[2], sys.argv[3]
with open(pid_path, "w") as handle:
    handle.write(str(os.getpid()))
log = open(log_path, "a")

def emit(obj):
    log.write(json.dumps(obj) + "\n")
    log.flush()

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def reply_update(sid, update):
    send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": sid, "update": update}})

def prompt_text(params):
    return "|".join(block.get("text", "") for block in params.get("prompt", []))

prompts = {}
turns = 0
counter = 0
emit({"dir": "event", "event": "start", "pid": os.getpid(), "mode": mode})
while True:
    line = sys.stdin.readline()
    if not line:
        break
    frame = json.loads(line)
    method = frame.get("method")
    if method is None:
        emit({"dir": "in", "method": None, "frame": frame})
        continue
    emit({"dir": "in", "method": method, "id": frame.get("id"), "params": frame.get("params")})
    params = frame.get("params") or {}
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": frame["id"],
              "result": {"protocolVersion": 1, "agentCapabilities": {"loadSession": False}}})
    elif method == "session/new":
        counter += 1
        result = {"sessionId": "acp-%d" % counter}
        if mode in ("model", "model_reject"):
            result["configOptions"] = [{"id": "model", "name": "Model", "category": "model",
                                        "type": "select", "currentValue": "default",
                                        "options": [{"value": "m1", "name": "M1"}]}]
        send({"jsonrpc": "2.0", "id": frame["id"], "result": result})
    elif method == "session/set_config_option":
        if mode == "model_reject":
            send({"jsonrpc": "2.0", "id": frame["id"], "error": {"code": -32601, "message": "not supported"}})
        else:
            send({"jsonrpc": "2.0", "id": frame["id"], "result": {"configOptions": []}})
    elif method == "session/prompt":
        sid = params["sessionId"]
        text = prompt_text(params)
        turns += 1
        prompts[sid] = frame["id"]
        emit({"dir": "event", "event": "prompt", "sessionId": sid, "turn": turns, "text": text})
        if mode == "hang" or (mode == "cancel" and text.startswith("hold:")):
            continue
        if mode == "usage":
            reply_update(sid, {"sessionUpdate": "usage_update", "used": 42, "size": 1000})
            reply_update(sid, {"sessionUpdate": "tool_call", "toolCallId": "call_1",
                               "title": "read file", "name": "read", "kind": "read",
                               "status": "in_progress", "rawInput": {"path": "/tmp/x"},
                               "content": [{"type": "content", "content": {"type": "text", "text": "out"}}]})
            reply_update(sid, {"sessionUpdate": "tool_call_update", "toolCallId": "call_1",
                               "status": "completed", "rawOutput": {"ok": True}})
        if mode == "proto_error" and turns == 2:
            reply_update(sid, {"sessionUpdate": "agent_message_chunk",
                               "content": {"type": "text", "text": 42}})
            send({"jsonrpc": "2.0", "id": frame["id"], "result": {"stopReason": "end_turn"}})
            continue
        if mode == "frames":
            frames = 0
            for _ in range(4100):
                reply_update(sid, {"sessionUpdate": "usage_update", "used": 1, "size": 10})
                frames += 1
            emit({"dir": "event", "event": "flood", "sessionId": sid, "frames": frames})
        if mode == "stray":
            emit({"dir": "event", "event": "stray", "sessionId": sid})
            print("warning: stray banner", flush=True)
        if mode == "bad_lines" and "poison" in text:
            emit({"dir": "event", "event": "bad_lines", "sessionId": sid})
            for _ in range(9):
                print("!!! undecodable poison line !!!", flush=True)
            continue
        reply_update(sid, {"sessionUpdate": "agent_message_chunk",
                           "content": {"type": "text", "text": "reply:%s:%s" % (sid, text)}})
        if mode == "crash_second" and turns == 2:
            os._exit(1)
        send({"jsonrpc": "2.0", "id": frame["id"], "result": {"stopReason": "end_turn"}})
        if mode == "exit_after_prompt":
            os._exit(0)
    elif method == "session/cancel":
        sid = params["sessionId"]
        emit({"dir": "event", "event": "cancel", "sessionId": sid})
        held = prompts.pop(sid, None)
        if held is not None and mode == "cancel":
            send({"jsonrpc": "2.0", "id": held, "result": {"stopReason": "cancelled"}})
"#;

struct Fixture {
    dir: PathBuf,
    config: StdioAcpConfig,
}

impl Fixture {
    fn with(mut self, configure: impl FnOnce(&mut StdioAcpConfig)) -> Self {
        configure(&mut self.config);
        self
    }

    fn transport(&self) -> PooledStdioAcpTransport {
        PooledStdioAcpTransport::new("acp-pool-test", 1, self.config.clone())
            .expect("pooled transport")
    }

    fn lines(&self) -> Vec<Value> {
        let raw = std::fs::read_to_string(self.dir.join("requests.jsonl")).unwrap_or_default();
        raw.lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| serde_json::from_str(line).expect("mock log line"))
            .collect()
    }

    fn events(&self, name: &str) -> Vec<Value> {
        self.lines()
            .into_iter()
            .filter(|line| line["dir"] == "event" && line["event"] == name)
            .collect()
    }

    fn calls(&self, method: &str) -> Vec<Value> {
        self.lines()
            .into_iter()
            .filter(|line| line["dir"] == "in" && line["method"] == method)
            .collect()
    }

    fn prompts(&self) -> Vec<Value> {
        self.events("prompt")
    }

    fn pids(&self) -> Vec<u32> {
        self.events("start")
            .iter()
            .filter_map(|line| line["pid"].as_u64().map(|pid| pid as u32))
            .collect()
    }

    fn distinct_pids(&self) -> usize {
        let mut pids = self.pids();
        pids.sort_unstable();
        pids.dedup();
        pids.len()
    }

    fn pid(&self) -> u32 {
        let raw = std::fs::read_to_string(self.dir.join("agent.pid")).expect("pid file");
        raw.trim().parse().expect("pid integer")
    }

    fn last_text(&self) -> String {
        self.prompts()
            .last()
            .and_then(|line| line["text"].as_str())
            .unwrap_or_default()
            .to_owned()
    }
}

fn fixture(mode: &str, label: &str) -> Fixture {
    let serial = FIXTURE_COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "runtide-acp-pool-{}-{serial}-{label}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create fixture dir");
    let config = StdioAcpConfig {
        command: "/usr/bin/python3".to_owned(),
        args: vec![
            "-c".to_owned(),
            POOL_MOCK.to_owned(),
            mode.to_owned(),
            dir.join("requests.jsonl").display().to_string(),
            dir.join("agent.pid").display().to_string(),
        ],
        env: BTreeMap::new(),
        cwd: dir.display().to_string(),
        permission_mode: AcpPermissionMode::Deny,
        max_processes: 1,
        max_sessions_per_process: 8,
        idle_ttl_seconds: DEFAULT_STDIO_IDLE_TTL_SECONDS,
        ephemeral: false,
        shared_trusted_execution_domain: false,
    };
    Fixture { dir, config }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn text_block(text: &str) -> ContentBlock {
    ContentBlock::Text(TextContent::new(text))
}

fn open_request(
    workspace_id: &str,
    session_id: &str,
    replay: &[&str],
    incremental: Option<&[&str]>,
) -> AcpOpenRequest {
    AcpOpenRequest {
        workspace_id: workspace_id.to_owned(),
        session_id: session_id.to_owned(),
        model: None,
        replay_prompt: replay.iter().map(|text| text_block(text)).collect(),
        incremental_prompt: incremental
            .map(|texts| texts.iter().map(|text| text_block(text)).collect()),
    }
}

async fn next_event(stream: &mut dyn AcpStepStream, note: &str) -> AcpStepEvent {
    tokio::time::timeout(EVENT_TIMEOUT, stream.next_event())
        .await
        .unwrap_or_else(|_| panic!("event deadline: {note}"))
        .unwrap_or_else(|error| panic!("event error {note}: {error}"))
        .unwrap_or_else(|| panic!("stream closed: {note}"))
}

async fn drain_stream(stream: &mut dyn AcpStepStream) -> (Vec<String>, FinishReason) {
    let mut texts = Vec::new();
    loop {
        match next_event(stream, "drain").await {
            AcpStepEvent::Update(update) => {
                if let SessionUpdate::AgentMessageChunk(chunk) = *update
                    && let ContentBlock::Text(text) = chunk.content
                {
                    texts.push(text.text);
                }
            }
            AcpStepEvent::Finished(result) => return (texts, result.finish.reason),
        }
    }
}

async fn open_and_drain(
    transport: &PooledStdioAcpTransport,
    request: AcpOpenRequest,
) -> Vec<String> {
    let mut stream = transport
        .open(request, OPEN_TIMEOUT)
        .await
        .expect("open pooled stream");
    let (texts, reason) = drain_stream(stream.as_mut()).await;
    stream.close().await.expect("close stream");
    assert_eq!(reason, FinishReason::Stop, "clean end_turn expected");
    texts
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

async fn wait_pid_dead(pid: u32) {
    for _ in 0..3_000 {
        if !pid_alive(pid) {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("pooled ACP process {pid} still alive after teardown");
}

fn session_of(prompt: &Value) -> String {
    prompt["sessionId"]
        .as_str()
        .expect("prompt session id")
        .to_owned()
}

#[tokio::test]
async fn two_sessions_share_one_process_with_routed_updates() {
    let fx = fixture("multiplex", "mux");
    let transport = fx.transport();
    let (first, second) = tokio::join!(
        open_and_drain(
            &transport,
            open_request("ws_1", "sesn_a", &["marker-alpha"], None)
        ),
        open_and_drain(
            &transport,
            open_request("ws_1", "sesn_b", &["marker-beta"], None)
        ),
    );
    assert_eq!(fx.pids().len(), 1, "one pooled process for both sessions");
    assert_eq!(fx.calls("initialize").len(), 1, "initialize exactly once");
    assert_eq!(fx.calls("session/new").len(), 2);
    let prompts = fx.prompts();
    assert_eq!(prompts.len(), 2);
    let find = |marker: &str| {
        prompts
            .iter()
            .find(|prompt| {
                prompt["text"]
                    .as_str()
                    .is_some_and(|text| text.contains(marker))
            })
            .unwrap_or_else(|| panic!("{marker} prompt"))
    };
    let sa = session_of(find("marker-alpha"));
    let sb = session_of(find("marker-beta"));
    assert_ne!(sa, sb, "distinct ACP session ids");
    assert!(!first.is_empty() && !second.is_empty());
    let prefix = format!("reply:{sa}:");
    assert!(
        first.iter().all(|text| text.starts_with(&prefix)
            && text.contains("marker-alpha")
            && !text.contains("marker-beta")),
        "alpha stream crossed: {first:?}"
    );
    let prefix = format!("reply:{sb}:");
    assert!(
        second.iter().all(|text| text.starts_with(&prefix)
            && text.contains("marker-beta")
            && !text.contains("marker-alpha")),
        "beta stream crossed: {second:?}"
    );
}

#[tokio::test]
async fn second_turn_reuses_binding_and_sends_incremental_only() {
    let fx = fixture("multiplex", "turns");
    let transport = fx.transport();
    open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["full-history"], None),
    )
    .await;
    let first_session = session_of(&fx.prompts()[0]);
    let texts = open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["full-history"], Some(&["second-turn"])),
    )
    .await;
    assert_eq!(
        fx.calls("session/new").len(),
        1,
        "binding reuse, no second session/new"
    );
    assert_eq!(session_of(&fx.prompts()[1]), first_session);
    assert_eq!(fx.prompts()[1]["text"].as_str(), Some("second-turn"));
    assert!(texts[0].contains("second-turn") && !texts[0].contains("full-history"));
    assert_eq!(fx.pids().len(), 1);
    let fresh = open_and_drain(
        &transport,
        open_request("ws_1", "sesn_2", &["fresh-replay"], None),
    )
    .await;
    assert_eq!(
        fx.calls("session/new").len(),
        2,
        "fresh session uses session/new"
    );
    assert!(
        fresh[0].contains("fresh-replay"),
        "no incremental falls back to replay"
    );
}

#[tokio::test]
async fn cancelled_round_drops_binding_and_next_open_replays_full() {
    let fx = fixture("cancel", "cancel");
    let transport = fx.transport();
    open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["round-one"], None),
    )
    .await;
    let mut stream = transport
        .open(
            open_request(
                "ws_1",
                "sesn_1",
                &["full-history"],
                Some(&["hold:second-turn"]),
            ),
            OPEN_TIMEOUT,
        )
        .await
        .expect("reuse open for cancellable round");
    assert_eq!(
        fx.calls("session/new").len(),
        1,
        "cancelled round reuses the binding"
    );
    stream.cancel().await.expect("cancel");
    let reason = loop {
        match next_event(stream.as_mut(), "cancelled round").await {
            AcpStepEvent::Finished(result) => break result.finish.reason,
            AcpStepEvent::Update(_) => continue,
        }
    };
    assert!(
        matches!(&reason, FinishReason::Other(raw) if raw == "cancelled"),
        "cancelled finish expected, got {reason:?}"
    );
    stream.close().await.expect("close cancelled stream");
    assert_eq!(
        fx.events("cancel").len(),
        1,
        "session/cancel reached the mock"
    );
    let texts = open_and_drain(
        &transport,
        open_request(
            "ws_1",
            "sesn_1",
            &["replay-after-cancel"],
            Some(&["ignored"]),
        ),
    )
    .await;
    assert_eq!(
        fx.calls("session/new").len(),
        2,
        "abnormal round invalidates binding"
    );
    let prompts = fx.prompts();
    assert_eq!(prompts.len(), 3);
    assert_eq!(
        prompts[2]["text"].as_str(),
        Some("replay-after-cancel"),
        "incremental ignored"
    );
    assert_ne!(
        session_of(&prompts[2]),
        session_of(&prompts[0]),
        "new ACP session id"
    );
    assert!(texts[0].contains("replay-after-cancel"));
}

#[tokio::test]
async fn crash_mid_second_turn_fails_stream_and_next_open_recovers() {
    let fx = fixture("crash_second", "crashturn");
    let transport = fx.transport();
    open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["round-one"], None),
    )
    .await;
    let mut stream = transport
        .open(
            open_request("ws_1", "sesn_1", &["full-history"], Some(&["crash-turn"])),
            OPEN_TIMEOUT,
        )
        .await
        .expect("reuse open before crash");
    let partial = next_event(stream.as_mut(), "partial chunk").await;
    assert!(
        matches!(partial, AcpStepEvent::Update(_)),
        "partial update before crash"
    );
    let error: AcpTransportError = tokio::time::timeout(EVENT_TIMEOUT, stream.next_event())
        .await
        .expect("crash error deadline")
        .expect_err("stream must fail after mid-prompt crash");
    assert!(!error.retryable);
    assert!(
        error.message.contains("closed stdout"),
        "unexpected crash error: {error}"
    );
    drop(stream);
    let texts = open_and_drain(
        &transport,
        open_request(
            "ws_1",
            "sesn_1",
            &["replay-after-crash"],
            Some(&["ignored"]),
        ),
    )
    .await;
    assert_eq!(
        fx.calls("initialize").len(),
        2,
        "process respawned after crash"
    );
    assert_eq!(fx.calls("session/new").len(), 2);
    assert_eq!(
        fx.last_text(),
        "replay-after-crash",
        "full replay after abnormal round"
    );
    assert!(texts[0].contains("replay-after-crash"));
}

#[tokio::test]
async fn timeout_cleanup_close_without_finish_invalidates_session_id() {
    let fx = fixture("multiplex", "timeoutclose");
    let transport = fx.transport();
    open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["round-one"], None),
    )
    .await;
    let first_session = session_of(&fx.prompts()[0]);
    let mut stream = transport
        .open(
            open_request(
                "ws_1",
                "sesn_1",
                &["full-history"],
                Some(&["abandoned-turn"]),
            ),
            OPEN_TIMEOUT,
        )
        .await
        .expect("reuse open before timeout cleanup");
    assert_eq!(
        fx.calls("session/new").len(),
        1,
        "round two reuses the binding"
    );
    stream
        .close()
        .await
        .expect("timeout cleanup close without finish");
    let texts = open_and_drain(
        &transport,
        open_request(
            "ws_1",
            "sesn_1",
            &["replay-after-timeout"],
            Some(&["ignored"]),
        ),
    )
    .await;
    assert_eq!(
        fx.calls("session/new").len(),
        2,
        "cleanup close invalidates binding"
    );
    let prompts = fx.prompts();
    assert_eq!(prompts.len(), 3);
    assert_eq!(
        session_of(&prompts[1]),
        first_session,
        "abandoned round reused the session"
    );
    assert_ne!(
        session_of(&prompts[2]),
        first_session,
        "new ACP session id after cleanup"
    );
    assert_eq!(
        prompts[2]["text"].as_str(),
        Some("replay-after-timeout"),
        "incremental ignored after cleanup"
    );
    let cancels = fx.events("cancel");
    assert_eq!(cancels.len(), 1, "session/cancel recorded by cleanup");
    assert_eq!(
        cancels[0]["sessionId"].as_str(),
        Some(first_session.as_str()),
        "cancel targets the abandoned ACP session"
    );
    assert!(texts[0].contains("replay-after-timeout"));
}

#[tokio::test]
async fn protocol_error_update_invalidates_binding_without_killing_process() {
    let fx = fixture("proto_error", "protoerr");
    let transport = fx.transport();
    open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["round-one"], None),
    )
    .await;
    let first_session = session_of(&fx.prompts()[0]);
    let mut stream = transport
        .open(
            open_request(
                "ws_1",
                "sesn_1",
                &["full-history"],
                Some(&["malformed-turn"]),
            ),
            OPEN_TIMEOUT,
        )
        .await
        .expect("reuse open before protocol error");
    assert_eq!(
        fx.calls("session/new").len(),
        1,
        "round two reuses the binding"
    );
    let error: AcpTransportError = tokio::time::timeout(EVENT_TIMEOUT, stream.next_event())
        .await
        .expect("protocol error deadline")
        .expect_err("malformed core update must fail the stream");
    assert!(!error.retryable);
    drop(stream);
    assert!(
        pid_alive(fx.pid()),
        "protocol error must not kill the pooled process"
    );
    let texts = open_and_drain(
        &transport,
        open_request(
            "ws_1",
            "sesn_1",
            &["replay-after-proto-error"],
            Some(&["ignored"]),
        ),
    )
    .await;
    assert_eq!(fx.pids().len(), 1, "recovery reuses the live process");
    assert_eq!(fx.calls("initialize").len(), 1);
    assert_eq!(
        fx.calls("session/new").len(),
        2,
        "protocol error invalidates binding"
    );
    let prompts = fx.prompts();
    assert_ne!(session_of(&prompts[2]), first_session, "new ACP session id");
    assert_eq!(
        prompts[2]["text"].as_str(),
        Some("replay-after-proto-error"),
        "incremental ignored after protocol error"
    );
    assert!(texts[0].contains("replay-after-proto-error"));
}

#[tokio::test]
async fn model_selection_uses_set_config_option_and_tolerates_rejection() {
    let offered = fixture("model", "model");
    let offered_transport = offered.transport();
    let mut request = open_request("ws_1", "sesn_1", &["modelled-turn"], None);
    request.model = Some("m1".to_owned());
    let texts = open_and_drain(&offered_transport, request).await;
    let sets = offered.calls("session/set_config_option");
    assert_eq!(sets.len(), 1, "session/set_config_option sent once");
    assert_eq!(sets[0]["params"]["configId"].as_str(), Some("model"));
    assert_eq!(sets[0]["params"]["value"].as_str(), Some("m1"));
    assert_eq!(
        sets[0]["params"]["sessionId"].as_str(),
        offered
            .prompts()
            .first()
            .and_then(|prompt| prompt["sessionId"].as_str()),
        "model selection targets the fresh ACP session"
    );
    assert_eq!(offered.calls("session/new").len(), 1);
    assert!(
        texts[0].contains("modelled-turn"),
        "prompt completes after model switch"
    );
    let rejected = fixture("model_reject", "modelreject");
    let rejected_transport = rejected.transport();
    let mut request = open_request("ws_1", "sesn_1", &["rejected-model-turn"], None);
    request.model = Some("m1".to_owned());
    let texts = open_and_drain(&rejected_transport, request).await;
    assert_eq!(rejected.calls("session/set_config_option").len(), 1);
    assert!(
        texts[0].contains("rejected-model-turn"),
        "-32601 rejection keeps the agent default"
    );
    let unoffered = fixture("multiplex", "modelnone");
    let unoffered_transport = unoffered.transport();
    let mut request = open_request("ws_1", "sesn_1", &["unoffered-model-turn"], None);
    request.model = Some("m1".to_owned());
    open_and_drain(&unoffered_transport, request).await;
    assert!(
        unoffered.calls("session/set_config_option").is_empty(),
        "model not advertised"
    );
    let quiet = fixture("model", "modelquiet");
    let quiet_transport = quiet.transport();
    open_and_drain(
        &quiet_transport,
        open_request("ws_1", "sesn_1", &["no-model-turn"], None),
    )
    .await;
    assert!(
        quiet.calls("session/set_config_option").is_empty(),
        "model None never sets config"
    );
}

#[tokio::test]
async fn usage_and_tool_updates_are_observable_on_pooled_stream() {
    let fx = fixture("usage", "usage");
    let transport = fx.transport();
    let mut stream = transport
        .open(
            open_request("ws_1", "sesn_1", &["usage-turn"], None),
            OPEN_TIMEOUT,
        )
        .await
        .expect("usage stream");
    let mut mapper = AcpStreamMapper::new();
    loop {
        match next_event(stream.as_mut(), "usage stream").await {
            AcpStepEvent::Update(update) => {
                mapper.apply_standard_update(*update).expect("apply update");
            }
            AcpStepEvent::Finished(result) => {
                mapper.apply_prompt_result(result);
                break;
            }
        }
    }
    stream.close().await.expect("close usage stream");
    assert!(mapper.is_finished());
    let assembled = mapper.finish().expect("assemble usage output");
    assert_eq!(
        assembled.context_usage,
        Some(AcpContextUsage {
            used_tokens: 42,
            window_tokens: 1000
        })
    );
    assert_eq!(assembled.tool_calls.len(), 1);
    let observation = &assembled.tool_calls[0];
    assert_eq!(observation.tool_call_id, "call_1");
    assert_eq!(observation.title, "read file");
    assert_eq!(observation.name.as_deref(), Some("read"));
    assert_eq!(observation.kind, "read");
    assert_eq!(observation.status, "completed");
    assert!(observation.started && observation.terminal);
    assert!(observation.has_input && observation.has_output);
    assert_eq!(observation.content_items, 1);
    assert!(
        assembled.output.usage.is_none(),
        "context usage never becomes billing usage"
    );
}
