// SPDX-License-Identifier: Apache-2.0

//! End-to-end coverage for C2 model propagation (`session/set_config_option`) and
//! `usage_update` / tool-call observability through [`AcpBridgeDriver`] and stdio transports.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};

use super::stored_event;
use crate::StoredEvent;
use crate::acp::{
    AcpBridgeConfig, AcpBridgeDriver, AcpContextUsage, AcpPermissionMode, AcpStreamMapper,
    AcpTransportConfig, DEFAULT_STDIO_IDLE_TTL_SECONDS, DEFAULT_STDIO_MAX_PROCESSES,
    DEFAULT_STDIO_MAX_SESSIONS_PER_PROCESS, SessionUpdate, StdioAcpConfig, parse_prompt_response,
    parse_session_notification,
};
use crate::context::{AttemptState, derive_model_context_with_resources};
use crate::driver::{
    AttemptStartOutcome, DriverAttemptRef, DriverAttemptRetry, DriverAttemptStart, DriverError,
    DriverStepInput, DriverStepOutcome, DriverStepOutput, HarnessDriver, HarnessHost,
};
use crate::provider::{ModelProviderRoute, ProviderFailure};

const STEP_TIMEOUT: Duration = Duration::from_secs(15);

/// Mock ACP agent: records every client request (method + params) to `MOCK_MARKER` as one
/// JSON object per line, in arrival order, and branches behaviour on `MOCK_MODE`.
const MOCK: &str = r#"
import json, os, sys
mode = os.environ.get("MOCK_MODE", "usage")
marker = os.environ.get("MOCK_MARKER", "")
def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
def recv():
    line = sys.stdin.readline()
    if not line:
        sys.exit(0)
    return json.loads(line)
def note(method, params):
    if marker:
        with open(marker, "a") as handle:
            handle.write(json.dumps({"method": method, "params": params}) + "\n")
MODEL_OPTION = {
    "id": "model", "name": "Model", "category": "model", "type": "select",
    "currentValue": "default",
    "options": [
        {"value": "claude-sonnet-4-6", "name": "Sonnet"},
        {"value": "default", "name": "Default"},
    ],
}
OTHER_OPTION = {
    "id": "model", "name": "Model", "category": "model", "type": "select",
    "currentValue": "fast",
    "options": [{"value": "turbo", "name": "Turbo"}],
}
init = recv()
note("initialize", init.get("params", {}))
send({"jsonrpc": "2.0", "id": init["id"], "result": {"protocolVersion": 1}})
sid = ""
sessions = 0
turns = 0
last_config = {}
while True:
    msg = recv()
    method = msg.get("method", "")
    params = msg.get("params") or {}
    rid = msg.get("id")
    note(method, params)
    if method == "session/new":
        sessions += 1
        sid = "acp_sess_%d" % sessions
        result = {"sessionId": sid}
        if mode in ("model-ok", "model-32601"):
            result["configOptions"] = [MODEL_OPTION]
        elif mode == "other-options":
            result["configOptions"] = [OTHER_OPTION]
        send({"jsonrpc": "2.0", "id": rid, "result": result})
    elif method == "session/set_config_option":
        last_config.update(params)
        if mode == "model-32601":
            send({"jsonrpc": "2.0", "id": rid, "error": {"code": -32601, "message": "method not found"}})
        else:
            updated = dict(MODEL_OPTION)
            updated["currentValue"] = params.get("value")
            send({"jsonrpc": "2.0", "id": rid, "result": {"configOptions": [updated]}})
    elif method == "session/prompt":
        turns += 1
        turn_sid = params.get("sessionId", "")
        texts = [b.get("text", "") for b in params.get("prompt", []) if b.get("type") == "text"]
        if mode == "model-ok":
            body = "cfg=%s;value=%s;sid=%s;match=%s;turn=%d" % (
                last_config.get("configId"), last_config.get("value"),
                last_config.get("sessionId"), str(last_config.get("sessionId") == turn_sid), turns)
        elif mode == "model-32601":
            body = "default-model-text turn=%d" % turns
        elif mode in ("no-options", "other-options"):
            body = "advertised-default-text turn=%d" % turns
        elif mode == "usage":
            send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": turn_sid,
                  "update": {"sessionUpdate": "usage_update", "used": 123, "size": 1000}}})
            body = "usage-visible-text"
        elif mode == "prompt-usage":
            body = "prompt-usage-text"
        elif mode == "tool":
            if turns == 1:
                send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": turn_sid,
                      "update": {"sessionUpdate": "tool_call", "toolCallId": "call_1",
                                 "title": "read config", "kind": "read", "status": "in_progress",
                                 "rawInput": {"path": "config.toml"}}}})
                send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": turn_sid,
                      "update": {"sessionUpdate": "tool_call_update", "toolCallId": "call_1",
                                 "status": "completed", "rawOutput": {"ok": True}}}})
                body = "turn-1 after internal tool"
            else:
                body = "turn-2 saw: %s" % (texts[0] if texts else "")
        else:
            body = "unhandled-mode"
        send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": turn_sid,
              "update": {"sessionUpdate": "agent_message_chunk",
                         "content": {"type": "text", "text": body}}}})
        result = {"stopReason": "end_turn"}
        if mode == "prompt-usage":
            result["usage"] = {
                "inputTokens": 13080,
                "outputTokens": 100,
                "cachedReadTokens": 50,
                "cachedWriteTokens": 7,
                "totalTokens": 13237,
            }
        send({"jsonrpc": "2.0", "id": rid, "result": result})
"#;

#[derive(Default)]
struct ObsHost {
    previews: Mutex<Vec<(String, Value)>>,
}

impl ObsHost {
    fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl HarnessHost for ObsHost {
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
        Ok(false)
    }

    async fn renew_lease(&self) -> Result<bool, DriverError> {
        Ok(true)
    }

    fn lease_renew_interval(&self) -> Duration {
        Duration::from_secs(3600)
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
        Ok(AttemptStartOutcome::Started(DriverAttemptRef {
            start_id: "evt_start".to_owned(),
            attempt_id: "attempt_1".to_owned(),
            provider_id: start.provider_id,
            wire_model: start.wire_model,
            manifest: json!({}),
        }))
    }

    async fn record_attempt_retry(&self, _retry: DriverAttemptRetry) -> Result<(), DriverError> {
        Ok(())
    }
}

fn step_input(snapshot: Value, events: Vec<StoredEvent>) -> DriverStepInput {
    DriverStepInput {
        workspace_id: "ws_obs".to_owned(),
        session_id: "sesn_obs".to_owned(),
        thread_id: "thr_1".to_owned(),
        session_status: "running".to_owned(),
        idle_requires_action: false,
        agent_snapshot: snapshot,
        events: Arc::from(events),
        attempts: HashMap::new(),
        discovered_mcp: BTreeMap::new(),
        mcp_exposure: crate::policy::McpExposurePlan::default(),
        memory_stores: Vec::new(),
        skills: Vec::new(),
        max_attempts: 1,
        step_timeout: STEP_TIMEOUT,
    }
}

fn user_event(seq: i64, id: &str, text: &str) -> StoredEvent {
    stored_event(
        seq,
        id,
        "user.message",
        json!({"type":"user.message","id":id,"content":[{"type":"text","text":text}]}),
    )
}

fn bridge_config(mode: &str, marker: &Path, ephemeral: bool) -> AcpBridgeConfig {
    let mut env = BTreeMap::new();
    env.insert("MOCK_MODE".to_owned(), mode.to_owned());
    env.insert("MOCK_MARKER".to_owned(), marker.display().to_string());
    AcpBridgeConfig::new(
        "acp-obs",
        1,
        "ACP model/observability test driver",
        AcpTransportConfig::Stdio(StdioAcpConfig {
            command: "/usr/bin/python3".to_owned(),
            args: vec!["-c".to_owned(), MOCK.to_owned()],
            env,
            cwd: "/tmp".to_owned(),
            permission_mode: AcpPermissionMode::default(),
            max_processes: DEFAULT_STDIO_MAX_PROCESSES,
            max_sessions_per_process: DEFAULT_STDIO_MAX_SESSIONS_PER_PROCESS,
            idle_ttl_seconds: DEFAULT_STDIO_IDLE_TTL_SECONDS,
            ephemeral,
            shared_trusted_execution_domain: false,
        }),
        AcpBridgeConfig::default_capabilities(),
    )
}

fn marker_path(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("runtide-acp-obs-{name}.jsonl"));
    let _ = fs::remove_file(&path);
    path
}

fn marker_calls(path: &Path) -> Vec<Value> {
    let raw = fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("read marker {}: {error}", path.display()));
    raw.lines()
        .map(|line| serde_json::from_str(line).expect("marker line is JSON"))
        .collect()
}

fn marker_methods(path: &Path) -> Vec<String> {
    marker_calls(path)
        .iter()
        .filter_map(|call| {
            call.get("method")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .collect()
}

fn completed(outcome: DriverStepOutcome) -> DriverStepOutput {
    match outcome {
        DriverStepOutcome::Completed(output) => *output,
        other => panic!("expected Completed, got {other:?}"),
    }
}

async fn run_step(
    driver: &AcpBridgeDriver,
    host: &ObsHost,
    snapshot: Value,
    events: Vec<StoredEvent>,
) -> DriverStepOutput {
    let outcome = driver
        .execute_step(host, &step_input(snapshot, events))
        .await
        .expect("driver step must not error");
    completed(outcome)
}

#[tokio::test]
async fn snapshot_model_selects_via_set_config_option_before_prompt() {
    let marker = marker_path("model-ok");
    let driver = AcpBridgeDriver::new(bridge_config("model-ok", &marker, true)).expect("driver");
    let host = ObsHost::new();
    let output = run_step(
        &driver,
        &host,
        json!({"system":"sys","tools":[],"model":{"id":"claude-sonnet-4-6"}}),
        vec![user_event(1, "evt_u1", "run")],
    )
    .await;
    driver.shutdown().await.expect("shutdown");

    let text = output.output.texts.join("|");
    assert!(
        text.contains("cfg=model;value=claude-sonnet-4-6"),
        "agent must observe the selected config option: {text}"
    );
    assert!(
        text.contains("sid=acp_sess_1;match=True"),
        "set_config_option must target the session/new id: {text}"
    );
    assert!(output.output.usage.is_none());

    let calls = marker_calls(&marker);
    let methods: Vec<&str> = calls
        .iter()
        .map(|call| call["method"].as_str().expect("method"))
        .collect();
    assert_eq!(
        methods,
        vec![
            "initialize",
            "session/new",
            "session/set_config_option",
            "session/prompt",
        ]
    );
    let params = &calls[2]["params"];
    assert_eq!(params["configId"], "model");
    assert_eq!(params["value"], "claude-sonnet-4-6");
    assert_eq!(params["sessionId"], "acp_sess_1");
    let prompt_sid = calls[3]["params"]["sessionId"].as_str().expect("sid");
    assert_eq!(prompt_sid, params["sessionId"].as_str().expect("set sid"));
    let _ = fs::remove_file(&marker);
}

#[tokio::test]
async fn model_set_unsupported_degrades_to_agent_default() {
    let marker = marker_path("model-32601");
    let driver = AcpBridgeDriver::new(bridge_config("model-32601", &marker, true)).expect("driver");
    let host = ObsHost::new();
    let output = run_step(
        &driver,
        &host,
        json!({"system":"sys","tools":[],"model":"claude-sonnet-4-6"}),
        vec![user_event(1, "evt_u1", "run")],
    )
    .await;
    driver.shutdown().await.expect("shutdown");

    assert_eq!(output.output.texts, vec!["default-model-text turn=1"]);
    assert!(output.output.usage.is_none());
    assert_eq!(
        marker_methods(&marker),
        vec![
            "initialize",
            "session/new",
            "session/set_config_option",
            "session/prompt",
        ]
    );
    let _ = fs::remove_file(&marker);
}

#[tokio::test]
async fn unadvertised_or_unset_model_sends_no_config_request() {
    let advertised_other = marker_path("no-options-advertised-other");
    let driver =
        AcpBridgeDriver::new(bridge_config("no-options", &advertised_other, true)).expect("driver");
    let host = ObsHost::new();
    let output = run_step(
        &driver,
        &host,
        json!({"system":"sys","tools":[],"model":{"id":"claude-sonnet-4-6"}}),
        vec![user_event(1, "evt_u1", "run")],
    )
    .await;
    driver.shutdown().await.expect("shutdown");
    assert_eq!(output.output.texts, vec!["advertised-default-text turn=1"]);
    assert_eq!(
        marker_methods(&advertised_other),
        vec!["initialize", "session/new", "session/prompt"]
    );
    let _ = fs::remove_file(&advertised_other);

    let advertised_missing = marker_path("other-options");
    let driver = AcpBridgeDriver::new(bridge_config("other-options", &advertised_missing, true))
        .expect("driver");
    let host = ObsHost::new();
    let output = run_step(
        &driver,
        &host,
        json!({"system":"sys","tools":[],"model":{"id":"claude-sonnet-4-6"}}),
        vec![user_event(1, "evt_u1", "run")],
    )
    .await;
    driver.shutdown().await.expect("shutdown");
    assert_eq!(output.output.texts, vec!["advertised-default-text turn=1"]);
    assert_eq!(
        marker_methods(&advertised_missing),
        vec!["initialize", "session/new", "session/prompt"]
    );
    let _ = fs::remove_file(&advertised_missing);

    let unset_model = marker_path("no-options-unset");
    let driver =
        AcpBridgeDriver::new(bridge_config("no-options", &unset_model, true)).expect("driver");
    let host = ObsHost::new();
    let output = run_step(
        &driver,
        &host,
        json!({"system":"sys","tools":[]}),
        vec![user_event(1, "evt_u1", "run")],
    )
    .await;
    driver.shutdown().await.expect("shutdown");
    assert_eq!(output.output.texts, vec!["advertised-default-text turn=1"]);
    assert_eq!(
        marker_methods(&unset_model),
        vec!["initialize", "session/new", "session/prompt"]
    );
    let _ = fs::remove_file(&unset_model);
}

#[tokio::test]
async fn prompt_result_usage_populates_billing_usage() {
    let marker = marker_path("prompt-usage");
    let driver =
        AcpBridgeDriver::new(bridge_config("prompt-usage", &marker, true)).expect("driver");
    let host = ObsHost::new();
    let output = run_step(
        &driver,
        &host,
        json!({"system":"sys","tools":[]}),
        vec![user_event(1, "evt_u1", "run")],
    )
    .await;
    driver.shutdown().await.expect("shutdown");

    assert_eq!(output.output.texts, vec!["prompt-usage-text"]);
    assert_eq!(
        output.output.usage,
        Some(crate::model::ModelUsage {
            input_tokens: Some(13023),
            output_tokens: Some(100),
            cache_read_input_tokens: Some(50),
            cache_write_input_tokens: Some(7),
        })
    );
    let _ = fs::remove_file(&marker);
}

#[tokio::test]
async fn usage_update_streams_without_billing_usage() {
    let marker = marker_path("usage-driver");
    let driver = AcpBridgeDriver::new(bridge_config("usage", &marker, true)).expect("driver");
    let host = ObsHost::new();
    let output = run_step(
        &driver,
        &host,
        json!({"system":"sys","tools":[]}),
        vec![user_event(1, "evt_u1", "run")],
    )
    .await;
    driver.shutdown().await.expect("shutdown");

    assert_eq!(output.output.texts, vec!["usage-visible-text"]);
    assert!(
        output.output.usage.is_none(),
        "usage_update must never populate billing usage"
    );
    let _ = fs::remove_file(&marker);
}

#[test]
fn mapper_maps_usage_and_tool_observations_without_billing() {
    let mut mapper = AcpStreamMapper::new();
    let usage = parse_session_notification(
        &json!({"sessionId":"sesn_obs","update":{"sessionUpdate":"usage_update","used":123,"size":1000}}),
        "sesn_obs",
    )
    .expect("parse usage")
    .expect("known usage update");
    assert!(matches!(usage, SessionUpdate::UsageUpdate(_)));
    mapper.apply_standard_update(usage).expect("apply usage");
    mapper
        .apply_standard_update(
            parse_session_notification(
                &json!({"sessionId":"sesn_obs","update":{"sessionUpdate":"tool_call","toolCallId":"call_9","title":"read config","kind":"read","status":"in_progress","rawInput":{"path":"config.toml"}}}),
                "sesn_obs",
            )
            .expect("parse tool_call")
            .expect("known tool_call"),
        )
        .expect("apply tool_call");
    mapper
        .apply_standard_update(
            parse_session_notification(
                &json!({"sessionId":"sesn_obs","update":{"sessionUpdate":"tool_call_update","toolCallId":"call_9","status":"completed","rawOutput":{"ok":true}}}),
                "sesn_obs",
            )
            .expect("parse tool_call_update")
            .expect("known tool_call_update"),
        )
        .expect("apply tool_call_update");
    mapper.apply_finish(
        parse_prompt_response(&json!({"stopReason": "end_turn"}))
            .expect("parse finish")
            .finish,
    );
    let assembled = mapper.finish().expect("assemble output");

    assert_eq!(
        assembled.context_usage,
        Some(AcpContextUsage {
            used_tokens: 123,
            window_tokens: 1000,
        })
    );
    assert!(
        assembled.output.usage.is_none(),
        "context diagnostics must not contaminate ModelUsage"
    );
    assert_eq!(assembled.tool_calls.len(), 1);
    let observation = &assembled.tool_calls[0];
    assert_eq!(observation.tool_call_id, "call_9");
    assert_eq!(observation.title, "read config");
    assert_eq!(observation.kind, "read");
    assert_eq!(observation.status, "completed");
    assert!(observation.started);
    assert!(observation.terminal);
    assert!(observation.has_input);
    assert!(observation.has_output);
}

#[tokio::test]
async fn tool_observations_do_not_break_context_or_pooled_reuse() {
    let marker = marker_path("tool-pool");
    let driver = AcpBridgeDriver::new(bridge_config("tool", &marker, false)).expect("driver");
    let host = ObsHost::new();
    let snapshot = json!({"system":"sys","tools":[]});

    let first = run_step(
        &driver,
        &host,
        snapshot.clone(),
        vec![user_event(1, "evt_u1", "one")],
    )
    .await;
    assert_eq!(first.output.texts, vec!["turn-1 after internal tool"]);
    assert!(first.output.usage.is_none());
    assert!(
        first.output.tool_calls.is_empty(),
        "internal ACP tool loops must not become canonical tool calls"
    );
    {
        let previews = host.previews.lock().expect("previews");
        assert!(
            previews.iter().all(
                |(event, data)| !event.contains("tool") && !data.to_string().contains("call_1")
            ),
            "tool observations must stay acp-scoped: {previews:?}"
        );
    }

    let history = vec![
        user_event(1, "evt_u1", "one"),
        stored_event(
            2,
            "evt_start",
            "span.model_request_start",
            json!({"type":"span.model_request_start","id":"evt_start"}),
        ),
        stored_event(
            3,
            "evt_msg",
            "agent.message",
            json!({"type":"agent.message","id":"evt_msg","content":[{"type":"text","text":"turn-1 after internal tool"}]}),
        ),
        stored_event(
            4,
            "evt_end",
            "span.model_request_end",
            json!({"type":"span.model_request_end","id":"evt_end","model_request_start_id":"evt_start","is_error":false}),
        ),
        user_event(5, "evt_u2", "two"),
    ];
    let mut attempts = HashMap::<String, AttemptState>::new();
    attempts.insert(
        "evt_start".to_owned(),
        AttemptState {
            provider_id: "acp-obs".to_owned(),
            wire_model: "acp-obs@1".to_owned(),
            message: None,
            manifest: None,
        },
    );
    let context = derive_model_context_with_resources(
        &history,
        &snapshot,
        "thr_1",
        &attempts,
        "acp-obs",
        "acp-obs@1",
        &BTreeMap::new(),
        &[],
    )
    .expect("context derives without MissingToolResult");
    assert_eq!(context.messages.len(), 3);

    let second = run_step(&driver, &host, snapshot, history.clone()).await;
    assert_eq!(second.output.texts, vec!["turn-2 saw: two"]);
    driver.shutdown().await.expect("shutdown");

    let calls = marker_calls(&marker);
    let methods: Vec<&str> = calls
        .iter()
        .map(|call| call["method"].as_str().expect("method"))
        .collect();
    assert_eq!(
        methods,
        vec![
            "initialize",
            "session/new",
            "session/prompt",
            "session/prompt",
        ]
    );
    let prompt_sids: Vec<&str> = calls
        .iter()
        .filter(|call| call["method"] == "session/prompt")
        .map(|call| call["params"]["sessionId"].as_str().expect("sid"))
        .collect();
    assert_eq!(prompt_sids, vec!["acp_sess_1", "acp_sess_1"]);
    let _ = fs::remove_file(&marker);
}
