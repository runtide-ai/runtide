// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap};

use ma_harness::StoredEvent;
use ma_harness::events;
use ma_harness::mcp::McpDiscoveredTool;
use ma_harness::policy::{McpExposurePlan, ToolCatalog};
use ma_harness::provider::ToolCallOutput;
use ma_store::harness::HarnessMcpToolStateWrite;
use serde_json::{Value, json};

use crate::harness::UNKNOWN_TOOL_RESULT;
use crate::harness::mcp_exposure::McpThreadExposure;
use crate::harness::model::mcp_retry_gate::McpRetryGate;
use crate::harness::model::tool_calls::collect_tool_calls_with_gate;

const TS: &str = "2026-01-01T00:00:00.000Z";

fn stored(seq: i64, draft: ma_harness::EventDraft, thread_id: Option<&str>) -> StoredEvent {
    StoredEvent {
        seq,
        id: draft.id,
        thread_id: thread_id.map(str::to_owned),
        event_type: draft.event_type,
        data: draft.payload,
    }
}

fn mcp_use(
    seq: i64,
    thread_id: Option<&str>,
    server_name: &str,
    tool_name: &str,
    input: &Value,
) -> (StoredEvent, String) {
    mcp_use_with_permission(seq, thread_id, server_name, tool_name, input, "allow")
}

fn mcp_use_with_permission(
    seq: i64,
    thread_id: Option<&str>,
    server_name: &str,
    tool_name: &str,
    input: &Value,
    permission: &str,
) -> (StoredEvent, String) {
    let draft = events::agent_mcp_tool_use(tool_name, server_name, input, Some(permission), TS);
    let id = draft.id.clone();
    (stored(seq, draft, thread_id), id)
}

fn mcp_result(seq: i64, thread_id: Option<&str>, use_id: &str, text: &str) -> StoredEvent {
    let draft = events::agent_mcp_tool_result(
        use_id,
        &json!([{"type": "text", "text": text}]),
        text == UNKNOWN_TOOL_RESULT,
        TS,
    );
    stored(seq, draft, thread_id)
}

fn confirmation_event(
    seq: i64,
    thread_id: Option<&str>,
    use_id: &str,
    result: &str,
) -> StoredEvent {
    StoredEvent {
        seq,
        id: format!("evt_confirmation_{seq}"),
        thread_id: thread_id.map(str::to_owned),
        event_type: "user.tool_confirmation".to_owned(),
        data: json!({
            "type": "user.tool_confirmation",
            "id": format!("evt_confirmation_{seq}"),
            "tool_use_id": use_id,
            "result": result,
        }),
    }
}

fn snapshot(policy: &str) -> Value {
    json!({
        "tools": [{
            "type": "mcp_toolset",
            "mcp_server_name": "docs",
            "default_config": {
                "enabled": true,
                "permission_policy": {"type": policy}
            },
            "configs": []
        }],
        "mcp_servers": [{
            "type": "url",
            "name": "docs",
            "url": "https://docs.example/mcp"
        }]
    })
}

fn catalog(policy: &str) -> ToolCatalog {
    let discovered = BTreeMap::from([(
        "docs".to_owned(),
        vec![McpDiscoveredTool {
            name: "echo".to_owned(),
            description: "Echo input".to_owned(),
            input_schema: json!({"type": "object"}),
        }],
    )]);
    ToolCatalog::from_snapshot_with_mcp(&snapshot(policy), &discovered).expect("catalog")
}

fn call_output(name: &str, input: Value) -> ToolCallOutput {
    ToolCallOutput {
        raw_id: "raw-1".to_owned(),
        name: name.to_owned(),
        input,
    }
}

#[test]
fn unknown_result_requires_confirmation_for_same_server_tool_and_canonical_input() {
    let input = json!({"b": 2, "a": [1, 2]});
    let (use_event, use_id) = mcp_use(1, Some("thr_main"), "docs", "echo", &input);
    let result = mcp_result(2, Some("thr_main"), &use_id, UNKNOWN_TOOL_RESULT);
    let gate = McpRetryGate::from_events(&[use_event, result], "thr_main");

    assert!(
        gate.requires_confirmation("docs", "echo", &json!({"a": [1, 2], "b": 2})),
        "object key order must not change the key"
    );
    assert!(
        !gate.requires_confirmation("docs", "echo", &json!({"a": [2, 1], "b": 2})),
        "array order is significant"
    );
    assert!(!gate.requires_confirmation("docs", "echo", &json!({"a": [1, 2], "b": 3})));
    assert!(!gate.requires_confirmation("other", "echo", &input));
    assert!(!gate.requires_confirmation("docs", "other", &input));
}

#[test]
fn new_tool_use_id_is_still_gated_and_latest_known_result_clears_it() {
    let input = json!({"text": "side-effect"});
    let (use_one, id_one) = mcp_use(1, Some("thr_main"), "docs", "echo", &input);
    let unknown_one = mcp_result(2, Some("thr_main"), &id_one, UNKNOWN_TOOL_RESULT);
    let (use_two, id_two) = mcp_use(3, Some("thr_main"), "docs", "echo", &input);
    let gate = McpRetryGate::from_events(
        &[use_one.clone(), unknown_one.clone(), use_two.clone()],
        "thr_main",
    );
    assert!(
        gate.requires_confirmation("docs", "echo", &input),
        "a new tool_use_id with the same input is not authorization"
    );

    let known_two = mcp_result(4, Some("thr_main"), &id_two, "ok");
    let cleared = McpRetryGate::from_events(
        &[use_one.clone(), unknown_one.clone(), use_two, known_two],
        "thr_main",
    );
    assert!(!cleared.requires_confirmation("docs", "echo", &input));

    let (use_three, id_three) = mcp_use(5, Some("thr_main"), "docs", "echo", &input);
    let unknown_three = mcp_result(6, Some("thr_main"), &id_three, UNKNOWN_TOOL_RESULT);
    let regated = McpRetryGate::from_events(
        &[use_one, unknown_one, use_three, unknown_three],
        "thr_main",
    );
    assert!(regated.requires_confirmation("docs", "echo", &input));
}

#[test]
fn unknown_result_on_other_thread_does_not_gate_current_thread() {
    let input = json!({"text": "cross-thread"});
    let (use_event, use_id) = mcp_use(1, Some("thr_other"), "docs", "echo", &input);
    let result = mcp_result(2, Some("thr_other"), &use_id, UNKNOWN_TOOL_RESULT);
    let events = [use_event, result];
    assert!(
        !McpRetryGate::from_events(&events, "thr_main")
            .requires_confirmation("docs", "echo", &input)
    );
    assert!(
        McpRetryGate::from_events(&events, "thr_other")
            .requires_confirmation("docs", "echo", &input)
    );

    let (shared_use, shared_id) = mcp_use(3, None, "docs", "echo", &input);
    let shared_result = mcp_result(4, None, &shared_id, UNKNOWN_TOOL_RESULT);
    let shared = [shared_use, shared_result];
    assert!(
        McpRetryGate::from_events(&shared, "thr_main")
            .requires_confirmation("docs", "echo", &input),
        "session-level events apply to every thread"
    );
}

#[test]
fn collector_escalates_always_allow_mcp_call_to_ask_on_unknown_key() {
    let input = json!({"text": "repeat"});
    let (use_event, use_id) = mcp_use(1, Some("thr_main"), "docs", "echo", &input);
    let result = mcp_result(2, Some("thr_main"), &use_id, UNKNOWN_TOOL_RESULT);
    let gate = McpRetryGate::from_events(&[use_event, result], "thr_main");
    let catalog = catalog("always_allow");
    let snapshot = snapshot("always_allow");

    let mut evs = Vec::new();
    let state = collect_tool_calls_with_gate(
        &catalog,
        &snapshot,
        &HashMap::new(),
        None,
        &gate,
        &[call_output("docs_echo", input.clone())],
        &mut evs,
        TS,
    );
    assert_eq!(evs.len(), 1);
    assert_eq!(evs[0].event_type, "agent.mcp_tool_use");
    assert_eq!(evs[0].payload["evaluated_permission"], "ask");
    assert_eq!(state.blocking_ids, vec![evs[0].id.clone()]);
    assert!(state.has_pending_confirmation);
    assert!(state.allow_mcp.is_empty());
    assert_eq!(state.writes.len(), 1);
    assert_eq!(state.writes[0].state, "pending_confirmation");
    assert_eq!(state.writes[0].family, "mcp");

    let mut allowed_evs = Vec::new();
    let allowed_state = collect_tool_calls_with_gate(
        &catalog,
        &snapshot,
        &HashMap::new(),
        None,
        &gate,
        &[call_output("docs_echo", json!({"text": "other"}))],
        &mut allowed_evs,
        TS,
    );
    assert_eq!(allowed_evs.len(), 1);
    assert_eq!(allowed_evs[0].payload["evaluated_permission"], "allow");
    assert!(allowed_state.blocking_ids.is_empty());
    assert!(!allowed_state.has_pending_confirmation);
    assert_eq!(allowed_state.allow_mcp.len(), 1);
    assert_eq!(allowed_state.writes[0].state, "dispatched");
}

#[test]
fn collector_keeps_ask_and_deny_policies_unchanged_for_unknown_key() {
    let input = json!({"text": "repeat"});
    let (use_event, use_id) = mcp_use(1, Some("thr_main"), "docs", "echo", &input);
    let result = mcp_result(2, Some("thr_main"), &use_id, UNKNOWN_TOOL_RESULT);
    let gate = McpRetryGate::from_events(&[use_event, result], "thr_main");

    let mut ask_evs = Vec::new();
    let ask_state = collect_tool_calls_with_gate(
        &catalog("always_ask"),
        &snapshot("always_ask"),
        &HashMap::new(),
        None,
        &gate,
        &[call_output("docs_echo", input.clone())],
        &mut ask_evs,
        TS,
    );
    assert_eq!(ask_evs[0].payload["evaluated_permission"], "ask");
    assert!(ask_state.has_pending_confirmation);
    assert_eq!(ask_state.writes[0].state, "pending_confirmation");

    let exposure = McpThreadExposure {
        plan: McpExposurePlan {
            deferred_servers: BTreeSet::from(["docs".to_owned()]),
            active_tools: Vec::new(),
            deferred_summary: "Deferred MCP servers: docs".to_owned(),
        },
        state: HarnessMcpToolStateWrite {
            mode: "deferred".to_owned(),
            server_modes: json!({"docs": "deferred"}),
            deferred_summary: "Deferred MCP servers: docs".to_owned(),
            active_tools: json!([]),
            baseline_fingerprint: "fp-test".to_owned(),
        },
        degraded: false,
    };
    let mut deferred_catalog = catalog("always_allow");
    deferred_catalog.apply_mcp_exposure(&exposure.plan);
    let mut deny_evs = Vec::new();
    let deny_state = collect_tool_calls_with_gate(
        &deferred_catalog,
        &snapshot("always_allow"),
        &HashMap::new(),
        Some(&exposure),
        &gate,
        &[call_output("docs_echo", input)],
        &mut deny_evs,
        TS,
    );
    assert!(deny_state.blocking_ids.is_empty());
    assert!(deny_state.allow_mcp.is_empty());
    assert_eq!(deny_state.writes[0].state, "completed");
    assert_eq!(deny_evs.len(), 2);
    assert_eq!(deny_evs[0].payload["evaluated_permission"], "deny");
    assert_eq!(deny_evs[1].event_type, "agent.mcp_tool_result");
    assert_eq!(deny_evs[1].payload["is_error"], true);
}

#[test]
fn deny_evaluated_synthetic_results_do_not_clear_unknown_gate() {
    let input = json!({"text": "side-effect"});
    let (use_one, id_one) = mcp_use(1, Some("thr_main"), "docs", "echo", &input);
    let unknown = mcp_result(2, Some("thr_main"), &id_one, UNKNOWN_TOOL_RESULT);
    let (deferred_use, deferred_id) =
        mcp_use_with_permission(3, Some("thr_main"), "docs", "echo", &input, "deny");
    let deferred_result = mcp_result(4, Some("thr_main"), &deferred_id, "Tool not enabled");
    let gate = McpRetryGate::from_events(
        &[use_one, unknown, deferred_use, deferred_result],
        "thr_main",
    );
    assert!(
        gate.requires_confirmation("docs", "echo", &input),
        "a deny-evaluated synthetic result did not execute the tool and must not clear the gate"
    );
}

#[test]
fn user_denied_ask_result_clears_unknown_gate() {
    let input = json!({"text": "side-effect"});
    let (use_one, id_one) = mcp_use(1, Some("thr_main"), "docs", "echo", &input);
    let unknown = mcp_result(2, Some("thr_main"), &id_one, UNKNOWN_TOOL_RESULT);
    let (ask_use, ask_id) =
        mcp_use_with_permission(3, Some("thr_main"), "docs", "echo", &input, "ask");
    let denied = mcp_result(
        4,
        Some("thr_main"),
        &ask_id,
        "Tool use was denied by the user.",
    );
    let confirmation = confirmation_event(4, Some("thr_main"), &ask_id, "deny");
    let gate = McpRetryGate::from_events(
        &[use_one, unknown, ask_use, confirmation, denied],
        "thr_main",
    );
    assert!(
        !gate.requires_confirmation("docs", "echo", &input),
        "an explicit user denial is a known result and consumes the authorization gate"
    );
}

#[test]
fn unconfirmed_parked_ask_interruption_keeps_unknown_gate_armed() {
    let input = json!({"text": "side-effect"});
    let (use_one, id_one) = mcp_use(1, Some("thr_main"), "docs", "echo", &input);
    let unknown = mcp_result(2, Some("thr_main"), &id_one, UNKNOWN_TOOL_RESULT);
    let (ask_use, ask_id) =
        mcp_use_with_permission(3, Some("thr_main"), "docs", "echo", &input, "ask");
    let interrupted = mcp_result(
        4,
        Some("thr_main"),
        &ask_id,
        "interrupted: the execution was lost before this tool finished; it was not re-run automatically",
    );
    let gate = McpRetryGate::from_events(&[use_one, unknown, ask_use, interrupted], "thr_main");
    assert!(
        gate.requires_confirmation("docs", "echo", &input),
        "interrupting a parked confirmation without a user decision must not clear the gate"
    );
}

#[test]
fn same_batch_duplicate_mcp_calls_escalate_the_second_to_ask() {
    let input = json!({"text": "duplicate-in-one-batch"});
    let mut evs = Vec::new();
    let state = collect_tool_calls_with_gate(
        &catalog("always_allow"),
        &snapshot("always_allow"),
        &HashMap::new(),
        None,
        &McpRetryGate::default(),
        &[
            call_output("docs_echo", input.clone()),
            call_output("docs_echo", input),
        ],
        &mut evs,
        TS,
    );
    assert_eq!(evs.len(), 2, "{evs:?}");
    assert_eq!(evs[0].payload["evaluated_permission"], "allow");
    assert_eq!(evs[1].payload["evaluated_permission"], "ask");
    assert_eq!(state.allow_mcp.len(), 1);
    assert_eq!(state.blocking_ids, vec![evs[1].id.clone()]);
    assert!(state.has_pending_confirmation);
    assert_eq!(state.writes.len(), 2);
    assert_eq!(state.writes[0].state, "dispatched");
    assert_eq!(state.writes[1].state, "pending_confirmation");
}
