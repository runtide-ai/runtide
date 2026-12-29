// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `ThreadContext`, `ToolCallCollector` orchestration split, `list_agents`
//! bounds, and `send_to_agent` / `spawn_inline_agent` validation (ADR 0072).

use std::collections::{HashMap, HashSet};

use ma_harness::events::MAX_DELEGATION_TEXT_BYTES;
use ma_harness::policy::ToolCatalog;
use ma_harness::provider::ToolCallOutput;
use ma_store::harness::{ChildThreadSummary, MultiagentQuota};
use ma_store::sessions::{SessionRow, SessionThreadRow};
use serde_json::{Value, json};
use time::OffsetDateTime;

use crate::harness::model::mcp_retry_gate::McpRetryGate;
use crate::harness::model::tool_calls::collect_tool_calls_with_gate;
use crate::harness::subagent::ThreadContext;
use crate::harness::subagent::dispatch::{
    execute_list_agents, plan_send_to_agent_call, plan_spawn_inline_agent_call,
};

fn session_row(agent_snapshot: Value) -> SessionRow {
    SessionRow {
        id: "sesn_1".to_owned(),
        workspace_id: "ws_1".to_owned(),
        environment_id: "env_1".to_owned(),
        deployment_id: None,
        agent_id: "agt_1".to_owned(),
        agent_version: 1,
        agent_snapshot,
        title: None,
        metadata: json!({"source": "session"}),
        status: "running".to_owned(),
        stop_reason: None,
        vault_ids: vec!["vlt_1".to_owned()],
        usage: json!({"input_tokens": 1}),
        outcome_evaluations: json!([]),
        revision: 1,
        active_since: None,
        active_seconds: 0.0,
        archived_at: None,
        created_at: OffsetDateTime::UNIX_EPOCH,
        updated_at: OffsetDateTime::UNIX_EPOCH,
        harness_id: "native".to_owned(),
        harness_version: 1,
    }
}

fn thread_row(parent_thread_id: Option<&str>, agent_snapshot: Value) -> SessionThreadRow {
    SessionThreadRow {
        id: if parent_thread_id.is_some() {
            "sthr_child".to_owned()
        } else {
            "sthr_primary".to_owned()
        },
        workspace_id: "ws_1".to_owned(),
        session_id: "sesn_1".to_owned(),
        parent_thread_id: parent_thread_id.map(str::to_owned),
        workflow_run_id: None,
        spawn_tool_use_id: None,
        spawn_seq: None,
        status: "running".to_owned(),
        stop_reason: None,
        agent_snapshot,
        usage: None,
        stats: None,
        active_since: None,
        active_seconds: 0.0,
        archived_at: None,
        created_at: OffsetDateTime::UNIX_EPOCH,
        updated_at: OffsetDateTime::UNIX_EPOCH,
        harness_id: "native".to_owned(),
        harness_version: 1,
    }
}

fn multiagent_snapshot(inline_enabled: bool) -> Value {
    json!({
        "type": "agent",
        "id": "agt_1",
        "version": 1,
        "name": "coordinator",
        "model": {"id": "claude-sonnet-4-6"},
        "system": "Primary system prompt.",
        "tools": [],
        "mcp_servers": [],
        "skills": [],
        "execution_identity": {"type": "service_account"},
        "multiagent": {
            "type": "multiagent_20261001",
            "subagents": {
                "type": "enabled",
                "inline_agents": {"type": if inline_enabled { "enabled" } else { "disabled" }},
                "predefined_agents": [{
                    "type": "agent",
                    "id": "agt_sub",
                    "version": 1,
                    "name": "worker",
                    "description": "Helper worker",
                    "model": {"id": "claude-sonnet-4-6"},
                    "system": "Work cleanly.",
                    "tools": [],
                    "mcp_servers": [],
                    "skills": [],
                    "execution_identity": {"type": "service_account"}
                }]
            },
            "workflows": {"type": "disabled"},
            "advisor": {"type": "disabled"}
        }
    })
}

#[test]
fn effective_session_overlays_thread_snapshot_and_keeps_other_fields() {
    let session_snapshot = multiagent_snapshot(true);
    let thread_snapshot = json!({
        "name": "worker",
        "tools": [{"type": "agent_toolset_20260401", "configs": [{"name": "read"}]}]
    });
    let ctx = ThreadContext::new(
        session_row(session_snapshot.clone()),
        thread_row(Some("sthr_primary"), thread_snapshot.clone()),
        "sthr_primary".to_owned(),
    );

    let effective = ctx.effective_session();
    assert_eq!(effective.agent_snapshot(), &thread_snapshot);
    assert_eq!(ctx.effective_agent_snapshot(), &thread_snapshot);
    assert!(std::ptr::eq(
        effective.agent_snapshot(),
        ctx.effective_agent_snapshot()
    ));
    assert_eq!(effective.workspace_id(), ctx.session.workspace_id.as_str());
    assert_eq!(effective.vault_ids(), ctx.session.vault_ids.as_slice());
    assert_eq!(ctx.session.agent_snapshot, session_snapshot);
    assert_eq!(ctx.agent_name, "worker");
    assert!(ctx.is_multiagent);
    assert!(ctx.is_child);
}

#[test]
fn thread_context_keeps_is_multiagent_true_for_legacy_or_corrupt_multiagent_and_false_for_disabled()
{
    let legacy = json!({
        "name": "legacy",
        "multiagent": {"type": "coordinator", "agents": []}
    });
    let legacy_ctx = ThreadContext::new(
        session_row(legacy.clone()),
        thread_row(None, legacy),
        "sthr_primary".to_owned(),
    );
    assert!(legacy_ctx.is_multiagent);

    let corrupt = json!({
        "name": "corrupt",
        "multiagent": {"type": "multiagent_20261001", "subagents": {"type": "broken"}}
    });
    let corrupt_ctx = ThreadContext::new(
        session_row(corrupt.clone()),
        thread_row(None, corrupt),
        "sthr_primary".to_owned(),
    );
    assert!(corrupt_ctx.is_multiagent);

    let mut disabled = multiagent_snapshot(true);
    disabled["multiagent"]["subagents"] = json!({"type": "disabled"});
    let disabled_ctx = ThreadContext::new(
        session_row(disabled.clone()),
        thread_row(None, disabled.clone()),
        "sthr_primary".to_owned(),
    );
    assert!(!disabled_ctx.is_multiagent);
    assert!(!disabled_ctx.uses_thread_status_events());

    // Even if a corrupted/seeded child row exists under a subagents:disabled session, child status
    // events and commits remain thread-scoped and never emit session-level status events.
    let disabled_child_ctx = ThreadContext::new(
        session_row(disabled),
        thread_row(
            Some("sthr_primary"),
            json!({"type": "inline", "name": "orphan"}),
        ),
        "sthr_primary".to_owned(),
    );
    assert!(disabled_child_ctx.uses_thread_status_events());
    let ev = disabled_child_ctx.status_event("terminated", None, "2026-12-27T00:00:00.000Z");
    assert_eq!(ev.event_type, "session.thread_status_terminated");
    let mut commit = ma_store::harness::HarnessCommit::default();
    disabled_child_ctx.apply_status_to_commit(&mut commit, "terminated", None, false);
    assert!(commit.recompute_session_aggregate);
    assert!(commit.session.is_none());
}

#[test]
fn collector_routes_list_agents_separately_from_delegations_without_waiting_thread() {
    let snapshot = multiagent_snapshot(true);
    let catalog = ToolCatalog::from_snapshot(&snapshot);
    let mut evs = Vec::new();
    let gate = McpRetryGate::default();
    let calls = vec![
        ToolCallOutput {
            raw_id: "call_1".to_owned(),
            name: "list_agents".to_owned(),
            input: json!({}),
        },
        ToolCallOutput {
            raw_id: "call_2".to_owned(),
            name: "send_to_agent".to_owned(),
            input: json!({"agent_id": "agt_sub", "message": "go"}),
        },
        ToolCallOutput {
            raw_id: "call_3".to_owned(),
            name: "spawn_inline_agent".to_owned(),
            input: json!({"name": "Helper", "message": "check"}),
        },
    ];
    let state = collect_tool_calls_with_gate(
        &catalog,
        &snapshot,
        &HashMap::new(),
        None,
        &gate,
        &calls,
        &mut evs,
        "2026-12-27T00:00:00.000Z",
    );
    assert_eq!(state.allow_list_agents.len(), 1);
    assert_eq!(state.allow_delegations.len(), 2);
    assert_eq!(state.allow_delegations[0].name, "send_to_agent");
    assert_eq!(state.allow_delegations[1].name, "spawn_inline_agent");
    assert!(state.writes.is_empty());
}

#[test]
fn list_agents_bounds_output_size_and_marks_truncation() {
    let snapshot = multiagent_snapshot(true);
    let children: Vec<ChildThreadSummary> = (0..100)
        .map(|i| ChildThreadSummary {
            thread_id: format!("sthr_child_{i:03}"),
            agent_type: "inline".to_owned(),
            agent_id: None,
            agent_name: format!("Inline {}", "x".repeat(800)),
            status: "idle".to_owned(),
            stop_reason: None,
            has_active_run: false,
            has_waiting_call: false,
        })
        .collect();
    // Pass total_children == children.len() (100) so truncation is triggered strictly by the
    // 64 KiB byte-budget loop, not the 100-thread count cap.
    let output = execute_list_agents(&snapshot, &json!({}), &children, 100).expect("list_agents");
    assert!(output.len() <= MAX_DELEGATION_TEXT_BYTES);
    let parsed: Value = serde_json::from_str(&output).expect("valid json");
    let listed = parsed["threads"].as_array().expect("threads array");
    assert!(
        listed.len() < 100 && !listed.is_empty(),
        "64 KiB byte cap must drop trailing threads, got {}",
        listed.len()
    );
    assert_eq!(parsed["inline_agents_enabled"], true);
    assert_eq!(parsed["total_threads"], 100);
    assert_eq!(parsed["threads_truncated"], true);
    assert_eq!(parsed["predefined_agents"][0]["id"], "agt_sub");
}

#[test]
fn send_to_agent_and_spawn_inline_agent_validate_inputs_and_nullable_fields() {
    let snapshot = multiagent_snapshot(true);
    let ctx = ThreadContext::new(
        session_row(snapshot.clone()),
        thread_row(None, snapshot),
        "sthr_primary".to_owned(),
    );
    let quota = MultiagentQuota {
        max_concurrent_threads: 4,
        max_threads_per_session: 10,
    };
    let mut active = 0;
    let mut total = 0;
    let mut resumed = HashSet::new();
    let mut children = HashMap::new();
    children.insert(
        "sthr_budget".to_owned(),
        ChildThreadSummary {
            thread_id: "sthr_budget".to_owned(),
            agent_type: "inline".to_owned(),
            agent_id: None,
            agent_name: "Budgeted".to_owned(),
            status: "idle".to_owned(),
            stop_reason: Some(json!({"type": "budget_reached"})),
            has_active_run: false,
            has_waiting_call: false,
        },
    );

    // Missing both targets / providing both targets / unknown target IDs / budget_reached child fail.
    for bad_input in [
        json!({"message": "hi"}),
        json!({"agent_id": "agt_sub", "session_thread_id": "sthr_x", "message": "hi"}),
        json!({"agent_id": "agt_unknown", "message": "hi"}),
        json!({"session_thread_id": "sthr_missing", "message": "hi"}),
        json!({"session_thread_id": "sthr_budget", "message": "hi"}),
    ] {
        assert!(
            plan_send_to_agent_call(
                &ctx,
                "sevt_bad",
                &bad_input,
                &children,
                &mut resumed,
                &mut active,
                &mut total,
                quota,
                "2026-12-27T00:00:00.000Z"
            )
            .is_err(),
            "{bad_input} must fail"
        );
    }

    // spawn_inline_agent accepts explicit null description/system, trims name, inherits primary
    // system, omits id/version/multiagent, and rejects advisor.
    let planned = plan_spawn_inline_agent_call(
        &ctx,
        "sevt_3",
        &json!({
            "name": "  Reviewer  ",
            "description": null,
            "system": null,
            "message": "audit this"
        }),
        &mut active,
        &mut total,
        quota,
        "2026-12-27T00:00:00.000Z",
    )
    .expect("nullable inline fields should succeed");
    assert_eq!(planned.events[0].payload["agent_name"], "Reviewer");
    assert_eq!(planned.events[0].payload["workflow_run_id"], Value::Null);
    let ma_store::harness::ChildThreadDispatch::Spawn { agent_snapshot, .. } = &planned.dispatch
    else {
        panic!("expected Spawn dispatch");
    };
    assert_eq!(agent_snapshot["type"], "inline");
    assert_eq!(agent_snapshot["name"], "Reviewer");
    assert!(agent_snapshot["description"].is_null());
    assert_eq!(agent_snapshot["system"], "Primary system prompt.");
    assert!(agent_snapshot.get("id").is_none());
    assert!(agent_snapshot.get("version").is_none());
    assert!(agent_snapshot.get("multiagent").is_none());

    let reserved = plan_spawn_inline_agent_call(
        &ctx,
        "sevt_4",
        &json!({"name": "  ANTHROPIC.ADVISOR ", "message": "nope"}),
        &mut active,
        &mut total,
        quota,
        "2026-12-27T00:00:00.000Z",
    );
    assert!(reserved.is_err());

    // inline_agents: disabled rejects spawn_inline_agent even if invoked directly.
    let disabled_inline = multiagent_snapshot(false);
    let disabled_inline_ctx = ThreadContext::new(
        session_row(disabled_inline.clone()),
        thread_row(None, disabled_inline),
        "sthr_primary".to_owned(),
    );
    assert!(
        plan_spawn_inline_agent_call(
            &disabled_inline_ctx,
            "sevt_5",
            &json!({"name": "Helper", "message": "go"}),
            &mut active,
            &mut total,
            quota,
            "2026-12-27T00:00:00.000Z",
        )
        .is_err()
    );
}
