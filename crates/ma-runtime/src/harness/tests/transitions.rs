// SPDX-License-Identifier: Apache-2.0

//! Unit tests for pure control-plane lifecycle transition builders.

use ma_harness::events;
use ma_store::harness::CancelChildrenMode;
use ma_store::sessions::{SessionRow, SessionThreadRow};
use serde_json::{Value, json};
use time::OffsetDateTime;

use crate::harness::subagent::ThreadContext;
use crate::harness::transitions::{
    build_budget_reached_commit, build_interrupt_cancel_commit, build_requires_action_park_commit,
    build_running_resume_commit, build_terminal_failure_commit,
};

const TS: &str = "2026-01-02T03:04:05.678Z";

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
        metadata: json!({}),
        status: "running".to_owned(),
        stop_reason: None,
        vault_ids: Vec::new(),
        usage: json!({}),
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

fn thread_row(id: &str, parent_thread_id: Option<&str>, agent_snapshot: Value) -> SessionThreadRow {
    SessionThreadRow {
        id: id.to_owned(),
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

fn single_agent_ctx() -> ThreadContext {
    let snapshot = json!({"name": "solo"});
    ThreadContext::new(
        session_row(snapshot.clone()),
        thread_row("sthr_primary", None, snapshot),
        "sthr_primary".to_owned(),
    )
}

fn coordinator_snapshot() -> Value {
    json!({
        "type": "agent",
        "id": "agt_1",
        "version": 1,
        "name": "coordinator",
        "model": {"id": "claude-sonnet-4-6"},
        "multiagent": {
            "type": "multiagent_20261001",
            "subagents": {
                "type": "enabled",
                "inline_agents": {"type": "enabled"},
                "predefined_agents": [{
                    "type": "agent",
                    "id": "agt_sub",
                    "version": 1,
                    "name": "worker",
                    "description": null,
                    "model": {"id": "claude-sonnet-4-6"},
                    "system": "",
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

fn multiagent_primary_ctx() -> ThreadContext {
    let snapshot = coordinator_snapshot();
    ThreadContext::new(
        session_row(snapshot.clone()),
        thread_row("sthr_primary", None, snapshot),
        "sthr_primary".to_owned(),
    )
}

fn multiagent_child_ctx() -> ThreadContext {
    let child = json!({"name": "worker"});
    ThreadContext::new(
        session_row(coordinator_snapshot()),
        thread_row("sthr_child", Some("sthr_primary"), child),
        "sthr_primary".to_owned(),
    )
}

#[test]
fn budget_reached_keeps_multiagent_primary_thread_and_aggregate_consistent() {
    let single = build_budget_reached_commit(&single_agent_ctx(), TS);
    assert_eq!(single.events.len(), 2);
    assert_eq!(single.events[0].event_type, "session.usage");
    assert_eq!(single.events[1].event_type, "session.status_idle");
    assert_eq!(single.cancel_children, CancelChildrenMode::None);
    assert!(!single.recompute_session_aggregate);
    assert_eq!(
        single.session.as_ref().and_then(|s| s.status.as_deref()),
        Some("idle")
    );
    assert_eq!(single.run.state.as_deref(), Some("completed"));
    assert!(single.run.release_lease);

    let primary = build_budget_reached_commit(&multiagent_primary_ctx(), TS);
    assert_eq!(primary.events.len(), 2);
    assert_eq!(primary.events[0].event_type, "session.thread_status_idle");
    assert_eq!(primary.events[1].event_type, "session.usage");
    assert_eq!(primary.cancel_children, CancelChildrenMode::AllActive);
    assert!(primary.recompute_session_aggregate);
    assert!(primary.session.is_none());
    assert_eq!(
        primary.thread.as_ref().and_then(|t| t.status.as_deref()),
        Some("idle")
    );
    assert_eq!(
        primary
            .thread
            .as_ref()
            .and_then(|t| t.stop_reason.as_ref())
            .and_then(|r| r.get("type"))
            .and_then(Value::as_str),
        Some("budget_reached")
    );

    let child = build_budget_reached_commit(&multiagent_child_ctx(), TS);
    assert_eq!(child.events.len(), 1);
    assert_eq!(
        child.events[0].event_type,
        "session.thread_status_terminated"
    );
    assert!(child.wake_parent_run);
    assert!(child.recompute_session_aggregate);
    assert_eq!(child.run.state.as_deref(), Some("cancelled"));
}

#[test]
fn terminal_failure_handles_primary_exhausted_and_child_consistently() {
    let err = events::session_error("model_request_failed_error", "boom", "terminal", TS);
    let primary =
        build_terminal_failure_commit(&multiagent_primary_ctx(), err, None, None, false, TS);
    assert_eq!(primary.cancel_children, CancelChildrenMode::AllActive);
    assert!(primary.recompute_session_aggregate);
    assert_eq!(
        primary.session.as_ref().and_then(|s| s.status.as_deref()),
        Some("terminated")
    );
    assert_eq!(
        primary.events[1].event_type,
        "session.thread_status_terminated"
    );

    let err = events::session_error("model_request_failed_error", "retries", "exhausted", TS);
    let exhausted =
        build_terminal_failure_commit(&multiagent_primary_ctx(), err, None, None, true, TS);
    assert_eq!(exhausted.events[1].event_type, "session.thread_status_idle");
    assert!(exhausted.session.is_none());
    assert_eq!(exhausted.cancel_children, CancelChildrenMode::AllActive);

    let err = events::session_error("model_request_failed_error", "child boom", "terminal", TS);
    let child = build_terminal_failure_commit(&multiagent_child_ctx(), err, None, None, false, TS);
    assert!(child.wake_parent_run);
    assert_eq!(child.cancel_children, CancelChildrenMode::None);
    assert_eq!(child.events[1].event_type, "session.thread_status_idle");
}

#[test]
fn interrupt_park_and_resume_builders_apply_thread_context() {
    let cancel = build_interrupt_cancel_commit(
        &multiagent_primary_ctx(),
        Vec::new(),
        Vec::new(),
        vec!["sthr_child".to_owned()],
        Vec::new(),
        None,
        TS,
    );
    assert_eq!(
        cancel.cancel_children,
        CancelChildrenMode::UnsettledFromTurn
    );
    assert_eq!(
        cancel.cancel_child_thread_ids,
        vec!["sthr_child".to_owned()]
    );
    assert_eq!(cancel.run.state.as_deref(), Some("cancelled"));
    assert!(cancel.run.release_lease);

    let park = build_requires_action_park_commit(
        &multiagent_primary_ctx(),
        &["sevt_1".to_owned()],
        "waiting_confirmation",
        TS,
    );
    assert_eq!(park.events[0].event_type, "session.thread_status_idle");
    assert_eq!(park.run.state.as_deref(), Some("waiting_confirmation"));
    assert!(park.recompute_session_aggregate);

    let resume = build_running_resume_commit(&multiagent_primary_ctx(), TS);
    assert_eq!(resume.events[0].event_type, "session.thread_status_running");
    assert_eq!(resume.run.state.as_deref(), Some("running"));
    assert!(!resume.run.release_lease);
}
