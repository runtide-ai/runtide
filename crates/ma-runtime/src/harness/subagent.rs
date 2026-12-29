// SPDX-License-Identifier: Apache-2.0

//! Multiagent per-thread context, orchestration execution, and child settlement helpers
//! (ADR 0045 / ADR 0072).

pub(super) mod dispatch;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use ma_domain::multiagent::{
    LIST_AGENTS_TOOL, SEND_TO_AGENT_TOOL, SPAWN_INLINE_AGENT_TOOL, SessionMultiagent,
};
use ma_harness::events::{
    self, EMPTY_SUBAGENT_RESULT_PLACEHOLDER, format_delegation_result_json,
    truncate_delegation_text,
};
use ma_store::harness::{
    ChildDelegationState, ChildThreadDispatch, ChildThreadSummary, HarnessCommit,
    HarnessSessionUpdate, HarnessThreadUpdate, HarnessToolCallRow, MultiagentQuota,
};
use ma_store::sessions::{NewSessionEvent, SessionRow, SessionThreadRow};
use serde_json::Value;

use self::dispatch::{
    MAX_LIST_AGENTS_THREADS, execute_list_agents, plan_send_to_agent_call,
    plan_spawn_inline_agent_call,
};
use super::model::tool_calls::{PendingDelegationCall, PendingListAgentsCall, ToolCallState};
use super::recovery::open_calls::{OpenCallSettlement, record_completed_result};
use super::support::{completed_call, new_event};
use super::{HarnessError, HarnessRuntime};

/// Borrowed session view whose `agent_snapshot` is the executing thread's own snapshot.
#[derive(Debug, Clone, Copy)]
pub(crate) struct EffectiveSession<'a> {
    session: &'a SessionRow,
    agent_snapshot: &'a Value,
}

impl<'a> EffectiveSession<'a> {
    fn new(session: &'a SessionRow, agent_snapshot: &'a Value) -> Self {
        Self {
            session,
            agent_snapshot,
        }
    }

    /// Returns the executing thread's own agent snapshot.
    pub(crate) fn agent_snapshot(&self) -> &'a Value {
        self.agent_snapshot
    }

    /// Returns the owning workspace ID of the underlying session.
    pub(crate) fn workspace_id(&self) -> &'a str {
        self.session.workspace_id.as_str()
    }

    /// Returns the attached vault IDs of the underlying session.
    pub(crate) fn vault_ids(&self) -> &'a [String] {
        &self.session.vault_ids
    }
}

/// Executing thread context for one claimed harness run cycle.
#[derive(Debug, Clone)]
pub(super) struct ThreadContext {
    pub(super) session: SessionRow,
    pub(super) thread: SessionThreadRow,
    pub(super) agent_snapshot: Arc<Value>,
    pub(super) primary_thread_id: String,
    pub(super) is_multiagent: bool,
    pub(super) is_child: bool,
    pub(super) agent_name: String,
}

impl ThreadContext {
    pub(super) fn new(
        session: SessionRow,
        mut thread: SessionThreadRow,
        primary_thread_id: String,
    ) -> Self {
        let is_multiagent =
            match SessionMultiagent::from_optional_json(session.agent_snapshot.get("multiagent")) {
                Ok(Some(multiagent)) => multiagent.subagents_enabled(),
                Ok(None) => false,
                // Legacy coordinator or corrupted non-null multiagent must never silently
                // downgrade to single-agent status events; admission terminates fail-closed
                // using thread-scoped status events.
                Err(_) => true,
            };
        let is_child = thread.parent_thread_id.is_some();
        let agent_name = thread
            .agent_snapshot
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .unwrap_or("agent")
            .to_owned();
        let agent_snapshot = Arc::new(std::mem::take(&mut thread.agent_snapshot));
        Self {
            session,
            thread,
            agent_snapshot,
            primary_thread_id,
            is_multiagent,
            is_child,
            agent_name,
        }
    }

    /// Returns the executing thread's own agent snapshot.
    pub(super) fn effective_agent_snapshot(&self) -> &Value {
        self.agent_snapshot.as_ref()
    }

    /// Borrows the session with the executing thread's `agent_snapshot` overlaid.
    pub(super) fn effective_session(&self) -> EffectiveSession<'_> {
        EffectiveSession::new(&self.session, &self.agent_snapshot)
    }

    pub(super) fn uses_thread_status_events(&self) -> bool {
        self.is_multiagent || self.is_child
    }

    pub(super) fn effective_status(&self) -> &str {
        if self.uses_thread_status_events() {
            &self.thread.status
        } else {
            &self.session.status
        }
    }

    pub(super) fn effective_stop_reason(&self) -> Option<&Value> {
        if self.uses_thread_status_events() {
            self.thread.stop_reason.as_ref()
        } else {
            self.session.stop_reason.as_ref()
        }
    }

    pub(super) fn idle_requires_action(&self) -> bool {
        self.effective_status() == "idle"
            && self
                .effective_stop_reason()
                .and_then(|value| value.get("type"))
                .and_then(Value::as_str)
                == Some("requires_action")
    }

    /// Builds canonical lifecycle status event(s) for transitioning this thread to `next_status`.
    pub(super) fn status_event(
        &self,
        next_status: &str,
        stop_reason: Option<Value>,
        ts: &str,
    ) -> NewSessionEvent {
        let mut draft = if self.uses_thread_status_events() {
            match next_status {
                "running" => events::thread_status_running(&self.thread.id, &self.agent_name, ts),
                "rescheduling" => {
                    events::thread_status_rescheduled(&self.thread.id, &self.agent_name, ts)
                }
                "terminated" => {
                    events::thread_status_terminated(&self.thread.id, &self.agent_name, ts)
                }
                _ => events::thread_status_idle(
                    &self.thread.id,
                    &self.agent_name,
                    stop_reason.unwrap_or_else(|| events::stop_reason("end_turn")),
                    ts,
                ),
            }
        } else {
            match next_status {
                "running" => events::status_running(ts),
                "rescheduling" => events::status_rescheduled(ts),
                "terminated" => events::status_terminated(ts),
                _ => events::status_idle(
                    stop_reason.unwrap_or_else(|| events::stop_reason("end_turn")),
                    ts,
                ),
            }
        };
        draft.thread_id = Some(self.thread.id.clone());
        new_event(draft)
    }

    /// Populates thread/session status fields on a [`HarnessCommit`] for a thread transition.
    pub(super) fn apply_status_to_commit(
        &self,
        commit: &mut HarnessCommit,
        next_status: &str,
        stop_reason: Option<Value>,
        snapshot_usage: bool,
    ) {
        commit.thread = Some(HarnessThreadUpdate {
            status: Some(next_status.to_owned()),
            stop_reason: stop_reason.clone(),
            snapshot_usage,
        });
        if self.uses_thread_status_events() {
            commit.recompute_session_aggregate = true;
        } else {
            commit.session = Some(HarnessSessionUpdate {
                status: Some(next_status.to_owned()),
                stop_reason,
                usage: None,
            });
        }
    }
}

/// Builds the official events emitted when a child thread finishes a turn.
pub(super) fn child_completion_events(
    ctx: &ThreadContext,
    texts: &[String],
    stop_reason: Value,
    ts: &str,
) -> Vec<NewSessionEvent> {
    let joined = texts
        .iter()
        .filter(|text| !text.is_empty())
        .cloned()
        .collect::<Vec<_>>()
        .join("\n");
    let result_text = if joined.is_empty() {
        EMPTY_SUBAGENT_RESULT_PLACEHOLDER.to_owned()
    } else {
        truncate_delegation_text(&joined)
    };

    let mut idle = events::thread_status_idle(&ctx.thread.id, &ctx.agent_name, stop_reason, ts);
    idle.thread_id = Some(ctx.thread.id.clone());

    let mut sent = events::thread_message_sent(&ctx.primary_thread_id, None, &result_text, ts);
    sent.thread_id = Some(ctx.thread.id.clone());

    let mut received =
        events::thread_message_received(&ctx.thread.id, Some(&ctx.agent_name), &result_text, ts);
    received.thread_id = Some(ctx.primary_thread_id.clone());

    vec![new_event(idle), new_event(sent), new_event(received)]
}

/// Settles one open parent `subagent` delegation tool call from durable child state.
///
/// Returns `Some(child_thread_id)` when the child is still active and its run should be
/// ensured runnable during parent recovery.
pub(super) fn settle_subagent_open_call(
    call: &HarnessToolCallRow,
    child_state: Option<&ChildDelegationState>,
    ts: &str,
    settlement: &mut OpenCallSettlement,
) -> Option<String> {
    let Some(state) = child_state else {
        record_completed_result(
            call,
            "Subagent thread is no longer available.",
            true,
            ts,
            settlement,
        );
        return None;
    };
    if state.archived_at.is_some() || state.status == "terminated" {
        let stop_type = state
            .stop_reason
            .as_ref()
            .and_then(|value| value.get("type"))
            .and_then(Value::as_str);
        let message = if stop_type == Some("budget_reached") {
            "Subagent thread stopped because the workspace token budget was reached."
        } else {
            "Subagent thread was terminated before completing."
        };
        record_completed_result(call, message, true, ts, settlement);
        return None;
    }
    if state.status == "idle" {
        let stop_type = state
            .stop_reason
            .as_ref()
            .and_then(|value| value.get("type"))
            .and_then(Value::as_str);
        if stop_type == Some("requires_action") {
            return None;
        }
        if stop_type == Some("retries_exhausted") {
            record_completed_result(
                call,
                "Subagent thread failed after exhausting retries.",
                true,
                ts,
                settlement,
            );
            return None;
        }
        if stop_type == Some("budget_reached") {
            record_completed_result(
                call,
                "Subagent thread stopped because the workspace token budget was reached.",
                true,
                ts,
                settlement,
            );
            return None;
        }
        let raw_text = state
            .result_text
            .as_deref()
            .filter(|text| !text.is_empty())
            .unwrap_or(EMPTY_SUBAGENT_RESULT_PLACEHOLDER);
        let payload = format_delegation_result_json(&state.thread_id, &state.agent_name, raw_text);
        record_completed_result(call, &payload, false, ts, settlement);
        return None;
    }
    if !state.has_active_run {
        record_completed_result(
            call,
            "Subagent thread stopped before producing a result.",
            true,
            ts,
            settlement,
        );
        return None;
    }
    Some(state.thread_id.clone())
}

impl HarnessRuntime {
    /// Executes synchronous `list_agents` calls without parking the parent thread.
    pub(super) async fn execute_list_agents_calls(
        &self,
        lease: &ma_store::harness::HarnessLease,
        ctx: &ThreadContext,
        evs: &mut Vec<NewSessionEvent>,
        state: &mut ToolCallState,
        ts: &str,
    ) -> Result<(), HarnessError> {
        if state.allow_list_agents.is_empty() {
            return Ok(());
        }
        let (children, total) = self
            .store
            .list_non_archived_child_threads(
                &lease.workspace_id,
                &lease.session_id,
                MAX_LIST_AGENTS_THREADS,
            )
            .await?;
        let pending_list: Vec<PendingListAgentsCall> = std::mem::take(&mut state.allow_list_agents);
        for pending in pending_list {
            evs.push(new_event(pending.draft));
            let (text, is_error) = match execute_list_agents(
                &ctx.session.agent_snapshot,
                &pending.input,
                &children,
                total,
            ) {
                Ok(json_text) => (json_text, false),
                Err(error_text) => (error_text, true),
            };
            let result = events::agent_tool_result(&pending.id, &text, is_error, ts);
            let result_id = result.id.clone();
            evs.push(new_event(result));
            state.writes.push(completed_call(
                &pending.id,
                "subagent",
                LIST_AGENTS_TOOL,
                result_id,
            ));
        }
        Ok(())
    }

    pub(super) async fn plan_delegation_calls(
        &self,
        lease: &ma_store::harness::HarnessLease,
        ctx: &ThreadContext,
        evs: &mut Vec<NewSessionEvent>,
        state: &mut ToolCallState,
        ts: &str,
        quota: MultiagentQuota,
    ) -> Result<(Vec<ChildThreadDispatch>, Vec<NewSessionEvent>), HarnessError> {
        if state.allow_delegations.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let (mut active, mut total) = self
            .store
            .count_session_multiagent_usage(&lease.workspace_id, &lease.session_id)
            .await?;
        let needs_child_lookup = state.allow_delegations.iter().any(|call| {
            call.name == SEND_TO_AGENT_TOOL
                && call
                    .input
                    .get("session_thread_id")
                    .is_some_and(|v| !v.is_null())
        });
        let children_by_id: HashMap<String, ChildThreadSummary> = if needs_child_lookup {
            let (children, _) = self
                .store
                .list_non_archived_child_threads(&lease.workspace_id, &lease.session_id, 1000)
                .await?;
            children
                .into_iter()
                .map(|item| (item.thread_id.clone(), item))
                .collect()
        } else {
            HashMap::new()
        };
        let mut resumed_in_step = HashSet::new();
        let mut dispatches = Vec::new();
        let mut dispatch_evs = Vec::new();
        let pending_list: Vec<PendingDelegationCall> = std::mem::take(&mut state.allow_delegations);
        for pending in pending_list {
            evs.push(new_event(pending.draft));
            let planned = match pending.name.as_str() {
                SEND_TO_AGENT_TOOL => plan_send_to_agent_call(
                    ctx,
                    &pending.id,
                    &pending.input,
                    &children_by_id,
                    &mut resumed_in_step,
                    &mut active,
                    &mut total,
                    quota,
                    ts,
                ),
                SPAWN_INLINE_AGENT_TOOL => plan_spawn_inline_agent_call(
                    ctx,
                    &pending.id,
                    &pending.input,
                    &mut active,
                    &mut total,
                    quota,
                    ts,
                ),
                other => Err(format!("Unsupported orchestration tool {other:?}.")),
            };
            match planned {
                Ok(planned) => {
                    dispatches.push(planned.dispatch);
                    dispatch_evs.extend(planned.events);
                    state.writes.push(planned.tool_call);
                }
                Err(error_message) => {
                    let result = events::agent_tool_result(&pending.id, &error_message, true, ts);
                    let result_id = result.id.clone();
                    evs.push(new_event(result));
                    state.writes.push(completed_call(
                        &pending.id,
                        "subagent",
                        &pending.name,
                        result_id,
                    ));
                }
            }
        }
        Ok((dispatches, dispatch_evs))
    }
}
