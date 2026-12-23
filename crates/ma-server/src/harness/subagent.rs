// SPDX-License-Identifier: Apache-2.0

//! Multiagent per-thread context, delegation planning, and child settlement helpers (ADR 0045).

use ma_api::ids::{IdPrefix, new_id};
use ma_harness::events::{self, EMPTY_SUBAGENT_RESULT_PLACEHOLDER, truncate_delegation_text};
use ma_harness::policy::{is_coordinator_snapshot, resolved_roster_members};
use ma_store::harness::{
    ChildDelegationState, ChildThreadSpawn, HarnessCommit, HarnessSessionUpdate,
    HarnessThreadUpdate, HarnessToolCallRow, HarnessToolCallWrite, MultiagentQuota,
};
use ma_store::sessions::{NewSessionEvent, SessionRow, SessionThreadRow};
use serde_json::Value;

use super::model::tool_calls::{PendingDelegationCall, ToolCallState};
use super::recovery::open_calls::{OpenCallSettlement, record_completed_result};
use super::support::{completed_call, new_event};
use super::{HarnessError, HarnessRuntime};

/// Executing thread context for one claimed harness run cycle.
#[derive(Debug, Clone)]
pub(super) struct ThreadContext {
    pub(super) session: SessionRow,
    pub(super) thread: SessionThreadRow,
    pub(super) primary_thread_id: String,
    pub(super) is_multiagent: bool,
    pub(super) is_child: bool,
    pub(super) agent_name: String,
}

impl ThreadContext {
    pub(super) fn new(
        session: SessionRow,
        thread: SessionThreadRow,
        primary_thread_id: String,
    ) -> Self {
        let is_multiagent = is_coordinator_snapshot(&session.agent_snapshot);
        let is_child = thread.parent_thread_id.is_some();
        let agent_name = thread
            .agent_snapshot
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .unwrap_or("agent")
            .to_owned();
        Self {
            session,
            thread,
            primary_thread_id,
            is_multiagent,
            is_child,
            agent_name,
        }
    }

    /// Returns a session view whose `agent_snapshot` is the executing thread's own snapshot.
    pub(super) fn effective_session_for_thread(&self) -> SessionRow {
        let mut view = self.session.clone();
        view.agent_snapshot = self.thread.agent_snapshot.clone();
        view
    }

    pub(super) fn effective_status(&self) -> &str {
        if self.is_multiagent {
            &self.thread.status
        } else {
            &self.session.status
        }
    }

    pub(super) fn effective_stop_reason(&self) -> Option<&Value> {
        if self.is_multiagent {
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
    ///
    /// Single-agent sessions emit only `session.status_*` (preserving wire parity); multiagent
    /// sessions emit `session.thread_status_*` and let `commit_harness` emit aggregate
    /// `session.status_*` on the primary thread when the aggregate changes.
    pub(super) fn status_event(
        &self,
        next_status: &str,
        stop_reason: Option<Value>,
        ts: &str,
    ) -> NewSessionEvent {
        let mut draft = if self.is_multiagent {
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
    ///
    /// Both single-agent and multiagent sessions update the executing thread row so
    /// `GET /threads` reports live `status`/`usage`/`stats`; single-agent sessions also update
    /// session status and keep `session.status_*` event parity.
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
        if self.is_multiagent {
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

/// Planned child thread spawn produced from a validated `delegate_to_agent` call.
pub(super) struct PlannedDelegation {
    pub(super) spawn: ChildThreadSpawn,
    pub(super) events: Vec<NewSessionEvent>,
    pub(super) tool_call: HarnessToolCallWrite,
}

/// Validates one `delegate_to_agent` call against the session roster and quotas, returning
/// the atomic spawn spec and strict official thread events or a bounded tool error message.
pub(super) fn plan_delegation_call(
    ctx: &ThreadContext,
    tool_use_id: &str,
    input: &Value,
    active_count: &mut i64,
    total_count: &mut i64,
    quota: MultiagentQuota,
    ts: &str,
) -> Result<PlannedDelegation, String> {
    if ctx.is_child {
        return Err("Subagent threads cannot delegate to other agents (depth limit 1).".to_owned());
    }
    let Some(obj) = input.as_object() else {
        return Err("delegate_to_agent input must be a JSON object.".to_owned());
    };
    let Some(agent_id) = obj
        .get("agent_id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
    else {
        return Err("delegate_to_agent requires a non-empty string agent_id.".to_owned());
    };
    let Some(message) = obj.get("message").and_then(Value::as_str) else {
        return Err("delegate_to_agent requires a string message.".to_owned());
    };
    let members = resolved_roster_members(&ctx.session.agent_snapshot);
    let Some(member) = members.into_iter().find(|entry| entry.id == agent_id) else {
        return Err(format!(
            "Agent {agent_id:?} is not in this coordinator's roster."
        ));
    };
    if *active_count + 1 > quota.max_concurrent_threads {
        return Err(format!(
            "Concurrent subagent limit ({}) reached for this session.",
            quota.max_concurrent_threads
        ));
    }
    if *total_count + 1 > quota.max_threads_per_session {
        return Err(format!(
            "Maximum subagent threads per session ({}) reached.",
            quota.max_threads_per_session
        ));
    }

    let bounded_message = truncate_delegation_text(message);
    let child_thread_id = new_id(IdPrefix::Thread);

    let mut created = events::thread_created(&child_thread_id, &member.name, ts);
    created.thread_id = Some(ctx.primary_thread_id.clone());

    let mut sent =
        events::thread_message_sent(&child_thread_id, Some(&member.name), &bounded_message, ts);
    sent.thread_id = Some(ctx.primary_thread_id.clone());

    let mut received =
        events::thread_message_received(&ctx.primary_thread_id, None, &bounded_message, ts);
    received.thread_id = Some(child_thread_id.clone());
    let input_event_id = received.id.clone();

    let mut running = events::thread_status_running(&child_thread_id, &member.name, ts);
    running.thread_id = Some(child_thread_id.clone());

    *active_count += 1;
    *total_count += 1;

    Ok(PlannedDelegation {
        spawn: ChildThreadSpawn {
            child_thread_id: child_thread_id.clone(),
            spawn_tool_use_id: tool_use_id.to_owned(),
            agent_snapshot: member.snapshot,
            input_event_id,
        },
        events: vec![
            new_event(created),
            new_event(sent),
            new_event(received),
            new_event(running),
        ],
        tool_call: HarnessToolCallWrite {
            tool_use_id: tool_use_id.to_owned(),
            family: "subagent".to_owned(),
            name: ma_harness::policy::DELEGATE_TO_AGENT_TOOL.to_owned(),
            state: "waiting_thread".to_owned(),
            work_id: None,
            claim_generation: None,
            result_event_id: None,
            mcp_snapshot_sha256: None,
            child_thread_id: Some(child_thread_id),
        },
    })
}

/// Builds the official events emitted when a child thread finishes a turn normally (`end_turn`).
pub(super) fn child_completion_events(
    ctx: &ThreadContext,
    texts: &[String],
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

    let mut idle = events::thread_status_idle(
        &ctx.thread.id,
        &ctx.agent_name,
        events::stop_reason("end_turn"),
        ts,
    );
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
        let text = state
            .result_text
            .as_deref()
            .filter(|text| !text.is_empty())
            .map(truncate_delegation_text)
            .unwrap_or_else(|| EMPTY_SUBAGENT_RESULT_PLACEHOLDER.to_owned());
        record_completed_result(call, &text, false, ts, settlement);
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
    pub(super) async fn plan_delegation_calls(
        &self,
        lease: &ma_store::harness::HarnessLease,
        ctx: &ThreadContext,
        evs: &mut Vec<NewSessionEvent>,
        state: &mut ToolCallState,
        ts: &str,
        quota: MultiagentQuota,
    ) -> Result<(Vec<ChildThreadSpawn>, Vec<NewSessionEvent>), HarnessError> {
        if state.allow_delegations.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let (mut active, mut total) = self
            .store
            .count_session_multiagent_usage(&lease.workspace_id, &lease.session_id)
            .await?;
        let mut spawns = Vec::new();
        let mut spawn_evs = Vec::new();
        let pending_list: Vec<PendingDelegationCall> = std::mem::take(&mut state.allow_delegations);
        for pending in pending_list {
            evs.push(new_event(pending.draft));
            match plan_delegation_call(
                ctx,
                &pending.id,
                &pending.input,
                &mut active,
                &mut total,
                quota,
                ts,
            ) {
                Ok(planned) => {
                    spawns.push(planned.spawn);
                    spawn_evs.extend(planned.events);
                    state.writes.push(planned.tool_call);
                }
                Err(error_message) => {
                    let result = events::agent_tool_result(&pending.id, &error_message, true, ts);
                    let result_id = result.id.clone();
                    evs.push(new_event(result));
                    state.writes.push(completed_call(
                        &pending.id,
                        "subagent",
                        ma_harness::policy::DELEGATE_TO_AGENT_TOOL,
                        result_id,
                    ));
                }
            }
        }
        Ok((spawns, spawn_evs))
    }
}
