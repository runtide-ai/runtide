// SPDX-License-Identifier: Apache-2.0

//! Pure control-plane lifecycle transition builders compiling domain thread
//! transitions into consistent [`HarnessCommit`] payloads for both single-agent
//! and multiagent sessions.

use ma_harness::{EventDraft, events};
use ma_store::harness::{
    CancelChildrenMode, HarnessAttemptWrite, HarnessCommit, HarnessRunUpdate, HarnessSessionUpdate,
    HarnessToolCallWrite,
};
use ma_store::sessions::NewSessionEvent;
use serde_json::Value;

use super::subagent::ThreadContext;
use super::support::{new_event, requires_action_reason};

/// Builds a terminal failure commit for a driver, provider, or MCP failure.
///
/// Child threads and retry-exhausted turns settle to `idle(retries_exhausted)`;
/// primary non-exhausted failures terminate the session and cancel any active
/// multiagent children.
pub(super) fn build_terminal_failure_commit(
    ctx: &ThreadContext,
    error_event: EventDraft,
    attempt_end: Option<(EventDraft, HarnessAttemptWrite)>,
    usage_delta: Option<Value>,
    exhausted: bool,
    ts: &str,
) -> HarnessCommit {
    let (next_status, stop_reason) = if ctx.is_child || exhausted {
        ("idle", Some(events::stop_reason("retries_exhausted")))
    } else {
        ("terminated", Some(Value::Null))
    };
    let mut evs = Vec::with_capacity(3);
    let mut attempts = Vec::with_capacity(1);
    if let Some((end_draft, attempt_write)) = attempt_end {
        evs.push(new_event(end_draft));
        attempts.push(attempt_write);
    }
    evs.push(new_event(error_event));
    evs.push(ctx.status_event(next_status, stop_reason.clone(), ts));
    let mut commit = HarnessCommit {
        events: evs,
        usage_delta,
        run: HarnessRunUpdate {
            state: Some("failed".to_owned()),
            release_lease: true,
            ..Default::default()
        },
        attempts,
        wake_parent_run: ctx.is_child,
        cancel_children: if !ctx.is_child && ctx.is_multiagent {
            CancelChildrenMode::AllActive
        } else {
            CancelChildrenMode::None
        },
        ..Default::default()
    };
    ctx.apply_status_to_commit(&mut commit, next_status, stop_reason, next_status == "idle");
    if !ctx.is_child && next_status == "terminated" && ctx.is_multiagent {
        commit.session = Some(HarnessSessionUpdate {
            status: Some("terminated".to_owned()),
            stop_reason: Some(Value::Null),
            usage: None,
        });
    }
    commit
}

/// Appends the canonical thread/session idle event and cumulative usage snapshot
/// for a `budget_reached` pause. The session-level aggregate emitted after commit
/// rows follows the usage snapshot.
pub(super) fn push_budget_idle_events(
    ctx: &ThreadContext,
    events: &mut Vec<NewSessionEvent>,
    stop_reason: Value,
    ts: &str,
) {
    if ctx.is_multiagent {
        events.push(ctx.status_event("idle", Some(stop_reason), ts));
        events.push(new_event(events::session_usage(&ctx.session.usage, ts)));
    } else {
        events.push(new_event(events::session_usage(&ctx.session.usage, ts)));
        events.push(ctx.status_event("idle", Some(stop_reason), ts));
    }
}

/// Builds the commit for a workspace token-budget stop.
///
/// Child threads terminate and wake their parent; primary threads settle to
/// `idle(budget_reached)` through `ThreadContext::apply_status_to_commit` so
/// multiagent sessions emit `session.thread_status_idle`, cancel active
/// children, and recompute the session aggregate consistently.
pub(super) fn build_budget_reached_commit(ctx: &ThreadContext, ts: &str) -> HarnessCommit {
    let reason = events::stop_reason("budget_reached");
    if ctx.is_child {
        let mut commit = HarnessCommit {
            events: vec![ctx.status_event("terminated", None, ts)],
            run: HarnessRunUpdate {
                state: Some("cancelled".to_owned()),
                release_lease: true,
                ..Default::default()
            },
            wake_parent_run: true,
            ..Default::default()
        };
        ctx.apply_status_to_commit(&mut commit, "terminated", Some(reason), false);
        return commit;
    }
    let mut events = Vec::new();
    push_budget_idle_events(ctx, &mut events, reason.clone(), ts);
    let mut commit = HarnessCommit {
        events,
        cancel_children: if ctx.is_multiagent {
            CancelChildrenMode::AllActive
        } else {
            CancelChildrenMode::None
        },
        run: HarnessRunUpdate {
            state: Some("completed".to_owned()),
            release_lease: true,
            ..Default::default()
        },
        ..Default::default()
    };
    ctx.apply_status_to_commit(&mut commit, "idle", Some(reason), true);
    commit
}

/// Builds the commit that settles an interrupted turn or streaming attempt.
pub(super) fn build_interrupt_cancel_commit(
    ctx: &ThreadContext,
    mut events: Vec<NewSessionEvent>,
    tool_calls: Vec<HarnessToolCallWrite>,
    cancel_child_ids: Vec<String>,
    attempts: Vec<HarnessAttemptWrite>,
    usage_delta: Option<Value>,
    ts: &str,
) -> HarnessCommit {
    let (next_status, stop_reason) = if ctx.is_child {
        ("terminated", Some(Value::Null))
    } else {
        ("idle", Some(events::stop_reason("end_turn")))
    };
    events.push(ctx.status_event(next_status, stop_reason.clone(), ts));
    let mut commit = HarnessCommit {
        events,
        usage_delta,
        run: HarnessRunUpdate {
            state: Some("cancelled".to_owned()),
            release_lease: true,
            ..Default::default()
        },
        attempts,
        tool_calls,
        wake_parent_run: ctx.is_child,
        cancel_children: if !ctx.is_child && !cancel_child_ids.is_empty() {
            CancelChildrenMode::UnsettledFromTurn
        } else {
            CancelChildrenMode::None
        },
        cancel_child_thread_ids: cancel_child_ids,
        ..Default::default()
    };
    ctx.apply_status_to_commit(&mut commit, next_status, stop_reason, next_status == "idle");
    commit
}

/// Builds the commit that parks a thread in `idle(requires_action)` while
/// waiting for user confirmation or custom tool results.
pub(super) fn build_requires_action_park_commit(
    ctx: &ThreadContext,
    blocking_ids: &[String],
    run_state: &str,
    ts: &str,
) -> HarnessCommit {
    let reason = requires_action_reason(blocking_ids);
    let mut commit = HarnessCommit {
        events: vec![ctx.status_event("idle", Some(reason.clone()), ts)],
        run: HarnessRunUpdate {
            state: Some(run_state.to_owned()),
            release_lease: true,
            ..Default::default()
        },
        ..Default::default()
    };
    ctx.apply_status_to_commit(&mut commit, "idle", Some(reason), true);
    commit
}

/// Builds the commit that transitions a thread back from `idle(requires_action)`
/// to `running` once blocking calls have settled.
pub(super) fn build_running_resume_commit(ctx: &ThreadContext, ts: &str) -> HarnessCommit {
    let mut commit = HarnessCommit {
        events: vec![ctx.status_event("running", None, ts)],
        run: HarnessRunUpdate {
            state: Some("running".to_owned()),
            ..Default::default()
        },
        ..Default::default()
    };
    ctx.apply_status_to_commit(&mut commit, "running", Some(Value::Null), false);
    commit
}
