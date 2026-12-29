// SPDX-License-Identifier: Apache-2.0

//! Planning and formatting helpers for `list_agents`, `send_to_agent`, and `spawn_inline_agent`
//! (ADR 0072).

use std::collections::{HashMap, HashSet};

use ma_api::ids::{IdPrefix, new_id};
use ma_domain::multiagent::{
    InlineAgentInput, LIST_AGENTS_TOOL, SEND_TO_AGENT_TOOL, SPAWN_INLINE_AGENT_TOOL,
    SessionMultiagent, SessionSubagents, ThreadAgent, build_inline_agent_snapshot,
};
use ma_harness::events::{self, MAX_DELEGATION_TEXT_BYTES, truncate_delegation_text};
use ma_store::harness::{
    ChildThreadDispatch, ChildThreadSummary, HarnessToolCallWrite, MultiagentQuota,
};
use ma_store::sessions::NewSessionEvent;
use serde_json::{Value, json};

use super::ThreadContext;
use crate::harness::support::new_event;

/// Maximum non-archived child threads returned by `list_agents`.
pub(super) const MAX_LIST_AGENTS_THREADS: i64 = 100;
const MAX_LIST_AGENTS_DESCRIPTION_BYTES: usize = 512;

/// Planned child thread spawn or resume produced from a validated `send_to_agent` or
/// `spawn_inline_agent` call.
pub(in crate::harness) struct PlannedDispatch {
    pub(in crate::harness) dispatch: ChildThreadDispatch,
    pub(in crate::harness) events: Vec<NewSessionEvent>,
    pub(in crate::harness) tool_call: HarnessToolCallWrite,
}

/// Executes one synchronous `list_agents` call against the session snapshot and loaded child
/// thread summaries, returning valid JSON strictly bounded to `<= 64 KiB`.
pub(in crate::harness) fn execute_list_agents(
    session_snapshot: &Value,
    input: &Value,
    children: &[ChildThreadSummary],
    total_children: i64,
) -> Result<String, String> {
    let Some(obj) = input.as_object() else {
        return Err(format!("{LIST_AGENTS_TOOL} input must be a JSON object."));
    };
    if !obj.is_empty() {
        return Err(format!("{LIST_AGENTS_TOOL} does not accept arguments."));
    }
    let Some(multiagent) = session_snapshot
        .get("multiagent")
        .filter(|value| !value.is_null())
        .and_then(|value| SessionMultiagent::from_json(value).ok())
    else {
        return Err("Multiagent subagents are not enabled for this session.".to_owned());
    };
    let SessionSubagents::Enabled {
        inline_agents,
        predefined_agents,
    } = multiagent.subagents
    else {
        return Err("Multiagent subagents are not enabled for this session.".to_owned());
    };
    let predefined_json: Vec<Value> = predefined_agents
        .iter()
        .map(|member| {
            let desc = member.description.as_deref().map(truncate_description);
            json!({
                "id": member.id,
                "name": member.name,
                "description": desc,
            })
        })
        .collect();
    let total_u64 = u64::try_from(total_children.max(0)).unwrap_or(0);
    let mut thread_entries: Vec<Value> = children
        .iter()
        .map(|child| {
            json!({
                "session_thread_id": child.thread_id,
                "agent_type": child.agent_type,
                "agent_id": child.agent_id,
                "agent_name": child.agent_name,
                "status": child.status,
            })
        })
        .collect();
    let mut truncated = total_children > i64::try_from(thread_entries.len()).unwrap_or(i64::MAX);
    loop {
        let payload = json!({
            "inline_agents_enabled": inline_agents,
            "predefined_agents": predefined_json,
            "threads": thread_entries,
            "total_threads": total_u64,
            "threads_truncated": truncated,
        })
        .to_string();
        if payload.len() <= MAX_DELEGATION_TEXT_BYTES || thread_entries.is_empty() {
            return Ok(payload);
        }
        let next_len = thread_entries.len() / 2;
        thread_entries.truncate(next_len);
        truncated = true;
    }
}

fn truncate_description(text: &str) -> String {
    if text.len() <= MAX_LIST_AGENTS_DESCRIPTION_BYTES {
        return text.to_owned();
    }
    let mut end = MAX_LIST_AGENTS_DESCRIPTION_BYTES;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

/// Validates and plans one `send_to_agent` call (either spawning a predefined agent or resuming
/// an existing idle, non-archived child thread).
#[allow(clippy::too_many_arguments)]
pub(in crate::harness) fn plan_send_to_agent_call(
    ctx: &ThreadContext,
    tool_use_id: &str,
    input: &Value,
    children_by_id: &HashMap<String, ChildThreadSummary>,
    resumed_in_step: &mut HashSet<String>,
    active_count: &mut i64,
    total_count: &mut i64,
    quota: MultiagentQuota,
    ts: &str,
) -> Result<PlannedDispatch, String> {
    if ctx.is_child {
        return Err("Subagent threads cannot delegate to other agents (depth limit 1).".to_owned());
    }
    let Some(obj) = input.as_object() else {
        return Err(format!("{SEND_TO_AGENT_TOOL} input must be a JSON object."));
    };
    for key in obj.keys() {
        if !matches!(key.as_str(), "agent_id" | "session_thread_id" | "message") {
            return Err(format!(
                "{SEND_TO_AGENT_TOOL} does not support argument {key:?}."
            ));
        }
    }
    let Some(message) = obj.get("message").and_then(Value::as_str) else {
        return Err(format!("{SEND_TO_AGENT_TOOL} requires a string message."));
    };
    let agent_id = parse_optional_non_empty_target(obj.get("agent_id"), "agent_id")?;
    let thread_id =
        parse_optional_non_empty_target(obj.get("session_thread_id"), "session_thread_id")?;
    match (agent_id, thread_id) {
        (Some(agent_id), None) => plan_predefined_spawn(
            ctx,
            tool_use_id,
            agent_id,
            message,
            active_count,
            total_count,
            quota,
            ts,
        ),
        (None, Some(child_thread_id)) => plan_child_resume(
            ctx,
            tool_use_id,
            child_thread_id,
            message,
            children_by_id,
            resumed_in_step,
            active_count,
            quota,
            ts,
        ),
        (Some(_), Some(_)) => Err(format!(
            "{SEND_TO_AGENT_TOOL} accepts either agent_id or session_thread_id, not both."
        )),
        (None, None) => Err(format!(
            "{SEND_TO_AGENT_TOOL} requires either agent_id or session_thread_id."
        )),
    }
}

fn parse_optional_non_empty_target<'a>(
    raw: Option<&'a Value>,
    field: &str,
) -> Result<Option<&'a str>, String> {
    match raw {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) if !text.trim().is_empty() => Ok(Some(text.as_str())),
        _ => Err(format!(
            "{SEND_TO_AGENT_TOOL}.{field} must be a non-empty string."
        )),
    }
}

#[allow(clippy::too_many_arguments)]
fn plan_predefined_spawn(
    ctx: &ThreadContext,
    tool_use_id: &str,
    agent_id: &str,
    message: &str,
    active_count: &mut i64,
    total_count: &mut i64,
    quota: MultiagentQuota,
    ts: &str,
) -> Result<PlannedDispatch, String> {
    let members = ma_harness::policy::resolved_predefined_agents(&ctx.session.agent_snapshot);
    let Some(member) = members.into_iter().find(|entry| entry.id == agent_id) else {
        return Err(format!(
            "Agent {agent_id:?} is not in this session's predefined_agents roster."
        ));
    };
    check_spawn_quotas(*active_count, *total_count, quota)?;
    build_spawn_dispatch(
        ctx,
        tool_use_id,
        SEND_TO_AGENT_TOOL,
        &member.name,
        member.snapshot,
        message,
        active_count,
        total_count,
        ts,
    )
}

#[allow(clippy::too_many_arguments)]
fn plan_child_resume(
    ctx: &ThreadContext,
    tool_use_id: &str,
    child_thread_id: &str,
    message: &str,
    children_by_id: &HashMap<String, ChildThreadSummary>,
    resumed_in_step: &mut HashSet<String>,
    active_count: &mut i64,
    quota: MultiagentQuota,
    ts: &str,
) -> Result<PlannedDispatch, String> {
    let Some(child) = children_by_id.get(child_thread_id) else {
        return Err(format!(
            "Subagent thread {child_thread_id:?} does not exist or is archived in this session."
        ));
    };
    let blocked_stop_reason = matches!(
        child
            .stop_reason
            .as_ref()
            .and_then(|value| value.get("type"))
            .and_then(Value::as_str),
        Some("requires_action" | "budget_reached")
    );
    if child.status != "idle"
        || blocked_stop_reason
        || child.has_active_run
        || child.has_waiting_call
        || !resumed_in_step.insert(child_thread_id.to_owned())
    {
        return Err(format!(
            "Subagent thread {child_thread_id:?} is not idle and available for follow-up."
        ));
    }
    if *active_count + 1 > quota.max_concurrent_threads {
        resumed_in_step.remove(child_thread_id);
        return Err(format!(
            "Concurrent subagent limit ({}) reached for this session.",
            quota.max_concurrent_threads
        ));
    }

    let bounded_message = truncate_delegation_text(message);
    let mut sent = events::thread_message_sent(
        child_thread_id,
        Some(&child.agent_name),
        &bounded_message,
        ts,
    );
    sent.thread_id = Some(ctx.primary_thread_id.clone());

    let mut received =
        events::thread_message_received(&ctx.primary_thread_id, None, &bounded_message, ts);
    received.thread_id = Some(child_thread_id.to_owned());
    let input_event_id = received.id.clone();

    let mut running = events::thread_status_running(child_thread_id, &child.agent_name, ts);
    running.thread_id = Some(child_thread_id.to_owned());

    *active_count += 1;

    Ok(PlannedDispatch {
        dispatch: ChildThreadDispatch::Resume {
            child_thread_id: child_thread_id.to_owned(),
            dispatch_tool_use_id: tool_use_id.to_owned(),
            input_event_id,
        },
        events: vec![new_event(sent), new_event(received), new_event(running)],
        tool_call: HarnessToolCallWrite {
            tool_use_id: tool_use_id.to_owned(),
            family: "subagent".to_owned(),
            name: SEND_TO_AGENT_TOOL.to_owned(),
            state: "waiting_thread".to_owned(),
            work_id: None,
            claim_generation: None,
            result_event_id: None,
            mcp_snapshot_sha256: None,
            child_thread_id: Some(child_thread_id.to_owned()),
        },
    })
}

/// Validates and plans one `spawn_inline_agent` call.
pub(in crate::harness) fn plan_spawn_inline_agent_call(
    ctx: &ThreadContext,
    tool_use_id: &str,
    input: &Value,
    active_count: &mut i64,
    total_count: &mut i64,
    quota: MultiagentQuota,
    ts: &str,
) -> Result<PlannedDispatch, String> {
    if ctx.is_child {
        return Err("Subagent threads cannot spawn inline agents (depth limit 1).".to_owned());
    }
    let Some(multiagent) =
        ma_harness::policy::parse_session_multiagent(&ctx.session.agent_snapshot)
    else {
        return Err("Inline subagents are not enabled for this session.".to_owned());
    };
    if !multiagent.inline_agents_enabled() {
        return Err("Inline subagents are disabled for this session.".to_owned());
    }
    let Some(obj) = input.as_object() else {
        return Err(format!(
            "{SPAWN_INLINE_AGENT_TOOL} input must be a JSON object."
        ));
    };
    for key in obj.keys() {
        if !matches!(key.as_str(), "name" | "description" | "system" | "message") {
            return Err(format!(
                "{SPAWN_INLINE_AGENT_TOOL} does not support argument {key:?}."
            ));
        }
    }
    let Some(raw_name) = obj.get("name").and_then(Value::as_str) else {
        return Err(format!("{SPAWN_INLINE_AGENT_TOOL} requires a string name."));
    };
    let description = parse_optional_nullable_str(obj.get("description"), "description")?;
    let system = parse_optional_nullable_str(obj.get("system"), "system")?;
    let Some(message) = obj.get("message").and_then(Value::as_str) else {
        return Err(format!(
            "{SPAWN_INLINE_AGENT_TOOL} requires a string message."
        ));
    };
    let ThreadAgent::Inline { name, snapshot } = build_inline_agent_snapshot(
        ctx.effective_agent_snapshot(),
        InlineAgentInput {
            name: raw_name,
            description,
            system,
        },
    )
    .map_err(|error| error.to_string())?
    else {
        return Err("Failed to build inline agent snapshot.".to_owned());
    };
    check_spawn_quotas(*active_count, *total_count, quota)?;
    build_spawn_dispatch(
        ctx,
        tool_use_id,
        SPAWN_INLINE_AGENT_TOOL,
        &name,
        snapshot,
        message,
        active_count,
        total_count,
        ts,
    )
}

fn parse_optional_nullable_str<'a>(
    raw: Option<&'a Value>,
    field: &str,
) -> Result<Option<&'a str>, String> {
    match raw {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text.as_str())),
        _ => Err(format!(
            "{SPAWN_INLINE_AGENT_TOOL}.{field} must be a string or null."
        )),
    }
}

fn check_spawn_quotas(
    active_count: i64,
    total_count: i64,
    quota: MultiagentQuota,
) -> Result<(), String> {
    if active_count + 1 > quota.max_concurrent_threads {
        return Err(format!(
            "Concurrent subagent limit ({}) reached for this session.",
            quota.max_concurrent_threads
        ));
    }
    if total_count + 1 > quota.max_threads_per_session {
        return Err(format!(
            "Maximum subagent threads per session ({}) reached.",
            quota.max_threads_per_session
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn build_spawn_dispatch(
    ctx: &ThreadContext,
    tool_use_id: &str,
    tool_name: &str,
    agent_name: &str,
    agent_snapshot: Value,
    message: &str,
    active_count: &mut i64,
    total_count: &mut i64,
    ts: &str,
) -> Result<PlannedDispatch, String> {
    let bounded_message = truncate_delegation_text(message);
    let child_thread_id = new_id(IdPrefix::Thread);

    let mut created = events::thread_created(&child_thread_id, agent_name, ts);
    created.thread_id = Some(ctx.primary_thread_id.clone());

    let mut sent =
        events::thread_message_sent(&child_thread_id, Some(agent_name), &bounded_message, ts);
    sent.thread_id = Some(ctx.primary_thread_id.clone());

    let mut received =
        events::thread_message_received(&ctx.primary_thread_id, None, &bounded_message, ts);
    received.thread_id = Some(child_thread_id.clone());
    let input_event_id = received.id.clone();

    let mut running = events::thread_status_running(&child_thread_id, agent_name, ts);
    running.thread_id = Some(child_thread_id.clone());

    *active_count += 1;
    *total_count += 1;

    Ok(PlannedDispatch {
        dispatch: ChildThreadDispatch::Spawn {
            child_thread_id: child_thread_id.clone(),
            spawn_tool_use_id: tool_use_id.to_owned(),
            agent_snapshot,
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
            name: tool_name.to_owned(),
            state: "waiting_thread".to_owned(),
            work_id: None,
            claim_generation: None,
            result_event_id: None,
            mcp_snapshot_sha256: None,
            child_thread_id: Some(child_thread_id),
        },
    })
}
