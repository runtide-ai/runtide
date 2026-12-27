// SPDX-License-Identifier: Apache-2.0

//! Classifies model tool calls into built-in, custom, MCP, and web families.

use ma_harness::StoredEvent;
use ma_harness::driver::DriverStepOutput;
use ma_harness::events;
use ma_harness::step_commit::{classify_tool_family, tool_not_enabled_message};
use ma_harness::truncation;
use std::collections::HashSet;

use ma_harness::policy::{
    EvaluatedPermission, LIST_AGENTS_TOOL_NAME, McpToolBinding, ToolCatalog, is_mcp_meta_tool_name,
    is_orchestration_tool_name, is_web_tool_name,
};
use ma_harness::provider::ToolCallOutput;
use ma_store::harness::{HarnessMcpToolStateWrite, HarnessToolCallWrite};
use ma_store::sessions::NewSessionEvent;
use serde_json::Value;

mod mcp_call;

use super::mcp_retry_gate::{McpCallKey, McpRetryGate};
use crate::harness::mcp_exposure::McpThreadExposure;
use crate::harness::support::{completed_call, mcp_text_content, new_event, snapshot_sha256};

pub(in crate::harness) mod mcp_meta;
use self::mcp_meta::{deferred_mcp_not_active_message, execute_mcp_meta_tool};

pub(in crate::harness) struct PendingBuiltinCall {
    pub(super) id: String,
    pub(super) name: String,
    pub(super) draft: ma_harness::EventDraft,
}

pub(in crate::harness) struct PendingListAgentsCall {
    pub(in crate::harness) id: String,
    pub(in crate::harness) input: Value,
    pub(in crate::harness) draft: ma_harness::EventDraft,
}

pub(in crate::harness) struct PendingDelegationCall {
    pub(in crate::harness) id: String,
    pub(in crate::harness) name: String,
    pub(in crate::harness) input: Value,
    pub(in crate::harness) draft: ma_harness::EventDraft,
}

pub(in crate::harness) struct PendingWebCall {
    pub(super) id: String,
    pub(super) name: String,
    pub(super) input: Value,
}

pub(in crate::harness) struct PendingMcpCall {
    pub(super) id: String,
    pub(super) composed_name: String,
    pub(super) server_name: String,
    pub(super) tool_name: String,
    pub(super) input: Value,
}

#[derive(Default)]
pub(in crate::harness) struct ToolCallState {
    pub(in crate::harness) writes: Vec<HarnessToolCallWrite>,
    pub(in crate::harness) mcp_tool_state: Option<HarnessMcpToolStateWrite>,
    pub(in crate::harness) blocking_ids: Vec<String>,
    pub(in crate::harness) has_pending_confirmation: bool,
    pub(in crate::harness) has_custom: bool,
    pub(in crate::harness) allow_builtin: Vec<PendingBuiltinCall>,
    pub(in crate::harness) allow_list_agents: Vec<PendingListAgentsCall>,
    pub(in crate::harness) allow_delegations: Vec<PendingDelegationCall>,
    pub(in crate::harness) allow_mcp: Vec<PendingMcpCall>,
    pub(in crate::harness) allow_web: Vec<PendingWebCall>,
}

struct ToolCallCollector<'a> {
    context: &'a ToolCatalog,
    thread_snapshot: &'a Value,
    invalid_tool_inputs: &'a std::collections::HashMap<String, String>,
    mcp_exposure: Option<&'a McpThreadExposure>,
    mcp_retry_gate: &'a McpRetryGate,
    allowed_mcp_keys: HashSet<McpCallKey>,
    meta_active: Vec<String>,
    ts: &'a str,
    state: ToolCallState,
}

impl ToolCallCollector<'_> {
    fn collect_call(&mut self, tool_call: &ToolCallOutput, evs: &mut Vec<NewSessionEvent>) {
        let mcp_binding = self.context.mcp_binding(&tool_call.name).cloned();
        let invalid_tool_inputs = self.invalid_tool_inputs;
        if let Some(error) = invalid_tool_inputs.get(&tool_call.raw_id) {
            self.record_invalid_tool_input(tool_call, mcp_binding.as_ref(), error, evs);
        } else if is_mcp_meta_tool_name(&tool_call.name) {
            self.record_meta_call(tool_call, evs);
        } else if let Some(binding) = mcp_binding {
            if self.context.is_mcp(&tool_call.name) && !self.context.is_mcp_exposed(&tool_call.name)
            {
                self.record_deferred_mcp_call(tool_call, &binding, evs);
            } else {
                self.record_mcp_call(tool_call, &binding, evs);
            }
        } else if self.context.is_custom(&tool_call.name) {
            self.record_custom_call(tool_call, evs);
        } else if is_orchestration_tool_name(&tool_call.name) {
            self.record_orchestration_call(tool_call, evs);
        } else if is_web_tool_name(&tool_call.name) {
            self.record_web_call(tool_call, evs);
        } else {
            self.record_builtin_call(tool_call, evs);
        }
    }

    fn record_orchestration_call(
        &mut self,
        tool_call: &ToolCallOutput,
        evs: &mut Vec<NewSessionEvent>,
    ) {
        let permission = self.context.permission(&tool_call.name);
        let draft = events::agent_tool_use(
            &tool_call.name,
            &tool_call.input,
            Some(permission.as_str()),
            self.ts,
        );
        let id = draft.id.clone();
        if permission == EvaluatedPermission::Allow {
            if tool_call.name == LIST_AGENTS_TOOL_NAME {
                self.state.allow_list_agents.push(PendingListAgentsCall {
                    id,
                    input: tool_call.input.clone(),
                    draft,
                });
            } else {
                self.state.allow_delegations.push(PendingDelegationCall {
                    id,
                    name: tool_call.name.clone(),
                    input: tool_call.input.clone(),
                    draft,
                });
            }
        } else {
            evs.push(new_event(draft));
            let result = events::agent_tool_result(
                &id,
                &tool_not_enabled_message(&tool_call.name),
                true,
                self.ts,
            );
            let result_id = result.id.clone();
            evs.push(new_event(result));
            self.state
                .writes
                .push(completed_call(&id, "subagent", &tool_call.name, result_id));
        }
    }

    fn record_invalid_tool_input(
        &mut self,
        tool_call: &ToolCallOutput,
        mcp_binding: Option<&McpToolBinding>,
        error: &str,
        evs: &mut Vec<NewSessionEvent>,
    ) {
        let family = classify_tool_family(self.context, &tool_call.name).as_str();
        let is_custom = family == "custom";
        let draft = if let Some(binding) = mcp_binding {
            events::agent_mcp_tool_use(
                &binding.tool_name,
                &binding.server_name,
                &tool_call.input,
                Some("deny"),
                self.ts,
            )
        } else if is_custom {
            events::agent_custom_tool_use(&tool_call.name, &tool_call.input, self.ts)
        } else {
            events::agent_tool_use(&tool_call.name, &tool_call.input, Some("deny"), self.ts)
        };
        let id = draft.id.clone();
        evs.push(new_event(draft));
        let error_text = if mcp_binding.is_some() && !self.context.is_mcp_exposed(&tool_call.name) {
            truncation::truncate_tool_error_text(&deferred_mcp_not_active_message(&tool_call.name))
        } else {
            truncation::truncate_tool_error_text(error)
        };
        let result = if family == "mcp" {
            events::agent_mcp_tool_result(&id, &mcp_text_content(&error_text), true, self.ts)
        } else {
            events::agent_tool_result(&id, &error_text, true, self.ts)
        };
        let result_id = result.id.clone();
        evs.push(new_event(result));
        self.state
            .writes
            .push(completed_call(&id, family, &tool_call.name, result_id));
    }

    fn record_meta_call(&mut self, tool_call: &ToolCallOutput, evs: &mut Vec<NewSessionEvent>) {
        let outcome = execute_mcp_meta_tool(
            self.context,
            self.mcp_exposure,
            &mut self.meta_active,
            &tool_call.name,
            &tool_call.input,
        );
        let permission = if self.mcp_exposure.is_some()
            && self.context.permission(&tool_call.name) == EvaluatedPermission::Allow
        {
            "allow"
        } else {
            "deny"
        };
        let draft =
            events::agent_tool_use(&tool_call.name, &tool_call.input, Some(permission), self.ts);
        let id = draft.id.clone();
        evs.push(new_event(draft));
        let result = events::agent_tool_result(&id, &outcome.text, outcome.is_error, self.ts);
        let result_id = result.id.clone();
        evs.push(new_event(result));
        self.state
            .writes
            .push(completed_call(&id, "builtin", &tool_call.name, result_id));
        if let Some(state_write) = outcome.state_write {
            self.state.mcp_tool_state = Some(state_write);
        }
    }

    fn record_custom_call(&mut self, tool_call: &ToolCallOutput, evs: &mut Vec<NewSessionEvent>) {
        let draft = events::agent_custom_tool_use(&tool_call.name, &tool_call.input, self.ts);
        let id = draft.id.clone();
        evs.push(new_event(draft));
        self.state.writes.push(open_call(
            &id,
            "custom",
            &tool_call.name,
            "waiting_custom_result",
            None,
        ));
        self.state.blocking_ids.push(id);
        self.state.has_custom = true;
    }

    fn record_web_call(&mut self, tool_call: &ToolCallOutput, evs: &mut Vec<NewSessionEvent>) {
        let permission = self.context.permission(&tool_call.name);
        let draft = events::agent_tool_use(
            &tool_call.name,
            &tool_call.input,
            Some(permission.as_str()),
            self.ts,
        );
        let id = draft.id.clone();
        match permission {
            EvaluatedPermission::Ask => {
                evs.push(new_event(draft));
                self.state.writes.push(open_call(
                    &id,
                    "web",
                    &tool_call.name,
                    "pending_confirmation",
                    None,
                ));
                self.state.blocking_ids.push(id);
                self.state.has_pending_confirmation = true;
            }
            EvaluatedPermission::Deny => {
                evs.push(new_event(draft));
                let result = events::agent_tool_result(
                    &id,
                    &tool_not_enabled_message(&tool_call.name),
                    true,
                    self.ts,
                );
                let result_id = result.id.clone();
                evs.push(new_event(result));
                self.state
                    .writes
                    .push(completed_call(&id, "web", &tool_call.name, result_id));
            }
            EvaluatedPermission::Allow => {
                evs.push(new_event(draft));
                self.state
                    .writes
                    .push(open_call(&id, "web", &tool_call.name, "dispatched", None));
                self.state.allow_web.push(PendingWebCall {
                    id,
                    name: tool_call.name.clone(),
                    input: tool_call.input.clone(),
                });
            }
        }
    }

    fn record_builtin_call(&mut self, tool_call: &ToolCallOutput, evs: &mut Vec<NewSessionEvent>) {
        let permission = self.context.permission(&tool_call.name);
        let draft = events::agent_tool_use(
            &tool_call.name,
            &tool_call.input,
            Some(permission.as_str()),
            self.ts,
        );
        let id = draft.id.clone();
        match permission {
            EvaluatedPermission::Ask => {
                evs.push(new_event(draft));
                self.state.writes.push(open_call(
                    &id,
                    "builtin",
                    &tool_call.name,
                    "pending_confirmation",
                    Some(snapshot_sha256(self.thread_snapshot)),
                ));
                self.state.blocking_ids.push(id);
                self.state.has_pending_confirmation = true;
            }
            EvaluatedPermission::Deny => {
                evs.push(new_event(draft));
                let result = events::agent_tool_result(
                    &id,
                    &tool_not_enabled_message(&tool_call.name),
                    true,
                    self.ts,
                );
                let result_id = result.id.clone();
                evs.push(new_event(result));
                self.state
                    .writes
                    .push(completed_call(&id, "builtin", &tool_call.name, result_id));
            }
            EvaluatedPermission::Allow => {
                self.state.allow_builtin.push(PendingBuiltinCall {
                    id,
                    name: tool_call.name.clone(),
                    draft,
                });
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn collect_tool_calls(
    tools: &ToolCatalog,
    thread_id: &str,
    thread_snapshot: &Value,
    step: &DriverStepOutput,
    mcp_exposure: Option<&McpThreadExposure>,
    history_events: &[StoredEvent],
    evs: &mut Vec<NewSessionEvent>,
    ts: &str,
) -> ToolCallState {
    let gate = McpRetryGate::from_events(history_events, thread_id);
    collect_tool_calls_with_gate(
        tools,
        thread_snapshot,
        &step.invalid_tool_inputs,
        mcp_exposure,
        &gate,
        &step.output.tool_calls,
        evs,
        ts,
    )
}

#[allow(clippy::too_many_arguments)]
pub(in crate::harness) fn collect_tool_calls_with_gate(
    context: &ToolCatalog,
    thread_snapshot: &Value,
    invalid_tool_inputs: &std::collections::HashMap<String, String>,
    mcp_exposure: Option<&McpThreadExposure>,
    mcp_retry_gate: &McpRetryGate,
    tool_calls: &[ToolCallOutput],
    evs: &mut Vec<NewSessionEvent>,
    ts: &str,
) -> ToolCallState {
    let mut collector = ToolCallCollector {
        context,
        thread_snapshot,
        invalid_tool_inputs,
        mcp_exposure,
        mcp_retry_gate,
        allowed_mcp_keys: HashSet::new(),
        meta_active: mcp_exposure
            .map(|exposure| exposure.plan.active_tools.clone())
            .unwrap_or_default(),
        ts,
        state: ToolCallState::default(),
    };
    for tool_call in tool_calls {
        collector.collect_call(tool_call, evs);
    }
    collector.state
}

pub(super) fn open_call(
    tool_use_id: &str,
    family: &str,
    name: &str,
    state: &str,
    snapshot_sha256: Option<String>,
) -> HarnessToolCallWrite {
    HarnessToolCallWrite {
        tool_use_id: tool_use_id.to_owned(),
        family: family.to_owned(),
        name: name.to_owned(),
        state: state.to_owned(),
        work_id: None,
        claim_generation: None,
        result_event_id: None,
        mcp_snapshot_sha256: snapshot_sha256,
        child_thread_id: None,
    }
}
