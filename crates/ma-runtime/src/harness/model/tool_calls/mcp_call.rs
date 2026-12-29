// SPDX-License-Identifier: Apache-2.0

//! MCP tool-call classification and outcome-unknown retry escalation (ADR 0056).

use ma_harness::events;
use ma_harness::policy::{EvaluatedPermission, McpToolBinding};
use ma_harness::provider::ToolCallOutput;
use ma_harness::step_commit::tool_not_enabled_message;
use ma_store::sessions::NewSessionEvent;

use super::super::mcp_retry_gate::McpCallKey;
use super::super::tool_calls::mcp_meta::deferred_mcp_not_active_message;
use super::super::tool_calls::{PendingMcpCall, ToolCallCollector, open_call};
use crate::harness::support::{completed_call, mcp_text_content, new_event, snapshot_sha256};

impl ToolCallCollector<'_> {
    pub(super) fn record_deferred_mcp_call(
        &mut self,
        tool_call: &ToolCallOutput,
        binding: &McpToolBinding,
        evs: &mut Vec<NewSessionEvent>,
    ) {
        let draft = events::agent_mcp_tool_use(
            &binding.tool_name,
            &binding.server_name,
            &tool_call.input,
            Some("deny"),
            self.ts,
        );
        let id = draft.id.clone();
        evs.push(new_event(draft));
        let error = deferred_mcp_not_active_message(&tool_call.name);
        let result = events::agent_mcp_tool_result(&id, &mcp_text_content(&error), true, self.ts);
        let result_id = result.id.clone();
        evs.push(new_event(result));
        self.state
            .writes
            .push(completed_call(&id, "mcp", &tool_call.name, result_id));
    }

    pub(super) fn record_mcp_call(
        &mut self,
        tool_call: &ToolCallOutput,
        binding: &McpToolBinding,
        evs: &mut Vec<NewSessionEvent>,
    ) {
        let mut permission = self.effective_mcp_permission(tool_call, binding);
        let key = McpCallKey::new(&binding.server_name, &binding.tool_name, &tool_call.input);
        if permission == EvaluatedPermission::Allow && !self.allowed_mcp_keys.insert(key) {
            permission = EvaluatedPermission::Ask;
        }
        let draft = events::agent_mcp_tool_use(
            &binding.tool_name,
            &binding.server_name,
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
                    "mcp",
                    &tool_call.name,
                    "pending_confirmation",
                    Some(snapshot_sha256(self.thread_snapshot)),
                ));
                self.state.blocking_ids.push(id);
                self.state.has_pending_confirmation = true;
            }
            EvaluatedPermission::Deny => {
                evs.push(new_event(draft));
                let result = events::agent_mcp_tool_result(
                    &id,
                    &mcp_text_content(&tool_not_enabled_message(&tool_call.name)),
                    true,
                    self.ts,
                );
                let result_id = result.id.clone();
                evs.push(new_event(result));
                self.state
                    .writes
                    .push(completed_call(&id, "mcp", &tool_call.name, result_id));
            }
            EvaluatedPermission::Allow => {
                evs.push(new_event(draft));
                self.state
                    .writes
                    .push(open_call(&id, "mcp", &tool_call.name, "dispatched", None));
                self.state.allow_mcp.push(PendingMcpCall {
                    id,
                    composed_name: tool_call.name.clone(),
                    server_name: binding.server_name.clone(),
                    tool_name: binding.tool_name.clone(),
                    input: tool_call.input.clone(),
                });
            }
        }
    }

    /// Escalates an `always_allow` MCP call to `ask` when the latest result for the same
    /// server, raw tool name, and canonical input was outcome-unknown (ADR 0056).
    fn effective_mcp_permission(
        &self,
        tool_call: &ToolCallOutput,
        binding: &McpToolBinding,
    ) -> EvaluatedPermission {
        let permission = self.context.permission(&tool_call.name);
        if permission == EvaluatedPermission::Allow
            && self.mcp_retry_gate.requires_confirmation(
                &binding.server_name,
                &binding.tool_name,
                &tool_call.input,
            )
        {
            EvaluatedPermission::Ask
        } else {
            permission
        }
    }
}
