// SPDX-License-Identifier: Apache-2.0

//! Canonical step-output materialization, tool-family classification, and
//! confirmed-call revalidation shared by the control-plane harness and the
//! embedded local runner.

use std::collections::BTreeMap;

use serde_json::{Value, json};

use crate::EventDraft;
use crate::driver::HarnessCapabilities;
use crate::events;
use crate::mcp_types::McpDiscoveredTool;
use crate::model::ModelUsage;
use crate::policy::{
    EvaluatedPermission, ToolCatalog, is_orchestration_tool_name, is_web_tool_name,
};
use crate::provider::{ModelOutput, ToolCallOutput};
use crate::thinking::{ThinkingContentBlock, ThinkingContentPolicy, truncate_utf8_bytes};

/// Canonical error text for a tool call whose execution outcome was lost.
pub const UNKNOWN_TOOL_RESULT: &str = "Tool outcome unknown: operation may have committed; another attempt requires explicit authorization.";

/// Default error text shown to the model when a user denies confirmation.
pub const DEFAULT_DENY_MESSAGE: &str = "Tool use was denied by the user.";

/// Stamps a pre-allocated event identifier (for example from a live preview)
/// onto a canonical [`EventDraft`] and its JSON payload.
pub fn apply_event_id(draft: &mut EventDraft, id: Option<&str>) {
    if let Some(id) = id {
        draft.id = id.to_owned();
        if let Some(object) = draft.payload.as_object_mut() {
            object.insert("id".to_owned(), Value::String(id.to_owned()));
        }
    }
}

/// Canonical `model_usage` JSON object embedded in `span.model_request_end`.
#[must_use]
pub fn model_usage_json(usage: Option<&ModelUsage>) -> Value {
    json!({
        "input_tokens": usage.and_then(|u| u.input_tokens).unwrap_or(0),
        "output_tokens": usage.and_then(|u| u.output_tokens).unwrap_or(0),
        "cache_read_input_tokens": usage.and_then(|u| u.cache_read_input_tokens).unwrap_or(0),
        "cache_creation_input_tokens": usage.and_then(|u| u.cache_write_input_tokens).unwrap_or(0),
    })
}

/// Materializes the canonical non-tool output events for one completed model
/// step in wire order: `agent.thinking`, bounded `runtide.thinking` blocks
/// (when enabled by policy), and `agent.message`.
#[must_use]
pub fn output_event_drafts(
    output: &ModelOutput,
    thinking_event_id: Option<&str>,
    thinking_blocks: &[ThinkingContentBlock],
    thinking_policy: ThinkingContentPolicy,
    message_event_id: Option<&str>,
    ts: &str,
) -> Vec<EventDraft> {
    let mut drafts = Vec::new();
    if output.has_reasoning {
        let mut draft = events::agent_thinking(ts);
        apply_event_id(&mut draft, thinking_event_id);
        drafts.push(draft);
    }
    if thinking_policy.enabled {
        for (block_index, block) in thinking_blocks.iter().enumerate() {
            let (text, cut) = truncate_utf8_bytes(&block.text, thinking_policy.max_bytes);
            if text.is_empty() {
                continue;
            }
            let truncated = block.truncated || cut;
            tracing::debug!(
                event_id = %block.event_id,
                block_index,
                bytes = text.len(),
                truncated,
                "materialized runtide.thinking event"
            );
            let mut draft = events::runtide_thinking(text, truncated, ts);
            apply_event_id(&mut draft, Some(&block.event_id));
            drafts.push(draft);
        }
    }
    if !output.texts.is_empty() {
        let mut draft = events::agent_message(&output.texts, ts);
        apply_event_id(&mut draft, message_event_id);
        drafts.push(draft);
    }
    drafts
}

/// Authoritative family of a model tool call at planning and confirmation time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolFamily {
    /// Built-in worker-style tool (or an unknown tool denied by the catalog).
    Builtin,
    /// Client custom tool.
    Custom,
    /// Server-executed web search/fetch tool.
    Web,
    /// Multiagent orchestration tool (`list_agents`, `send_to_agent`, `spawn_inline_agent`).
    Delegation,
    /// Discovered MCP tool bound to a server.
    Mcp {
        /// Configured MCP server name.
        server_name: String,
        /// Raw MCP tool name.
        tool_name: String,
    },
}

impl ToolFamily {
    /// Persisted wire/storage family label.
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Builtin => "builtin",
            Self::Custom => "custom",
            Self::Web => "web",
            Self::Delegation => "subagent",
            Self::Mcp { .. } => "mcp",
        }
    }
}

/// Classifies a tool name using the authoritative [`ToolCatalog`].
#[must_use]
pub fn classify_tool_family(catalog: &ToolCatalog, name: &str) -> ToolFamily {
    if let Some(binding) = catalog.mcp_binding(name) {
        return ToolFamily::Mcp {
            server_name: binding.server_name.clone(),
            tool_name: binding.tool_name.clone(),
        };
    }
    if catalog.is_custom(name) {
        return ToolFamily::Custom;
    }
    if is_orchestration_tool_name(name) {
        return ToolFamily::Delegation;
    }
    if is_web_tool_name(name) {
        return ToolFamily::Web;
    }
    ToolFamily::Builtin
}

/// Canonical model-facing message when a tool is disabled or unknown.
#[must_use]
pub fn tool_not_enabled_message(name: &str) -> String {
    format!("Tool {name:?} is not enabled for this agent.")
}

/// Verifies that a confirmed tool call still belongs to `expected_family` and
/// remains enabled in `catalog`.
pub fn revalidate_confirmed_tool_in_catalog(
    catalog: &ToolCatalog,
    expected_family: &ToolFamily,
    name: &str,
) -> Result<(), String> {
    let current_family = classify_tool_family(catalog, name);
    if &current_family != expected_family {
        return Err(format!(
            "Tool {name:?} tool family changed; configuration changed while awaiting confirmation."
        ));
    }
    if catalog.permission(name) == EvaluatedPermission::Deny {
        return Err(format!(
            "Tool {name:?}: tool is no longer enabled for this agent."
        ));
    }
    if let ToolFamily::Mcp {
        server_name,
        tool_name,
    } = expected_family
    {
        let Some((composed, permission)) = catalog.mcp_tool_evaluation(server_name, tool_name)
        else {
            return Err(format!(
                "Tool {name:?} is no longer enabled for this agent."
            ));
        };
        if composed != name {
            return Err(format!(
                "Tool {name:?} configuration changed while awaiting confirmation."
            ));
        }
        if permission == EvaluatedPermission::Deny {
            return Err(format!(
                "Tool {name:?} is no longer enabled for this agent."
            ));
        }
    }
    Ok(())
}

/// Rebuilds the authoritative catalog from `snapshot` + `discovered_mcp` and
/// verifies that a confirmed tool is still enabled with the same family and
/// binding.
pub fn revalidate_confirmed_tool(
    snapshot: &Value,
    discovered_mcp: &BTreeMap<String, Vec<McpDiscoveredTool>>,
    family: &ToolFamily,
    call: &ToolCallOutput,
) -> Result<(), String> {
    let catalog = HarnessCapabilities::native_v1()
        .authoritative_tool_catalog(snapshot, discovered_mcp)
        .map_err(|error| {
            format!(
                "Tool {:?} configuration changed and could not be revalidated while awaiting \
                 confirmation: {error}",
                call.name
            )
        })?;
    revalidate_confirmed_tool_in_catalog(&catalog, family, &call.name)
}
