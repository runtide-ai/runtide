// SPDX-License-Identifier: Apache-2.0

//! Server-local MCP meta-tool execution and fail-closed deferred-tool errors (ADR 0053).

use ma_harness::policy::{
    EvaluatedPermission, SEARCH_MCP_TOOLS_TOOL, SELECT_MCP_TOOLS_TOOL, ToolCatalog,
    is_mcp_meta_tool_name, search_mcp_tools, select_mcp_tools,
};
use ma_store::harness::HarnessMcpToolStateWrite;
use serde_json::{Value, json};

use crate::harness::mcp_exposure::McpThreadExposure;

/// Result of one synchronous server-local MCP meta-tool invocation.
#[derive(Debug)]
pub(in crate::harness) struct McpMetaOutcome {
    /// Bounded JSON or human-readable error text returned to the model.
    pub(in crate::harness) text: String,
    /// Whether the text is a fail-closed error result.
    pub(in crate::harness) is_error: bool,
    /// Persisted state write produced only by a successful `select_mcp_tools`.
    pub(in crate::harness) state_write: Option<HarnessMcpToolStateWrite>,
}

/// Returns the fail-closed error text for an inactive deferred MCP tool call.
pub(in crate::harness) fn deferred_mcp_not_active_message(composed_name: &str) -> String {
    format!(
        "MCP tool {composed_name:?} is deferred and not active for this thread; \
         call select_mcp_tools before using it."
    )
}

/// Executes one internal MCP meta-tool synchronously against the frozen exposure
/// and thread catalog, updating `active_tools` only on a successful `select_mcp_tools`.
pub(in crate::harness) fn execute_mcp_meta_tool(
    catalog: &ToolCatalog,
    exposure: Option<&McpThreadExposure>,
    active_tools: &mut Vec<String>,
    name: &str,
    input: &Value,
) -> McpMetaOutcome {
    let Some(exposure) = exposure else {
        return meta_error(meta_tool_unavailable(name));
    };
    if !is_mcp_meta_tool_name(name) || catalog.permission(name) != EvaluatedPermission::Allow {
        return meta_error(meta_tool_unavailable(name));
    }
    match name {
        SEARCH_MCP_TOOLS_TOOL => match search_mcp_tools(catalog, input) {
            Ok(text) => McpMetaOutcome {
                text,
                is_error: false,
                state_write: None,
            },
            Err(error) => meta_error(error),
        },
        SELECT_MCP_TOOLS_TOOL => match select_mcp_tools(catalog, active_tools, input) {
            Ok(outcome) => {
                let payload = json!({
                    "mode": outcome.mode.as_str(),
                    "previous_active": outcome.previous_active,
                    "active_tools": outcome.active_tools.clone(),
                    "added": outcome.added,
                    "already_active": outcome.already_active,
                    "released": outcome.released,
                });
                *active_tools = outcome.active_tools.clone();
                // A degraded discovery step only sees a partial catalog, so it
                // must not persist a pruned selection over the stored active set
                // (ADR 0054); the in-memory selection still applies to this step.
                let state_write = (!exposure.degraded).then(|| HarnessMcpToolStateWrite {
                    mode: exposure.state.mode.clone(),
                    server_modes: exposure.state.server_modes.clone(),
                    deferred_summary: exposure.state.deferred_summary.clone(),
                    baseline_fingerprint: exposure.state.baseline_fingerprint.clone(),
                    active_tools: json!(outcome.active_tools),
                });
                McpMetaOutcome {
                    text: payload.to_string(),
                    is_error: false,
                    state_write,
                }
            }
            Err(error) => meta_error(error),
        },
        _ => meta_error(meta_tool_unavailable(name)),
    }
}

fn meta_error(text: String) -> McpMetaOutcome {
    McpMetaOutcome {
        text,
        is_error: true,
        state_write: None,
    }
}

fn meta_tool_unavailable(name: &str) -> String {
    format!("Tool {name:?} is not available for this thread.")
}
