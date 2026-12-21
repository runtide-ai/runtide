// SPDX-License-Identifier: Apache-2.0

//! Tool-family classification and confirmed-call revalidation for the local runner.
//!
//! `AgentRunner::run`/`resume` own the agent snapshot for the whole driver call,
//! so the snapshot cannot change between planning and confirmation through the
//! current API. Re-deriving the authoritative catalog and revalidating a
//! confirmed call is therefore a defensive consistency check: if a snapshot
//! ever differs from the planning snapshot (for example under a future API that
//! permits mid-run snapshot changes), the call fails closed with an error tool
//! result instead of invoking the executor with a disabled, unknown, or rebound
//! tool.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::driver::HarnessCapabilities;
use crate::mcp_types::McpDiscoveredTool;
use crate::policy::{EvaluatedPermission, ToolCatalog};
use crate::provider::ToolCallOutput;

/// Planning-time family of a model tool call.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ToolFamily {
    /// Built-in worker-style tool (or an unknown tool denied by the catalog).
    Builtin,
    /// Client custom tool.
    Custom,
    /// Discovered MCP tool bound to a server.
    Mcp {
        /// Configured MCP server name.
        server_name: String,
        /// Raw MCP tool name.
        tool_name: String,
    },
}

pub(crate) fn tool_family(catalog: &ToolCatalog, name: &str) -> ToolFamily {
    if let Some(binding) = catalog.mcp_binding(name) {
        return ToolFamily::Mcp {
            server_name: binding.server_name.clone(),
            tool_name: binding.tool_name.clone(),
        };
    }
    if catalog.is_custom(name) {
        return ToolFamily::Custom;
    }
    ToolFamily::Builtin
}

/// Rebuilds the authoritative catalog from the snapshot and verifies that a
/// confirmed tool is still enabled with the same binding.
///
/// This is defense in depth: the current runner holds `snapshot` immutably for
/// the entire run, so planning and confirmation normally observe the same
/// snapshot. Any mismatch fails closed before the executor runs.
pub(crate) fn revalidate_confirmed_tool(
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
    if catalog.permission(&call.name) == EvaluatedPermission::Deny {
        return Err(format!(
            "Tool {:?} is no longer enabled for this agent.",
            call.name
        ));
    }
    let current_family = tool_family(&catalog, &call.name);
    if &current_family != family {
        return Err(format!(
            "Tool {:?} configuration changed while awaiting confirmation.",
            call.name
        ));
    }
    if let ToolFamily::Mcp {
        server_name,
        tool_name,
    } = family
    {
        let Some((composed, _)) = catalog.mcp_tool_evaluation(server_name, tool_name) else {
            return Err(format!(
                "Tool {:?} is no longer enabled for this agent.",
                call.name
            ));
        };
        if composed != call.name {
            return Err(format!(
                "Tool {:?} configuration changed while awaiting confirmation.",
                call.name
            ));
        }
    }
    Ok(())
}
