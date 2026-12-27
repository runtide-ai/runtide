// SPDX-License-Identifier: Apache-2.0

//! Agent tool configuration, built-in tool definitions, and permission policy.

use crate::mcp_types::McpDiscoveredTool;
use crate::model::{ToolDefinition, ToolEntry};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

mod builtin;
mod collisions;
mod mcp_meta;
mod multiagent;
use self::builtin::builtin_tools;
pub use self::mcp_meta::{
    MCP_MAX_ACTIVE_TOOLS, MCP_SEARCH_RESULT_MAX_BYTES, McpExposurePlan, McpSelectMode,
    McpSelectOutcome, SEARCH_MCP_TOOLS_TOOL, SELECT_MCP_TOOLS_TOOL, is_mcp_meta_tool_name,
    mcp_meta_tool_definitions, search_mcp_tools, select_mcp_tools,
};
pub use self::multiagent::{
    LIST_AGENTS_TOOL_NAME, RESERVED_ORCHESTRATION_TOOL_NAMES, SEND_TO_AGENT_TOOL_NAME,
    SPAWN_INLINE_AGENT_TOOL_NAME, is_multiagent_subagents_enabled, is_orchestration_tool_name,
    orchestration_tool_definitions, parse_session_multiagent, resolved_predefined_agents,
};

/// Returns whether `name` identifies a server-executed built-in web tool.
#[must_use]
pub fn is_web_tool_name(name: &str) -> bool {
    matches!(name, "web_fetch" | "web_search")
}

/// Evaluated permission for one tool call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvaluatedPermission {
    /// Auto-allow execution.
    Allow,
    /// Require user confirmation.
    Ask,
    /// Reject the call; the tool is unknown or disabled for this agent.
    Deny,
}

impl EvaluatedPermission {
    /// Official wire string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Ask => "ask",
            Self::Deny => "deny",
        }
    }
}

/// Tool permission policy from the agent snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PermissionPolicy {
    /// Execute without confirmation.
    #[default]
    AlwaysAllow,
    /// Require user confirmation.
    AlwaysAsk,
}

/// Mapping from a model-facing MCP tool name to its server and raw tool name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpToolBinding {
    /// Configured MCP server name.
    pub server_name: String,
    /// Tool name exposed by the MCP server.
    pub tool_name: String,
}

#[derive(Debug, Clone)]
struct McpToolConfig {
    enabled: Option<bool>,
    permission_policy: Option<PermissionPolicy>,
}

#[derive(Debug, Clone)]
struct McpToolsetPolicy {
    default_enabled: bool,
    default_policy: PermissionPolicy,
    configs: HashMap<String, McpToolConfig>,
}

/// Tool catalog derived from an agent snapshot.
#[derive(Debug, Clone, Default)]
pub struct ToolCatalog {
    /// Definitions sent to the model.
    pub tools: Vec<ToolEntry>,
    /// Permission policies keyed by tool name.
    pub policies: HashMap<String, PermissionPolicy>,
    /// Whether a tool is a client custom tool.
    pub custom: HashMap<String, bool>,
    /// MCP model-facing names mapped to their server and raw tool name.
    pub mcp: HashMap<String, McpToolBinding>,
    mcp_toolsets: HashMap<String, McpToolsetPolicy>,
    mcp_definitions: HashMap<String, ToolDefinition>,
    mcp_exposed: HashSet<String>,
    deferred_servers: BTreeSet<String>,
    active_deferred_tools: Vec<String>,
    exposure_applied: bool,
    stable_base_tool_count: usize,
}

impl ToolCatalog {
    /// Builds a catalog from the agent snapshot's `tools` array and `multiagent` configuration.
    #[must_use]
    pub fn from_snapshot(snapshot: &Value) -> Self {
        let mut catalog = Self::default();
        let entries = snapshot
            .get("tools")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        for entry in entries {
            let Some(kind) = entry.get("type").and_then(Value::as_str) else {
                continue;
            };
            match kind {
                "agent_toolset_20260401" => {
                    let default_config =
                        entry.get("default_config").cloned().unwrap_or(Value::Null);
                    let default_enabled = default_config
                        .get("enabled")
                        .and_then(Value::as_bool)
                        .unwrap_or(true);
                    let default_policy = parse_policy(
                        default_config.get("permission_policy"),
                        PermissionPolicy::AlwaysAllow,
                    );
                    let configs = entry
                        .get("configs")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    for tool in builtin_tools() {
                        let config = configs.iter().find(|config| {
                            config.get("name").and_then(Value::as_str) == Some(tool.name.as_str())
                        });
                        let enabled = config
                            .and_then(|config| config.get("enabled").and_then(Value::as_bool))
                            .unwrap_or(default_enabled);
                        if !enabled {
                            continue;
                        }
                        let policy = parse_policy(
                            config.and_then(|config| config.get("permission_policy")),
                            default_policy,
                        );
                        catalog.policies.insert(tool.name.clone(), policy);
                        catalog.tools.push(ToolEntry::Tool(Box::new(tool)));
                    }
                }
                "custom" => {
                    let Some(name) = entry.get("name").and_then(Value::as_str) else {
                        continue;
                    };
                    if is_orchestration_tool_name(name) {
                        continue;
                    }
                    let description = entry
                        .get("description")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let input_schema = entry
                        .get("input_schema")
                        .cloned()
                        .unwrap_or_else(|| json!({"type": "object"}));
                    let definition = ToolDefinition::new(name, description, input_schema);
                    catalog
                        .policies
                        .insert(name.to_owned(), PermissionPolicy::AlwaysAllow);
                    catalog.custom.insert(name.to_owned(), true);
                    catalog.tools.push(ToolEntry::Tool(Box::new(definition)));
                }
                "mcp_toolset" => {
                    let Some(server_name) = entry.get("mcp_server_name").and_then(Value::as_str)
                    else {
                        continue;
                    };
                    let default_config = entry.get("default_config");
                    let default_enabled = default_config
                        .and_then(|config| config.get("enabled"))
                        .and_then(Value::as_bool)
                        .unwrap_or(true);
                    let default_policy = parse_policy(
                        default_config.and_then(|config| config.get("permission_policy")),
                        PermissionPolicy::AlwaysAllow,
                    );
                    let mut configs = HashMap::new();
                    if let Some(entries) = entry.get("configs").and_then(Value::as_array) {
                        for config in entries {
                            let Some(name) = config.get("name").and_then(Value::as_str) else {
                                continue;
                            };
                            let enabled = config.get("enabled").and_then(Value::as_bool);
                            let permission_policy = config
                                .get("permission_policy")
                                .map(|value| parse_policy(Some(value), default_policy));
                            configs.insert(
                                name.to_owned(),
                                McpToolConfig {
                                    enabled,
                                    permission_policy,
                                },
                            );
                        }
                    }
                    catalog.mcp_toolsets.insert(
                        server_name.to_owned(),
                        McpToolsetPolicy {
                            default_enabled,
                            default_policy,
                            configs,
                        },
                    );
                }
                _ => {}
            }
        }
        for definition in orchestration_tool_definitions(snapshot) {
            catalog
                .policies
                .insert(definition.name.clone(), PermissionPolicy::AlwaysAllow);
            catalog.tools.push(ToolEntry::Tool(Box::new(definition)));
        }
        catalog.sort_tools_deterministically();
        catalog
    }

    /// Builds an authoritative catalog from an agent snapshot and pre-discovered MCP tools.
    pub fn from_snapshot_with_mcp(
        snapshot: &Value,
        discovered_mcp: &BTreeMap<String, Vec<McpDiscoveredTool>>,
    ) -> Result<Self, crate::HarnessError> {
        Self::validate_snapshot_tools(snapshot)?;
        let mut catalog = Self::from_snapshot(snapshot);
        for (server_name, discovered) in discovered_mcp {
            catalog.register_mcp_tools(server_name, discovered)?;
        }
        Ok(catalog)
    }

    pub(crate) fn clear_mcp_toolsets(&mut self) {
        self.mcp.clear();
        self.mcp_toolsets.clear();
        self.mcp_definitions.clear();
        self.mcp_exposed.clear();
        self.deferred_servers.clear();
        self.active_deferred_tools.clear();
        self.exposure_applied = false;
        self.tools
            .retain(|entry| !is_mcp_meta_tool_name(entry.name()));
        for name in ma_api::resources::MCP_META_TOOL_NAMES {
            self.policies.remove(name);
        }
        self.sort_tools_deterministically();
    }

    /// Returns whether the catalog enables at least one built-in worker tool.
    #[must_use]
    pub fn has_builtin_tools(&self) -> bool {
        self.policies.keys().any(|name| {
            !self.is_custom(name)
                && !self.is_mcp(name)
                && !is_orchestration_tool_name(name)
                && !is_mcp_meta_tool_name(name)
        })
    }

    /// Registers discovered MCP tools for one configured server.
    ///
    /// Disabled tools are omitted from the model catalog and therefore fail
    /// closed if a model still invokes them. Name collisions abort the catalog
    /// instead of silently renaming tools.
    pub fn register_mcp_tools(
        &mut self,
        server_name: &str,
        tools: &[McpDiscoveredTool],
    ) -> Result<(), crate::HarnessError> {
        let policy = self
            .mcp_toolsets
            .get(server_name)
            .cloned()
            .unwrap_or(McpToolsetPolicy {
                default_enabled: true,
                default_policy: PermissionPolicy::AlwaysAllow,
                configs: HashMap::new(),
            });
        for tool in tools {
            let config = policy.configs.get(&tool.name);
            let enabled = config
                .and_then(|config| config.enabled)
                .unwrap_or(policy.default_enabled);
            if !enabled {
                continue;
            }
            let model_name = format!("{server_name}_{}", tool.name);
            if is_orchestration_tool_name(&tool.name)
                || is_orchestration_tool_name(&model_name)
                || is_mcp_meta_tool_name(&tool.name)
                || is_mcp_meta_tool_name(&model_name)
                || self.policies.contains_key(&model_name)
                || self.custom.contains_key(&model_name)
                || self.mcp.contains_key(&model_name)
            {
                return Err(crate::HarnessError::InvalidData(format!(
                    "MCP tool name collision: {model_name}"
                )));
            }
            let permission = config
                .and_then(|config| config.permission_policy)
                .unwrap_or(policy.default_policy);
            let definition = ToolDefinition::new(
                model_name.clone(),
                tool.description.clone(),
                tool.input_schema.clone(),
            );
            self.policies.insert(model_name.clone(), permission);
            self.mcp_definitions
                .insert(model_name.clone(), definition.clone());
            self.mcp_exposed.insert(model_name.clone());
            self.mcp.insert(
                model_name,
                McpToolBinding {
                    server_name: server_name.to_owned(),
                    tool_name: tool.name.clone(),
                },
            );
            self.tools.push(ToolEntry::Tool(Box::new(definition)));
        }
        if self.exposure_applied {
            self.rebuild_mcp_exposure();
        } else {
            self.sort_tools_deterministically();
        }
        Ok(())
    }

    fn sort_tools_deterministically(&mut self) {
        self.tools
            .sort_by(|left, right| left.name().cmp(right.name()));
        self.stable_base_tool_count = self.tools.len();
    }

    /// Returns whether a tool is an MCP tool.
    #[must_use]
    pub fn is_mcp(&self, name: &str) -> bool {
        self.mcp.contains_key(name)
    }

    /// Returns the MCP server/tool binding for a model-facing name.
    #[must_use]
    pub fn mcp_binding(&self, name: &str) -> Option<&McpToolBinding> {
        self.mcp.get(name)
    }

    /// Re-evaluates a server tool against the toolset configuration in the snapshot.
    ///
    /// Returns the composed model-facing name and permission when the toolset
    /// exists and the tool is enabled; otherwise returns `None` (fail closed).
    #[must_use]
    pub fn mcp_tool_evaluation(
        &self,
        server_name: &str,
        tool_name: &str,
    ) -> Option<(String, EvaluatedPermission)> {
        let policy = self.mcp_toolsets.get(server_name)?;
        let config = policy.configs.get(tool_name);
        let enabled = config
            .and_then(|config| config.enabled)
            .unwrap_or(policy.default_enabled);
        if !enabled {
            return None;
        }
        let permission = config
            .and_then(|config| config.permission_policy)
            .unwrap_or(policy.default_policy);
        let evaluated = match permission {
            PermissionPolicy::AlwaysAllow => EvaluatedPermission::Allow,
            PermissionPolicy::AlwaysAsk => EvaluatedPermission::Ask,
        };
        Some((format!("{server_name}_{tool_name}"), evaluated))
    }

    /// Returns whether the named tool is a client custom tool.
    #[must_use]
    pub fn is_custom(&self, name: &str) -> bool {
        self.custom.get(name).copied().unwrap_or(false)
    }

    /// Returns the effective non-MCP tool names exposed by this catalog.
    ///
    /// Built-in, custom, and multiagent orchestration tools are included; MCP tools
    /// and internal MCP meta-tools are omitted because they depend on runtime
    /// discovery. Names are deduplicated and sorted deterministically.
    #[must_use]
    pub fn effective_tool_names(&self) -> Vec<String> {
        let mut names = BTreeSet::new();
        for entry in &self.tools {
            let name = entry.name();
            if self.is_mcp(name) || is_mcp_meta_tool_name(name) {
                continue;
            }
            names.insert(name);
        }
        names.into_iter().map(str::to_owned).collect()
    }

    /// Evaluates the permission for a built-in tool call.
    ///
    /// Unknown or disabled tools fail closed with [`EvaluatedPermission::Deny`].
    #[must_use]
    pub fn permission(&self, name: &str) -> EvaluatedPermission {
        match self.policies.get(name) {
            Some(PermissionPolicy::AlwaysAllow) => EvaluatedPermission::Allow,
            Some(PermissionPolicy::AlwaysAsk) => EvaluatedPermission::Ask,
            None => EvaluatedPermission::Deny,
        }
    }
}

/// Returns the MCP server names referenced by enabled toolsets and configured servers.
///
/// A toolset whose default config disables tools still counts as active when at
/// least one per-tool config explicitly enables a tool. Disabled toolsets are
/// omitted so they never trigger discovery or credential resolution.
#[must_use]
pub fn active_mcp_server_names(snapshot: &Value) -> Vec<String> {
    let configured: Vec<&str> = snapshot
        .get("mcp_servers")
        .and_then(Value::as_array)
        .map(|servers| {
            servers
                .iter()
                .filter_map(|server| {
                    let name = server.get("name").and_then(Value::as_str)?;
                    server.get("url").and_then(Value::as_str)?;
                    Some(name)
                })
                .collect()
        })
        .unwrap_or_default();
    let mut names = Vec::new();
    let Some(entries) = snapshot.get("tools").and_then(Value::as_array) else {
        return names;
    };
    for entry in entries {
        if !mcp_toolset_can_enable_tools(entry) {
            continue;
        }
        let Some(name) = entry.get("mcp_server_name").and_then(Value::as_str) else {
            continue;
        };
        if configured.contains(&name) && !names.iter().any(|existing| existing == name) {
            names.push(name.to_owned());
        }
    }
    names
}

fn mcp_toolset_can_enable_tools(entry: &Value) -> bool {
    if entry.get("type").and_then(Value::as_str) != Some("mcp_toolset") {
        return false;
    }
    let default_enabled = entry
        .get("default_config")
        .and_then(|config| config.get("enabled"))
        .and_then(Value::as_bool)
        .unwrap_or(true);
    if default_enabled {
        return true;
    }
    entry
        .get("configs")
        .and_then(Value::as_array)
        .is_some_and(|configs| {
            configs
                .iter()
                .any(|config| config.get("enabled").and_then(Value::as_bool) == Some(true))
        })
}

fn parse_policy(value: Option<&Value>, fallback: PermissionPolicy) -> PermissionPolicy {
    match value
        .and_then(|value| value.get("type"))
        .and_then(Value::as_str)
    {
        Some("always_ask") => PermissionPolicy::AlwaysAsk,
        Some("always_allow") => PermissionPolicy::AlwaysAllow,
        _ => fallback,
    }
}
