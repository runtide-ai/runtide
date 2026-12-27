// SPDX-License-Identifier: Apache-2.0

//! Pure domain model, create/update merge engine, and snapshot codecs for
//! `multiagent_20261001` (ADR 0072).

mod merge;
mod parse;
mod snapshot;
mod tests;
mod tests_codecs;

use std::fmt;

use serde_json::{Value, json};

pub use self::merge::{
    MergedMultiagent, MergedSubagents, PredefinedSource, apply_create, apply_update,
};
pub use self::parse::{
    MultiagentPatch, PatchField, SubagentsPatch, parse_create, parse_update_patch,
};
pub use self::snapshot::{InlineAgentInput, build_inline_agent_snapshot};

/// Wire `multiagent.type` supported by Runtide.
pub const MULTIAGENT_TYPE_20261001: &str = "multiagent_20261001";
/// Maximum entries permitted in `subagents.predefined_agents`.
pub const MAX_PREDEFINED_AGENTS: usize = 20;
/// Maximum character length for a predefined agent identifier.
pub const MAX_AGENT_ID_CHARS: usize = 255;
/// Maximum character length for an inline agent display name.
pub const MAX_INLINE_NAME_CHARS: usize = 256;
/// Maximum character length for an inline agent description.
pub const MAX_INLINE_DESCRIPTION_CHARS: usize = 2048;
/// Maximum character length for an inline agent system prompt.
pub const MAX_INLINE_SYSTEM_CHARS: usize = 100_000;

/// Reserved orchestration tool listing available predefined agents and child threads.
pub const LIST_AGENTS_TOOL: &str = "list_agents";
/// Reserved orchestration tool sending a task or follow-up to a subagent.
pub const SEND_TO_AGENT_TOOL: &str = "send_to_agent";
/// Reserved orchestration tool spawning an ad-hoc inline subagent.
pub const SPAWN_INLINE_AGENT_TOOL: &str = "spawn_inline_agent";
/// All reserved server-internal orchestration tool names.
pub const RESERVED_ORCHESTRATION_TOOL_NAMES: [&str; 3] = [
    LIST_AGENTS_TOOL,
    SEND_TO_AGENT_TOOL,
    SPAWN_INLINE_AGENT_TOOL,
];

/// Reserved agent display name for future advisor consultations.
pub const RESERVED_ADVISOR_NAME: &str = "anthropic.advisor";

/// Returns whether `name` is one of the reserved multiagent orchestration tools.
#[must_use]
pub fn is_orchestration_tool_name(name: &str) -> bool {
    RESERVED_ORCHESTRATION_TOOL_NAMES.contains(&name)
}

/// Validation or codec failure for `multiagent_20261001` configurations and snapshots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultiagentError {
    message: String,
}

impl MultiagentError {
    /// Creates a new domain error with a user-facing message.
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    /// Returns the error message.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for MultiagentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for MultiagentError {}

/// Wire state object that currently accepts only `{"type": "disabled"}` with no extra keys.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DisabledOnly;

impl DisabledOnly {
    /// Serializes to `{"type": "disabled"}`.
    #[must_use]
    pub fn to_json(self) -> Value {
        json!({ "type": "disabled" })
    }
}

/// Serializes an `inline_agents` toggle to its canonical wire object.
#[must_use]
pub fn inline_agents_to_json(enabled: bool) -> Value {
    json!({ "type": if enabled { "enabled" } else { "disabled" } })
}

/// Unresolved predefined agent reference accepted in create/update requests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PredefinedAgentInput {
    /// Agent id string or `{type:"agent", id, version?}` reference.
    Agent {
        /// Referenced agent id.
        id: String,
        /// Optional pinned version; `None` resolves to `latest_version`.
        version: Option<i32>,
    },
    /// Recursive `{type:"self"}` sentinel.
    SelfRef,
}

/// Version-pinned predefined agent reference persisted in `agent_versions.config.multiagent`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedAgentRef {
    /// Referenced agent id.
    pub id: String,
    /// Pinned positive agent version.
    pub version: i32,
}

/// Unresolved `subagents` configuration before database roster resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubagentsSpec {
    /// Subagents explicitly disabled.
    Disabled,
    /// Subagents enabled with inline toggle and unresolved predefined roster.
    Enabled {
        /// Whether ad-hoc inline subagents are enabled.
        inline_agents: bool,
        /// Predefined roster inputs (0-20; 1-20 when `inline_agents` is `false`).
        predefined_agents: Vec<PredefinedAgentInput>,
    },
}

/// Persisted `agent_versions.config.multiagent` representation (always normalized).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedAgentMultiagent {
    /// Resolved subagents configuration.
    pub subagents: ResolvedSubagents,
    /// Dynamic workflows (disabled in ADR 0072).
    pub workflows: DisabledOnly,
    /// Advisor consultations (disabled in ADR 0072).
    pub advisor: DisabledOnly,
}

/// Persisted `subagents` block with version-pinned predefined references.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedSubagents {
    /// Subagents explicitly disabled.
    Disabled,
    /// Subagents enabled with version-pinned predefined references.
    Enabled {
        /// Whether ad-hoc inline subagents are enabled.
        inline_agents: bool,
        /// Version-pinned predefined roster entries.
        predefined_agents: Vec<ResolvedAgentRef>,
    },
}

/// Session-materialized `sessions.agent_snapshot.multiagent` representation.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionMultiagent {
    /// Materialized subagents configuration.
    pub subagents: SessionSubagents,
    /// Dynamic workflows (disabled in ADR 0072).
    pub workflows: DisabledOnly,
    /// Advisor consultations (disabled in ADR 0072).
    pub advisor: DisabledOnly,
}

/// Materialized `subagents` block in a session snapshot.
#[derive(Debug, Clone, PartialEq)]
pub enum SessionSubagents {
    /// Subagents explicitly disabled.
    Disabled,
    /// Subagents enabled with full `SessionThreadAgent` definitions.
    Enabled {
        /// Whether ad-hoc inline subagents are enabled.
        inline_agents: bool,
        /// Full resolved `SessionThreadAgent` definitions.
        predefined_agents: Vec<SessionRosterMember>,
    },
}

/// One resolved member in a session snapshot's `subagents.predefined_agents` array.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionRosterMember {
    /// Pinned member agent id.
    pub id: String,
    /// Pinned member agent version.
    pub version: i32,
    /// Display name of the member agent.
    pub name: String,
    /// Optional non-empty description of the member agent.
    pub description: Option<String>,
    /// Full resolved `SessionThreadAgent` snapshot (without `multiagent`).
    pub snapshot: Value,
}

/// Discriminated union stored in `session_threads.agent_snapshot`.
#[derive(Debug, Clone, PartialEq)]
pub enum ThreadAgent {
    /// Saved agent snapshot (`type: "agent"`).
    Saved {
        /// Agent id.
        id: String,
        /// Agent version.
        version: i32,
        /// Agent display name.
        name: String,
        /// Full thread agent snapshot JSON.
        snapshot: Value,
    },
    /// Ad-hoc inline agent snapshot (`type: "inline"`, no `id` or `version`).
    Inline {
        /// Inline display name.
        name: String,
        /// Full inline thread agent snapshot JSON.
        snapshot: Value,
    },
}

impl SessionMultiagent {
    /// Returns whether `subagents` is enabled for this session.
    #[must_use]
    pub const fn subagents_enabled(&self) -> bool {
        matches!(self.subagents, SessionSubagents::Enabled { .. })
    }

    /// Returns whether ad-hoc inline subagents are enabled for this session.
    #[must_use]
    pub const fn inline_agents_enabled(&self) -> bool {
        matches!(
            self.subagents,
            SessionSubagents::Enabled {
                inline_agents: true,
                ..
            }
        )
    }

    /// Returns materialized predefined roster members (empty when disabled).
    #[must_use]
    pub fn predefined_agents(&self) -> &[SessionRosterMember] {
        match &self.subagents {
            SessionSubagents::Disabled => &[],
            SessionSubagents::Enabled {
                predefined_agents, ..
            } => predefined_agents.as_slice(),
        }
    }
}

impl ThreadAgent {
    /// Returns the display name of this thread agent.
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Saved { name, .. } | Self::Inline { name, .. } => name,
        }
    }

    /// Returns `"agent"` or `"inline"`.
    #[must_use]
    pub const fn kind_str(&self) -> &'static str {
        match self {
            Self::Saved { .. } => "agent",
            Self::Inline { .. } => "inline",
        }
    }

    /// Returns the saved agent id, or `None` for inline agents.
    #[must_use]
    pub fn agent_id(&self) -> Option<&str> {
        match self {
            Self::Saved { id, .. } => Some(id),
            Self::Inline { .. } => None,
        }
    }
}
