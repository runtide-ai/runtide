// SPDX-License-Identifier: Apache-2.0

//! Read-only inputs supplied by the control plane for one driver step.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use crate::StoredEvent;
use crate::context::{AttemptState, MemoryStoreResource, SkillResource};
use crate::mcp_types::McpDiscoveredTool;
use crate::policy::McpExposurePlan;

/// Read-only inputs supplied by the control plane for a single driver turn step.
#[derive(Debug, Clone)]
pub struct DriverStepInput {
    /// Owning workspace id.
    pub workspace_id: String,
    /// Session id.
    pub session_id: String,
    /// Primary thread id.
    pub thread_id: String,
    /// Current session status (`idle`, `running`, `rescheduling`, ...).
    pub session_status: String,
    /// Whether the session is resuming from `idle(requires_action)`.
    ///
    /// Informational for drivers: the server already arbitrates pending
    /// interrupts in `begin_attempt`, so drivers must not use this flag to
    /// skip interrupt checks.
    pub idle_requires_action: bool,
    /// Frozen agent configuration snapshot (shared across steps).
    pub agent_snapshot: Arc<Value>,
    /// Committed canonical session events in sequence order (shared read-only slice).
    pub events: Arc<Vec<StoredEvent>>,
    /// Prior model attempt replay states keyed by `span.model_request_start` id.
    pub attempts: Arc<HashMap<String, AttemptState>>,
    /// Pre-discovered MCP tools keyed by server name (vault credentials stay in host).
    pub discovered_mcp: Arc<BTreeMap<String, Vec<McpDiscoveredTool>>>,
    /// Frozen per-thread MCP exposure plan (empty/default keeps eager legacy behavior).
    pub mcp_exposure: McpExposurePlan,
    /// Memory store resources attached to this session.
    pub memory_stores: Vec<MemoryStoreResource>,
    /// Skills declared for the thread's agent snapshot, resolved to metadata.
    pub skills: Vec<SkillResource>,
    /// Maximum model attempts permitted for one step.
    pub max_attempts: u32,
    /// Per-attempt execution timeout.
    pub step_timeout: Duration,
}
