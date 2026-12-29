// SPDX-License-Identifier: Apache-2.0

//! Deployment rows, readiness failure classification, input/filter structs, and
//! write-only secret input types.

use std::fmt;

use serde_json::{Map, Value};
use sqlx::FromRow;
use time::OffsetDateTime;

/// Stored deployment.
#[derive(Debug, Clone, FromRow)]
pub struct DeploymentRow {
    /// Deployment identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Display name.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Pinned agent ID.
    pub agent_id: String,
    /// Pinned agent version.
    pub agent_version: i32,
    /// Environment ID.
    pub environment_id: String,
    /// Vault IDs.
    pub vault_ids: Vec<String>,
    /// Configured initial events (wire params).
    pub initial_events: Value,
    /// Public resource configurations (write-only tokens removed).
    pub resources: Value,
    /// Metadata map.
    pub metadata: Value,
    /// Cron expression, if scheduled.
    pub schedule_expression: Option<String>,
    /// IANA timezone, if scheduled.
    pub schedule_timezone: Option<String>,
    /// Most recent scheduled run start time.
    pub schedule_last_run_at: Option<OffsetDateTime>,
    /// Anchor after which the current schedule began.
    pub schedule_anchor_at: Option<OffsetDateTime>,
    /// Stored lifecycle status (`active` or `paused`).
    pub status: String,
    /// Pause reason JSON when paused.
    pub paused_reason: Option<Value>,
    /// Optimistic revision.
    pub revision: i64,
    /// Archive timestamp.
    pub archived_at: Option<OffsetDateTime>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
    /// Owner subject type copied to run sessions, or `None` for owner-null.
    pub owner_subject_type: Option<String>,
    /// Owner subject id copied to run sessions, or `None` for owner-null.
    pub owner_subject_id: Option<String>,
    /// Recorded creator copied to run sessions.
    pub created_by_principal_id: Option<String>,
}

/// Stored deployment run.
#[derive(Debug, Clone, FromRow)]
pub struct DeploymentRunRow {
    /// Run identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Deployment identifier.
    pub deployment_id: String,
    /// Agent ID snapshot.
    pub agent_id: String,
    /// Agent version snapshot.
    pub agent_version: i32,
    /// Trigger type: `manual` or `schedule`.
    pub trigger_type: String,
    /// Scheduled occurrence instant for scheduled runs.
    pub scheduled_at: Option<OffsetDateTime>,
    /// Created session ID on success.
    pub session_id: Option<String>,
    /// Run error JSON on failure.
    pub error: Option<Value>,
    /// Optimistic revision (1 pending, 2 committed).
    pub revision: i64,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Failure classification for deployment readiness and session creation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeploymentErrorType {
    /// Environment archived.
    EnvironmentArchived,
    /// Agent missing or archived.
    AgentArchived,
    /// Environment missing.
    EnvironmentNotFound,
    /// Vault missing.
    VaultNotFound,
    /// Vault archived.
    VaultArchived,
    /// File missing.
    FileNotFound,
    /// Memory store missing or archived.
    MemoryStoreArchived,
    /// Skill missing.
    SkillNotFound,
    /// Resource or credential missing.
    SessionResourceNotFound,
    /// Workspace archived.
    WorkspaceArchived,
    /// Organization disabled.
    OrganizationDisabled,
    /// Session rate limited.
    SessionRateLimited,
    /// Session creation rejected.
    SessionCreationRejected,
    /// Session creation hit a transient infrastructure error.
    SessionCreationTransient,
    /// Unknown failure.
    Unknown,
    /// Self-hosted resources unsupported.
    SelfHostedResourcesUnsupported,
    /// MCP egress blocked.
    McpEgressBlocked,
}

impl DeploymentErrorType {
    /// Wire error type string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::EnvironmentArchived => "environment_archived_error",
            Self::AgentArchived => "agent_archived_error",
            Self::EnvironmentNotFound => "environment_not_found_error",
            Self::VaultNotFound => "vault_not_found_error",
            Self::VaultArchived => "vault_archived_error",
            Self::FileNotFound => "file_not_found_error",
            Self::MemoryStoreArchived => "memory_store_archived_error",
            Self::SkillNotFound => "skill_not_found_error",
            Self::SessionResourceNotFound => "session_resource_not_found_error",
            Self::WorkspaceArchived => "workspace_archived_error",
            Self::OrganizationDisabled => "organization_disabled_error",
            Self::SessionRateLimited => "session_rate_limited_error",
            Self::SessionCreationRejected => "session_creation_rejected_error",
            Self::SessionCreationTransient => "session_creation_transient_error",
            Self::Unknown => "unknown_error",
            Self::SelfHostedResourcesUnsupported => "self_hosted_resources_unsupported_error",
            Self::McpEgressBlocked => "mcp_egress_blocked_error",
        }
    }
}

/// Write-only deployment resource secret input.
#[derive(Clone)]
pub struct DeploymentResourceSecretInput {
    /// Resource index in the deployment resource array.
    pub resource_index: i32,
    /// GitHub authorization token.
    pub token: String,
}

impl fmt::Debug for DeploymentResourceSecretInput {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DeploymentResourceSecretInput")
            .field("resource_index", &self.resource_index)
            .field("token", &"<redacted>")
            .finish()
    }
}

/// Inputs for creating a deployment.
#[derive(Debug, Clone)]
pub struct NewDeployment {
    /// Display name.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Resolved agent ID.
    pub agent_id: String,
    /// Resolved agent version.
    pub agent_version: i32,
    /// Environment ID.
    pub environment_id: String,
    /// Vault IDs.
    pub vault_ids: Vec<String>,
    /// Initial events array.
    pub initial_events: Value,
    /// Public resource configurations.
    pub resources: Value,
    /// Metadata map.
    pub metadata: Value,
    /// Optional cron schedule `(expression, timezone)`.
    pub schedule: Option<(String, String)>,
    /// Write-only GitHub tokens keyed by resource index.
    pub resource_secrets: Vec<DeploymentResourceSecretInput>,
}

/// Deployment update patch. Omitted fields preserve stored values; nested
/// `Option` distinguishes explicit clears/null replacements.
#[derive(Debug, Clone, Default)]
pub struct DeploymentUpdate {
    /// New name.
    pub name: Option<String>,
    /// Description replacement (`Some(None)` clears).
    pub description: Option<Option<String>>,
    /// Resolved agent `(id, version)`.
    pub agent: Option<(String, i32)>,
    /// Environment ID.
    pub environment_id: Option<String>,
    /// Full vault ID replacement.
    pub vault_ids: Option<Vec<String>>,
    /// Full initial events replacement.
    pub initial_events: Option<Value>,
    /// Full resources replacement with secrets.
    pub resources: Option<(Value, Vec<DeploymentResourceSecretInput>)>,
    /// Metadata patch (`Some(None)` clears all).
    pub metadata: Option<Option<Map<String, Value>>>,
    /// Full schedule replacement (`Some(None)` clears).
    pub schedule: Option<Option<(String, String)>>,
}

/// Deployment list filters.
#[derive(Debug, Clone, Default)]
pub struct DeploymentListFilters {
    /// Include archived deployments.
    pub include_archived: bool,
    /// Filter by pinned agent ID.
    pub agent_id: Option<String>,
    /// Filter by stored lifecycle status.
    pub status: Option<String>,
    /// Created at or after.
    pub created_gte: Option<OffsetDateTime>,
    /// Created at or before.
    pub created_lte: Option<OffsetDateTime>,
    /// Composite cursor timestamp.
    pub after_created_at: Option<OffsetDateTime>,
    /// Composite cursor deployment ID.
    pub after_id: Option<String>,
}

/// Deployment run list filters.
#[derive(Debug, Clone, Default)]
pub struct DeploymentRunListFilters {
    /// Filter by deployment ID.
    pub deployment_id: Option<String>,
    /// Filter by trigger type.
    pub trigger_type: Option<String>,
    /// Filter by presence of an error.
    pub has_error: Option<bool>,
    /// Created at or after.
    pub created_gte: Option<OffsetDateTime>,
    /// Created strictly after.
    pub created_gt: Option<OffsetDateTime>,
    /// Created at or before.
    pub created_lte: Option<OffsetDateTime>,
    /// Created strictly before.
    pub created_lt: Option<OffsetDateTime>,
    /// Composite cursor timestamp.
    pub after_created_at: Option<OffsetDateTime>,
    /// Composite cursor run ID.
    pub after_id: Option<String>,
}
