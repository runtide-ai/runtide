// SPDX-License-Identifier: Apache-2.0

//! Sessions, append-only events, threads, and attached resources.

use std::collections::HashSet;

use serde_json::{Map, Value};
use sqlx::{FromRow, Postgres, Transaction};
use time::OffsetDateTime;

use crate::StoreError;

mod events;
mod lifecycle;
mod resources;
mod threads;

pub(crate) const SESSION_COLUMNS: &str = "id, workspace_id, environment_id, deployment_id, agent_id, \
    agent_version, agent_snapshot, title, metadata, status, stop_reason, vault_ids, \
    outcome_evaluations, usage, revision, archived_at, created_at, updated_at, harness_id, \
    harness_version";
const THREAD_COLUMNS: &str = "id, workspace_id, session_id, parent_thread_id, status, \
    agent_snapshot, usage, stats, archived_at, created_at, updated_at, harness_id, harness_version";
const EVENT_COLUMNS: &str = "workspace_id, session_id, seq, id, thread_id, type AS event_type, \
    data, created_at";
const RESOURCE_COLUMNS: &str = "id, workspace_id, session_id, type, file_id, memory_store_id, \
    mount_path, access, name, description, instructions, url, checkout, token_nonce, \
    token_ciphertext, token_dek_version, created_at, updated_at";

/// Stored session.
#[derive(Debug, Clone, FromRow)]
pub struct SessionRow {
    /// Session ID.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Environment ID.
    pub environment_id: String,
    /// Deployment that created the session, if any.
    pub deployment_id: Option<String>,
    /// Agent ID pinned at creation.
    pub agent_id: String,
    /// Agent version pinned at creation.
    pub agent_version: i32,
    /// Resolved agent snapshot.
    pub agent_snapshot: Value,
    /// Optional title.
    pub title: Option<String>,
    /// Metadata map.
    pub metadata: Value,
    /// Lifecycle status.
    pub status: String,
    /// Current idle stop reason.
    pub stop_reason: Option<Value>,
    /// Attached vault IDs.
    pub vault_ids: Vec<String>,
    /// Outcome evaluations.
    pub outcome_evaluations: Value,
    /// Cumulative usage.
    pub usage: Value,
    /// Optimistic revision.
    pub revision: i64,
    /// Archive timestamp.
    pub archived_at: Option<OffsetDateTime>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
    /// Harness implementation pinned at creation.
    pub harness_id: String,
    /// Harness protocol version pinned at creation.
    pub harness_version: i32,
}

/// Stored session thread.
#[derive(Debug, Clone, FromRow)]
pub struct SessionThreadRow {
    /// Thread ID.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Owning session.
    pub session_id: String,
    /// Parent thread for child threads; null for primary.
    pub parent_thread_id: Option<String>,
    /// Thread status.
    pub status: String,
    /// Resolved agent snapshot.
    pub agent_snapshot: Value,
    /// Token usage snapshot.
    pub usage: Option<Value>,
    /// Timing stats snapshot.
    pub stats: Option<Value>,
    /// Archive timestamp.
    pub archived_at: Option<OffsetDateTime>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
    /// Harness implementation pinned at creation.
    pub harness_id: String,
    /// Harness protocol version pinned at creation.
    pub harness_version: i32,
}

/// Stored session event.
#[derive(Debug, Clone, FromRow)]
pub struct SessionEventRow {
    /// Owning workspace.
    pub workspace_id: String,
    /// Owning session.
    pub session_id: String,
    /// Per-session monotonic sequence.
    pub seq: i64,
    /// Event ID.
    pub id: String,
    /// Thread association for filtering.
    pub thread_id: Option<String>,
    /// Event type.
    pub event_type: String,
    /// Wire event JSON.
    pub data: Value,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
}

/// Stored session resource.
#[derive(Debug, Clone, FromRow)]
pub struct SessionResourceRow {
    /// Resource ID.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Owning session.
    pub session_id: String,
    /// Resource type.
    #[sqlx(rename = "type")]
    pub kind: String,
    /// File ID.
    pub file_id: Option<String>,
    /// Memory store ID.
    pub memory_store_id: Option<String>,
    /// Mount path.
    pub mount_path: String,
    /// Memory store access mode.
    pub access: Option<String>,
    /// Snapshotted memory store name.
    pub name: Option<String>,
    /// Snapshotted memory store description.
    pub description: Option<String>,
    /// Memory store instructions.
    pub instructions: Option<String>,
    /// GitHub repository URL.
    pub url: Option<String>,
    /// Repository checkout.
    pub checkout: Option<Value>,
    /// Encrypted token nonce.
    pub token_nonce: Option<Vec<u8>>,
    /// Encrypted token ciphertext.
    pub token_ciphertext: Option<Vec<u8>>,
    /// Workspace DEK version used to seal `token_ciphertext`.
    pub token_dek_version: i32,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Agent selection for a new session.
#[derive(Debug, Clone)]
pub struct AgentSelection {
    /// Agent ID.
    pub id: String,
    /// Explicit version or latest.
    pub version: Option<i32>,
    /// Optional override patch.
    pub overrides: Option<Value>,
}

/// Session resource input before dependency resolution and encryption.
#[derive(Debug, Clone, Default)]
pub struct SessionResourceInput {
    /// Resource type.
    pub kind: String,
    /// File ID.
    pub file_id: Option<String>,
    /// Requested mount path.
    pub mount_path: Option<String>,
    /// Memory store ID.
    pub memory_store_id: Option<String>,
    /// Memory store access.
    pub access: Option<String>,
    /// Memory store instructions.
    pub instructions: Option<String>,
    /// GitHub repository URL.
    pub url: Option<String>,
    /// GitHub token.
    pub authorization_token: Option<String>,
    /// Repository checkout.
    pub checkout: Option<Value>,
}

/// Event ready to append, with its canonical wire payload.
#[derive(Debug, Clone)]
pub struct NewSessionEvent {
    /// Event ID.
    pub id: String,
    /// Event type.
    pub event_type: String,
    /// Wire payload including id/processed_at/type.
    pub payload: Value,
    /// Explicit thread association, or default primary thread.
    pub thread_id: Option<String>,
    /// Outcome evaluation to append for `user.define_outcome`.
    pub outcome: Option<Value>,
}

/// Inputs for creating a session atomically with its primary thread.
#[derive(Debug, Clone)]
pub struct NewSession {
    /// Session ID.
    pub id: String,
    /// Primary thread ID.
    pub primary_thread_id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Agent selection.
    pub agent: AgentSelection,
    /// Environment ID.
    pub environment_id: String,
    /// Deployment that created the session, if any.
    pub deployment_id: Option<String>,
    /// Optional title.
    pub title: Option<String>,
    /// Metadata.
    pub metadata: Value,
    /// Vault IDs.
    pub vault_ids: Vec<String>,
    /// Initial resources.
    pub resources: Vec<SessionResourceInput>,
    /// Initial events.
    pub initial_events: Vec<NewSessionEvent>,
}

/// Session update patch.
#[derive(Debug, Clone, Default)]
pub struct SessionUpdate {
    /// Title update.
    pub title: Option<Option<String>>,
    /// Metadata patch or clear.
    pub metadata: Option<Option<Map<String, Value>>>,
    /// Replacement tools list.
    pub tools: Option<Vec<Value>>,
    /// Replacement MCP servers list.
    pub mcp_servers: Option<Vec<Value>>,
}

/// Filters for listing sessions.
#[derive(Debug, Clone, Default)]
pub struct SessionFilters {
    /// Include archived sessions.
    pub include_archived: bool,
    /// Filter by pinned agent.
    pub agent_id: Option<String>,
    /// Filter by pinned agent version.
    pub agent_version: Option<i32>,
    /// Filter by creating deployment.
    pub deployment_id: Option<String>,
    /// Filter by attached memory store.
    pub memory_store_id: Option<String>,
    /// Filter by statuses.
    pub statuses: Vec<String>,
    /// Created at >=.
    pub created_gte: Option<OffsetDateTime>,
    /// Created at >.
    pub created_gt: Option<OffsetDateTime>,
    /// Created at <=.
    pub created_lte: Option<OffsetDateTime>,
    /// Created at <.
    pub created_lt: Option<OffsetDateTime>,
    /// `asc` or `desc`.
    pub order: String,
    /// Cursor ID.
    pub after_id: Option<String>,
}

pub(super) fn parse_domain_status(value: &str) -> Result<ma_domain::SessionStatus, StoreError> {
    match value {
        "rescheduling" => Ok(ma_domain::SessionStatus::Rescheduling),
        "running" => Ok(ma_domain::SessionStatus::Running),
        "idle" => Ok(ma_domain::SessionStatus::Idle),
        "terminated" => Ok(ma_domain::SessionStatus::Terminated),
        other => Err(StoreError::Invalid(format!(
            "unknown session status {other:?}"
        ))),
    }
}

pub(super) fn now_rfc3339() -> String {
    OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_owned())
}

pub(super) fn slugify(value: &str) -> String {
    let mut out = String::new();
    for ch in value.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' || ch == '.' {
            out.push(ch.to_ascii_lowercase());
        } else if ch.is_whitespace() && !out.ends_with('-') {
            out.push('-');
        }
    }
    // Trim dot and hyphen separators so generated path segments are never
    // dot-only, trailing-dot, or empty traversal-like names.
    let trimmed = out.trim_matches(|ch| ch == '-' || ch == '.');
    if trimmed.is_empty() {
        "store".to_owned()
    } else {
        trimmed.to_owned()
    }
}

pub(super) fn repo_name(url: &str) -> String {
    let trimmed = url.trim_end_matches('/');
    let last = trimmed.rsplit('/').next().unwrap_or("repo");
    let name = last.strip_suffix(".git").unwrap_or(last);
    slugify(name)
}

/// Validates a resource mount path with the same rules as the API boundary.
pub(super) fn validate_mount_path(mount_path: &str) -> Result<(), StoreError> {
    if mount_path.is_empty() || mount_path.chars().count() > 4096 {
        return Err(StoreError::Invalid(
            "mount_path must be 1-4096 characters".to_owned(),
        ));
    }
    if mount_path == "/"
        || !mount_path.starts_with('/')
        || mount_path.ends_with('/')
        || mount_path.contains('\0')
        || mount_path
            .split('/')
            .skip(1)
            .any(|segment| segment.is_empty() || segment.ends_with('.'))
    {
        return Err(StoreError::Invalid(
            "mount_path must be an absolute non-root path without empty, traversal, or trailing-dot segments"
                .to_owned(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_agent_mcp_references(
    tools: &[Value],
    servers: &[Value],
) -> Result<(), String> {
    let server_names: HashSet<&str> = servers
        .iter()
        .filter_map(|server| server.get("name").and_then(Value::as_str))
        .collect();
    let mut referenced: HashSet<&str> = HashSet::new();
    for (index, tool) in tools.iter().enumerate() {
        if tool.get("type").and_then(Value::as_str) != Some("mcp_toolset") {
            continue;
        }
        let name = tool
            .get("mcp_server_name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !server_names.contains(name) {
            return Err(format!(
                "tools[{index}].mcp_server_name {name:?} does not match an mcp_servers entry"
            ));
        }
        referenced.insert(name);
    }
    for server in servers {
        if let Some(name) = server.get("name").and_then(Value::as_str)
            && !referenced.contains(name)
        {
            return Err(format!(
                "mcp server {name:?} must be referenced by an mcp_toolset in tools"
            ));
        }
    }
    Ok(())
}

pub(super) async fn ensure_session_work_idle(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    status: &str,
    message: &str,
) -> Result<(), StoreError> {
    if matches!(status, "running" | "rescheduling") {
        return Err(StoreError::Invalid(message.to_owned()));
    }
    let active_work: Option<String> = sqlx::query_scalar(
        "SELECT id FROM environment_work \
         WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2 \
           AND (state IN ('queued', 'starting', 'active') OR (state = 'stopping' AND (stop_requested_at IS NULL OR stop_requested_at + interval '300 seconds' > now()))) LIMIT 1",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_optional(&mut **tx)
    .await?;
    if active_work.is_some() {
        return Err(StoreError::Invalid(message.to_owned()));
    }
    Ok(())
}

pub(super) fn resource_id_for(_input: &SessionResourceInput) -> String {
    format!("sesrsc_{}", uuid::Uuid::now_v7().simple())
}

pub(super) fn normalize_mount_path(path: &str) -> String {
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        "/".to_owned()
    } else {
        trimmed.to_owned()
    }
}

pub(super) fn mount_paths_overlap(left: &str, right: &str) -> bool {
    let left = normalize_mount_path(left);
    let right = normalize_mount_path(right);
    if left == "/" || right == "/" {
        return true;
    }
    left == right
        || left
            .strip_prefix(&right)
            .is_some_and(|rest| rest.starts_with('/'))
        || right
            .strip_prefix(&left)
            .is_some_and(|rest| rest.starts_with('/'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slugify_sanitizes_dot_and_trailing_dot_segments() {
        for name in [".", "..", "...", "-.-", "foo.", "foo..", "..foo..", " -.- "] {
            let slug = slugify(name);
            assert!(!slug.is_empty(), "{name:?}");
            assert!(!slug.ends_with('.'), "{name:?} -> {slug:?}");
            assert!(validate_mount_path(&format!("/mnt/memory/{slug}")).is_ok());
            assert!(validate_mount_path(&format!("/workspace/{slug}")).is_ok());
        }
        assert_eq!(slugify("."), "store");
        assert_eq!(slugify(".."), "store");
        assert_eq!(slugify("foo."), "foo");
        assert_eq!(slugify("..foo.."), "foo");
        assert_eq!(slugify("User Preferences"), "user-preferences");
        assert_eq!(repo_name("https://github.com/acme/widgets.git"), "widgets");
        assert_eq!(repo_name("https://github.com/acme/..git"), "store");
    }

    #[test]
    fn mount_path_validation_rejects_non_absolute_and_bad_segments() {
        for valid in ["/workspace/repo", "/mnt/memory/store", "/a/b.c"] {
            assert!(validate_mount_path(valid).is_ok(), "{valid}");
        }
        for invalid in [
            "",
            "/",
            "relative/path",
            "/workspace/repo/",
            "/workspace//repo",
            "/workspace/./repo",
            "/workspace/../repo",
            "/workspace/..",
            "/workspace/.",
            "/workspace/repo.",
            "/workspace/repo\0x",
            "/a/...",
        ] {
            assert!(validate_mount_path(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn mcp_reference_validation_matches_merged_snapshot_rules() {
        let tools = vec![serde_json::json!({
            "type": "mcp_toolset",
            "mcp_server_name": "docs"
        })];
        let servers = vec![serde_json::json!({
            "type": "url",
            "name": "docs",
            "url": "https://mcp.example.com"
        })];
        assert!(validate_agent_mcp_references(&tools, &servers).is_ok());
        assert!(
            validate_agent_mcp_references(&tools, &[]).is_err(),
            "toolset naming an absent server must fail"
        );
        assert!(
            validate_agent_mcp_references(&[], &servers).is_err(),
            "unreferenced server must fail"
        );
    }
}
