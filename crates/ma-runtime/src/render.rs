// SPDX-License-Identifier: Apache-2.0

//! JSON projections for stored resources matching the Anthropic wire shapes.

mod agent;

pub use agent::agent;

use ma_api::format_timestamp;
use ma_api::schedule::CronSchedule;
use ma_store::deployments::{DeploymentRow, DeploymentRunRow};
use ma_store::environments::EnvironmentRow;
use ma_store::files::FileRow;
use ma_store::identity::{ApiKeyRow, EnvironmentKeyRow, IssuedKey, WorkspaceRow};
use ma_store::memory::{MemoryRow, MemoryStoreRow, MemoryVersionRow};
use ma_store::sessions::{SessionEventRow, SessionResourceRow, SessionRow, SessionThreadRow};
use ma_store::skills::{SkillRow, SkillVersionRow};
use ma_store::vaults::{CredentialRow, VaultRow};
use ma_store::work::{EnvironmentWorkRow, WorkHeartbeat};
use serde_json::{Value, json};
use time::OffsetDateTime;

/// Renders an environment.
pub fn environment(row: &EnvironmentRow) -> Value {
    json!({
        "type": "environment",
        "id": row.id,
        "name": row.name,
        "description": row.description,
        "config": row.config,
        "metadata": row.metadata,
        "scope": row.scope,
        "created_at": format_timestamp(row.created_at),
        "updated_at": format_timestamp(row.updated_at),
        "archived_at": row.archived_at.map(format_timestamp),
    })
}

/// Renders file metadata.
pub fn file(row: &FileRow) -> Value {
    json!({
        "type": "file",
        "id": row.id,
        "filename": row.filename,
        "mime_type": row.mime_type,
        "size_bytes": row.size_bytes,
        "downloadable": row.downloadable,
        "created_at": format_timestamp(row.created_at),
    })
}

/// Renders a memory store.
pub fn memory_store(row: &MemoryStoreRow) -> Value {
    json!({
        "type": "memory_store",
        "id": row.id,
        "name": row.name,
        "description": row.description,
        "metadata": row.metadata,
        "created_at": format_timestamp(row.created_at),
        "updated_at": format_timestamp(row.updated_at),
        "archived_at": row.archived_at.map(format_timestamp),
    })
}

/// Renders a memory.
pub fn memory(row: &MemoryRow) -> Value {
    json!({
        "type": "memory",
        "id": row.id,
        "memory_store_id": row.memory_store_id,
        "path": row.path,
        "content": row.content,
        "content_size_bytes": row.content_size_bytes,
        "content_sha256": row.content_sha256,
        "memory_version_id": row.memory_version_id,
        "created_at": format_timestamp(row.created_at),
        "updated_at": format_timestamp(row.updated_at),
    })
}

/// Renders a memory version.
pub fn memory_version(row: &MemoryVersionRow) -> Value {
    let mut value = json!({
        "type": "memory_version",
        "id": row.id,
        "memory_store_id": row.memory_store_id,
        "memory_id": row.memory_id,
        "path": row.path,
        "operation": row.operation,
        "content": row.content,
        "content_size_bytes": row.content_size_bytes,
        "content_sha256": row.content_sha256,
        "created_at": format_timestamp(row.created_at),
        "redacted_at": row.redacted_at.map(format_timestamp),
    });
    if let Some(object) = value.as_object_mut() {
        if row.content.is_none() {
            object.insert("content".to_owned(), Value::Null);
        }
        if row.redacted_at.is_none() {
            object.remove("redacted_at");
        }
    }
    value
}

/// Renders a skill.
pub fn skill(row: &SkillRow) -> Value {
    json!({
        "type": "skill",
        "id": row.id,
        "display_title": row.display_title,
        "display_name": row.display_title,
        "latest_version": row.latest_version,
        "latest_version_id": row.latest_version,
        "source": row.source,
        "created_at": format_timestamp(row.created_at),
        "updated_at": format_timestamp(row.updated_at),
    })
}

/// Renders a skill version.
pub fn skill_version(row: &SkillVersionRow) -> Value {
    json!({
        "type": "skill_version",
        "id": row.id,
        "skill_id": row.skill_id,
        "version": row.version,
        "name": row.name,
        "description": row.description,
        "directory": row.directory,
        "created_at": format_timestamp(row.created_at),
    })
}

/// Renders a vault.
pub fn vault(row: &VaultRow) -> Value {
    json!({
        "type": "vault",
        "id": row.id,
        "display_name": row.display_name,
        "metadata": row.metadata,
        "created_at": format_timestamp(row.created_at),
        "updated_at": format_timestamp(row.updated_at),
        "archived_at": row.archived_at.map(format_timestamp),
    })
}

/// Renders a credential with only its non-secret auth projection.
pub fn credential(row: &CredentialRow) -> Value {
    let mut value = json!({
        "type": "vault_credential",
        "id": row.id,
        "vault_id": row.vault_id,
        "metadata": row.metadata,
        "auth": row.auth_public,
        "created_at": format_timestamp(row.created_at),
        "updated_at": format_timestamp(row.updated_at),
        "archived_at": row.archived_at.map(format_timestamp),
    });
    if let (Some(display_name), Some(object)) = (&row.display_name, value.as_object_mut()) {
        object.insert(
            "display_name".to_owned(),
            Value::String(display_name.clone()),
        );
    }
    value
}

/// Renders a session resource following the per-type wire union.
pub fn session_resource(row: &SessionResourceRow) -> Value {
    match row.kind.as_str() {
        "file" => json!({
            "type": "file",
            "id": row.id,
            "file_id": row.file_id,
            "mount_path": row.mount_path,
            "created_at": format_timestamp(row.created_at),
            "updated_at": format_timestamp(row.updated_at),
        }),
        "github_repository" => {
            let mut value = json!({
                "type": "github_repository",
                "id": row.id,
                "url": row.url,
                "mount_path": row.mount_path,
                "created_at": format_timestamp(row.created_at),
                "updated_at": format_timestamp(row.updated_at),
            });
            if let (Some(checkout), Some(object)) = (&row.checkout, value.as_object_mut()) {
                object.insert("checkout".to_owned(), checkout.clone());
            }
            value
        }
        _ => {
            let mut value = json!({
                "type": "memory_store",
                "memory_store_id": row.memory_store_id,
                "mount_path": row.mount_path,
            });
            if let Some(object) = value.as_object_mut() {
                if let Some(access) = &row.access {
                    object.insert("access".to_owned(), Value::String(access.clone()));
                }
                if let Some(name) = &row.name {
                    object.insert("name".to_owned(), Value::String(name.clone()));
                }
                if let Some(description) = &row.description {
                    object.insert("description".to_owned(), Value::String(description.clone()));
                }
                if let Some(instructions) = &row.instructions {
                    object.insert(
                        "instructions".to_owned(),
                        Value::String(instructions.clone()),
                    );
                }
            }
            value
        }
    }
}

/// Renders a session with its attached resources.
pub fn session(row: &SessionRow, resources: &[SessionResourceRow]) -> Value {
    session_at(row, resources, OffsetDateTime::now_utc())
}

/// Renders a session at an explicit clock, applying the live running interval.
pub fn session_at(
    row: &SessionRow,
    resources: &[SessionResourceRow],
    now: OffsetDateTime,
) -> Value {
    let end = row.archived_at.unwrap_or(now);
    let elapsed = (end - row.created_at).as_seconds_f64().max(0.0);
    let active_end = row.archived_at.map_or(now, |archived| now.min(archived));
    let live = row
        .active_since
        .filter(|_| row.status == ma_domain::SessionStatus::Running.as_str());
    let live = live.map_or(0.0, |since| (active_end - since).as_seconds_f64().max(0.0));
    let mut agent = row.agent_snapshot.clone();
    if let Some(object) = agent.as_object_mut() {
        object
            .entry("execution_identity".to_owned())
            .or_insert_with(|| json!({"type": "service_account"}));
    }
    json!({
        "type": "session",
        "id": row.id,
        "status": row.status,
        "created_at": format_timestamp(row.created_at),
        "updated_at": format_timestamp(row.updated_at),
        "environment_id": row.environment_id,
        "deployment_id": row.deployment_id,
        "title": row.title,
        "metadata": row.metadata,
        "agent": agent,
        "async_tools": {"type": "disabled"},
        "resources": resources.iter().map(session_resource).collect::<Vec<_>>(),
        "vault_ids": row.vault_ids,
        "outcome_evaluations": row.outcome_evaluations,
        "usage": row.usage,
        "stats": {
            "duration_seconds": elapsed,
            "active_seconds": (row.active_seconds + live).max(0.0),
        },
        "archived_at": row.archived_at.map(format_timestamp),
    })
}

/// Renders a deployment with computed schedule timestamps.
pub fn deployment(row: &DeploymentRow) -> Value {
    let schedule = match (&row.schedule_expression, &row.schedule_timezone) {
        (Some(expression), Some(timezone)) => {
            let upcoming = if row.archived_at.is_some() || row.status == "paused" {
                Vec::new()
            } else {
                CronSchedule::parse(expression, timezone)
                    .map(|schedule| schedule.next_runs(OffsetDateTime::now_utc(), 5))
                    .unwrap_or_default()
                    .into_iter()
                    .map(format_timestamp)
                    .collect::<Vec<_>>()
            };
            Some(json!({
                "type": "cron",
                "expression": expression,
                "timezone": timezone,
                "last_run_at": row.schedule_last_run_at.map(format_timestamp),
                "upcoming_runs_at": upcoming,
            }))
        }
        _ => None,
    };
    let (status, paused_reason) = if row.archived_at.is_some() {
        ("active", Value::Null)
    } else {
        (
            row.status.as_str(),
            row.paused_reason.clone().unwrap_or(Value::Null),
        )
    };
    json!({
        "type": "deployment",
        "id": row.id,
        "name": row.name,
        "description": row.description,
        "agent": {
            "type": "agent",
            "id": row.agent_id,
            "version": row.agent_version,
        },
        "environment_id": row.environment_id,
        "vault_ids": row.vault_ids,
        "async_tools": {"type": "disabled"},
        "initial_events": row.initial_events,
        "resources": row.resources,
        "metadata": row.metadata,
        "schedule": schedule,
        "status": status,
        "paused_reason": paused_reason,
        "created_at": format_timestamp(row.created_at),
        "updated_at": format_timestamp(row.updated_at),
        "archived_at": row.archived_at.map(format_timestamp),
    })
}

/// Renders a deployment run using the current wall clock for pending-run staleness.
pub fn deployment_run(row: &DeploymentRunRow) -> Value {
    deployment_run_at(row, OffsetDateTime::now_utc())
}

/// Renders a deployment run, treating a pending run younger than the stale threshold as
/// non-terminal and an older pending run as `unknown_error`.
pub fn deployment_run_at(row: &DeploymentRunRow, now: OffsetDateTime) -> Value {
    let trigger_context = if row.trigger_type == "schedule" {
        json!({
            "type": "schedule",
            "scheduled_at": row.scheduled_at.map(format_timestamp),
        })
    } else {
        json!({ "type": "manual" })
    };
    let stale_before =
        now - time::Duration::seconds(crate::deployment_scheduler::STALE_DEPLOYMENT_RUN_SECONDS);
    let error = match (&row.error, &row.session_id) {
        (Some(error), _) => error.clone(),
        (None, Some(_)) => Value::Null,
        (None, None) if row.created_at > stale_before => Value::Null,
        (None, None) => json!({
            "type": "unknown_error",
            "message": "deployment run did not complete",
        }),
    };
    json!({
        "type": "deployment_run",
        "id": row.id,
        "deployment_id": row.deployment_id,
        "trigger_context": trigger_context,
        "session_id": row.session_id,
        "error": error,
        "agent": {
            "type": "agent",
            "id": row.agent_id,
            "version": row.agent_version,
        },
        "created_at": format_timestamp(row.created_at),
    })
}

/// Renders a session thread.
pub fn session_thread(row: &SessionThreadRow) -> Value {
    let mut agent = row.agent_snapshot.clone();
    if let Some(object) = agent.as_object_mut() {
        object.remove("multiagent");
    }
    json!({
        "type": "session_thread",
        "id": row.id,
        "session_id": row.session_id,
        "status": row.status,
        "agent": agent,
        "parent_thread_id": row.parent_thread_id,
        "workflow_run_id": row.workflow_run_id,
        "created_at": format_timestamp(row.created_at),
        "updated_at": format_timestamp(row.updated_at),
        "archived_at": row.archived_at.map(format_timestamp),
        "usage": row.usage,
        "stats": row.stats,
    })
}

/// Renders a session event from its stored wire payload.
pub fn session_event(row: &SessionEventRow) -> Value {
    if row.event_type == ma_harness::events::THREAD_CONTEXT_COMPACTED_EVENT_TYPE {
        return ma_harness::events::public_event_payload(&row.event_type, &row.data);
    }
    row.data.clone()
}

/// Renders a workspace.
pub fn workspace(row: &WorkspaceRow) -> Value {
    json!({
        "type": "workspace",
        "id": row.id,
        "name": row.name,
        "created_at": format_timestamp(row.created_at),
        "archived_at": row.archived_at.map(format_timestamp),
    })
}

/// Renders a workspace API key without secret material.
pub fn api_key(row: &ApiKeyRow) -> Value {
    json!({
        "type": "api_key",
        "id": row.id,
        "key_prefix": row.key_prefix,
        "scopes": row.scopes,
        "created_at": format_timestamp(row.created_at),
        "revoked_at": row.revoked_at.map(format_timestamp),
    })
}

/// Renders a newly issued workspace API key once.
pub fn issued_api_key(workspace_id: &str, issued: &IssuedKey) -> Value {
    json!({
        "type": "api_key",
        "id": issued.id,
        "workspace_id": workspace_id,
        "key": issued.key,
        "key_prefix": issued.prefix,
        "scopes": issued.scopes.iter().map(|scope| scope.as_str()).collect::<Vec<_>>(),
    })
}

/// Renders an environment service key without secret material.
pub fn environment_key(row: &EnvironmentKeyRow) -> Value {
    json!({
        "type": "environment_key",
        "id": row.id,
        "workspace_id": row.workspace_id,
        "environment_id": row.environment_id,
        "key_prefix": row.key_prefix,
        "scopes": ["environment_work"],
        "created_at": format_timestamp(row.created_at),
        "revoked_at": row.revoked_at.map(format_timestamp),
    })
}

/// Renders a newly issued environment service key once.
pub fn issued_environment_key(
    workspace_id: &str,
    environment_id: &str,
    issued: &IssuedKey,
) -> Value {
    json!({
        "type": "environment_key",
        "id": issued.id,
        "workspace_id": workspace_id,
        "environment_id": environment_id,
        "key": issued.key,
        "key_prefix": issued.prefix,
        "scopes": issued.scopes.iter().map(|scope| scope.as_str()).collect::<Vec<_>>(),
    })
}

/// Renders a work item; `secret` is only present on poll responses.
pub fn work(row: &EnvironmentWorkRow, secret: Option<&str>) -> Value {
    json!({
        "type": "work",
        "id": row.id,
        "environment_id": row.environment_id,
        "state": row.state,
        "data": {"type": row.data_type, "id": row.data_id},
        "metadata": row.metadata,
        "secret": secret,
        "created_at": format_timestamp(row.created_at),
        "acknowledged_at": row.acknowledged_at.map(format_timestamp),
        "started_at": row.started_at.map(format_timestamp),
        "latest_heartbeat_at": row.latest_heartbeat_at.map(format_timestamp),
        "stop_requested_at": row.stop_requested_at.map(format_timestamp),
        "stopped_at": row.stopped_at.map(format_timestamp),
    })
}

/// Renders a heartbeat response.
pub fn work_heartbeat(heartbeat: &WorkHeartbeat) -> Value {
    json!({
        "type": "work_heartbeat",
        "last_heartbeat": format_timestamp(heartbeat.last_heartbeat),
        "lease_extended": heartbeat.lease_extended,
        "state": heartbeat.state,
        "ttl_seconds": heartbeat.ttl_seconds,
    })
}
