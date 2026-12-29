// SPDX-License-Identifier: Apache-2.0

//! Shared deployment run execution used by manual triggers and the scheduler.

use std::collections::HashMap;

use ma_api::format_timestamp;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::run_error_json;
use ma_api::sessions::parse_deployment_initial_events;
use ma_store::StoreError;
use ma_store::attribution::{InheritedOwnership, ResourceAttribution};
use ma_store::deployments::{DeploymentErrorType, DeploymentRow, DeploymentRunRow};
use ma_store::kms::Kms;
use ma_store::sessions::{AgentSelection, NewSession, SessionResourceInput};
use serde_json::Value;
use time::OffsetDateTime;

use crate::event_materialization::{event_id_for, materialize_event};

mod finalize;
use self::finalize::{finalize_with_retry, map_session_error};

/// Audit actor recorded for scheduled deployment runs.
pub const SCHEDULER_ACTOR: &str = "deployment_scheduler";

/// Whether a fatal scheduled failure actually auto-paused the deployment.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AutoPauseStatus {
    /// Auto-pause was not attempted (manual run or non-fatal error).
    #[default]
    NotAttempted,
    /// The revision-guarded auto-pause update paused the deployment.
    Applied,
    /// The auto-pause update matched no row because the deployment changed concurrently.
    Conflict,
}

/// Result of executing one deployment run.
#[derive(Debug, Clone)]
pub struct DeploymentRunExecution {
    /// Finalized run row.
    pub run: DeploymentRunRow,
    /// Auto-pause outcome for fatal scheduled failures.
    pub auto_pause: AutoPauseStatus,
}

/// Executes a pending deployment run and finalizes its record.
///
/// Session creation failures are recorded on the run instead of returned as
/// errors. Scheduled faults that should stop future fires auto-pause the
/// deployment against its expected revision and report whether the update applied.
pub async fn execute_deployment_run(
    store: &ma_store::Store,
    kms: &dyn Kms,
    workspace_id: &str,
    deployment: &DeploymentRow,
    run: &DeploymentRunRow,
    actor: &str,
) -> Result<DeploymentRunExecution, StoreError> {
    if let Some(kind) = store
        .deployment_readiness_error(workspace_id, deployment)
        .await?
    {
        let message = format!(
            "Deployment {} could not create a session: {}",
            deployment.id,
            kind.as_str()
        );
        return finish_failed_run(store, workspace_id, deployment, run, kind, message, actor).await;
    }
    let secrets = match store
        .load_deployment_resource_secrets(workspace_id, &deployment.id, kms)
        .await
    {
        Ok(secrets) => secrets,
        Err(error) => {
            let (kind, message) = map_session_error(error);
            return finish_failed_run(store, workspace_id, deployment, run, kind, message, actor)
                .await;
        }
    };
    let input = match build_session_input(workspace_id, deployment, &secrets) {
        Ok(input) => input,
        Err((kind, message)) => {
            return finish_failed_run(store, workspace_id, deployment, run, kind, message, actor)
                .await;
        }
    };
    let registry = ma_harness::registry::HarnessRegistry::new();
    // The run session belongs to the deployment: the scheduler or triggering actor
    // records the audit actor, while ownership and creator are inherited so the
    // background actor never owns what the run creates.
    let attribution = ResourceAttribution::inherited(
        actor,
        InheritedOwnership {
            owner_subject_type: deployment.owner_subject_type.clone(),
            owner_subject_id: deployment.owner_subject_id.clone(),
            created_by_principal_id: deployment.created_by_principal_id.clone(),
        },
    );
    match store
        .create_session_with_admission(
            &input,
            kms,
            attribution,
            |harness_id, harness_version, snapshot| {
                let driver = registry
                    .resolve(harness_id, harness_version)
                    .map_err(|error| error.to_string())?;
                driver
                    .descriptor()
                    .capabilities
                    .validate_session_execution(snapshot)
            },
        )
        .await
    {
        Ok(session) => {
            let run = finalize_with_retry(store, workspace_id, run, Some(session.id), None, actor)
                .await?;
            Ok(DeploymentRunExecution {
                run,
                auto_pause: AutoPauseStatus::NotAttempted,
            })
        }
        Err(error) => {
            let (kind, message) = map_session_error(error);
            finish_failed_run(store, workspace_id, deployment, run, kind, message, actor).await
        }
    }
}

async fn finish_failed_run(
    store: &ma_store::Store,
    workspace_id: &str,
    deployment: &DeploymentRow,
    run: &DeploymentRunRow,
    kind: DeploymentErrorType,
    message: String,
    actor: &str,
) -> Result<DeploymentRunExecution, StoreError> {
    let error = run_error_json(kind.as_str(), &message);
    let finalized = finalize_with_retry(store, workspace_id, run, None, Some(error), actor).await?;
    let auto_pause = if run.trigger_type == "schedule"
        && ma_api::resources::run_error_auto_pauses(kind.as_str())
    {
        let applied = store
            .auto_pause_deployment(
                workspace_id,
                &deployment.id,
                deployment.revision,
                kind.as_str(),
                actor,
            )
            .await?;
        if applied {
            AutoPauseStatus::Applied
        } else {
            tracing::warn!(
                deployment_id = %deployment.id,
                expected_revision = deployment.revision,
                error_type = kind.as_str(),
                "deployment auto-pause CAS missed; deployment changed concurrently"
            );
            AutoPauseStatus::Conflict
        }
    } else {
        AutoPauseStatus::NotAttempted
    };
    Ok(DeploymentRunExecution {
        run: finalized,
        auto_pause,
    })
}

fn build_session_input(
    workspace_id: &str,
    deployment: &DeploymentRow,
    secrets: &HashMap<i32, String>,
) -> Result<NewSession, (DeploymentErrorType, String)> {
    let parsed_events = parse_deployment_initial_events(
        deployment
            .initial_events
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or(&[]),
    )
    .map_err(|_| {
        (
            DeploymentErrorType::Unknown,
            "stored deployment initial events are invalid".to_owned(),
        )
    })?;
    let session_id = new_id(IdPrefix::Session);
    let accepted_at = format_timestamp(OffsetDateTime::now_utc());
    let initial_events = parsed_events
        .iter()
        .enumerate()
        .map(|(index, event)| {
            let id = event_id_for(event, workspace_id, &session_id, None, index);
            materialize_event(event, id, &accepted_at)
        })
        .collect();
    let resources_value = deployment
        .resources
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let mut resources = Vec::with_capacity(resources_value.len());
    for (index, resource) in resources_value.iter().enumerate() {
        let index_i32 = i32::try_from(index).unwrap_or(i32::MAX);
        let kind = resource
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let mut input = SessionResourceInput {
            kind: kind.to_owned(),
            ..SessionResourceInput::default()
        };
        match kind {
            "file" => {
                input.file_id = resource
                    .get("file_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                input.mount_path = resource
                    .get("mount_path")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
            }
            "memory_store" => {
                input.memory_store_id = resource
                    .get("memory_store_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                input.access = resource
                    .get("access")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                input.instructions = resource
                    .get("instructions")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
            }
            "github_repository" => {
                input.url = resource
                    .get("url")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                input.mount_path = resource
                    .get("mount_path")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                input.checkout = resource
                    .get("checkout")
                    .filter(|value| !value.is_null())
                    .cloned();
                let Some(token) = secrets.get(&index_i32) else {
                    return Err((
                        DeploymentErrorType::SessionResourceNotFound,
                        format!("Deployment resource {index} has no authorization token"),
                    ));
                };
                input.authorization_token = Some(token.clone());
            }
            _ => {
                return Err((
                    DeploymentErrorType::SessionResourceNotFound,
                    format!("Deployment resource {index} has an unsupported type"),
                ));
            }
        }
        resources.push(input);
    }
    Ok(NewSession {
        id: session_id,
        primary_thread_id: new_id(IdPrefix::Thread),
        workspace_id: workspace_id.to_owned(),
        agent: AgentSelection {
            id: deployment.agent_id.clone(),
            version: Some(deployment.agent_version),
            overrides: None,
        },
        environment_id: deployment.environment_id.clone(),
        deployment_id: Some(deployment.id.clone()),
        title: Some(deployment.name.clone()),
        metadata: deployment.metadata.clone(),
        vault_ids: deployment.vault_ids.clone(),
        resources,
        initial_events,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ma_store::StoreError;
    use ma_store::deployments::{DeploymentErrorType, DeploymentRow};
    use serde_json::json;

    fn deployment(events: Value, resources: Value) -> DeploymentRow {
        let now = OffsetDateTime::now_utc();
        DeploymentRow {
            id: "depl_test".to_owned(),
            workspace_id: "ws_test".to_owned(),
            name: "Test".to_owned(),
            description: None,
            agent_id: "agent_test".to_owned(),
            agent_version: 2,
            environment_id: "env_test".to_owned(),
            vault_ids: vec!["vault_test".to_owned()],
            initial_events: events,
            resources,
            metadata: json!({"team": "ops"}),
            schedule_expression: None,
            schedule_timezone: None,
            schedule_last_run_at: None,
            schedule_anchor_at: None,
            status: "active".to_owned(),
            paused_reason: None,
            revision: 1,
            archived_at: None,
            owner_subject_type: None,
            owner_subject_id: None,
            created_by_principal_id: None,
            created_at: now,
            updated_at: now,
        }
    }
    fn event() -> Value {
        json!([{
            "type": "user.message",
            "content": [{"type": "text", "text": "run"}]
        }])
    }
    #[test]
    fn maps_session_creation_errors_to_run_error_types() {
        for (error, expected) in [
            (
                StoreError::RateLimited("slow".to_owned()),
                "session_rate_limited_error",
            ),
            (StoreError::NotFound, "session_resource_not_found_error"),
            (
                StoreError::Invalid("bad".to_owned()),
                "session_creation_rejected_error",
            ),
            (
                StoreError::Conflict("changed".to_owned()),
                "session_creation_rejected_error",
            ),
            (StoreError::Forbidden("denied".to_owned()), "unknown_error"),
        ] {
            let (kind, message) = map_session_error(error);
            assert_eq!(kind.as_str(), expected);
            assert!(!message.is_empty());
        }
        assert_eq!(DeploymentErrorType::Unknown.as_str(), "unknown_error");
    }

    #[test]
    fn builds_session_input_for_all_resource_kinds_without_leaking_tokens() {
        let row = deployment(
            event(),
            json!([
                {"type": "file", "file_id": "file_1", "mount_path": "/workspace/a"},
                {"type": "memory_store", "memory_store_id": "mem_1", "access": "read_write", "instructions": "notes"},
                {"type": "github_repository", "url": "https://github.com/example/repo.git", "mount_path": "/workspace/repo", "checkout": {"type": "branch", "name": "main"}},
                {"type": "github_repository", "url": "https://github.com/example/other.git", "checkout": null}
            ]),
        );
        let secrets = HashMap::from([(2, "token-two".to_owned()), (3, "token-three".to_owned())]);
        let input = build_session_input("ws_test", &row, &secrets).expect("session input");
        assert_eq!(input.deployment_id.as_deref(), Some("depl_test"));
        assert_eq!(input.agent.id, "agent_test");
        assert_eq!(input.agent.version, Some(2));
        assert_eq!(input.resources.len(), 4);
        assert_eq!(input.resources[0].file_id.as_deref(), Some("file_1"));
        assert_eq!(input.resources[1].memory_store_id.as_deref(), Some("mem_1"));
        assert_eq!(input.resources[1].access.as_deref(), Some("read_write"));
        assert_eq!(input.resources[1].instructions.as_deref(), Some("notes"));
        assert_eq!(
            input.resources[2].authorization_token.as_deref(),
            Some("token-two")
        );
        assert_eq!(
            input.resources[3].authorization_token.as_deref(),
            Some("token-three")
        );
        assert!(input.resources[3].checkout.is_none());
        assert_eq!(input.initial_events.len(), 1);
        assert_eq!(input.title.as_deref(), Some("Test"));
        assert_eq!(input.metadata, json!({"team": "ops"}));
    }

    #[test]
    fn rejects_invalid_stored_events_and_unresolved_resources() {
        let invalid_events = deployment(
            json!([{"type": "system.message", "content": []}]),
            json!([]),
        );
        let (kind, _) = build_session_input("ws_test", &invalid_events, &HashMap::new())
            .expect_err("invalid events");
        assert_eq!(kind, DeploymentErrorType::Unknown);
        let missing_token = deployment(
            event(),
            json!([{"type": "github_repository", "url": "https://github.com/example/repo.git"}]),
        );
        let (kind, _) = build_session_input("ws_test", &missing_token, &HashMap::new())
            .expect_err("missing token");
        assert_eq!(kind, DeploymentErrorType::SessionResourceNotFound);

        let unsupported = deployment(event(), json!([{"type": "secret"}]));
        let (kind, _) = build_session_input("ws_test", &unsupported, &HashMap::new())
            .expect_err("unsupported resource");
        assert_eq!(kind, DeploymentErrorType::SessionResourceNotFound);
    }
}
