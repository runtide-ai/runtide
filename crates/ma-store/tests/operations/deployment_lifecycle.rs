// SPDX-License-Identifier: Apache-2.0

//! Shared fixtures plus store-level deployment error-string, secret-input,
//! and run lifecycle tests against real Postgres.

use ma_domain::authorization::{AuthorizationContext, IsolationProfile, SubjectContext};
use ma_domain::identity::Role;
use ma_store::Store;
use ma_store::StoreError;
use ma_store::attribution::ResourceAttribution;
use ma_store::deployments::{
    DeploymentErrorType, DeploymentResourceSecretInput, DeploymentRunListFilters, NewDeployment,
};
use ma_store::kms::LocalKms;
use ma_store::resource_access::ResourceAccess;
use serde_json::{Value, json};

use super::authorization_fixtures;
use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

pub(super) fn subject_context(workspace_id: &str, principal: &str) -> SubjectContext {
    authorization_fixtures::subject_context(workspace_id, principal, Role::Developer, true, None)
}

pub(super) fn access_for<'a>(
    subject: &'a SubjectContext,
    context: &'a AuthorizationContext,
) -> ResourceAccess<'a> {
    authorization_fixtures::access(
        subject,
        context,
        IsolationProfile::OwnerScoped,
        "api_key:key_test",
        Some("usr_test"),
    )
}

pub(super) fn attribution(principal_id: &str) -> ResourceAttribution {
    ResourceAttribution {
        audit_actor: format!("api_key:key_{principal_id}"),
        principal_id: Some(principal_id.to_owned()),
        owned_by_principal: None,
        inherited: None,
    }
}

pub(super) async fn seed_workspace(store: &Store, workspace_id: &str) -> Result<(), String> {
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
        .bind(workspace_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("workspace: {error}"))?;
    seed_agent(store, workspace_id, "agent_x", json!({})).await?;
    seed_environment(store, workspace_id, "env_x", false).await?;
    Ok(())
}

pub(super) async fn seed_principal(
    store: &Store,
    workspace_id: &str,
    principal_id: &str,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO principals \
         (id, organization_id, workspace_id, kind, display_name, \
          identity_provider, external_subject) \
         VALUES ($1, 'org_default', $2, 'user', $1, 'https://issuer.test', $1)",
    )
    .bind(principal_id)
    .bind(workspace_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("principal {principal_id}: {error}"))?;
    Ok(())
}

pub(super) async fn seed_agent(
    store: &Store,
    workspace_id: &str,
    agent_id: &str,
    config: Value,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO agents (id, workspace_id, name, latest_version) VALUES ($1, $2, $3, 1)",
    )
    .bind(agent_id)
    .bind(workspace_id)
    .bind(agent_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("agent {agent_id}: {error}"))?;
    sqlx::query(
        "INSERT INTO agent_versions (agent_id, version, workspace_id, config) \
         VALUES ($1, 1, $2, $3)",
    )
    .bind(agent_id)
    .bind(workspace_id)
    .bind(config)
    .execute(store.pool())
    .await
    .map_err(|error| format!("agent version {agent_id}: {error}"))?;
    Ok(())
}

pub(super) async fn update_agent_config(
    store: &Store,
    workspace_id: &str,
    agent_id: &str,
    config: Value,
) -> Result<(), String> {
    sqlx::query(
        "UPDATE agent_versions SET config = $3 \
         WHERE workspace_id = $1 AND agent_id = $2 AND version = 1",
    )
    .bind(workspace_id)
    .bind(agent_id)
    .bind(config)
    .execute(store.pool())
    .await
    .map_err(|error| format!("update agent config {agent_id}: {error}"))?;
    Ok(())
}

pub(super) async fn seed_environment(
    store: &Store,
    workspace_id: &str,
    environment_id: &str,
    archived: bool,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO environments (id, workspace_id, name, config, archived_at) \
         VALUES ($1, $2, $3, $4, CASE WHEN $5 THEN now() ELSE NULL END)",
    )
    .bind(environment_id)
    .bind(workspace_id)
    .bind(environment_id)
    .bind(json!({"type": "self_hosted"}))
    .bind(archived)
    .execute(store.pool())
    .await
    .map_err(|error| format!("environment {environment_id}: {error}"))?;
    Ok(())
}

pub(super) async fn seed_vault(
    store: &Store,
    workspace_id: &str,
    vault_id: &str,
    archived: bool,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO vaults (id, workspace_id, display_name, archived_at) \
         VALUES ($1, $2, $3, CASE WHEN $4 THEN now() ELSE NULL END)",
    )
    .bind(vault_id)
    .bind(workspace_id)
    .bind(vault_id)
    .bind(archived)
    .execute(store.pool())
    .await
    .map_err(|error| format!("vault {vault_id}: {error}"))?;
    Ok(())
}

pub(super) async fn seed_file(
    store: &Store,
    workspace_id: &str,
    file_id: &str,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO files (id, workspace_id, filename, mime_type, size_bytes, sha256, blob_key) \
         VALUES ($1, $2, 'file.txt', 'text/plain', 4, 'sha256', 'blob_key')",
    )
    .bind(file_id)
    .bind(workspace_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("file {file_id}: {error}"))?;
    Ok(())
}

pub(super) async fn seed_memory_store(
    store: &Store,
    workspace_id: &str,
    store_id: &str,
) -> Result<(), String> {
    sqlx::query("INSERT INTO memory_stores (id, workspace_id, name) VALUES ($1, $2, 'ready')")
        .bind(store_id)
        .bind(workspace_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("memory store {store_id}: {error}"))?;
    Ok(())
}

pub(super) async fn seed_skill(
    store: &Store,
    workspace_id: &str,
    skill_id: &str,
    version: &str,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO skills (id, workspace_id, source, latest_version) \
         VALUES ($1, $2, 'custom', $3)",
    )
    .bind(skill_id)
    .bind(workspace_id)
    .bind(version)
    .execute(store.pool())
    .await
    .map_err(|error| format!("skill {skill_id}: {error}"))?;
    sqlx::query(
        "INSERT INTO skill_versions \
         (id, workspace_id, skill_id, version, name, directory, bundle_key, size_bytes, content_sha256) \
         VALUES ($1, $2, $3, $4, $3, 'skills/ready', 'bundle_key', 1, 'sha256')",
    )
    .bind(unique("sklver"))
    .bind(workspace_id)
    .bind(skill_id)
    .bind(version)
    .execute(store.pool())
    .await
    .map_err(|error| format!("skill version {skill_id}: {error}"))?;
    Ok(())
}

pub(super) fn new_deployment(
    agent_id: &str,
    environment_id: &str,
    vault_ids: Vec<String>,
    resources: Value,
    resource_secrets: Vec<DeploymentResourceSecretInput>,
) -> NewDeployment {
    NewDeployment {
        name: unique("deployment"),
        description: None,
        agent_id: agent_id.to_owned(),
        agent_version: 1,
        environment_id: environment_id.to_owned(),
        vault_ids,
        initial_events: json!([]),
        resources,
        metadata: json!({}),
        schedule: None,
        resource_secrets,
    }
}

pub(super) async fn create_for_readiness(
    store: &Store,
    workspace_id: &str,
    kms: &LocalKms,
    input: NewDeployment,
) -> Result<ma_store::deployments::DeploymentRow, String> {
    let deployment_id = unique("depl");
    store
        .create_deployment(
            &deployment_id,
            workspace_id,
            &input,
            kms,
            attribution("prin_alice"),
        )
        .await
        .map_err(|error| format!("create deployment {deployment_id}: {error}"))
}

#[test]
fn deployment_error_type_strings_and_secret_input_debug_are_stable() {
    let cases = [
        (
            DeploymentErrorType::EnvironmentArchived,
            "environment_archived_error",
        ),
        (DeploymentErrorType::AgentArchived, "agent_archived_error"),
        (
            DeploymentErrorType::EnvironmentNotFound,
            "environment_not_found_error",
        ),
        (DeploymentErrorType::VaultNotFound, "vault_not_found_error"),
        (DeploymentErrorType::VaultArchived, "vault_archived_error"),
        (DeploymentErrorType::FileNotFound, "file_not_found_error"),
        (
            DeploymentErrorType::MemoryStoreArchived,
            "memory_store_archived_error",
        ),
        (DeploymentErrorType::SkillNotFound, "skill_not_found_error"),
        (
            DeploymentErrorType::SessionResourceNotFound,
            "session_resource_not_found_error",
        ),
        (
            DeploymentErrorType::WorkspaceArchived,
            "workspace_archived_error",
        ),
        (
            DeploymentErrorType::OrganizationDisabled,
            "organization_disabled_error",
        ),
        (
            DeploymentErrorType::SessionRateLimited,
            "session_rate_limited_error",
        ),
        (
            DeploymentErrorType::SessionCreationRejected,
            "session_creation_rejected_error",
        ),
        (
            DeploymentErrorType::SessionCreationTransient,
            "session_creation_transient_error",
        ),
        (DeploymentErrorType::Unknown, "unknown_error"),
        (
            DeploymentErrorType::SelfHostedResourcesUnsupported,
            "self_hosted_resources_unsupported_error",
        ),
        (
            DeploymentErrorType::McpEgressBlocked,
            "mcp_egress_blocked_error",
        ),
    ];
    for (error_type, expected) in cases {
        assert_eq!(error_type.as_str(), expected);
    }
    let input = DeploymentResourceSecretInput {
        resource_index: 2,
        token: "ghp_secret_token".to_owned(),
    };
    assert_eq!(
        format!("{input:?}"),
        "DeploymentResourceSecretInput { resource_index: 2, token: \"<redacted>\" }"
    );
}

#[tokio::test]
async fn deployment_runs_support_lookup_finalize_and_auto_pause_outcomes() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_depl_runs").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_depl_runs");
        seed_workspace(&store, &workspace).await?;
        seed_principal(&store, &workspace, "prin_alice").await?;
        let kms = LocalKms::new("depl-runs-test");
        let deployment_id = unique("depl");
        store
            .create_deployment(
                &deployment_id,
                &workspace,
                &new_deployment("agent_x", "env_x", Vec::new(), json!([]), Vec::new()),
                &kms,
                attribution("prin_alice"),
            )
            .await
            .map_err(|error| format!("create deployment: {error}"))?;

        let run_id = unique("drun");
        store
            .begin_manual_deployment_run(&workspace, &deployment_id, &run_id, 1)
            .await
            .map_err(|error| format!("begin manual run: {error}"))?;
        let run = store
            .get_deployment_run(&workspace, &run_id)
            .await
            .map_err(|error| format!("get deployment run: {error}"))?;
        assert_eq!(run.id, run_id);
        assert_eq!(run.revision, 1);
        match store.get_deployment_run(&workspace, "drun_missing").await {
            Err(StoreError::NotFound) => {}
            other => return Err(format!("missing run must be not found, got {other:?}")),
        }
        let runs = store
            .list_deployment_runs(
                &workspace,
                &DeploymentRunListFilters {
                    deployment_id: Some(deployment_id.clone()),
                    ..DeploymentRunListFilters::default()
                },
                10,
            )
            .await
            .map_err(|error| format!("list deployment runs: {error}"))?;
        assert!(runs.iter().any(|row| row.id == run_id));

        match store
            .finalize_deployment_run(&workspace, &run_id, 1, None, None, "actor")
            .await
        {
            Err(StoreError::Invalid(message)) => {
                assert!(message.contains("exactly one"), "{message}");
            }
            other => {
                return Err(format!(
                    "missing run outcome must be invalid, got {other:?}"
                ));
            }
        }
        match store
            .finalize_deployment_run(
                &workspace,
                "drun_missing",
                1,
                Some("sesn".to_owned()),
                None,
                "actor",
            )
            .await
        {
            Err(StoreError::NotFound) => {}
            other => {
                return Err(format!(
                    "missing run finalize must be not found, got {other:?}"
                ));
            }
        }
        let finalized = store
            .finalize_deployment_run(
                &workspace,
                &run_id,
                1,
                Some("sesn_created".to_owned()),
                None,
                "actor",
            )
            .await
            .map_err(|error| format!("finalize deployment run: {error}"))?;
        assert_eq!(finalized.session_id.as_deref(), Some("sesn_created"));
        assert_eq!(finalized.revision, 2);
        match store
            .finalize_deployment_run(&workspace, &run_id, 1, None, Some(json!({})), "actor")
            .await
        {
            Err(StoreError::Conflict(message)) => {
                assert!(message.contains("changed concurrently"), "{message}");
            }
            other => return Err(format!("refinalize must conflict, got {other:?}")),
        }

        let paused = store
            .auto_pause_deployment(&workspace, &deployment_id, 999, "unknown_error", "actor")
            .await
            .map_err(|error| format!("auto pause stale revision: {error}"))?;
        assert!(!paused);
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("deployment run lifecycle scenarios");
}

async fn wait_for_lock_waiter(store: &Store) -> Result<bool, String> {
    for _ in 0..5_000 {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND pid <> pg_backend_pid() \
               AND wait_event_type = 'Lock'",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if waiting > 0 {
            return Ok(true);
        }
        tokio::task::yield_now().await;
    }
    Ok(false)
}

#[tokio::test]
async fn scheduled_claim_guards_cursor_against_concurrent_schedule_update() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_depl_claim_race").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_depl_claim");
        seed_workspace(&store, &workspace).await?;
        seed_principal(&store, &workspace, "prin_alice").await?;
        let kms = LocalKms::new("depl-claim-race");
        let deployment_id = unique("depl");
        let mut input = new_deployment("agent_x", "env_x", Vec::new(), json!([]), Vec::new());
        input.schedule = Some(("* * * * *".to_owned(), "UTC".to_owned()));
        store
            .create_deployment(
                &deployment_id,
                &workspace,
                &input,
                &kms,
                attribution("prin_alice"),
            )
            .await
            .map_err(|error| format!("create deployment: {error}"))?;
        let deployment = store
            .get_deployment(&workspace, &deployment_id)
            .await
            .map_err(|error| format!("get deployment: {error}"))?;
        assert_eq!(deployment.revision, 1);

        let occurrence = time::OffsetDateTime::now_utc();
        let claim_now = occurrence + time::Duration::seconds(10);
        let replacement_anchor = claim_now + time::Duration::seconds(5);
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let store_holder = store.clone();
        let ws_holder = workspace.clone();
        let dep_holder = deployment_id.clone();
        let holder = tokio::spawn(async move {
            let mut tx = store_holder
                .begin_scoped_tx(&ws_holder)
                .await
                .map_err(|error| error.to_string())?;
            sqlx::query(
                "SELECT id FROM deployments WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
            )
            .bind(&ws_holder)
            .bind(&dep_holder)
            .execute(&mut *tx)
            .await
            .map_err(|error| error.to_string())?;
            locked_tx
                .send(())
                .map_err(|_| "lock observer dropped".to_owned())?;
            release_rx
                .await
                .map_err(|_| "replacement dropped early".to_owned())?;
            sqlx::query(
                "UPDATE deployments SET schedule_last_run_at = NULL, \
                 schedule_anchor_at = $3, revision = revision + 1, updated_at = $3 \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(&ws_holder)
            .bind(&dep_holder)
            .bind(replacement_anchor)
            .execute(&mut *tx)
            .await
            .map_err(|error| error.to_string())?;
            tx.commit().await.map_err(|error| error.to_string())
        });
        locked_rx
            .await
            .map_err(|_| "holder never acquired the deployment lock".to_owned())?;

        let run_id = unique("drun");
        let store_claim = store.clone();
        let ws_claim = workspace.clone();
        let dep_claim = deployment_id.clone();
        let claim = tokio::spawn(async move {
            store_claim
                .claim_scheduled_deployment_run(
                    &ws_claim, &dep_claim, &run_id, 1, occurrence, claim_now,
                )
                .await
        });
        if !wait_for_lock_waiter(&store).await? {
            let _ = release_tx.send(());
            return Err("scheduled claim never queued behind the deployment row lock".to_owned());
        }
        release_tx
            .send(())
            .map_err(|_| "lock holder dropped before release".to_owned())?;
        holder
            .await
            .map_err(|error| format!("holder task: {error}"))??;
        let claimed = tokio::time::timeout(std::time::Duration::from_secs(10), claim)
            .await
            .map_err(|_| "scheduled claim timed out".to_owned())?
            .map_err(|error| format!("claim task: {error}"))?
            .map_err(|error| format!("claim result: {error}"))?;
        assert!(claimed.is_none(), "stale-revision claim must be rejected");

        let after = store
            .get_deployment(&workspace, &deployment_id)
            .await
            .map_err(|error| format!("get deployment after race: {error}"))?;
        assert_eq!(after.revision, 2);
        assert_eq!(
            after.schedule_last_run_at, None,
            "old claim cursor must not overwrite the replacement schedule"
        );
        let anchor = after.schedule_anchor_at.expect("replacement anchor");
        assert!(
            (anchor - replacement_anchor).whole_milliseconds().abs() <= 1,
            "replacement anchor was overwritten: {anchor} vs {replacement_anchor}"
        );
        let runs = store
            .list_deployment_runs(
                &workspace,
                &DeploymentRunListFilters {
                    deployment_id: Some(deployment_id.clone()),
                    ..DeploymentRunListFilters::default()
                },
                10,
            )
            .await
            .map_err(|error| format!("list deployment runs: {error}"))?;
        assert!(
            runs.is_empty(),
            "stale-revision claim must not insert a run"
        );
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("scheduled claim schedule-update race");
}

#[tokio::test]
async fn swept_deployment_run_links_success_session_once() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_depl_sweep_link").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_depl_sweep");
        seed_workspace(&store, &workspace).await?;
        seed_principal(&store, &workspace, "prin_alice").await?;
        let kms = LocalKms::new("depl-sweep-link");
        let deployment_id = unique("depl");
        let mut input = new_deployment("agent_x", "env_x", Vec::new(), json!([]), Vec::new());
        input.schedule = Some(("* * * * *".to_owned(), "UTC".to_owned()));
        store
            .create_deployment(
                &deployment_id,
                &workspace,
                &input,
                &kms,
                attribution("prin_alice"),
            )
            .await
            .map_err(|error| format!("create deployment: {error}"))?;
        let deployment = store
            .get_deployment(&workspace, &deployment_id)
            .await
            .map_err(|error| format!("get deployment: {error}"))?;
        let occurrence = time::OffsetDateTime::now_utc();
        let claim_now = occurrence + time::Duration::seconds(10);
        let run_id = unique("drun");
        let run = store
            .claim_scheduled_deployment_run(
                &workspace,
                &deployment_id,
                &run_id,
                deployment.revision,
                occurrence,
                claim_now,
            )
            .await
            .map_err(|error| format!("claim run: {error}"))?
            .ok_or_else(|| "claim run returned none".to_owned())?;
        assert_eq!(run.revision, 1);

        let swept = store
            .sweep_stale_deployment_runs(&workspace, claim_now + time::Duration::seconds(1))
            .await
            .map_err(|error| format!("sweep stale runs: {error}"))?;
        assert_eq!(swept, 1);
        let swept_run = store
            .get_deployment_run(&workspace, &run_id)
            .await
            .map_err(|error| format!("get swept run: {error}"))?;
        assert_eq!(
            swept_run
                .error
                .as_ref()
                .and_then(|error| error["type"].as_str()),
            Some("unknown_error")
        );
        assert_eq!(swept_run.revision, 2);

        let linked = store
            .link_swept_deployment_run_session(&workspace, &run_id, "sesn_linked", "actor")
            .await
            .map_err(|error| format!("link swept run session: {error}"))?;
        assert_eq!(linked.session_id.as_deref(), Some("sesn_linked"));
        assert!(linked.error.is_none());
        assert_eq!(linked.revision, 3);
        match store
            .link_swept_deployment_run_session(&workspace, &run_id, "sesn_other", "actor")
            .await
        {
            Err(StoreError::Conflict(message)) => {
                assert!(message.contains("changed concurrently"), "{message}");
            }
            other => {
                return Err(format!("second sweep link must conflict, got {other:?}"));
            }
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("swept deployment run session link");
}
