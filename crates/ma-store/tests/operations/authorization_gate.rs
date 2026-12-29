// SPDX-License-Identifier: Apache-2.0

//! Transaction-owning authorization gate regressions: deny audit commits,
//! DB-clock grant expiry, and archived Workspace error shape.

use ma_domain::ErrorCode;
use ma_domain::authorization::{AuthorizationContext, BUILTIN_VIEWER_ROLE, CredentialKind};
use ma_store::Store;
use ma_store::StoreError;
use ma_store::attribution::ResourceAttribution;
use ma_store::deployments::NewDeployment;
use ma_store::kms::LocalKms;
use ma_store::memory::MemoryStoreUpdate;
use serde_json::json;

use super::authorization_memory_dreams_deployments::{
    access_for, seed_principal, set_grant, subject_context,
};
use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

#[tokio::test]
async fn authorized_gate_commits_deny_audit_uses_db_clock_and_reports_archived_workspace() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_gate").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_gate");
        sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
            .bind(&workspace)
            .execute(store.pool())
            .await
            .map_err(|error| format!("workspace: {error}"))?;
        sqlx::query(
            "INSERT INTO agents (id, workspace_id, name, latest_version) \
             VALUES ('agent_x', $1, 'agent_x', 1)",
        )
        .bind(&workspace)
        .execute(store.pool())
        .await
        .map_err(|error| format!("agent: {error}"))?;
        sqlx::query(
            "INSERT INTO environments (id, workspace_id, name, config) \
             VALUES ('env_x', $1, 'env_x', '{\"type\":\"self_hosted\"}'::jsonb)",
        )
        .bind(&workspace)
        .execute(store.pool())
        .await
        .map_err(|error| format!("environment: {error}"))?;
        seed_principal(&store, &workspace, "prin_alice").await?;
        seed_principal(&store, &workspace, "prin_peer").await?;
        let attribution = ResourceAttribution {
            audit_actor: "api_key:key_alice".to_owned(),
            principal_id: Some("prin_alice".to_owned()),
            owned_by_principal: Some(true),
            inherited: None,
        };
        let store_id = unique("memstore");
        store
            .create_memory_store(
                &store_id,
                &workspace,
                "gate",
                "",
                &json!({}),
                attribution.clone(),
            )
            .await
            .map_err(|error| format!("create store: {error}"))?;
        set_grant(
            &store,
            &workspace,
            "memory_store",
            &store_id,
            "prin_peer",
            BUILTIN_VIEWER_ROLE,
        )
        .await?;
        let alice_subject = subject_context(&workspace, "prin_alice");
        let peer_subject = subject_context(&workspace, "prin_peer");
        let context = AuthorizationContext {
            credential: CredentialKind::HumanBoundKey,
            request_id: Some("req_gate".to_owned()),
        };
        let alice = access_for(&alice_subject, &context);
        let peer = access_for(&peer_subject, &context);

        match store
            .authorized_update_memory_store(
                &peer,
                &store_id,
                MemoryStoreUpdate {
                    name: Some("denied".to_owned()),
                    ..Default::default()
                },
            )
            .await
        {
            Err(StoreError::Forbidden(_)) => {}
            other => return Err(format!("viewer update must be 403, got {other:?}")),
        }
        let deny_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM audit_log \
             WHERE workspace_id = $1 AND action = 'memory_store.edit' \
               AND resource_id = $2 AND outcome = 'deny' AND principal_id = 'prin_peer'",
        )
        .bind(&workspace)
        .bind(&store_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| format!("deny audit query: {error}"))?;
        if deny_rows != 1 {
            return Err(format!(
                "visible deny must commit one audit row, got {deny_rows}"
            ));
        }

        sqlx::query(
            "UPDATE resource_grants SET expires_at = now() - interval '1 second' \
             WHERE workspace_id = $1 AND resource_type = 'memory_store' \
               AND resource_id = $2 AND grantee_id = 'prin_peer' AND revoked_at IS NULL",
        )
        .bind(&workspace)
        .bind(&store_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("expire grant: {error}"))?;
        match store.authorized_get_memory_store(&peer, &store_id).await {
            Err(StoreError::NotFound) => {}
            other => return Err(format!("expired grant must hide store, got {other:?}")),
        }
        sqlx::query(
            "UPDATE resource_grants SET expires_at = now() + interval '1 hour' \
             WHERE workspace_id = $1 AND resource_type = 'memory_store' \
               AND resource_id = $2 AND grantee_id = 'prin_peer' AND revoked_at IS NULL",
        )
        .bind(&workspace)
        .bind(&store_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("renew grant: {error}"))?;
        store
            .authorized_get_memory_store(&peer, &store_id)
            .await
            .map_err(|error| format!("live grant read: {error}"))?;

        let deployment_id = unique("depl");
        let kms = LocalKms::new("gate-test");
        store
            .create_deployment(
                &deployment_id,
                &workspace,
                &NewDeployment {
                    name: "gate".to_owned(),
                    description: None,
                    agent_id: "agent_x".to_owned(),
                    agent_version: 1,
                    environment_id: "env_x".to_owned(),
                    vault_ids: Vec::new(),
                    initial_events: json!([]),
                    resources: json!([]),
                    metadata: json!({}),
                    schedule: None,
                    resource_secrets: Vec::new(),
                },
                &kms,
                attribution,
            )
            .await
            .map_err(|error| format!("create deployment: {error}"))?;
        sqlx::query("UPDATE workspaces SET archived_at = now() WHERE id = $1")
            .bind(&workspace)
            .execute(store.pool())
            .await
            .map_err(|error| format!("archive workspace: {error}"))?;
        match store
            .authorized_begin_manual_deployment_run(&alice, &deployment_id, &unique("drun"))
            .await
        {
            Err(StoreError::ForbiddenCoded { code, .. })
                if code == ErrorCode::WorkspaceArchived.as_str() => {}
            other => {
                return Err(format!(
                    "archived workspace new work must be coded workspace_archived, got {other:?}"
                ));
            }
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("authorized gate denial audit, DB clock, and archived workspace error");
}
