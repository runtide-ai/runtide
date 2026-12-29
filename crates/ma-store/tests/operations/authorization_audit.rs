// SPDX-License-Identifier: Apache-2.0

//! Legacy and structured authorization audit persistence, transaction writes,
//! outcome values, and workspace isolation.

use ma_store::Store;
use ma_store::audit::{
    AuditQuery, AuthorizationAudit, AuthorizationOutcome, AuthorizationReason, ExecutionIdentity,
};
use serde_json::json;

use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};
use super::support::rls;

async fn audit_rows(
    store: &Store,
    workspace_id: &str,
    action: &str,
) -> Result<Vec<ma_store::audit::AuditRecord>, String> {
    store
        .list_audit_log(&AuditQuery {
            workspace_id: workspace_id.to_owned(),
            action: Some(action.to_owned()),
            resource_type: None,
            resource_id: None,
            actor: None,
            outcome: None,
            from: None,
            to: None,
            before_id: None,
            limit: 10,
        })
        .await
        .map_err(|error| format!("list audit log: {error}"))
}

#[tokio::test]
async fn legacy_audit_rows_stay_readable_and_structured_rows_populate_columns() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    rls::require_role_capability(&base_admin).await;
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_audit").await;
    let (role, password) = rls::role_identity("runtide_audit_app");
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let ws_a = unique("ws_audit_a");
        let ws_b = unique("ws_audit_b");
        for workspace in [&ws_a, &ws_b] {
            sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
                .bind(workspace)
                .execute(store.pool())
                .await
                .map_err(|error| format!("seed workspace: {error}"))?;
        }

        let mut tx = store
            .begin_scoped_tx(&ws_a)
            .await
            .map_err(|error| format!("begin legacy tx: {error}"))?;
        store
            .append_audit(
                &mut tx,
                &ws_a,
                "legacy-actor",
                "legacy.action",
                Some("session"),
                Some("sesn_legacy"),
                "success",
                Some("req_legacy"),
            )
            .await
            .map_err(|error| format!("legacy append: {error}"))?;
        tx.commit()
            .await
            .map_err(|error| format!("legacy commit: {error}"))?;

        let mut tx = store
            .begin_scoped_tx(&ws_a)
            .await
            .map_err(|error| format!("begin allow tx: {error}"))?;
        let details = json!({"note": "supplementary"});
        store
            .append_authorization_audit_tx(
                &mut tx,
                &AuthorizationAudit {
                    workspace_id: &ws_a,
                    actor: "api_key:key_1",
                    action: "resource.view",
                    resource_type: Some("session"),
                    resource_id: Some("sesn_owner"),
                    outcome: AuthorizationOutcome::Allow,
                    request_id: Some("req_allow"),
                    principal_id: Some("prin_owner"),
                    user_id: Some("usr_owner"),
                    subject_type: Some("principal"),
                    subject_id: Some("prin_owner"),
                    execution_identity: None,
                    isolation_action: Some("owner_view"),
                    reason: Some(AuthorizationReason::AdminOverride),
                    details: Some(&details),
                },
            )
            .await
            .map_err(|error| format!("structured allow append: {error}"))?;
        tx.commit()
            .await
            .map_err(|error| format!("allow commit: {error}"))?;

        let mut tx = store
            .begin_scoped_tx(&ws_a)
            .await
            .map_err(|error| format!("begin deny tx: {error}"))?;
        store
            .append_authorization_audit_tx(
                &mut tx,
                &AuthorizationAudit {
                    workspace_id: &ws_a,
                    actor: "worker:dream",
                    action: "dream.execute",
                    resource_type: Some("dream"),
                    resource_id: Some("drm_denied"),
                    outcome: AuthorizationOutcome::Deny,
                    request_id: None,
                    principal_id: Some("prin_creator"),
                    user_id: None,
                    subject_type: Some("principal"),
                    subject_id: Some("prin_creator"),
                    execution_identity: Some(ExecutionIdentity::DreamExecutor),
                    isolation_action: Some("break_glass"),
                    reason: Some(AuthorizationReason::AuthorizationRevoked),
                    details: None,
                },
            )
            .await
            .map_err(|error| format!("structured deny append: {error}"))?;
        tx.commit()
            .await
            .map_err(|error| format!("deny commit: {error}"))?;

        let legacy = audit_rows(&store, &ws_a, "legacy.action").await?;
        if legacy.len() != 1 {
            return Err(format!("legacy rows: {}", legacy.len()));
        }
        let legacy = &legacy[0];
        if legacy.outcome != "success"
            || legacy.actor != "legacy-actor"
            || legacy.principal_id.is_some()
            || legacy.user_id.is_some()
            || legacy.subject_type.is_some()
            || legacy.subject_id.is_some()
            || legacy.execution_identity.is_some()
            || legacy.isolation_action.is_some()
            || legacy.reason.is_some()
        {
            return Err(format!("legacy row changed: {legacy:?}"));
        }

        let allowed = audit_rows(&store, &ws_a, "resource.view").await?;
        if allowed.len() != 1 {
            return Err(format!("allowed rows: {}", allowed.len()));
        }
        let allowed = &allowed[0];
        if allowed.outcome != "allow"
            || allowed.principal_id.as_deref() != Some("prin_owner")
            || allowed.user_id.as_deref() != Some("usr_owner")
            || allowed.subject_type.as_deref() != Some("principal")
            || allowed.subject_id.as_deref() != Some("prin_owner")
            || allowed.execution_identity.is_some()
            || allowed.isolation_action.as_deref() != Some("owner_view")
            || allowed.reason.as_deref() != Some("admin_override")
            || allowed.request_id.as_deref() != Some("req_allow")
            || allowed.details.as_ref().and_then(|value| value.get("note"))
                != Some(&json!("supplementary"))
        {
            return Err(format!("structured allow row mismatch: {allowed:?}"));
        }

        let denied = audit_rows(&store, &ws_a, "dream.execute").await?;
        if denied.len() != 1 {
            return Err(format!("denied rows: {}", denied.len()));
        }
        let denied = &denied[0];
        if denied.outcome != "deny"
            || denied.principal_id.as_deref() != Some("prin_creator")
            || denied.user_id.is_some()
            || denied.subject_type.as_deref() != Some("principal")
            || denied.subject_id.as_deref() != Some("prin_creator")
            || denied.execution_identity.as_deref() != Some("dream_executor")
            || denied.isolation_action.as_deref() != Some("break_glass")
            || denied.reason.as_deref() != Some("authorization_revoked")
            || denied.request_id.is_none()
            || denied.details.is_some()
        {
            return Err(format!("structured deny row mismatch: {denied:?}"));
        }

        // Structured columns are populated independently of `details`.
        let structured_without_details: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM audit_log \
             WHERE workspace_id = $1 AND details IS NULL \
               AND principal_id IS NOT NULL AND subject_id IS NOT NULL \
               AND isolation_action IS NOT NULL AND reason IS NOT NULL \
               AND outcome IN ('allow','deny')",
        )
        .bind(&ws_a)
        .fetch_one(store.pool())
        .await
        .map_err(|error| format!("structured count: {error}"))?;
        if structured_without_details != 1 {
            return Err(format!(
                "structured fields must not depend on details: {structured_without_details}"
            ));
        }

        if !audit_rows(&store, &ws_b, "resource.view").await?.is_empty()
            || !audit_rows(&store, &ws_b, "dream.execute").await?.is_empty()
        {
            return Err("structured audit rows escaped the owning workspace".to_owned());
        }
        rls::create_role(
            &store,
            &role,
            &password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        let app_store = rls::connect_role(&rls::role_url(&fresh_url, &role, &password)?).await?;
        let visible_in_b: i64 = app_store
            .with_workspace_context(&ws_b, async {
                sqlx::query_scalar("SELECT count(*) FROM audit_log")
                    .fetch_one(app_store.pool())
                    .await
                    .map_err(|error| format!("rls count B: {error}"))
            })
            .await?;
        if visible_in_b != 0 {
            return Err(format!("workspace B saw {visible_in_b} audit rows"));
        }
        let visible_in_a: i64 = app_store
            .with_workspace_context(&ws_a, async {
                sqlx::query_scalar("SELECT count(*) FROM audit_log")
                    .fetch_one(app_store.pool())
                    .await
                    .map_err(|error| format!("rls count A: {error}"))
            })
            .await?;
        if visible_in_a != 3 {
            return Err(format!(
                "workspace A saw {visible_in_a} audit rows through RLS"
            ));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    rls::drop_role(&base_admin, &role).await;
    outcome.expect("legacy and structured authorization audit rows");
}
