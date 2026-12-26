// SPDX-License-Identifier: Apache-2.0

//! Query-plan regressions for compiled session/file scopes and real-Postgres
//! authorization store operations.

use ma_domain::authorization::{
    AccessScope, BUILTIN_VIEWER_ROLE, ResourceType, ScopePredicate, Subject, SubjectContext,
};
use ma_domain::identity::Role;
use ma_store::Store;
use ma_store::authorization::{ResourceTarget, push_access_scope, push_resource_id_filter};
use ma_store::resource_access::ResourceAccess;
use sqlx::{Postgres, QueryBuilder};

use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

fn target(resource_type: ResourceType) -> ResourceTarget<'static> {
    let alias = if resource_type == ResourceType::Session {
        "s"
    } else {
        "f"
    };
    ResourceTarget::for_table(alias, resource_type).expect("valid target")
}

async fn explain_scope(
    store: &Store,
    workspace_id: &str,
    resource_type: ResourceType,
    scope: &AccessScope,
    point_id: Option<&str>,
) -> Result<Vec<String>, String> {
    let (table, alias) = if resource_type == ResourceType::Session {
        ("sessions", "s")
    } else {
        ("files", "f")
    };
    let target = target(resource_type);
    let mut builder = QueryBuilder::<Postgres>::new(format!(
        "EXPLAIN (COSTS OFF) SELECT {alias}.id FROM {table} {alias} WHERE {alias}.workspace_id = "
    ));
    builder.push_bind(workspace_id);
    builder.push(" AND ");
    push_access_scope(&mut builder, scope, &target).map_err(|error| error.to_string())?;
    if let Some(point_id) = point_id {
        builder.push(" AND ");
        push_resource_id_filter(&mut builder, &target, point_id);
    } else if resource_type == ResourceType::Session {
        builder.push(" AND s.archived_at IS NULL");
    }
    builder.push(format!(" ORDER BY {alias}.id DESC LIMIT 20"));
    builder
        .build_query_scalar::<String>()
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())
}

async fn seed_plan_data(store: &Store, workspace_id: &str) -> Result<(), String> {
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
        .bind(workspace_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("workspace: {error}"))?;
    let agent_id = unique("agent_plan");
    sqlx::query(
        "INSERT INTO agents (id, workspace_id, name, latest_version) VALUES ($1, $2, 'plan', 1)",
    )
    .bind(&agent_id)
    .bind(workspace_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("agent: {error}"))?;
    let environment_id = unique("env_plan");
    sqlx::query(
        "INSERT INTO environments (id, workspace_id, name, config) \
         VALUES ($1, $2, $1, '{\"type\":\"self_hosted\"}'::jsonb)",
    )
    .bind(&environment_id)
    .bind(workspace_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("environment: {error}"))?;
    sqlx::query(
        "INSERT INTO sessions \
         (id, workspace_id, environment_id, agent_id, agent_version, agent_snapshot, \
          owner_subject_type, owner_subject_id, created_at) \
         SELECT 'sesn_plan_' || g, $1, $2, $3, 1, '{}'::jsonb, \
                CASE WHEN g > 5000 THEN NULL ELSE 'principal' END, \
                CASE WHEN g > 5000 THEN NULL WHEN g <= 30 THEN 'prin_alice' ELSE 'prin_x' || g END, \
                now() - (g || ' seconds')::interval \
         FROM generate_series(1, 5100) g",
    )
    .bind(workspace_id)
    .bind(&environment_id)
    .bind(&agent_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("sessions: {error}"))?;
    sqlx::query(
        "INSERT INTO files \
         (id, workspace_id, filename, mime_type, size_bytes, sha256, blob_key, \
          owner_subject_type, owner_subject_id, created_at) \
         SELECT 'file_plan_' || g, $1, 'plan.txt', 'text/plain', 1, 'sha', 'blob', \
                CASE WHEN g > 2000 THEN NULL ELSE 'principal' END, \
                CASE WHEN g > 2000 THEN NULL WHEN g <= 30 THEN 'prin_alice' ELSE 'prin_x' || g END, \
                now() - (g || ' seconds')::interval \
         FROM generate_series(1, 2100) g",
    )
    .bind(workspace_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("files: {error}"))?;
    sqlx::query(
        "INSERT INTO resource_grants \
         (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, role_ref, \
          created_by_principal_id) \
         SELECT 'grnt_plan_' || g, $1, 'session', 'sesn_plan_' || (g * 10 + 50), \
                'principal', 'prin_alice', 'builtin:viewer', 'prin_owner' \
         FROM generate_series(1, 20) g",
    )
    .bind(workspace_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("session grants: {error}"))?;
    sqlx::query(
        "INSERT INTO resource_grants \
         (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, role_ref, \
          created_by_principal_id) \
         SELECT 'grnt_file_plan_' || g, $1, 'file', 'file_plan_' || (g * 5 + 50), \
                'principal', 'prin_alice', 'builtin:viewer', 'prin_owner' \
         FROM generate_series(1, 20) g",
    )
    .bind(workspace_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("file grants: {error}"))?;
    sqlx::query(
        "INSERT INTO resource_grants \
         (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, role_ref, \
          created_by_principal_id) \
         SELECT 'grnt_other_plan_' || g, $1, 'session', 'sesn_plan_' || (g * 3 + 1000), \
                'principal', 'prin_other_' || g, 'builtin:viewer', 'prin_owner' \
         FROM generate_series(1, 300) g",
    )
    .bind(workspace_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("background grants: {error}"))?;
    for statement in [
        "ANALYZE sessions",
        "ANALYZE files",
        "ANALYZE resource_grants",
    ] {
        sqlx::query(statement)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

#[tokio::test]
async fn compiled_session_and_file_scopes_use_expected_indexes() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_plan").await;
    let outcome: Result<(), String> = async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_plan");
        seed_plan_data(&store, &workspace).await?;

        let owner_scope =
            AccessScope::Match(ScopePredicate::OwnerIs(Subject::principal("prin_alice")));
        let grant_scope = AccessScope::Match(ScopePredicate::HasGrant {
            subjects: vec![Subject::principal("prin_alice")],
            allowed_roles: vec![BUILTIN_VIEWER_ROLE.to_owned()],
        });
        let combined_scope = AccessScope::Match(ScopePredicate::Or(vec![
            ScopePredicate::OwnerIsNull,
            ScopePredicate::OwnerIs(Subject::principal("prin_alice")),
            ScopePredicate::HasGrant {
                subjects: vec![
                    Subject::principal("prin_alice"),
                    Subject::workspace_members(workspace.clone()),
                ],
                allowed_roles: vec![
                    BUILTIN_VIEWER_ROLE.to_owned(),
                    "builtin:operator".to_owned(),
                    "builtin:editor".to_owned(),
                    "builtin:manager".to_owned(),
                ],
            },
        ]));

        let session_owner_text = explain_scope(
            &store,
            &workspace,
            ResourceType::Session,
            &owner_scope,
            None,
        )
        .await?
        .join("\n");
        if !session_owner_text.contains("sessions_owner_list_idx") {
            return Err(format!(
                "session owner-only list plan missed owner list index:\n{session_owner_text}"
            ));
        }
        if session_owner_text.contains("Seq Scan on sessions") {
            return Err(format!(
                "session owner-only list plan full-scanned sessions:\n{session_owner_text}"
            ));
        }

        let file_owner_text =
            explain_scope(&store, &workspace, ResourceType::File, &owner_scope, None)
                .await?
                .join("\n");
        if !file_owner_text.contains("files_owner_list_idx") {
            return Err(format!(
                "file owner-only list plan missed owner list index:\n{file_owner_text}"
            ));
        }

        let grant_list_text = explain_scope(
            &store,
            &workspace,
            ResourceType::Session,
            &grant_scope,
            None,
        )
        .await?
        .join("\n");
        if !grant_list_text.contains("resource_grants_") {
            return Err(format!(
                "grant-only list plan missed resource_grants index:\n{grant_list_text}"
            ));
        }
        if grant_list_text.contains("Seq Scan on sessions") {
            return Err(format!(
                "grant-only list plan full-scanned sessions:\n{grant_list_text}"
            ));
        }

        let point_text = explain_scope(
            &store,
            &workspace,
            ResourceType::Session,
            &grant_scope,
            Some("sesn_plan_100"),
        )
        .await?
        .join("\n");
        if !(point_text.contains("resource_grants_lookup_idx")
            || point_text.contains("resource_grants_active_uniq"))
        {
            return Err(format!(
                "point grant plan missed lookup/active unique index:\n{point_text}"
            ));
        }

        let combined_text = explain_scope(
            &store,
            &workspace,
            ResourceType::Session,
            &combined_scope,
            None,
        )
        .await?
        .join("\n");
        if combined_text.contains("Seq Scan on sessions") {
            return Err(format!(
                "combined scoped list plan full-scanned sessions:\n{combined_text}"
            ));
        }

        let mut update = QueryBuilder::<Postgres>::new(
            "EXPLAIN (COSTS OFF) UPDATE resource_grants SET revoked_at = now() \
             WHERE workspace_id = ",
        );
        update
            .push_bind(&workspace)
            .push(" AND grantee_type = 'principal' AND grantee_id = ")
            .push_bind("prin_alice")
            .push(" AND revoked_at IS NULL");
        let revoke_text = update
            .build_query_scalar::<String>()
            .fetch_all(store.pool())
            .await
            .map_err(|error| error.to_string())?
            .join("\n");
        if !revoke_text.contains("resource_grants_grantee_idx") {
            return Err(format!(
                "revocation batch plan missed grantee index:\n{revoke_text}"
            ));
        }
        Ok(())
    }
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("compiled authorization scope query plans");
}

fn subject_context(workspace_id: &str) -> SubjectContext {
    let primary = Subject::principal("prin_alice");
    SubjectContext {
        workspace_id: workspace_id.to_owned(),
        primary: primary.clone(),
        effective_subjects: vec![primary, Subject::workspace_members(workspace_id)],
        workspace_role: Role::Developer,
        scopes: Role::Developer.scopes().into(),
        break_glass: None,
    }
}

#[tokio::test]
async fn authorized_point_reads_follow_grants_and_revocation_without_caching() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_point").await;
    let outcome: Result<(), String> = async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_point");
        seed_plan_data(&store, &workspace).await?;
        let subject = subject_context(&workspace);
        let context = ma_domain::authorization::AuthorizationContext {
            credential: ma_domain::authorization::CredentialKind::HumanBoundKey,
            request_id: Some("req_point_test".to_owned()),
        };
        let access = ResourceAccess {
            subject: &subject,
            context: &context,
            profile: ma_domain::authorization::IsolationProfile::OwnerScoped,
            actor: "api_key:key_test",
            user_id: Some("usr_test"),
        };
        store
            .authorized_get_session(&access, "sesn_plan_1")
            .await
            .map_err(|error| format!("owner point read: {error}"))?;
        let granted_id: String = sqlx::query_scalar(
            "SELECT resource_id FROM resource_grants \
             WHERE workspace_id = $1 AND resource_type = 'session' AND revoked_at IS NULL \
             ORDER BY resource_id LIMIT 1",
        )
        .bind(&workspace)
        .fetch_one(store.pool())
        .await
        .map_err(|error| format!("granted session id: {error}"))?;
        store
            .authorized_get_session(&access, &granted_id)
            .await
            .map_err(|error| format!("grant point read: {error}"))?;
        sqlx::query(
            "UPDATE resource_grants SET revoked_at = now() \
             WHERE workspace_id = $1 AND resource_type = 'session' AND resource_id = $2",
        )
        .bind(&workspace)
        .bind(&granted_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("revoke grant: {error}"))?;
        match store.authorized_get_session(&access, &granted_id).await {
            Err(ma_store::StoreError::NotFound) => {}
            other => return Err(format!("revoked grant must be 404, got {other:?}")),
        }
        Ok(())
    }
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("authorized point reads");
}
