// SPDX-License-Identifier: Apache-2.0

//! Real-Postgres grant limit, concurrency, and revocation query-plan
//! regressions for the sharing subsystem.

use std::sync::Arc;

use ma_domain::authorization::{
    AuthorizationContext, IsolationProfile, MAX_ACTIVE_GRANTS_PER_GRANTEE,
    MAX_ACTIVE_GRANTS_PER_RESOURCE, ResourceType, Subject, SubjectContext,
};
use ma_domain::identity::Role;
use ma_store::resource_access::ResourceAccess;
use ma_store::sharing::ShareGrantInput;
use ma_store::{Store, StoreError};
use sqlx::{Postgres, QueryBuilder};
use tokio::task::JoinSet;

use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

pub(super) const VIEWER: &str = "builtin:viewer";

pub(super) fn owner_access<'a>(
    subject: &'a SubjectContext,
    context: &'a AuthorizationContext,
) -> ResourceAccess<'a> {
    ResourceAccess {
        subject,
        context,
        profile: IsolationProfile::OwnerScoped,
        actor: "api_key:key_share",
        user_id: None,
    }
}

pub(super) fn subject_context(principal_id: &str, workspace_id: &str) -> SubjectContext {
    let primary = Subject::principal(principal_id);
    SubjectContext {
        workspace_id: workspace_id.to_owned(),
        primary: primary.clone(),
        effective_subjects: vec![primary, Subject::workspace_members(workspace_id)],
        workspace_role: Role::Owner,
        scopes: Role::Owner.scopes().into(),
        break_glass: None,
    }
}

pub(super) fn request_context() -> AuthorizationContext {
    AuthorizationContext {
        credential: ma_domain::authorization::CredentialKind::HumanBoundKey,
        request_id: Some("req_share_test".to_owned()),
    }
}

pub(super) fn grant_input(grantee_id: &str) -> ShareGrantInput<'_> {
    ShareGrantInput {
        grantee_type: "principal",
        grantee_id,
        role_ref: VIEWER,
        expires_at: None,
    }
}

/// Seeds one workspace, its owner principal, `grantees` service principals, and
/// `sessions` owned privacy resources.
pub(super) async fn seed(
    store: &Store,
    workspace: &str,
    owner: &str,
    grantees: usize,
    sessions: i64,
) -> Result<(), String> {
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
        .bind(workspace)
        .execute(store.pool())
        .await
        .map_err(|error| format!("workspace: {error}"))?;
    sqlx::query(
        "INSERT INTO principals (id, organization_id, workspace_id, kind, display_name) \
         VALUES ($1, 'org_default', $2, 'service_account', 'owner') \
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(owner)
    .bind(workspace)
    .execute(store.pool())
    .await
    .map_err(|error| format!("owner principal: {error}"))?;
    sqlx::query(
        "INSERT INTO principals (id, organization_id, workspace_id, kind, display_name) \
         SELECT 'prin_share_g' || g, 'org_default', $1, 'service_account', 'grantee' \
         FROM generate_series(1, $2) g",
    )
    .bind(workspace)
    .bind(i64::try_from(grantees).map_err(|error| error.to_string())?)
    .execute(store.pool())
    .await
    .map_err(|error| format!("grantee principals: {error}"))?;
    let agent_id = unique("agt_share");
    let environment_id = unique("env_share");
    sqlx::query(
        "INSERT INTO agents (id, workspace_id, name, latest_version) VALUES ($1, $2, 'share', 1)",
    )
    .bind(&agent_id)
    .bind(workspace)
    .execute(store.pool())
    .await
    .map_err(|error| format!("agent: {error}"))?;
    sqlx::query(
        "INSERT INTO environments (id, workspace_id, name, config) \
         VALUES ($1, $2, $1, '{\"type\":\"self_hosted\"}'::jsonb)",
    )
    .bind(&environment_id)
    .bind(workspace)
    .execute(store.pool())
    .await
    .map_err(|error| format!("environment: {error}"))?;
    sqlx::query(
        "INSERT INTO sessions \
         (id, workspace_id, environment_id, agent_id, agent_version, agent_snapshot, \
          owner_subject_type, owner_subject_id) \
         SELECT 'sesn_share_' || g, $1, $2, $3, 1, '{}'::jsonb, 'principal', $4 \
         FROM generate_series(1, $5) g",
    )
    .bind(workspace)
    .bind(&environment_id)
    .bind(&agent_id)
    .bind(owner)
    .bind(sessions)
    .execute(store.pool())
    .await
    .map_err(|error| format!("sessions: {error}"))?;
    Ok(())
}

pub(super) async fn active_grant_count(
    store: &Store,
    workspace: &str,
    resource_id: &str,
) -> Result<i64, String> {
    sqlx::query_scalar(
        "SELECT count(*) FROM resource_grants WHERE workspace_id = $1 AND resource_id = $2 \
           AND revoked_at IS NULL",
    )
    .bind(workspace)
    .bind(resource_id)
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())
}

pub(super) async fn audit_count(
    store: &Store,
    workspace: &str,
    action: &str,
) -> Result<i64, String> {
    sqlx::query_scalar("SELECT count(*) FROM audit_log WHERE workspace_id = $1 AND action = $2")
        .bind(workspace)
        .bind(action)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())
}

fn limit_code(error: &StoreError) -> Option<&'static str> {
    match error {
        StoreError::InvalidCoded { code, .. } | StoreError::ConflictCoded { code, .. } => {
            Some(*code)
        }
        _ => None,
    }
}

#[tokio::test]
async fn grant_limits_are_enforced_before_insert() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_lim").await;
    let outcome: Result<(), String> = async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_lim");
        let owner = "prin_share_owner";
        seed(
            &store,
            &workspace,
            owner,
            MAX_ACTIVE_GRANTS_PER_RESOURCE + 8,
            4,
        )
        .await?;
        let subject = subject_context(owner, &workspace);
        let context = request_context();
        let access = owner_access(&subject, &context);
        let resource = "sesn_share_1";
        let mut ids = Vec::new();
        for index in 1..=MAX_ACTIVE_GRANTS_PER_RESOURCE {
            let grant = store
                .authorized_put_resource_share(
                    &access,
                    ResourceType::Session,
                    resource,
                    grant_input(&format!("prin_share_g{index}")),
                )
                .await
                .map_err(|error| format!("grant {index}: {error}"))?;
            ids.push(grant.id);
        }
        assert_eq!(
            active_grant_count(&store, &workspace, resource).await?,
            i64::from(MAX_ACTIVE_GRANTS_PER_RESOURCE as u32)
        );
        let overflow = store
            .authorized_put_resource_share(
                &access,
                ResourceType::Session,
                resource,
                grant_input("prin_share_g65"),
            )
            .await
            .expect_err("65th active grant must be rejected");
        assert_eq!(
            limit_code(&overflow),
            Some("grant_limit_exceeded"),
            "{overflow:?}"
        );
        assert_eq!(
            active_grant_count(&store, &workspace, resource).await?,
            i64::from(MAX_ACTIVE_GRANTS_PER_RESOURCE as u32),
            "a rejected grant leaves no row"
        );
        assert_eq!(audit_count(&store, &workspace, "grant.created").await?, 64);

        // Replacing an active grantee role does not consume extra budget.
        let replaced = store
            .authorized_put_resource_share(
                &access,
                ResourceType::Session,
                resource,
                ShareGrantInput {
                    grantee_type: "principal",
                    grantee_id: "prin_share_g1",
                    role_ref: "builtin:editor",
                    expires_at: None,
                },
            )
            .await
            .map_err(|error| format!("role change at limit: {error}"))?;
        assert_ne!(replaced.id, ids[0], "role change mints a new row");
        assert_eq!(
            active_grant_count(&store, &workspace, resource).await?,
            i64::from(MAX_ACTIVE_GRANTS_PER_RESOURCE as u32)
        );
        Ok(())
    }
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("grant limits");
}

#[tokio::test]
async fn per_grantee_limit_counts_workspace_wide_grants() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_pg").await;
    let outcome: Result<(), String> = async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_pg");
        let owner = "prin_share_owner";
        seed(
            &store,
            &workspace,
            owner,
            1,
            i64::from(MAX_ACTIVE_GRANTS_PER_GRANTEE as u32) + 2,
        )
        .await?;
        let grantee = "prin_share_g1";
        sqlx::query(
            "INSERT INTO resource_grants \
             (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, role_ref, \
              created_by_principal_id) \
             SELECT 'grnt_pg_' || g, $1, 'session', 'sesn_share_' || g, 'principal', $2, \
                    'builtin:viewer', 'prin_share_owner' \
             FROM generate_series(1, $3) g",
        )
        .bind(&workspace)
        .bind(grantee)
        .bind(i64::from(MAX_ACTIVE_GRANTS_PER_GRANTEE as u32))
        .execute(store.pool())
        .await
        .map_err(|error| format!("seed grants: {error}"))?;
        let subject = subject_context(owner, &workspace);
        let context = request_context();
        let access = owner_access(&subject, &context);
        let error = store
            .authorized_put_resource_share(
                &access,
                ResourceType::Session,
                "sesn_share_257",
                grant_input(grantee),
            )
            .await
            .expect_err("grantee at the per-grantee limit is rejected");
        assert_eq!(
            limit_code(&error),
            Some("grant_limit_exceeded"),
            "{error:?}"
        );
        assert_eq!(
            active_grant_count(&store, &workspace, "sesn_share_257").await?,
            0
        );
        // The same grantee on a resource they already hold replaces in place.
        let replaced = store
            .authorized_put_resource_share(
                &access,
                ResourceType::Session,
                "sesn_share_1",
                ShareGrantInput {
                    grantee_type: "principal",
                    grantee_id: grantee,
                    role_ref: "builtin:editor",
                    expires_at: None,
                },
            )
            .await
            .map_err(|error| format!("replace at limit: {error}"))?;
        assert_eq!(replaced.role_ref, "builtin:editor");
        Ok(())
    }
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("per-grantee grant limit");
}

#[tokio::test]
async fn concurrent_grant_creations_cannot_exceed_the_resource_limit() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_cc").await;
    let outcome: Result<(), String> = async {
        let store = Arc::new(connect_migrated(&fresh_url).await?);
        let workspace = unique("ws_cc");
        let owner = "prin_share_owner";
        let attempts = MAX_ACTIVE_GRANTS_PER_RESOURCE + 6;
        seed(&store, &workspace, owner, attempts, 1).await?;
        let mut tasks: JoinSet<(String, bool)> = JoinSet::new();
        for index in 1..=attempts {
            let store = Arc::clone(&store);
            let workspace = workspace.clone();
            tasks.spawn(async move {
                let subject = subject_context(owner, &workspace);
                let context = request_context();
                let access = owner_access(&subject, &context);
                let grantee = format!("prin_share_g{index}");
                let granted = store
                    .authorized_put_resource_share(
                        &access,
                        ResourceType::Session,
                        "sesn_share_1",
                        grant_input(&grantee),
                    )
                    .await
                    .is_ok();
                (grantee, granted)
            });
        }
        let mut accepted = 0usize;
        while let Some(result) = tasks.join_next().await {
            if result.expect("grant task").1 {
                accepted += 1;
            }
        }
        assert_eq!(
            accepted, MAX_ACTIVE_GRANTS_PER_RESOURCE,
            "the workspace lock serializes the per-resource count"
        );
        assert_eq!(
            active_grant_count(&store, &workspace, "sesn_share_1").await?,
            i64::from(MAX_ACTIVE_GRANTS_PER_RESOURCE as u32)
        );
        assert_eq!(
            audit_count(&store, &workspace, "grant.created").await?,
            i64::from(MAX_ACTIVE_GRANTS_PER_RESOURCE as u32)
        );
        Ok(())
    }
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("concurrent grant creation");
}

/// `timestamptz` stores whole microseconds, so a sub-microsecond expiry must
/// still make a repeated `PUT` idempotent.
#[tokio::test]
async fn sub_microsecond_expiry_stays_idempotent() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_exp").await;
    let outcome: Result<(), String> = async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_exp");
        let owner = "prin_share_owner";
        seed(&store, &workspace, owner, 1, 1).await?;
        let subject = subject_context(owner, &workspace);
        let context = request_context();
        let access = owner_access(&subject, &context);
        let expiry = "2030-01-01T00:00:00.123456789Z";
        let first = store
            .authorized_put_resource_share(
                &access,
                ResourceType::Session,
                "sesn_share_1",
                ShareGrantInput {
                    grantee_type: "principal",
                    grantee_id: "prin_share_g1",
                    role_ref: VIEWER,
                    expires_at: Some(expiry),
                },
            )
            .await
            .map_err(|error| format!("first: {error}"))?;
        assert_eq!(
            first.expires_at.expect("expiry").nanosecond(),
            123_456_000,
            "the stored expiry is whole microseconds"
        );
        let second = store
            .authorized_put_resource_share(
                &access,
                ResourceType::Session,
                "sesn_share_1",
                ShareGrantInput {
                    grantee_type: "principal",
                    grantee_id: "prin_share_g1",
                    role_ref: VIEWER,
                    expires_at: Some(expiry),
                },
            )
            .await
            .map_err(|error| format!("repeat: {error}"))?;
        assert_eq!(first.id, second.id, "the repeated grant is idempotent");
        assert_eq!(first.expires_at, second.expires_at);
        assert_eq!(
            active_grant_count(&store, &workspace, "sesn_share_1").await?,
            1
        );
        assert_eq!(audit_count(&store, &workspace, "grant.created").await?, 1);
        assert_eq!(audit_count(&store, &workspace, "grant.revoked").await?, 0);
        Ok(())
    }
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("sub-microsecond expiry idempotency");
}

#[tokio::test]
async fn orphan_and_grantee_revoke_queries_use_indexes() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_plan").await;
    let outcome: Result<(), String> = async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_plan");
        let owner = "prin_share_owner";
        seed(&store, &workspace, owner, 1, 3000).await?;
        sqlx::query(
            "INSERT INTO resource_grants \
             (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, role_ref, \
              created_by_principal_id) \
             SELECT 'grnt_plan_' || g, $1, CASE WHEN g % 2 = 0 THEN 'session' ELSE 'file' END, \
                    'sesn_share_' || (g % 2500 + 1), 'principal', 'prin_share_g1', \
                    'builtin:viewer', 'prin_share_owner' \
             FROM generate_series(1, 2500) g",
        )
        .bind(&workspace)
        .execute(store.pool())
        .await
        .map_err(|error| format!("seed grants: {error}"))?;
        let mut grantee_query = QueryBuilder::<Postgres>::new(
            "EXPLAIN (COSTS OFF) SELECT id, resource_type, resource_id, role_ref \
             FROM resource_grants WHERE workspace_id = ",
        );
        grantee_query
            .push_bind(&workspace)
            .push(" AND grantee_type = 'principal' AND grantee_id = ")
            .push_bind("prin_share_g1")
            .push(" AND revoked_at IS NULL ORDER BY resource_type, resource_id, id FOR UPDATE");
        let grantee_plan = grantee_query
            .build_query_scalar::<String>()
            .fetch_all(store.pool())
            .await
            .map_err(|error| error.to_string())?
            .join("\n");
        if !grantee_plan.contains("resource_grants_grantee_idx") {
            return Err(format!(
                "grantee revocation lock query missed the grantee index:\n{grantee_plan}"
            ));
        }

        let mut owned_query = QueryBuilder::<Postgres>::new(
            "EXPLAIN (COSTS OFF) SELECT id FROM sessions WHERE workspace_id = ",
        );
        owned_query
            .push_bind(&workspace)
            .push(" AND owner_subject_type = 'principal' AND owner_subject_id = ")
            .push_bind(owner)
            .push(" ORDER BY id FOR UPDATE");
        let owned_plan = owned_query
            .build_query_scalar::<String>()
            .fetch_all(store.pool())
            .await
            .map_err(|error| error.to_string())?
            .join("\n");
        if owned_plan.contains("Seq Scan on sessions") {
            return Err(format!(
                "orphaned resource enumeration full-scanned sessions:\n{owned_plan}"
            ));
        }
        Ok(())
    }
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("revocation query plans");
}
