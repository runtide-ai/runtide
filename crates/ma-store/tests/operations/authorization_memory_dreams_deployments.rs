// SPDX-License-Identifier: Apache-2.0

//! Query-plan regressions for compiled memory_store/dream/deployment scopes
//! and deployment-run parent joins plus real-Postgres authorized store
//! operations, grant revocation, and inherited deployment-run visibility.

use ma_domain::authorization::{
    AccessScope, AuthorizationContext, BUILTIN_EDITOR_ROLE, BUILTIN_MANAGER_ROLE,
    BUILTIN_OPERATOR_ROLE, BUILTIN_VIEWER_ROLE, CredentialKind, IsolationProfile, ResourceType,
    ScopePredicate, Subject, SubjectContext,
};
use ma_domain::identity::Role;
use ma_store::Store;
use ma_store::StoreError;
use ma_store::attribution::ResourceAttribution;
use ma_store::authorization::{ResourceTarget, push_access_scope};
use ma_store::deployments::NewDeployment;
use ma_store::kms::LocalKms;
use ma_store::memory::MemoryStoreUpdate;
use ma_store::resource_access::ResourceAccess;
use serde_json::json;
use sqlx::{Postgres, QueryBuilder};

use super::authorization_fixtures;
use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

async fn explain_query(
    store: &Store,
    workspace_id: &str,
    resource_type: ResourceType,
    scope: &AccessScope,
    prefix: &str,
    suffix: &str,
) -> Result<String, String> {
    let alias = if prefix.contains("deployment_runs r") {
        "d"
    } else {
        match resource_type {
            ResourceType::MemoryStore => "m",
            ResourceType::Dream | ResourceType::Deployment => "d",
            _ => "x",
        }
    };
    let target = ResourceTarget::for_table(alias, resource_type).expect("valid target");
    let mut builder = QueryBuilder::<Postgres>::new(prefix);
    builder.push_bind(workspace_id);
    builder.push(" AND ");
    push_access_scope(&mut builder, scope, &target).map_err(|error| error.to_string())?;
    builder.push(suffix);
    builder
        .build_query_scalar::<String>()
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())
        .map(|lines| lines.join("\n"))
}

async fn seed_plan_data(store: &Store, workspace_id: &str) -> Result<(), String> {
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
        .bind(workspace_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("workspace: {error}"))?;
    sqlx::query(
        "INSERT INTO memory_stores \
         (id, workspace_id, name, owner_subject_type, owner_subject_id, created_at) \
         SELECT 'memstore_plan_' || g, $1, 'plan', \
                CASE WHEN g > 5090 THEN NULL ELSE 'principal' END, \
                CASE WHEN g > 5090 THEN NULL WHEN g <= 10 THEN 'prin_alice' ELSE 'prin_x' || g END, \
                now() - (g || ' seconds')::interval \
         FROM generate_series(1, 5100) g",
    )
    .bind(workspace_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("memory stores: {error}"))?;
    sqlx::query(
        "INSERT INTO dreams \
         (id, workspace_id, inputs, outputs, status, model, created_at, \
          owner_subject_type, owner_subject_id) \
         SELECT 'drm_plan_' || g, $1, '[]'::jsonb, '[]'::jsonb, 'completed', '{}'::jsonb, \
                now() - (g || ' seconds')::interval, \
                CASE WHEN g > 5090 THEN NULL ELSE 'principal' END, \
                CASE WHEN g > 5090 THEN NULL WHEN g <= 10 THEN 'prin_alice' ELSE 'prin_x' || g END \
         FROM generate_series(1, 5100) g",
    )
    .bind(workspace_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("dreams: {error}"))?;
    sqlx::query(
        "INSERT INTO agents (id, workspace_id, name, latest_version) \
         VALUES ('agent_plan', $1, 'plan agent', 1)",
    )
    .bind(workspace_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("plan agent: {error}"))?;
    sqlx::query(
        "INSERT INTO environments (id, workspace_id, name, config) \
         VALUES ('env_plan', $1, 'plan environment', '{\"type\":\"self_hosted\"}'::jsonb)",
    )
    .bind(workspace_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("plan environment: {error}"))?;
    sqlx::query(
        "INSERT INTO deployments \
         (id, workspace_id, name, agent_id, agent_version, environment_id, initial_events, \
          status, revision, created_at, updated_at, owner_subject_type, owner_subject_id) \
         SELECT 'depl_plan_' || g, $1, 'plan', 'agent_plan', 1, 'env_plan', \
                '[]'::jsonb, 'active', 1, now() - (g || ' seconds')::interval, \
                now() - (g || ' seconds')::interval, \
                CASE WHEN g > 5090 THEN NULL ELSE 'principal' END, \
                CASE WHEN g > 5090 THEN NULL WHEN g <= 10 THEN 'prin_alice' ELSE 'prin_x' || g END \
         FROM generate_series(1, 5100) g",
    )
    .bind(workspace_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("deployments: {error}"))?;
    sqlx::query(
        "INSERT INTO deployment_runs \
         (id, workspace_id, deployment_id, agent_id, agent_version, trigger_type, revision, \
          created_at, updated_at) \
         SELECT 'drun_plan_' || g || '_' || k, $1, 'depl_plan_' || g, 'agent_plan', 1, 'manual', 1, \
                now() - ((g * 10 + k) || ' seconds')::interval, \
                now() - ((g * 10 + k) || ' seconds')::interval \
         FROM generate_series(1, 5100) g CROSS JOIN generate_series(1, 10) k",
    )
    .bind(workspace_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("deployment runs: {error}"))?;
    for (resource_type, prefix) in [
        ("memory_store", "memstore_plan_"),
        ("dream", "drm_plan_"),
        ("deployment", "depl_plan_"),
    ] {
        sqlx::query(
            "INSERT INTO resource_grants \
             (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, role_ref, \
              created_by_principal_id) \
             SELECT 'grnt_plan_' || $3 || '_' || g, $1, $2, $4 || (g * 10 + 50), \
                    'principal', 'prin_alice', 'builtin:viewer', 'prin_owner' \
             FROM generate_series(1, 20) g",
        )
        .bind(workspace_id)
        .bind(resource_type)
        .bind(resource_type)
        .bind(prefix)
        .execute(store.pool())
        .await
        .map_err(|error| format!("{resource_type} grants: {error}"))?;
        sqlx::query(
            "INSERT INTO resource_grants \
             (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, role_ref, \
              created_by_principal_id) \
             SELECT 'grnt_bg_' || $3 || '_' || g, $1, $2, $4 || (g * 3 + 1000), \
                    'principal', 'prin_other_' || g, 'builtin:viewer', 'prin_owner' \
             FROM generate_series(1, 300) g",
        )
        .bind(workspace_id)
        .bind(resource_type)
        .bind(resource_type)
        .bind(prefix)
        .execute(store.pool())
        .await
        .map_err(|error| format!("{resource_type} background grants: {error}"))?;
    }
    for statement in [
        "ANALYZE memory_stores",
        "ANALYZE dreams",
        "ANALYZE deployments",
        "ANALYZE deployment_runs",
        "ANALYZE resource_grants",
    ] {
        sqlx::query(statement)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

async fn explain_list_plans(store: &Store, workspace: &str) -> Result<(), String> {
    let owner_scope = AccessScope::Match(ScopePredicate::OwnerIs(Subject::principal("prin_alice")));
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
                Subject::workspace_members(workspace.to_owned()),
            ],
            allowed_roles: vec![
                BUILTIN_VIEWER_ROLE.to_owned(),
                BUILTIN_OPERATOR_ROLE.to_owned(),
                BUILTIN_EDITOR_ROLE.to_owned(),
                BUILTIN_MANAGER_ROLE.to_owned(),
            ],
        },
    ]));

    let queries = [
        (
            "memory store",
            ResourceType::MemoryStore,
            "memory_stores",
            "EXPLAIN (COSTS OFF) SELECT m.id FROM memory_stores m WHERE m.workspace_id = ",
            " AND m.archived_at IS NULL ORDER BY m.id DESC LIMIT 20",
        ),
        (
            "dream",
            ResourceType::Dream,
            "dreams",
            "EXPLAIN (COSTS OFF) SELECT d.id FROM dreams d WHERE d.workspace_id = ",
            " AND d.archived_at IS NULL ORDER BY d.created_at DESC, d.id DESC LIMIT 20",
        ),
        (
            "deployment",
            ResourceType::Deployment,
            "deployments",
            "EXPLAIN (COSTS OFF) SELECT d.id FROM deployments d WHERE d.workspace_id = ",
            " AND d.archived_at IS NULL ORDER BY d.created_at DESC, d.id DESC LIMIT 20",
        ),
        (
            "deployment_runs join",
            ResourceType::Deployment,
            "deployment_runs",
            "EXPLAIN (COSTS OFF) SELECT r.id FROM deployment_runs r \
             JOIN deployments d ON d.id = r.deployment_id AND d.workspace_id = r.workspace_id \
             WHERE r.workspace_id = ",
            " ORDER BY r.created_at DESC, r.id DESC LIMIT 20",
        ),
    ];
    for (label, resource_type, table, prefix, suffix) in queries {
        for (scope_label, scope) in [
            ("owner", &owner_scope),
            ("grant", &grant_scope),
            ("combined", &combined_scope),
        ] {
            let text =
                explain_query(store, workspace, resource_type, scope, prefix, suffix).await?;
            let seq_scan = format!("Seq Scan on {table}");
            if text.contains(&seq_scan) {
                return Err(format!(
                    "{label} {scope_label} plan full-scanned {table}:\n{text}"
                ));
            }
            let expected_index = match (resource_type, scope_label) {
                (ResourceType::MemoryStore, "owner") => "memory_stores_owner_list_idx",
                (ResourceType::Dream, "owner") => "dreams_owner_list_idx",
                (ResourceType::Deployment, "owner") => "deployments_owner_list_idx",
                _ => "",
            };
            if !expected_index.is_empty() && !text.contains(expected_index) {
                return Err(format!(
                    "{label} {scope_label} plan missed {expected_index}:\n{text}"
                ));
            }
            if scope_label == "grant"
                && !(text.contains("resource_grants_lookup_idx")
                    || text.contains("resource_grants_active_uniq")
                    || text.contains("resource_grants_grantee_idx"))
            {
                return Err(format!(
                    "{label} grant plan missed a resource_grants index:\n{text}"
                ));
            }
            if label == "deployment_runs join"
                && scope_label == "owner"
                && !text.contains("deployments_owner_list_idx")
            {
                return Err(format!(
                    "deployment_runs join missed deployment owner index:\n{text}"
                ));
            }
        }
    }
    let point_grant = explain_query(
        store,
        workspace,
        ResourceType::MemoryStore,
        &grant_scope,
        "EXPLAIN (COSTS OFF) SELECT m.id FROM memory_stores m WHERE m.workspace_id = ",
        " AND m.id = 'memstore_plan_60'",
    )
    .await?;
    if !(point_grant.contains("resource_grants_lookup_idx")
        || point_grant.contains("resource_grants_active_uniq"))
    {
        return Err(format!(
            "memory store point grant plan missed lookup/active unique index:\n{point_grant}"
        ));
    }
    Ok(())
}

#[tokio::test]
async fn compiled_memory_dream_deployment_plans_use_expected_indexes() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_mdd_plan").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_mdd_plan");
        seed_plan_data(&store, &workspace).await?;
        explain_list_plans(&store, &workspace).await
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("compiled memory/dream/deployment authorization query plans");
}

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

pub(super) async fn set_grant(
    store: &Store,
    workspace_id: &str,
    resource_type: &str,
    resource_id: &str,
    grantee_id: &str,
    role_ref: &str,
) -> Result<(), String> {
    sqlx::query(
        "DELETE FROM resource_grants \
         WHERE workspace_id = $1 AND resource_type = $2 AND resource_id = $3 \
           AND grantee_type = 'principal' AND grantee_id = $4 AND revoked_at IS NULL",
    )
    .bind(workspace_id)
    .bind(resource_type)
    .bind(resource_id)
    .bind(grantee_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("clear grant: {error}"))?;
    sqlx::query(
        "INSERT INTO resource_grants \
         (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, role_ref, \
          created_by_principal_id) \
         VALUES ($1, $2, $3, $4, 'principal', $5, $6, 'prin_alice')",
    )
    .bind(unique("grnt"))
    .bind(workspace_id)
    .bind(resource_type)
    .bind(resource_id)
    .bind(grantee_id)
    .bind(role_ref)
    .execute(store.pool())
    .await
    .map_err(|error| format!("insert grant: {error}"))?;
    Ok(())
}

async fn active_grants(
    store: &Store,
    workspace_id: &str,
    resource_type: &str,
    resource_id: &str,
) -> Result<i64, String> {
    sqlx::query_scalar(
        "SELECT count(*) FROM resource_grants \
         WHERE workspace_id = $1 AND resource_type = $2 AND resource_id = $3 \
           AND revoked_at IS NULL",
    )
    .bind(workspace_id)
    .bind(resource_type)
    .bind(resource_id)
    .fetch_one(store.pool())
    .await
    .map_err(|error| format!("active grants: {error}"))
}

#[tokio::test]
async fn authorized_memory_and_deployment_runs_follow_grants_and_revocation() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_mdd_ops").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_mdd_ops");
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
            owned_by_principal: None,
            inherited: None,
        };
        let store_id = unique("memstore");
        store
            .create_memory_store(
                &store_id,
                &workspace,
                "owned",
                "",
                &json!({}),
                attribution.clone(),
            )
            .await
            .map_err(|error| format!("create store: {error}"))?;

        let alice_subject = subject_context(&workspace, "prin_alice");
        let peer_subject = subject_context(&workspace, "prin_peer");
        let context = AuthorizationContext {
            credential: CredentialKind::HumanBoundKey,
            request_id: Some("req_mdd_ops".to_owned()),
        };
        let alice = access_for(&alice_subject, &context);
        let peer = access_for(&peer_subject, &context);

        store
            .authorized_get_memory_store(&alice, &store_id)
            .await
            .map_err(|error| format!("owner store read: {error}"))?;
        match store.authorized_get_memory_store(&peer, &store_id).await {
            Err(StoreError::NotFound) => {}
            other => return Err(format!("peer store read must be 404, got {other:?}")),
        }

        let memory_id = unique("mem");
        let version_id = unique("memver");
        let memory = store
            .authorized_create_memory(
                &alice,
                &memory_id,
                &version_id,
                &store_id,
                "/a.md",
                "a",
                None,
            )
            .await
            .map_err(|error| format!("owner memory create: {error}"))?;

        set_grant(
            &store,
            &workspace,
            "memory_store",
            &store_id,
            "prin_peer",
            BUILTIN_VIEWER_ROLE,
        )
        .await?;
        store
            .authorized_get_memory_store(&peer, &store_id)
            .await
            .map_err(|error| format!("granted store read: {error}"))?;
        store
            .authorized_get_memory(&peer, &store_id, &memory_id)
            .await
            .map_err(|error| format!("granted memory read: {error}"))?;
        store
            .authorized_list_memory_versions(&peer, &store_id, None, None, None, None, 10)
            .await
            .map_err(|error| format!("granted versions read: {error}"))?;
        match store
            .authorized_create_memory(
                &peer,
                &unique("mem2"),
                &unique("ver2"),
                &store_id,
                "/b.md",
                "b",
                None,
            )
            .await
        {
            Err(StoreError::Forbidden(_)) => {}
            other => return Err(format!("viewer memory create must be 403, got {other:?}")),
        }
        match store
            .authorized_update_memory(
                &peer,
                &store_id,
                &memory.id,
                &unique("ver3"),
                Some("changed".to_owned()),
                None,
                None,
                None,
            )
            .await
        {
            Err(StoreError::Forbidden(_)) => {}
            other => return Err(format!("viewer memory update must be 403, got {other:?}")),
        }
        match store
            .authorized_delete_memory(&peer, &store_id, &memory.id, &unique("ver4"), None, None)
            .await
        {
            Err(StoreError::Forbidden(_)) => {}
            other => return Err(format!("viewer memory delete must be 403, got {other:?}")),
        }

        // Editor grant: update memory, redact version, and update store metadata.
        set_grant(
            &store,
            &workspace,
            "memory_store",
            &store_id,
            "prin_peer",
            BUILTIN_EDITOR_ROLE,
        )
        .await?;
        store
            .authorized_update_memory(
                &peer,
                &store_id,
                &memory.id,
                &unique("ver5"),
                Some("edited".to_owned()),
                None,
                None,
                None,
            )
            .await
            .map_err(|error| format!("editor memory update: {error}"))?;
        store
            .authorized_redact_memory_version(&peer, &store_id, &version_id, None)
            .await
            .map_err(|error| format!("editor version redact: {error}"))?;
        store
            .authorized_update_memory_store(
                &peer,
                &store_id,
                MemoryStoreUpdate {
                    name: Some("renamed".to_owned()),
                    ..MemoryStoreUpdate::default()
                },
            )
            .await
            .map_err(|error| format!("editor store update: {error}"))?;

        // Manager grant revokes nothing until deletion; archive/delete revoke grants.
        let archive_store = unique("memstore_arch");
        store
            .create_memory_store(
                &archive_store,
                &workspace,
                "arch",
                "",
                &json!({}),
                attribution.clone(),
            )
            .await
            .map_err(|error| format!("create archive store: {error}"))?;
        set_grant(
            &store,
            &workspace,
            "memory_store",
            &archive_store,
            "prin_peer",
            BUILTIN_MANAGER_ROLE,
        )
        .await?;
        store
            .authorized_archive_memory_store(&alice, &archive_store)
            .await
            .map_err(|error| format!("owner store archive: {error}"))?;
        if active_grants(&store, &workspace, "memory_store", &archive_store).await? != 0 {
            return Err("archive must revoke active grants".to_owned());
        }
        match store
            .authorized_get_memory_store(&peer, &archive_store)
            .await
        {
            Err(StoreError::NotFound) => {}
            other => return Err(format!("archived store must be hidden, got {other:?}")),
        }
        let delete_store = unique("memstore_del");
        store
            .create_memory_store(
                &delete_store,
                &workspace,
                "del",
                "",
                &json!({}),
                attribution.clone(),
            )
            .await
            .map_err(|error| format!("create delete store: {error}"))?;
        set_grant(
            &store,
            &workspace,
            "memory_store",
            &delete_store,
            "prin_peer",
            BUILTIN_MANAGER_ROLE,
        )
        .await?;
        store
            .authorized_delete_memory_store(&alice, &delete_store)
            .await
            .map_err(|error| format!("owner store delete: {error}"))?;
        if active_grants(&store, &workspace, "memory_store", &delete_store).await? != 0 {
            return Err("delete must revoke active grants".to_owned());
        }

        // Deployment runs inherit the parent deployment owner/grant predicate.
        let kms = LocalKms::new("authz-mdd-test");
        let deployment_id = unique("depl");
        let deployment = store
            .create_deployment(
                &deployment_id,
                &workspace,
                &NewDeployment {
                    name: "deploy".to_owned(),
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
                attribution.clone(),
            )
            .await
            .map_err(|error| format!("create deployment: {error}"))?;
        let run_id = unique("drun");
        store
            .begin_manual_deployment_run(&workspace, &deployment_id, &run_id, deployment.revision)
            .await
            .map_err(|error| format!("begin manual run: {error}"))?;
        store
            .authorized_get_deployment_run(&alice, &run_id)
            .await
            .map_err(|error| format!("owner run read: {error}"))?;
        match store.authorized_get_deployment_run(&peer, &run_id).await {
            Err(StoreError::NotFound) => {}
            other => return Err(format!("peer run read must be 404, got {other:?}")),
        }
        if !store
            .authorized_list_deployment_runs(
                &peer,
                &ma_store::deployments::DeploymentRunListFilters::default(),
                20,
                None,
            )
            .await
            .map_err(|error| format!("peer run list: {error}"))?
            .is_empty()
        {
            return Err("peer run list must be empty without a grant".to_owned());
        }
        set_grant(
            &store,
            &workspace,
            "deployment",
            &deployment_id,
            "prin_peer",
            BUILTIN_VIEWER_ROLE,
        )
        .await?;
        store
            .authorized_get_deployment_run(&peer, &run_id)
            .await
            .map_err(|error| format!("granted run read: {error}"))?;
        let peer_runs = store
            .authorized_list_deployment_runs(
                &peer,
                &ma_store::deployments::DeploymentRunListFilters::default(),
                20,
                None,
            )
            .await
            .map_err(|error| format!("granted run list: {error}"))?;
        if !peer_runs.iter().any(|row| row.id == run_id) {
            return Err("granted run list missing run".to_owned());
        }
        sqlx::query(
            "UPDATE resource_grants SET revoked_at = now() \
             WHERE workspace_id = $1 AND resource_type = 'deployment' AND resource_id = $2",
        )
        .bind(&workspace)
        .bind(&deployment_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("revoke deployment grant: {error}"))?;
        match store.authorized_get_deployment_run(&peer, &run_id).await {
            Err(StoreError::NotFound) => {}
            other => return Err(format!("revoked run read must be 404, got {other:?}")),
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("authorized memory and deployment-run operations");
}
