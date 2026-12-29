// SPDX-License-Identifier: Apache-2.0

//! Store-level authorization matrix across isolation profiles, actor roles,
//! ownership and creator state, grant states, actions, visibility, wire errors,
//! and audit rows. Point and list paths must agree on active-grant semantics.

use ma_domain::authorization::{
    AuthorizationContext, BUILTIN_EDITOR_ROLE, BUILTIN_MANAGER_ROLE, BUILTIN_VIEWER_ROLE,
    CredentialKind, IsolationProfile, ResourceType, SubjectContext,
};
use ma_domain::identity::Role;
use ma_store::attribution::ResourceAttribution;
use ma_store::audit::AuditQuery;
use ma_store::memory::MemoryStoreUpdate;
use ma_store::resource_access::ResourceAccess;
use ma_store::sharing::ShareGrantInput;
use ma_store::{Store, StoreError};
use serde_json::json;
use time::{Duration, OffsetDateTime};

use super::authorization_fixtures;
use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

pub(super) const VIEWER: &str = BUILTIN_VIEWER_ROLE;
const EDITOR: &str = BUILTIN_EDITOR_ROLE;
const MANAGER: &str = BUILTIN_MANAGER_ROLE;
pub(super) const OWNER: &str = "prin_owner";
pub(super) const PEER: &str = "prin_peer";
pub(super) const ADMIN: &str = "prin_admin";
pub(super) const CREATOR: &str = "prin_creator";
const OWNER_LABEL: &str = "resource action not permitted";

#[derive(Debug, Clone, Copy)]
pub(super) enum GrantState {
    None,
    ActiveViewer,
    FutureViewer,
    ExpiredViewer,
    RevokedViewer,
    WorkspaceMembersViewer,
    ActiveEditor,
    ActiveManager,
}

#[derive(Debug, Clone, Copy)]
pub(super) enum MatrixAction {
    View,
    Use,
    Edit,
    Delete,
    Share,
    Transfer,
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Expected {
    Allow,
    NotFound,
    ForbiddenAction,
    ForbiddenCode(&'static str),
    ConflictCode(&'static str),
    InvalidCode(&'static str),
}

pub(super) fn context() -> AuthorizationContext {
    AuthorizationContext {
        credential: CredentialKind::HumanBoundKey,
        request_id: Some("req_matrix".to_owned()),
    }
}

pub(super) fn subject_context(
    workspace: &str,
    principal: &str,
    role: Role,
    human: bool,
    break_glass: Option<&str>,
) -> SubjectContext {
    authorization_fixtures::subject_context(workspace, principal, role, human, break_glass)
}

pub(super) fn access<'a>(
    subject: &'a SubjectContext,
    context: &'a AuthorizationContext,
    profile: IsolationProfile,
) -> ResourceAccess<'a> {
    authorization_fixtures::access(
        subject,
        context,
        profile,
        "api_key:key_matrix",
        Some("usr_matrix"),
    )
}

pub(super) async fn seed_fixture(store: &Store) -> Result<String, String> {
    let workspace = unique("ws_matrix");
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
        .bind(&workspace)
        .execute(store.pool())
        .await
        .map_err(|error| format!("workspace: {error}"))?;
    for principal in [OWNER, PEER, ADMIN] {
        sqlx::query("INSERT INTO users (id, display_name) VALUES ($1, $1)")
            .bind(principal)
            .execute(store.pool())
            .await
            .map_err(|error| format!("user {principal}: {error}"))?;
        sqlx::query(
            "INSERT INTO principals \
             (id, organization_id, workspace_id, kind, display_name, \
              identity_provider, external_subject) \
             VALUES ($1, 'org_default', $2, 'user', $1, 'https://issuer.matrix.test', $1)",
        )
        .bind(principal)
        .bind(&workspace)
        .execute(store.pool())
        .await
        .map_err(|error| format!("principal {principal}: {error}"))?;
        sqlx::query(
            "INSERT INTO workspace_memberships (workspace_id, user_id, principal_id) \
             VALUES ($1, $2, $2)",
        )
        .bind(&workspace)
        .bind(principal)
        .execute(store.pool())
        .await
        .map_err(|error| format!("membership {principal}: {error}"))?;
    }
    sqlx::query(
        "INSERT INTO principals \
         (id, organization_id, workspace_id, kind, display_name) \
         VALUES ($1, 'org_default', $2, 'service_account', 'creator')",
    )
    .bind(CREATOR)
    .bind(&workspace)
    .execute(store.pool())
    .await
    .map_err(|error| format!("creator: {error}"))?;
    Ok(workspace)
}

pub(super) async fn create_resource(
    store: &Store,
    workspace: &str,
    id: &str,
    owner: Option<&str>,
    creator: &str,
) -> Result<(), String> {
    store
        .create_memory_store(
            id,
            workspace,
            id,
            "",
            &json!({}),
            ResourceAttribution::resolved(
                "api_key:key_matrix",
                Some(creator.to_owned()),
                owner.is_some(),
            ),
        )
        .await
        .map(|_| ())
        .map_err(|error| format!("create {id}: {error}"))?;
    if let Some(owner) = owner {
        sqlx::query(
            "UPDATE memory_stores SET owner_subject_type = 'principal', owner_subject_id = $3 \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace)
        .bind(id)
        .bind(owner)
        .execute(store.pool())
        .await
        .map_err(|error| format!("owner {id}: {error}"))?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn insert_grant(
    store: &Store,
    workspace: &str,
    resource_id: &str,
    grantee_type: &str,
    grantee_id: &str,
    role_ref: &str,
    expires_at: Option<OffsetDateTime>,
    revoked_at: Option<OffsetDateTime>,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO resource_grants \
         (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, role_ref, \
          created_by_principal_id, expires_at, revoked_at) \
         VALUES ($1, $2, 'memory_store', $3, $4, $5, $6, 'prin_owner', $7, $8)",
    )
    .bind(unique("grnt"))
    .bind(workspace)
    .bind(resource_id)
    .bind(grantee_type)
    .bind(grantee_id)
    .bind(role_ref)
    .bind(expires_at)
    .bind(revoked_at)
    .execute(store.pool())
    .await
    .map_err(|error| format!("grant insert: {error}"))?;
    Ok(())
}

pub(super) async fn apply_grant(
    store: &Store,
    workspace: &str,
    resource_id: &str,
    state: GrantState,
) -> Result<(), String> {
    sqlx::query("DELETE FROM resource_grants WHERE workspace_id = $1 AND resource_id = $2")
        .bind(workspace)
        .bind(resource_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("clear grants: {error}"))?;
    let now = OffsetDateTime::now_utc();
    match state {
        GrantState::None => Ok(()),
        GrantState::ActiveViewer => {
            insert_grant(
                store,
                workspace,
                resource_id,
                "principal",
                PEER,
                VIEWER,
                None,
                None,
            )
            .await
        }
        GrantState::FutureViewer => {
            insert_grant(
                store,
                workspace,
                resource_id,
                "principal",
                PEER,
                VIEWER,
                Some(now + Duration::hours(1)),
                None,
            )
            .await
        }
        GrantState::ExpiredViewer => {
            insert_grant(
                store,
                workspace,
                resource_id,
                "principal",
                PEER,
                VIEWER,
                Some(now - Duration::hours(1)),
                None,
            )
            .await
        }
        GrantState::RevokedViewer => {
            insert_grant(
                store,
                workspace,
                resource_id,
                "principal",
                PEER,
                VIEWER,
                None,
                Some(now - Duration::minutes(1)),
            )
            .await
        }
        GrantState::WorkspaceMembersViewer => {
            insert_grant(
                store,
                workspace,
                resource_id,
                "workspace_members",
                workspace,
                VIEWER,
                None,
                None,
            )
            .await
        }
        GrantState::ActiveEditor => {
            insert_grant(
                store,
                workspace,
                resource_id,
                "principal",
                PEER,
                EDITOR,
                None,
                None,
            )
            .await
        }
        GrantState::ActiveManager => {
            insert_grant(
                store,
                workspace,
                resource_id,
                "principal",
                PEER,
                MANAGER,
                None,
                None,
            )
            .await
        }
    }
}

pub(super) async fn audit_count(
    store: &Store,
    workspace: &str,
    action: &str,
    resource_id: Option<&str>,
    outcome: &str,
    principal_id: Option<&str>,
) -> Result<i64, String> {
    sqlx::query_scalar(
        "SELECT count(*) FROM audit_log \
         WHERE workspace_id = $1 AND action = $2 AND outcome = $3 \
           AND ($4::text IS NULL OR resource_id = $4) \
           AND ($5::text IS NULL OR principal_id = $5)",
    )
    .bind(workspace)
    .bind(action)
    .bind(outcome)
    .bind(resource_id)
    .bind(principal_id)
    .fetch_one(store.pool())
    .await
    .map_err(|error| format!("audit count {action}: {error}"))
}

pub(super) fn expect_outcome<T>(
    result: Result<T, StoreError>,
    expected: Expected,
) -> Result<(), String> {
    match (result, expected) {
        (Ok(_), Expected::Allow) => Ok(()),
        (Err(StoreError::NotFound), Expected::NotFound) => Ok(()),
        (Err(StoreError::Forbidden(message)), Expected::ForbiddenAction)
            if message == OWNER_LABEL =>
        {
            Ok(())
        }
        (Err(StoreError::ForbiddenCoded { code, .. }), Expected::ForbiddenCode(want))
            if code == want =>
        {
            Ok(())
        }
        (Err(StoreError::ConflictCoded { code, .. }), Expected::ConflictCode(want))
            if code == want =>
        {
            Ok(())
        }
        (Err(StoreError::InvalidCoded { code, .. }), Expected::InvalidCode(want))
            if code == want =>
        {
            Ok(())
        }
        (Err(error), expected) => Err(format!("expected {expected:?}, got {error:?}")),
        (Ok(_), expected) => Err(format!("expected {expected:?}, got Ok")),
    }
}

async fn perform_action(
    store: &Store,
    access: &ResourceAccess<'_>,
    resource_id: &str,
    action: MatrixAction,
) -> Result<(), StoreError> {
    match action {
        MatrixAction::View => store
            .authorized_get_memory_store(access, resource_id)
            .await
            .map(|_| ()),
        MatrixAction::Use => {
            let memory_id = unique("mtx_mem");
            let version_id = unique("mtx_ver");
            store
                .authorized_create_memory(
                    access,
                    &memory_id,
                    &version_id,
                    resource_id,
                    "/matrix.md",
                    "matrix",
                    None,
                )
                .await
                .map(|_| ())
        }
        MatrixAction::Edit => store
            .authorized_update_memory_store(
                access,
                resource_id,
                MemoryStoreUpdate {
                    name: Some("matrix renamed".to_owned()),
                    ..MemoryStoreUpdate::default()
                },
            )
            .await
            .map(|_| ()),
        MatrixAction::Delete => store
            .authorized_delete_memory_store(access, resource_id)
            .await
            .map(|_| ()),
        MatrixAction::Share => store
            .authorized_put_resource_share(
                access,
                ResourceType::MemoryStore,
                resource_id,
                ShareGrantInput {
                    grantee_type: "principal",
                    grantee_id: CREATOR,
                    role_ref: VIEWER,
                    expires_at: None,
                },
            )
            .await
            .map(|_| ()),
        MatrixAction::Transfer => store
            .authorized_transfer_resource_owner(
                access,
                ResourceType::MemoryStore,
                resource_id,
                CREATOR,
            )
            .await
            .map(|_| ()),
    }
}

pub(super) async fn check_action(
    store: &Store,
    access: &ResourceAccess<'_>,
    workspace: &str,
    action: MatrixAction,
    grant_state: GrantState,
    expected: Expected,
    label: &str,
) -> Result<(), String> {
    let resource_id = unique("mem_matrix");
    create_resource(store, workspace, &resource_id, Some(OWNER), OWNER).await?;
    apply_grant(store, workspace, &resource_id, grant_state).await?;
    let result = perform_action(store, access, &resource_id, action).await;
    expect_outcome(result, expected).map_err(|error| format!("{label}: {error}"))
}

#[tokio::test]
async fn grant_state_matrix_point_and_list_agree_across_profiles() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_matrix").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = seed_fixture(&store).await?;
        let context = context();
        let states = [
            ("none", GrantState::None),
            ("active", GrantState::ActiveViewer),
            ("future", GrantState::FutureViewer),
            ("expired", GrantState::ExpiredViewer),
            ("revoked", GrantState::RevokedViewer),
            ("members", GrantState::WorkspaceMembersViewer),
        ];
        for profile in IsolationProfile::ALL {
            let peer_subject = subject_context(&workspace, PEER, Role::Developer, true, None);
            let peer = access(&peer_subject, &context, profile);
            for (label, state) in states {
                let resource_id = unique(&format!("mem_{}_{}", profile.as_str(), label));
                create_resource(&store, &workspace, &resource_id, Some(OWNER), OWNER).await?;
                apply_grant(&store, &workspace, &resource_id, state).await?;
                let expected_visible = match profile {
                    IsolationProfile::WorkspaceShared => true,
                    IsolationProfile::OwnerScoped => !matches!(
                        state,
                        GrantState::None | GrantState::ExpiredViewer | GrantState::RevokedViewer
                    ),
                    IsolationProfile::OwnerScopedStrict => matches!(
                        state,
                        GrantState::ActiveViewer
                            | GrantState::FutureViewer
                            | GrantState::ActiveEditor
                            | GrantState::ActiveManager
                    ),
                };
                let point_visible =
                    match store.authorized_get_memory_store(&peer, &resource_id).await {
                        Ok(_) => true,
                        Err(StoreError::NotFound) => false,
                        Err(error) => {
                            return Err(format!(
                                "{} {label} point unexpected: {error:?}",
                                profile.as_str()
                            ));
                        }
                    };
                if point_visible != expected_visible {
                    return Err(format!(
                        "{} {label}: point visible {point_visible}, expected {expected_visible}",
                        profile.as_str()
                    ));
                }
                let rows = store
                    .authorized_list_memory_stores(&peer, false, None, None, None, 1_000, None)
                    .await
                    .map_err(|error| format!("{} {label} list: {error:?}", profile.as_str()))?;
                let list_visible = rows.iter().any(|row| row.id == resource_id);
                if list_visible != point_visible {
                    return Err(format!(
                        "{} {label}: point {point_visible} vs list {list_visible}",
                        profile.as_str()
                    ));
                }
                if matches!(state, GrantState::ExpiredViewer | GrantState::RevokedViewer)
                    && profile.is_owner_scoped()
                    && (point_visible || list_visible)
                {
                    return Err(format!(
                        "{} {label}: expired/revoked grant must be inactive on point and list",
                        profile.as_str()
                    ));
                }
            }
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("grant state matrix");
}

#[tokio::test]
async fn list_audit_details_are_profile_gated_and_preserve_payload() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_matrix_det").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = seed_fixture(&store).await?;
        let request_context = context();
        let details = json!({
            "operation": "list",
            "include_archived": true,
            "agent_id": "agt_filter",
            "status": "active",
            "created_gte": "2030-01-01T00:00:00Z",
            "after_id": "sesn_after",
            "limit": 25,
        });
        for (profile, break_glass) in [
            (IsolationProfile::WorkspaceShared, None),
            (IsolationProfile::OwnerScoped, None),
            (IsolationProfile::OwnerScopedStrict, Some("incident-7")),
        ] {
            sqlx::query(
                "DELETE FROM audit_log WHERE workspace_id = $1 AND action = 'memory_store.list'",
            )
            .bind(&workspace)
            .execute(store.pool())
            .await
            .map_err(|error| format!("clear list audits: {error}"))?;
            let admin_subject = subject_context(&workspace, ADMIN, Role::Admin, true, break_glass);
            let admin = access(&admin_subject, &request_context, profile);
            store
                .authorized_list_memory_stores(&admin, false, None, None, None, 25, Some(&details))
                .await
                .map_err(|error| format!("{} list: {error}", profile.as_str()))?;
            let rows = store
                .list_audit_log(&AuditQuery {
                    workspace_id: workspace.clone(),
                    action: Some("memory_store.list".to_owned()),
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
                .map_err(|error| format!("{} list audit: {error}", profile.as_str()))?;
            match profile {
                IsolationProfile::WorkspaceShared => {
                    if !rows.is_empty() {
                        return Err(format!(
                            "workspace_shared must not emit list audit rows: {rows:?}"
                        ));
                    }
                }
                IsolationProfile::OwnerScoped => {
                    if rows.len() != 1 {
                        return Err(format!("owner_scoped list audit rows: {rows:?}"));
                    }
                    if rows[0].details.as_ref() != Some(&details) {
                        return Err(format!(
                            "owner_scoped list details changed: {:?}",
                            rows[0].details
                        ));
                    }
                }
                IsolationProfile::OwnerScopedStrict => {
                    if rows.len() != 1 {
                        return Err(format!("owner_scoped_strict list audit rows: {rows:?}"));
                    }
                    let mut expected = details.as_object().cloned().unwrap_or_default();
                    expected.insert("break_glass_reason".to_owned(), json!("incident-7"));
                    if rows[0].details.as_ref() != Some(&json!(expected)) {
                        return Err(format!(
                            "strict list details changed: {:?}",
                            rows[0].details
                        ));
                    }
                }
            }
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("list audit details profile gating");
}

#[tokio::test]
async fn active_grant_audits_match_point_and_list_predicates() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_matrix_aud").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = seed_fixture(&store).await?;
        let context = context();
        for profile in [
            IsolationProfile::WorkspaceShared,
            IsolationProfile::OwnerScoped,
            IsolationProfile::OwnerScopedStrict,
        ] {
            sqlx::query("DELETE FROM resource_grants WHERE workspace_id = $1")
                .bind(&workspace)
                .execute(store.pool())
                .await
                .map_err(|error| format!("clear profile grants: {error}"))?;
            sqlx::query("DELETE FROM memory_stores WHERE workspace_id = $1")
                .bind(&workspace)
                .execute(store.pool())
                .await
                .map_err(|error| format!("clear profile resources: {error}"))?;
            let peer_subject = subject_context(&workspace, PEER, Role::Developer, true, None);
            let peer = access(&peer_subject, &context, profile);
            let resource_id = unique(&format!("mem_aud_{}", profile.as_str()));
            create_resource(&store, &workspace, &resource_id, Some(OWNER), OWNER).await?;
            for (label, state, expect_allow_audit) in [
                ("active", GrantState::ActiveViewer, true),
                ("future", GrantState::FutureViewer, true),
                ("expired", GrantState::ExpiredViewer, false),
                ("revoked", GrantState::RevokedViewer, false),
            ] {
                apply_grant(&store, &workspace, &resource_id, state).await?;
                let view_before = audit_count(
                    &store,
                    &workspace,
                    "memory_store.view",
                    Some(&resource_id),
                    "allow",
                    Some(PEER),
                )
                .await?;
                let point = store.authorized_get_memory_store(&peer, &resource_id).await;
                let point_allowed = match point {
                    Ok(_) => true,
                    Err(StoreError::NotFound) => false,
                    Err(error) => return Err(format!("point {label}: {error:?}")),
                };
                let point_allow_grant_audit = profile.is_owner_scoped() && expect_allow_audit;
                if point_allowed && point_allow_grant_audit {
                    let after = audit_count(
                        &store,
                        &workspace,
                        "memory_store.view",
                        Some(&resource_id),
                        "allow",
                        Some(PEER),
                    )
                    .await?;
                    if after != view_before + 1 {
                        return Err(format!(
                            "{} {label}: point grant allow audit missing",
                            profile.as_str()
                        ));
                    }
                }
                let list_before = audit_count(
                    &store,
                    &workspace,
                    "memory_store.list",
                    None,
                    "allow",
                    Some(PEER),
                )
                .await?;
                let rows = store
                    .authorized_list_memory_stores(&peer, false, None, None, None, 1_000, None)
                    .await
                    .map_err(|error| format!("list {label}: {error:?}"))?;
                let list_contains = rows.iter().any(|row| row.id == resource_id);
                if list_contains != point_allowed {
                    return Err(format!(
                        "{} {label}: point {point_allowed} vs list {list_contains}",
                        profile.as_str()
                    ));
                }
                let list_after = audit_count(
                    &store,
                    &workspace,
                    "memory_store.list",
                    None,
                    "allow",
                    Some(PEER),
                )
                .await?;
                let list_allow_audit = profile.is_owner_scoped() && expect_allow_audit;
                let delta = list_after - list_before;
                if list_allow_audit && delta != 1 {
                    return Err(format!(
                        "{} {label}: expected one list grant audit, got delta {delta}",
                        profile.as_str()
                    ));
                }
                if !list_allow_audit && delta != 0 {
                    return Err(format!(
                        "{} {label}: unexpected list audit delta {delta}",
                        profile.as_str()
                    ));
                }
            }
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("active grant audit matrix");
}
