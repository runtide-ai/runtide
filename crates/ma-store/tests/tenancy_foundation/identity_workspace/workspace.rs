// SPDX-License-Identifier: Apache-2.0

use ma_domain::identity::Role;
use ma_domain::{AuthSource, ErrorCode, UserAuthContext};
use ma_store::authority::{ActorAuthority, CredentialSource};
use ma_store::principal::NewPrincipal;
use ma_store::{Store, StoreError};

use super::FIXTURE_ISSUER;
use crate::support::db::{
    connect_migrated, create_temp_database, database_url, drop_temp_database, unique,
    with_temp_database,
};
use crate::support::rls;

fn authority(workspace_id: &str, principal_id: &str, role: Role) -> ActorAuthority {
    ActorAuthority::new(
        workspace_id,
        Some(principal_id.to_owned()),
        role,
        role.scopes(),
        CredentialSource::WorkspaceApiKey,
    )
}

fn user_context(user_id: &str, subject: &str, display: &str) -> UserAuthContext {
    UserAuthContext {
        user_id: user_id.to_owned(),
        issuer: FIXTURE_ISSUER.to_owned(),
        subject: subject.to_owned(),
        display_name: display.to_owned(),
        email: None,
        auth_source: AuthSource::Oidc,
    }
}

async fn canonical_principal(store: &Store, workspace_id: &str) -> Result<String, String> {
    ma_store::identity::canonical_workspace_principal_id(store.pool(), workspace_id)
        .await
        .map_err(|error| error.to_string())
}

async fn add_member(
    store: &Store,
    owner_authority: &ActorAuthority,
    subject: &str,
    display: &str,
    role: &str,
) -> Result<(String, String), String> {
    let resolved = store
        .resolve_oidc_identity(FIXTURE_ISSUER, subject, display)
        .await
        .map_err(|error| error.to_string())?;
    let invitation = store
        .create_invitation(owner_authority, &unique("invt"), role)
        .await
        .map_err(|error| format!("create {role} invitation: {error}"))?;
    let accepted = store
        .accept_invitation(
            &user_context(&resolved.user_id, subject, display),
            &invitation.token,
        )
        .await
        .map_err(|error| format!("accept {role} invitation: {error}"))?;
    Ok((resolved.user_id, accepted.principal_id))
}

fn coded_code(error: &StoreError) -> Option<&'static str> {
    match error {
        StoreError::InvalidCoded { code, .. }
        | StoreError::ForbiddenCoded { code, .. }
        | StoreError::ConflictCoded { code, .. }
        | StoreError::RateLimitedCoded { code, .. } => Some(code),
        _ => None,
    }
}

#[tokio::test]
async fn workspace_create_list_and_context_store() {
    with_temp_database("runtide_workspaces", |url| async move {
        let store = connect_migrated(&url)
            .await
            .map_err(|error| error.to_string())?;
        let alice = store
            .resolve_oidc_identity(FIXTURE_ISSUER, "ws-alice", "Alice Global")
            .await
            .map_err(|error| error.to_string())?;
        let bob = store
            .resolve_oidc_identity(FIXTURE_ISSUER, "ws-bob", "Bob Global")
            .await
            .map_err(|error| error.to_string())?;
        let workspace_id = unique("ws_identity");
        let name = unique("Workspace");
        let workspace = store
            .create_workspace(
                &workspace_id,
                &name,
                &alice.user_id,
                FIXTURE_ISSUER,
                "ws-alice",
                "Alice Global",
            )
            .await
            .map_err(|error| error.to_string())?;
        if workspace.id != workspace_id || workspace.name != name || workspace.archived_at.is_some()
        {
            return Err(format!("unexpected created workspace: {workspace:?}"));
        }
        let canonical = canonical_principal(&store, &workspace_id).await?;
        let canonical_row: (String, String) = sqlx::query_as(
            "SELECT p.kind, r.role FROM principals p \
             JOIN principal_roles r ON r.workspace_id = p.workspace_id AND r.principal_id = p.id \
             WHERE p.workspace_id = $1 AND p.id = $2",
        )
        .bind(&workspace_id)
        .bind(&canonical)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if canonical_row != ("service_account".to_owned(), "owner".to_owned()) {
            return Err(format!(
                "unexpected canonical service principal: {canonical_row:?}"
            ));
        }
        let access = store
            .get_active_human_workspace_access(&workspace_id, &alice.user_id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "owner membership missing".to_owned())?;
        if access.principal_kind != "user"
            || access.principal_display_name != "Alice Global"
            || access.roles != vec!["owner".to_owned()]
        {
            return Err(format!("unexpected human owner access: {access:?}"));
        }
        let audit_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM audit_log \
             WHERE workspace_id = $1 AND action IN ('workspace.create', 'principal.create')",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if audit_count != 2 {
            return Err(format!(
                "expected workspace/principal audit rows, got {audit_count}"
            ));
        }
        let listed = store
            .list_user_workspaces(&alice.user_id)
            .await
            .map_err(|error| error.to_string())?;
        if listed.len() != 1
            || listed[0].workspace_id != workspace_id
            || listed[0].workspace_name != name
            || listed[0].role.as_deref() != Some("owner")
            || listed[0].archived_at.is_some()
        {
            return Err(format!("unexpected workspace list: {listed:?}"));
        }
        if !store
            .list_user_workspaces(&bob.user_id)
            .await
            .map_err(|error| error.to_string())?
            .is_empty()
        {
            return Err("other user must not see foreign workspace".to_owned());
        }

        // A duplicate Workspace name maps to the coded conflict without leaking holder details.
        let duplicate = store
            .create_workspace(
                &unique("ws_identity_dup"),
                &name,
                &bob.user_id,
                FIXTURE_ISSUER,
                "ws-bob",
                "Bob Global",
            )
            .await;
        match &duplicate {
            Err(error)
                if coded_code(error) == Some(ErrorCode::WorkspaceNameConflict.as_str())
                    && error.to_string() == "workspace name already exists" => {}
            other => return Err(format!("unexpected duplicate workspace result: {other:?}")),
        }

        // Archived Workspaces remain visible in the list and read-only context
        // access for active members, and disappear for non-members.
        sqlx::query("UPDATE workspaces SET archived_at = now() WHERE id = $1")
            .bind(&workspace_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        let archived_list = store
            .list_user_workspaces(&alice.user_id)
            .await
            .map_err(|error| error.to_string())?;
        if archived_list.len() != 1 || archived_list[0].archived_at.is_none() {
            return Err(format!(
                "archived membership missing archive state: {archived_list:?}"
            ));
        }
        let archived_access = store
            .get_active_human_workspace_access(&workspace_id, &alice.user_id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "archived member must remain readable".to_owned())?;
        if archived_access.workspace.archived_at.is_none() {
            return Err("context workspace must include archived_at".to_owned());
        }
        if store
            .get_active_human_workspace_access(&workspace_id, &bob.user_id)
            .await
            .map_err(|error| error.to_string())?
            .is_some()
        {
            return Err("non-member must not resolve access".to_owned());
        }
        let canonical_access = store
            .get_workspace_access_for_principal(&workspace_id, None)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "canonical principal access missing".to_owned())?;
        if canonical_access.principal_id != canonical
            || canonical_access.principal_kind != "service_account"
            || canonical_access.roles != vec!["owner".to_owned()]
        {
            return Err(format!(
                "unexpected canonical key access: {canonical_access:?}"
            ));
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn workspace_create_and_accept_scope_writes_under_application_role() {
    let base_admin = Store::connect(&database_url())
        .await
        .expect("base admin connect");
    rls::require_role_capability(&base_admin).await;
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_identity_ws_app").await;
    let (role_name, role_password) = rls::role_identity("runtide_identity_ws_app");
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let admin = connect_migrated(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        rls::create_role(
            &admin,
            &role_name,
            &role_password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        admin.pool().close().await;
        let app =
            rls::connect_role(&rls::role_url(&fresh_url, &role_name, &role_password)?).await?;
        let alice = app
            .resolve_oidc_identity(FIXTURE_ISSUER, "app-alice", "App Alice")
            .await
            .map_err(|error| error.to_string())?;
        let workspace_id = unique("ws_app_scope");
        let workspace_name = unique("App Scope WS");
        app.create_workspace(
            &workspace_id,
            &workspace_name,
            &alice.user_id,
            FIXTURE_ISSUER,
            "app-alice",
            "App Alice",
        )
        .await
        .map_err(|error| format!("app-role workspace create: {error}"))?;
        let blind_members: i64 = sqlx::query_scalar("SELECT count(*) FROM workspace_memberships")
            .fetch_one(app.pool())
            .await
            .map_err(|error| error.to_string())?;
        if blind_members != 0 {
            return Err(format!("unset context saw memberships: {blind_members}"));
        }
        let canonical = canonical_principal(&app, &workspace_id).await?;
        let owner = authority(&workspace_id, &canonical, Role::Owner);
        let invitation = app
            .create_invitation(&owner, &unique("invt"), "developer")
            .await
            .map_err(|error| format!("app-role invite create: {error}"))?;
        let bob = app
            .resolve_oidc_identity(FIXTURE_ISSUER, "app-bob", "App Bob")
            .await
            .map_err(|error| error.to_string())?;
        app.accept_invitation(
            &user_context(&bob.user_id, "app-bob", "App Bob"),
            &invitation.token,
        )
        .await
        .map_err(|error| format!("app-role accept: {error}"))?;
        let other_ws = unique("ws_app_other");
        app.create_workspace(
            &other_ws,
            &unique("App Other WS"),
            &alice.user_id,
            FIXTURE_ISSUER,
            "app-alice",
            "App Alice",
        )
        .await
        .map_err(|error| error.to_string())?;
        let bob_workspaces = app
            .list_user_workspaces(&bob.user_id)
            .await
            .map_err(|error| error.to_string())?;
        if bob_workspaces.len() != 1 || bob_workspaces[0].workspace_id != workspace_id {
            return Err(format!(
                "accept must write only target workspace: {bob_workspaces:?}"
            ));
        }
        for (workspace, expected) in [(&workspace_id, 2_i64), (&other_ws, 1_i64)] {
            let visible: i64 = app
                .with_workspace_context(workspace.as_str(), async {
                    sqlx::query_scalar("SELECT count(*) FROM workspace_memberships")
                        .fetch_one(app.pool())
                        .await
                        .map_err(|error| error.to_string())
                })
                .await?;
            if visible != expected {
                return Err(format!(
                    "workspace {workspace} saw {visible} memberships, expected {expected}"
                ));
            }
        }
        Ok::<(), String>(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    rls::drop_role(&base_admin, &role_name).await;
    outcome.expect("app-role scoped workspace create/accept");
}

#[tokio::test]
async fn member_removal_matrix_cleanup_and_authority() {
    with_temp_database("runtide_identity_members", |url| async move {
        let store = connect_migrated(&url)
            .await
            .map_err(|error| error.to_string())?;
        let alice = store
            .resolve_oidc_identity(FIXTURE_ISSUER, "rm-alice", "Removal Alice")
            .await
            .map_err(|error| error.to_string())?;
        let workspace_id = unique("ws_identity_members");
        store
            .create_workspace(
                &workspace_id,
                &unique("Members Workspace"),
                &alice.user_id,
                FIXTURE_ISSUER,
                "rm-alice",
                "Removal Alice",
            )
            .await
            .map_err(|error| error.to_string())?;
        let owner_access = store
            .get_active_human_workspace_access(&workspace_id, &alice.user_id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "owner access missing".to_owned())?;
        let owner_authority = authority(&workspace_id, &owner_access.principal_id, Role::Owner);

        let (_bob_user, bob_principal) = add_member(
            &store,
            &owner_authority,
            "rm-bob",
            "Removal Bob",
            "developer",
        )
        .await?;
        let (_carol_user, carol_principal) = add_member(
            &store,
            &owner_authority,
            "rm-carol",
            "Removal Carol",
            "admin",
        )
        .await?;
        let (_dave_user, dave_principal) = add_member(
            &store,
            &owner_authority,
            "rm-dave",
            "Removal Dave",
            "developer",
        )
        .await?;
        store
            .revoke_principal_role(
                &workspace_id,
                &dave_principal,
                Role::Developer,
                &owner_authority,
            )
            .await
            .map_err(|error| format!("demote dave: {error}"))?;
        store
            .grant_principal_role(
                &workspace_id,
                &dave_principal,
                Role::Viewer,
                &owner_authority,
            )
            .await
            .map_err(|error| format!("grant dave viewer: {error}"))?;
        let admin_authority = authority(&workspace_id, &carol_principal, Role::Admin);

        // Principal-bound key is revoked by member removal; admin can remove
        // developer but not viewer/owner.
        let key = store
            .create_api_key_for_principal(
                &workspace_id,
                &bob_principal,
                &unique("key_member"),
                &[ma_domain::Scope::WorkspaceRead],
                &owner_authority,
            )
            .await
            .map_err(|error| error.to_string())?;
        let removed = store
            .remove_workspace_member(&admin_authority, &bob_principal)
            .await
            .map_err(|error| format!("admin removes developer: {error}"))?;
        if removed.principal_id != bob_principal {
            return Err(format!("unexpected removed member: {removed:?}"));
        }
        let key_revoked: Option<time::OffsetDateTime> =
            sqlx::query_scalar("SELECT revoked_at FROM api_keys WHERE id = $1")
                .bind(&key.id)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if key_revoked.is_none() {
            return Err("principal-bound key must be revoked on removal".to_owned());
        }
        let bob_state: (bool, bool) = sqlx::query_as(
            "SELECT p.disabled_at IS NOT NULL, m.removed_at IS NOT NULL \
             FROM principals p JOIN workspace_memberships m \
               ON m.workspace_id = p.workspace_id AND m.principal_id = p.id \
             WHERE p.workspace_id = $1 AND p.id = $2",
        )
        .bind(&workspace_id)
        .bind(&bob_principal)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if bob_state != (true, true) {
            return Err(format!("removed member state not disabled: {bob_state:?}"));
        }
        let admin_remove_viewer = store
            .remove_workspace_member(&admin_authority, &dave_principal)
            .await;
        if !matches!(admin_remove_viewer, Err(StoreError::Forbidden(_))) {
            return Err(format!(
                "admin must not remove viewer: {admin_remove_viewer:?}"
            ));
        }
        let remove_owner = store
            .remove_workspace_member(&admin_authority, &owner_access.principal_id)
            .await;
        if coded_code(&remove_owner.unwrap_err()) != Some(ErrorCode::OwnerRoleImmutable.as_str()) {
            return Err("owner removal must return owner_role_immutable".to_owned());
        }
        let self_remove = store
            .remove_workspace_member(&owner_authority, &owner_access.principal_id)
            .await;
        if coded_code(&self_remove.unwrap_err()) != Some(ErrorCode::OwnerRoleImmutable.as_str()) {
            return Err("owner self-removal must return owner_role_immutable".to_owned());
        }

        // Pending invitations created by a removed/demoted member are revoked.
        let pending = store
            .create_invitation(&admin_authority, &unique("invt"), "developer")
            .await
            .map_err(|error| format!("admin invites developer: {error}"))?;
        store
            .revoke_principal_role(
                &workspace_id,
                &carol_principal,
                Role::Admin,
                &owner_authority,
            )
            .await
            .map_err(|error| format!("owner demotes admin: {error}"))?;
        let revoked_at: Option<time::OffsetDateTime> =
            sqlx::query_scalar("SELECT revoked_at FROM workspace_invitations WHERE id = $1")
                .bind(&pending.id)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if revoked_at.is_none() {
            return Err("demotion must invalidate pending invitations".to_owned());
        }
        let removed_admin = store
            .remove_workspace_member(&owner_authority, &carol_principal)
            .await
            .map_err(|error| format!("owner removes admin: {error}"))?;
        if removed_admin.principal_id != carol_principal {
            return Err("owner must remove admin member".to_owned());
        }
        let removed_viewer = store
            .remove_workspace_member(&owner_authority, &dave_principal)
            .await
            .map_err(|error| format!("owner removes viewer: {error}"))?;
        if removed_viewer.principal_id != dave_principal {
            return Err("owner must remove viewer member".to_owned());
        }

        // Authority and archived-state checks on key creation and service principal writes.
        let admin_key = store
            .create_api_key_for_principal(
                &workspace_id,
                &owner_access.principal_id,
                &unique("key_owner_target"),
                &[ma_domain::Scope::WorkspaceRead],
                &admin_authority,
            )
            .await;
        if !matches!(admin_key, Err(StoreError::Forbidden(_))) {
            return Err(format!(
                "admin must not mint owner-principal key: {admin_key:?}"
            ));
        }
        store
            .create_principal(
                &workspace_id,
                &unique("prin_service"),
                NewPrincipal {
                    kind: "service_account",
                    display_name: "Service",
                    identity_provider: None,
                    external_subject: None,
                    role: Some(Role::Viewer),
                },
                &owner_authority,
            )
            .await
            .map_err(|error| format!("owner creates service principal: {error}"))?;
        sqlx::query("UPDATE workspaces SET archived_at = now() WHERE id = $1")
            .bind(&workspace_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        let archived_write = store
            .create_invitation(&owner_authority, &unique("invt"), "developer")
            .await;
        if coded_code(&archived_write.unwrap_err()) != Some(ErrorCode::WorkspaceArchived.as_str()) {
            return Err("archived workspace write must return workspace_archived".to_owned());
        }
        Ok(())
    })
    .await;
}
