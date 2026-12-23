// SPDX-License-Identifier: Apache-2.0

use ma_domain::ErrorCode;
use ma_domain::identity::Role;
use ma_store::authority::{ActorAuthority, CredentialSource};
use ma_store::identity_global::derive_user_id;
use ma_store::principal::NewPrincipal;
use ma_store::{Store, StoreError};

use super::{
    FIXTURE_ISSUER, LegacyPrincipal, insert_invitation, insert_legacy_workspace, insert_membership,
    insert_principal, insert_role,
};
use crate::support::db::{connect_migrated, unique, with_temp_database};

const REMOVED_AT: &str = "2026-01-04T00:00:00Z";

fn authority(workspace_id: &str, principal_id: &str, role: Role) -> ActorAuthority {
    ActorAuthority::new(
        workspace_id,
        Some(principal_id.to_owned()),
        role,
        role.scopes(),
        CredentialSource::WorkspaceApiKey,
    )
}

async fn insert_user(store: &Store, user_id: &str) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO users (id, display_name) VALUES ($1, 'Guard Test User') \
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(user_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("insert user {user_id}: {error}"))?;
    Ok(())
}

async fn insert_human_member(
    store: &Store,
    workspace_id: &str,
    principal_id: &str,
    subject: &str,
    role: &str,
    disabled_at: Option<&str>,
    removed_at: Option<&str>,
) -> Result<(), String> {
    insert_principal(
        store,
        LegacyPrincipal {
            id: principal_id,
            workspace_id,
            kind: "user",
            display_name: "Guard Test Human",
            identity_provider: Some(FIXTURE_ISSUER),
            external_subject: Some(subject),
            created_at: None,
            disabled_at,
        },
    )
    .await?;
    insert_role(store, workspace_id, principal_id, role).await?;
    let user_id = derive_user_id(FIXTURE_ISSUER, subject);
    insert_user(store, &user_id).await?;
    insert_membership(
        store,
        workspace_id,
        &user_id,
        principal_id,
        None,
        None,
        removed_at,
    )
    .await
}

fn assert_owner_conflict<T: std::fmt::Debug>(
    result: Result<T, StoreError>,
    label: &str,
) -> Result<(), String> {
    match result {
        Err(StoreError::Conflict(message)) if message.contains("workspace must retain") => Ok(()),
        other => Err(format!(
            "{label}: expected owner retention conflict, got {other:?}"
        )),
    }
}

fn assert_coded<T: std::fmt::Debug>(
    result: Result<T, StoreError>,
    expected: ErrorCode,
    label: &str,
) -> Result<(), String> {
    let code = expected.as_str();
    match result {
        Err(StoreError::InvalidCoded { code: found, .. })
        | Err(StoreError::ForbiddenCoded { code: found, .. })
        | Err(StoreError::ConflictCoded { code: found, .. }) => {
            if found == code {
                Ok(())
            } else {
                Err(format!("{label}: expected code {code}, got {found}"))
            }
        }
        other => Err(format!(
            "{label}: expected coded error {code}, got {other:?}"
        )),
    }
}

fn assert_forbidden<T: std::fmt::Debug>(
    result: Result<T, StoreError>,
    label: &str,
) -> Result<(), String> {
    match result {
        Err(StoreError::Forbidden(_) | StoreError::ForbiddenCoded { .. }) => Ok(()),
        other => Err(format!("{label}: expected forbidden, got {other:?}")),
    }
}

#[tokio::test]
async fn owner_guards_require_active_human_owner_memberships() {
    with_temp_database("runtide_owner_guards", |url| async move {
        let store = connect_migrated(&url)
            .await
            .map_err(|error| error.to_string())?;
        let actor = unique("prin_owner_actor");

        // A service-account owner never satisfies the active-human-owner guard.
        let ws_service_only = unique("ws_guard_service_only");
        let canonical_service =
            insert_legacy_workspace(&store, &ws_service_only, &["owner"]).await?;
        let service_authority = authority(&ws_service_only, &actor, Role::Owner);
        assert_owner_conflict(
            store
                .disable_principal(&ws_service_only, &canonical_service, &service_authority)
                .await,
            "disable sole service owner",
        )?;
        assert_owner_conflict(
            store
                .revoke_principal_role(
                    &ws_service_only,
                    &canonical_service,
                    Role::Owner,
                    &service_authority,
                )
                .await,
            "demote sole service owner",
        )?;

        // An active human owner membership satisfies the guard and lets the
        // service owner be disabled or demoted.
        let ws_human = unique("ws_guard_human");
        let canonical_human = insert_legacy_workspace(&store, &ws_human, &["owner"]).await?;
        let human_owner = unique("prin_guard_human");
        insert_human_member(
            &store,
            &ws_human,
            &human_owner,
            "guard-alice",
            "owner",
            None,
            None,
        )
        .await?;
        let human_authority = authority(&ws_human, &actor, Role::Owner);
        store
            .revoke_principal_role(&ws_human, &canonical_human, Role::Owner, &human_authority)
            .await
            .map_err(|error| {
                format!("demoting service owner with an active human owner must succeed: {error}")
            })?;
        store
            .disable_principal(&ws_human, &canonical_human, &human_authority)
            .await
            .map_err(|error| {
                format!("disabling service owner with an active human owner must succeed: {error}")
            })?;

        // Removed memberships and disabled human-owner principals do not count.
        for (label, disabled_at, removed_at) in [
            ("removed membership", None, Some(REMOVED_AT)),
            ("disabled principal", Some(REMOVED_AT), None),
        ] {
            let workspace = unique("ws_guard_inactive");
            let service = insert_legacy_workspace(&store, &workspace, &["owner"]).await?;
            let inactive_owner = unique("prin_guard_inactive_owner");
            insert_human_member(
                &store,
                &workspace,
                &inactive_owner,
                &unique("guard-inactive-subject"),
                "owner",
                disabled_at,
                removed_at,
            )
            .await?;
            let inactive_authority = authority(&workspace, &actor, Role::Owner);
            assert_owner_conflict(
                store
                    .disable_principal(&workspace, &service, &inactive_authority)
                    .await,
                label,
            )?;
        }

        // A non-user principal with an active membership row and owner role
        // must not satisfy the kind='user' predicate.
        let ws_kind = unique("ws_guard_kind");
        let service = insert_legacy_workspace(&store, &ws_kind, &["owner"]).await?;
        let service_member = unique("prin_guard_kind_service");
        insert_principal(
            &store,
            LegacyPrincipal {
                id: &service_member,
                workspace_id: &ws_kind,
                kind: "service_account",
                display_name: "Service Member",
                identity_provider: None,
                external_subject: None,
                created_at: None,
                disabled_at: None,
            },
        )
        .await?;
        insert_role(&store, &ws_kind, &service_member, "owner").await?;
        let service_member_subject = unique("guard-service-member");
        let service_user_id = derive_user_id(FIXTURE_ISSUER, &service_member_subject);
        insert_user(&store, &service_user_id).await?;
        insert_membership(
            &store,
            &ws_kind,
            &service_user_id,
            &service_member,
            None,
            None,
            None,
        )
        .await?;
        let kind_authority = authority(&ws_kind, &actor, Role::Owner);
        assert_owner_conflict(
            store
                .revoke_principal_role(&ws_kind, &service, Role::Owner, &kind_authority)
                .await,
            "non-user membership must not count as a human owner",
        )?;
        Ok::<(), String>(())
    })
    .await;
}

#[tokio::test]
async fn low_level_human_principal_writes_are_closed_and_owner_is_immutable() {
    with_temp_database("runtide_principal_authority", |url| async move {
        let store = connect_migrated(&url)
            .await
            .map_err(|error| error.to_string())?;
        let workspace = unique("ws_principal_authority");
        let canonical = insert_legacy_workspace(&store, &workspace, &["owner"]).await?;
        let owner = unique("prin_authority_owner");
        insert_human_member(
            &store,
            &workspace,
            &owner,
            "authority-owner",
            "owner",
            None,
            None,
        )
        .await?;
        let member = unique("prin_authority_member");
        insert_human_member(
            &store,
            &workspace,
            &member,
            "authority-member",
            "developer",
            None,
            None,
        )
        .await?;
        let owner_authority = authority(&workspace, &owner, Role::Owner);
        let admin_authority = authority(&workspace, &owner, Role::Admin);

        // Low-level human principal creation is rejected.
        let created = store
            .create_principal(
                &workspace,
                &unique("prin_new_human"),
                NewPrincipal {
                    kind: "user",
                    display_name: "Sneaky Human",
                    identity_provider: Some(FIXTURE_ISSUER),
                    external_subject: Some(&unique("sneaky-subject")),
                    role: Some(Role::Developer),
                },
                &owner_authority,
            )
            .await;
        assert_coded(
            created,
            ErrorCode::HumanPrincipalViaInvitationRequired,
            "create human via low-level principal API",
        )?;

        // Human disable requires member removal, mapped or linked.
        let disabled_human = store
            .disable_principal(&workspace, &member, &owner_authority)
            .await;
        assert_coded(
            disabled_human,
            ErrorCode::UseMemberRemoval,
            "disable human principal",
        )?;
        let mapped_only = unique("prin_authority_mapped_only");
        insert_principal(
            &store,
            LegacyPrincipal {
                id: &mapped_only,
                workspace_id: &workspace,
                kind: "user",
                display_name: "Mapped Only",
                identity_provider: Some(FIXTURE_ISSUER),
                external_subject: Some(&unique("mapped-only-subject")),
                created_at: None,
                disabled_at: None,
            },
        )
        .await?;
        insert_role(&store, &workspace, &mapped_only, "viewer").await?;
        let disabled_mapped = store
            .disable_principal(&workspace, &mapped_only, &owner_authority)
            .await;
        assert_coded(
            disabled_mapped,
            ErrorCode::UseMemberRemoval,
            "disable mapped human principal",
        )?;

        // Human owner role grant/revoke is immutable; admin cannot modify
        // human roles; owner can modify non-owner human roles.
        let grant_owner = store
            .grant_principal_role(&workspace, &member, Role::Owner, &owner_authority)
            .await;
        assert_coded(
            grant_owner,
            ErrorCode::OwnerRoleImmutable,
            "grant human owner role",
        )?;
        let revoke_owner = store
            .revoke_principal_role(&workspace, &owner, Role::Owner, &owner_authority)
            .await;
        assert_coded(
            revoke_owner,
            ErrorCode::OwnerRoleImmutable,
            "revoke human owner role",
        )?;
        let admin_change = store
            .grant_principal_role(&workspace, &member, Role::Admin, &admin_authority)
            .await;
        assert_forbidden(admin_change, "admin grants human role")?;
        let admin_revoke = store
            .revoke_principal_role(&workspace, &member, Role::Developer, &admin_authority)
            .await;
        assert_forbidden(admin_revoke, "admin revokes human role")?;
        store
            .grant_principal_role(&workspace, &member, Role::Admin, &owner_authority)
            .await
            .map_err(|error| format!("owner grants non-owner human role: {error}"))?;
        store
            .revoke_principal_role(&workspace, &member, Role::Admin, &owner_authority)
            .await
            .map_err(|error| format!("owner revokes non-owner human role: {error}"))?;

        // Demoting a human member invalidates its pending invitations.
        let service_member = unique("prin_authority_service_member");
        insert_principal(
            &store,
            LegacyPrincipal {
                id: &service_member,
                workspace_id: &workspace,
                kind: "service_account",
                display_name: "Service Inviter",
                identity_provider: None,
                external_subject: None,
                created_at: None,
                disabled_at: None,
            },
        )
        .await?;
        insert_role(&store, &workspace, &service_member, "admin").await?;
        store
            .grant_principal_role(&workspace, &service_member, Role::Admin, &owner_authority)
            .await
            .map_err(|error| format!("service role rule must remain: {error}"))?;
        let invitation_id = unique("invt_role_cleanup");
        insert_invitation(
            &store,
            &invitation_id,
            &workspace,
            "developer",
            &service_member,
            &unique("hash_role_cleanup").into_bytes(),
        )
        .await?;
        store
            .revoke_principal_role(&workspace, &service_member, Role::Admin, &owner_authority)
            .await
            .map_err(|error| format!("revoking service role invalidates invitations: {error}"))?;
        let revoked_at: Option<time::OffsetDateTime> = sqlx::query_scalar(
            "SELECT revoked_at FROM workspace_invitations WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&workspace)
        .bind(&invitation_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if revoked_at.is_none() {
            return Err("pending invitations must be revoked on demotion".to_owned());
        }

        // Service-account owner rules keep existing authority checks.
        let admin_grant_owner = store
            .grant_principal_role(&workspace, &canonical, Role::Owner, &admin_authority)
            .await;
        assert_forbidden(admin_grant_owner, "admin grants service owner role")?;
        let admin_disable = store
            .disable_principal(&workspace, &canonical, &admin_authority)
            .await;
        assert_forbidden(admin_disable, "admin disables service owner")?;
        Ok::<(), String>(())
    })
    .await;
}
