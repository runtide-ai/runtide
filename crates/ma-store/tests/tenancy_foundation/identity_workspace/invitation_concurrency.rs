// SPDX-License-Identifier: Apache-2.0

use ma_domain::ErrorCode;
use ma_domain::identity::Role;
use ma_store::StoreError;
use ma_store::invitation::{InvitationLookupState, hash_invitation_token};

use super::FIXTURE_ISSUER;
use super::invitations::{authority, canonical_principal, coded, resolve_user};
use crate::support::db::{connect_migrated, unique, with_temp_database};

#[tokio::test]
async fn invitation_concurrency_inviter_ineligibility_and_cross_workspace() {
    with_temp_database("runtide_identity_invite_concurrent", |url| async move {
        let store = connect_migrated(&url)
            .await
            .map_err(|error| error.to_string())?;
        let (owner_user, owner_ctx) = resolve_user(&store, "own-owner", "Owner").await?;
        let workspace_id = unique("ws_inv_concurrent");
        store
            .create_workspace(
                &workspace_id,
                &unique("Concurrent Workspace"),
                &owner_user,
                FIXTURE_ISSUER,
                "own-owner",
                "Owner",
            )
            .await
            .map_err(|error| error.to_string())?;
        let owner_access = store
            .get_active_human_workspace_access(&workspace_id, &owner_user)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "owner access missing".to_owned())?;
        let owner = authority(&workspace_id, &owner_access.principal_id, Role::Owner);
        let (_, bob) = resolve_user(&store, "own-bob", "Concurrent Bob").await?;

        // Concurrent accepts: exactly one winner, one membership, token used.
        let invitation = store
            .create_invitation(&owner, &unique("invt"), "developer")
            .await
            .map_err(|error| error.to_string())?;
        let (first, second) = tokio::join!(
            store.accept_invitation(&bob, &invitation.token),
            store.accept_invitation(&bob, &invitation.token),
        );
        let winners = [first, second].into_iter().filter(Result::is_ok).count();
        if winners != 1 {
            return Err(format!("concurrent accept must have one winner: {winners}"));
        }
        let member_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM workspace_memberships \
             WHERE workspace_id = $1 AND user_id = $2 AND removed_at IS NULL",
        )
        .bind(&workspace_id)
        .bind(&bob.user_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if member_count != 1 {
            return Err("concurrent accept must create one membership".to_owned());
        }

        // Concurrent accept vs archive linearizes: either the accept wins and
        // membership exists, or archive wins and accept returns workspace_archived.
        let (_, carol) = resolve_user(&store, "own-carol", "Concurrent Carol").await?;
        let racing = store
            .create_invitation(&owner, &unique("invt"), "developer")
            .await
            .map_err(|error| error.to_string())?;
        let accept_future = store.accept_invitation(&carol, &racing.token);
        let archive_future = async {
            let mut tx = store.pool().begin().await.map_err(|e| e.to_string())?;
            sqlx::query("UPDATE workspaces SET archived_at = now() WHERE id = $1")
                .bind(&workspace_id)
                .execute(&mut *tx)
                .await
                .map_err(|e| e.to_string())?;
            tokio::task::yield_now().await;
            tx.commit().await.map_err(|e| e.to_string())?;
            Ok::<(), String>(())
        };
        let (accept_result, archive_result) = tokio::join!(accept_future, archive_future);
        archive_result?;
        let carol_members: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM workspace_memberships \
             WHERE workspace_id = $1 AND user_id = $2 AND removed_at IS NULL",
        )
        .bind(&workspace_id)
        .bind(&carol.user_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        match accept_result {
            Ok(_) => {
                if carol_members != 1 {
                    return Err("accepted racing invitation must keep membership".to_owned());
                }
            }
            Err(error) => {
                if coded(error) != Some(ErrorCode::WorkspaceArchived.as_str()) || carol_members != 0
                {
                    return Err("losing racing accept must be workspace_archived".to_owned());
                }
            }
        }
        sqlx::query("UPDATE workspaces SET archived_at = NULL WHERE id = $1")
            .bind(&workspace_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;

        // Owner bootstrap invitations become inviter-ineligible after the first
        // human owner exists; manually inserted zero-owner non-owner tokens
        // are also inviter-ineligible.
        let bootstrap_ws = unique("ws_inviter_ineligible");
        store
            .bootstrap_workspace(&bootstrap_ws, &unique("key_inviter"), &bootstrap_ws, true)
            .await
            .map_err(|error| error.to_string())?;
        let bootstrap_canonical = canonical_principal(&store, &bootstrap_ws).await?;
        let bootstrap_owner = authority(&bootstrap_ws, &bootstrap_canonical, Role::Owner);
        let owner_invite_one = store
            .create_invitation(&bootstrap_owner, &unique("invt"), "owner")
            .await
            .map_err(|error| error.to_string())?;
        let owner_invite_two = store
            .create_invitation(&bootstrap_owner, &unique("invt"), "owner")
            .await
            .map_err(|error| error.to_string())?;
        let (_, dave) = resolve_user(&store, "own-dave", "Ineligible Dave").await?;
        store
            .accept_invitation(&dave, &owner_invite_one.token)
            .await
            .map_err(|error| error.to_string())?;
        let stale_owner = store
            .lookup_invitation(&dave.user_id, &owner_invite_two.token)
            .await
            .map_err(|error| error.to_string())?;
        if stale_owner.state != InvitationLookupState::InviterIneligible {
            return Err(format!(
                "owner invite must become ineligible: {stale_owner:?}"
            ));
        }
        let stale_accept = store
            .accept_invitation(&dave, &owner_invite_two.token)
            .await
            .unwrap_err();
        if coded(stale_accept) != Some(ErrorCode::InvitationUnavailable.as_str()) {
            return Err("ineligible inviter accept must be invitation_unavailable".to_owned());
        }

        let zero_ws = unique("ws_zero_manual");
        store
            .bootstrap_workspace(&zero_ws, &unique("key_zero"), &zero_ws, true)
            .await
            .map_err(|error| error.to_string())?;
        let zero_canonical = canonical_principal(&store, &zero_ws).await?;
        let zero_token = unique("zero-token");
        let zero_hash = hash_invitation_token(&zero_token);
        sqlx::query(
            "INSERT INTO workspace_invitations \
             (id, workspace_id, role, token_hash, created_by_principal_id, \
              created_by_display_name, expires_at) \
             VALUES ($1, $2, 'developer', $3, $4, 'Zero Inviter', now() + interval '7 days')",
        )
        .bind(unique("invt_zero"))
        .bind(&zero_ws)
        .bind(&zero_hash)
        .bind(&zero_canonical)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let zero_lookup = store
            .lookup_invitation(&bob.user_id, &zero_token)
            .await
            .map_err(|error| error.to_string())?;
        if zero_lookup.state != InvitationLookupState::InviterIneligible {
            return Err(format!(
                "zero-owner non-owner token must be ineligible: {zero_lookup:?}"
            ));
        }

        // Expired list status and cross-workspace isolation.
        let expired = store
            .create_invitation(&owner, &unique("invt"), "developer")
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query(
            "UPDATE workspace_invitations SET expires_at = now() - interval '1 minute' \
             WHERE id = $1",
        )
        .bind(&expired.id)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let listed = store
            .list_invitations(&owner)
            .await
            .map_err(|error| error.to_string())?;
        if !listed
            .iter()
            .any(|row| row.id == expired.id && row.status == "expired")
        {
            return Err(format!("expired invitation missing from list: {listed:?}"));
        }
        // Revocation matrix: admin revokes developer only, owner revokes any.
        let admin_member = unique("prin_revoke_admin");
        store
            .create_principal(
                &workspace_id,
                &admin_member,
                ma_store::principal::NewPrincipal {
                    kind: "service_account",
                    display_name: "Revoke Admin",
                    identity_provider: None,
                    external_subject: None,
                    role: Some(Role::Admin),
                },
                &owner,
            )
            .await
            .map_err(|error| error.to_string())?;
        let admin_authority = authority(&workspace_id, &admin_member, Role::Admin);
        let admin_invite = store
            .create_invitation(&owner, &unique("invt"), "admin")
            .await
            .map_err(|error| error.to_string())?;
        if !matches!(
            store
                .revoke_invitation(&admin_authority, &admin_invite.id)
                .await,
            Err(StoreError::Forbidden(_))
        ) {
            return Err("admin must not revoke admin invitation".to_owned());
        }
        store
            .revoke_invitation(&owner, &admin_invite.id)
            .await
            .map_err(|error| format!("owner revokes admin invitation: {error}"))?;
        let owner_invite_id = unique("invt_owner_raw");
        sqlx::query(
            "INSERT INTO workspace_invitations \
             (id, workspace_id, role, token_hash, created_by_principal_id, \
              created_by_display_name, expires_at) \
             VALUES ($1, $2, 'owner', $3, $4, 'Owner Legacy', now() + interval '7 days')",
        )
        .bind(&owner_invite_id)
        .bind(&workspace_id)
        .bind(hash_invitation_token(&unique("owner-token-raw")))
        .bind(&owner_access.principal_id)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if !matches!(
            store
                .revoke_invitation(&admin_authority, &owner_invite_id)
                .await,
            Err(StoreError::Forbidden(_))
        ) {
            return Err("admin must not revoke owner invitation".to_owned());
        }
        store
            .revoke_invitation(&owner, &owner_invite_id)
            .await
            .map_err(|error| format!("owner revokes owner invitation: {error}"))?;
        let foreign_id = unique("invt_foreign");
        store
            .create_invitation(&bootstrap_owner, &foreign_id, "developer")
            .await
            .map_err(|error| format!("foreign workspace invite: {error}"))?;
        let cross_revoke = store.revoke_invitation(&owner, &foreign_id).await;
        if !matches!(cross_revoke, Err(StoreError::NotFound)) {
            return Err(format!(
                "cross-workspace revoke must be 404: {cross_revoke:?}"
            ));
        }
        let cross_remove = store.remove_workspace_member(&owner, "prin_foreign").await;
        if !matches!(cross_remove, Err(StoreError::NotFound)) {
            return Err(format!(
                "cross-workspace member remove must be 404: {cross_remove:?}"
            ));
        }
        let _ = owner_ctx;
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn invitation_accept_vs_inviter_removal_linearizes() {
    with_temp_database("runtide_identity_accept_remove", |url| async move {
        let store = connect_migrated(&url)
            .await
            .map_err(|error| error.to_string())?;
        let (alice_user, _) = resolve_user(&store, "ar-alice", "Remove Alice").await?;
        let workspace_id = unique("ws_accept_remove");
        store
            .create_workspace(
                &workspace_id,
                &unique("Accept Remove WS"),
                &alice_user,
                FIXTURE_ISSUER,
                "ar-alice",
                "Remove Alice",
            )
            .await
            .map_err(|error| error.to_string())?;
        let owner_access = store
            .get_active_human_workspace_access(&workspace_id, &alice_user)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "owner access missing".to_owned())?;
        let owner = authority(&workspace_id, &owner_access.principal_id, Role::Owner);
        let (carol_user, carol_ctx) = resolve_user(&store, "ar-carol", "Remove Carol").await?;
        let admin_invite = store
            .create_invitation(&owner, &unique("invt"), "admin")
            .await
            .map_err(|error| error.to_string())?;
        let carol_joined = store
            .accept_invitation(&carol_ctx, &admin_invite.token)
            .await
            .map_err(|error| error.to_string())?;
        let inviter = carol_joined.principal_id.clone();
        let inviter_authority = authority(&workspace_id, &inviter, Role::Admin);
        let _ = carol_user;
        let (_, bob) = resolve_user(&store, "ar-bob", "Remove Bob").await?;

        let invitation = store
            .create_invitation(&inviter_authority, &unique("invt"), "developer")
            .await
            .map_err(|error| error.to_string())?;
        let (accept_result, remove_result) = tokio::join!(
            store.accept_invitation(&bob, &invitation.token),
            store.remove_workspace_member(&owner, &inviter),
        );
        remove_result.map_err(|error| format!("remove inviter: {error}"))?;
        let inviter_disabled: bool =
            sqlx::query_scalar("SELECT disabled_at IS NOT NULL FROM principals WHERE id = $1")
                .bind(&inviter)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if !inviter_disabled {
            return Err("removed inviter must be disabled".to_owned());
        }
        let bob_member: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM workspace_memberships \
                  WHERE workspace_id = $1 AND user_id = $2 AND removed_at IS NULL)",
        )
        .bind(&workspace_id)
        .bind(&bob.user_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let row_state: (bool, bool) = sqlx::query_as(
            "SELECT accepted_at IS NOT NULL, revoked_at IS NOT NULL \
             FROM workspace_invitations WHERE id = $1",
        )
        .bind(&invitation.id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        match accept_result {
            Ok(accepted) => {
                if accepted.role != "developer" || !bob_member || !row_state.0 {
                    return Err("winning accept must join and consume token".to_owned());
                }
            }
            Err(error) => {
                if coded(error) != Some(ErrorCode::InvitationUnavailable.as_str())
                    || bob_member
                    || !row_state.1
                {
                    return Err(
                        "losing accept must be unavailable and see revoked token".to_owned()
                    );
                }
            }
        }
        Ok(())
    })
    .await;
}
