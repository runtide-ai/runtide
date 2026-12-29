// SPDX-License-Identifier: Apache-2.0

//! Store-level authorization action, ownership, claim, creator, and mutation
//! audit matrix across isolation profiles and actor/grant roles.

use ma_domain::authorization::{IsolationProfile, ResourceType};
use ma_domain::identity::Role;
use ma_store::Store;
use ma_store::memory::MemoryStoreUpdate;
use ma_store::sharing::ShareGrantInput;

use super::authorization_matrix::{
    ADMIN, CREATOR, Expected, GrantState, MatrixAction, OWNER, PEER, VIEWER, access, apply_grant,
    audit_count, check_action, context, create_resource, expect_outcome, seed_fixture,
    subject_context,
};
use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

#[tokio::test]
async fn action_matrix_across_profiles_roles_grants_and_ownership() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_matrix_act").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = seed_fixture(&store).await?;
        let context = context();
        for profile in IsolationProfile::ALL {
            let owner_subject = subject_context(&workspace, OWNER, Role::Owner, true, None);
            let owner = access(&owner_subject, &context, profile);
            let peer_subject = subject_context(&workspace, PEER, Role::Developer, true, None);
            let peer = access(&peer_subject, &context, profile);
            let admin_subject = subject_context(&workspace, ADMIN, Role::Admin, true, None);
            let admin = access(&admin_subject, &context, profile);

            for action in [
                MatrixAction::View,
                MatrixAction::Use,
                MatrixAction::Edit,
                MatrixAction::Delete,
                MatrixAction::Share,
                MatrixAction::Transfer,
            ] {
                let label = format!("{} owner {action:?}", profile.as_str());
                check_action(
                    &store,
                    &owner,
                    &workspace,
                    action,
                    GrantState::None,
                    Expected::Allow,
                    &label,
                )
                .await?;
            }
            let label = format!("{} owner claim owned", profile.as_str());
            check_action(
                &store,
                &owner,
                &workspace,
                MatrixAction::View,
                GrantState::None,
                Expected::Allow,
                &label,
            )
            .await?;
            let owned_id = unique("mem_owned_claim");
            create_resource(&store, &workspace, &owned_id, Some(OWNER), OWNER).await?;
            expect_outcome(
                store
                    .authorized_claim_resource_owner(&owner, ResourceType::MemoryStore, &owned_id)
                    .await,
                Expected::ConflictCode("resource_already_owned"),
            )
            .map_err(|error| format!("{} owner claim owned: {error}", profile.as_str()))?;

            let shared_viewer = match profile {
                IsolationProfile::WorkspaceShared => Expected::Allow,
                IsolationProfile::OwnerScoped => Expected::Allow,
                IsolationProfile::OwnerScopedStrict => Expected::Allow,
            };
            check_action(
                &store,
                &peer,
                &workspace,
                MatrixAction::View,
                GrantState::ActiveViewer,
                shared_viewer,
                &format!("{} peer viewer view", profile.as_str()),
            )
            .await?;

            let peer_active_edit = match profile {
                IsolationProfile::WorkspaceShared => Expected::Allow,
                IsolationProfile::OwnerScoped | IsolationProfile::OwnerScopedStrict => {
                    Expected::ForbiddenAction
                }
            };
            check_action(
                &store,
                &peer,
                &workspace,
                MatrixAction::Edit,
                GrantState::ActiveViewer,
                peer_active_edit,
                &format!("{} peer viewer edit", profile.as_str()),
            )
            .await?;

            let peer_no_grant_edit = match profile {
                IsolationProfile::WorkspaceShared => Expected::Allow,
                IsolationProfile::OwnerScoped | IsolationProfile::OwnerScopedStrict => {
                    Expected::NotFound
                }
            };
            check_action(
                &store,
                &peer,
                &workspace,
                MatrixAction::Edit,
                GrantState::None,
                peer_no_grant_edit,
                &format!("{} peer no-grant edit", profile.as_str()),
            )
            .await?;

            let peer_active_share = match profile {
                IsolationProfile::WorkspaceShared => Expected::ForbiddenCode("resource_not_shared"),
                IsolationProfile::OwnerScoped | IsolationProfile::OwnerScopedStrict => {
                    Expected::ForbiddenCode("resource_not_shared")
                }
            };
            check_action(
                &store,
                &peer,
                &workspace,
                MatrixAction::Share,
                GrantState::ActiveViewer,
                peer_active_share,
                &format!("{} peer viewer share", profile.as_str()),
            )
            .await?;

            let peer_no_grant_share = match profile {
                IsolationProfile::WorkspaceShared => Expected::ForbiddenCode("resource_not_shared"),
                IsolationProfile::OwnerScoped | IsolationProfile::OwnerScopedStrict => {
                    Expected::NotFound
                }
            };
            check_action(
                &store,
                &peer,
                &workspace,
                MatrixAction::Share,
                GrantState::None,
                peer_no_grant_share,
                &format!("{} peer no-grant share", profile.as_str()),
            )
            .await?;

            let peer_editor_edit = match profile {
                IsolationProfile::WorkspaceShared | IsolationProfile::OwnerScoped => {
                    Expected::Allow
                }
                IsolationProfile::OwnerScopedStrict => Expected::Allow,
            };
            check_action(
                &store,
                &peer,
                &workspace,
                MatrixAction::Edit,
                GrantState::ActiveEditor,
                peer_editor_edit,
                &format!("{} peer editor edit", profile.as_str()),
            )
            .await?;

            let peer_editor_delete = match profile {
                IsolationProfile::WorkspaceShared => Expected::Allow,
                IsolationProfile::OwnerScoped | IsolationProfile::OwnerScopedStrict => {
                    Expected::ForbiddenAction
                }
            };
            check_action(
                &store,
                &peer,
                &workspace,
                MatrixAction::Delete,
                GrantState::ActiveEditor,
                peer_editor_delete,
                &format!("{} peer editor delete", profile.as_str()),
            )
            .await?;

            let peer_manager_share = Expected::Allow;
            check_action(
                &store,
                &peer,
                &workspace,
                MatrixAction::Share,
                GrantState::ActiveManager,
                peer_manager_share,
                &format!("{} peer manager share", profile.as_str()),
            )
            .await?;
            check_action(
                &store,
                &peer,
                &workspace,
                MatrixAction::Transfer,
                GrantState::ActiveManager,
                Expected::Allow,
                &format!("{} peer manager transfer", profile.as_str()),
            )
            .await?;

            let peer_members_view = match profile {
                IsolationProfile::WorkspaceShared | IsolationProfile::OwnerScoped => {
                    Expected::Allow
                }
                IsolationProfile::OwnerScopedStrict => Expected::NotFound,
            };
            check_action(
                &store,
                &peer,
                &workspace,
                MatrixAction::View,
                GrantState::WorkspaceMembersViewer,
                peer_members_view,
                &format!("{} peer members view", profile.as_str()),
            )
            .await?;
            let peer_members_edit = match profile {
                IsolationProfile::WorkspaceShared => Expected::Allow,
                IsolationProfile::OwnerScoped => Expected::ForbiddenAction,
                IsolationProfile::OwnerScopedStrict => Expected::NotFound,
            };
            check_action(
                &store,
                &peer,
                &workspace,
                MatrixAction::Edit,
                GrantState::WorkspaceMembersViewer,
                peer_members_edit,
                &format!("{} peer members edit", profile.as_str()),
            )
            .await?;

            let admin_action = match profile {
                IsolationProfile::WorkspaceShared | IsolationProfile::OwnerScoped => {
                    Expected::Allow
                }
                IsolationProfile::OwnerScopedStrict => Expected::NotFound,
            };
            for action in [
                MatrixAction::View,
                MatrixAction::Use,
                MatrixAction::Edit,
                MatrixAction::Delete,
                MatrixAction::Share,
                MatrixAction::Transfer,
            ] {
                check_action(
                    &store,
                    &admin,
                    &workspace,
                    action,
                    GrantState::None,
                    admin_action,
                    &format!("{} admin {action:?}", profile.as_str()),
                )
                .await?;
            }

            if profile == IsolationProfile::OwnerScopedStrict {
                let strict_admin = subject_context(
                    &workspace,
                    ADMIN,
                    Role::Admin,
                    true,
                    Some("matrix break glass"),
                );
                let strict_admin_access = access(&strict_admin, &context, profile);
                let resource_id = unique("mem_break_glass");
                create_resource(&store, &workspace, &resource_id, Some(OWNER), OWNER).await?;
                store
                    .authorized_get_memory_store(&strict_admin_access, &resource_id)
                    .await
                    .map_err(|error| format!("strict break-glass view: {error:?}"))?;
                let audit_rows = audit_count(
                    &store,
                    &workspace,
                    "memory_store.view",
                    Some(&resource_id),
                    "allow",
                    Some(ADMIN),
                )
                .await?;
                if audit_rows != 1 {
                    return Err(format!("strict break-glass view audit rows: {audit_rows}"));
                }
            }

            let viewer_subject = subject_context(&workspace, OWNER, Role::Viewer, true, None);
            let viewer = access(&viewer_subject, &context, profile);
            let viewer_resource = unique("mem_viewer_owner");
            create_resource(&store, &workspace, &viewer_resource, Some(OWNER), OWNER).await?;
            store
                .authorized_get_memory_store(&viewer, &viewer_resource)
                .await
                .map_err(|error| format!("{} viewer owner view: {error:?}", profile.as_str()))?;
            expect_outcome(
                store
                    .authorized_update_memory_store(
                        &viewer,
                        &viewer_resource,
                        MemoryStoreUpdate {
                            name: Some("denied".to_owned()),
                            ..MemoryStoreUpdate::default()
                        },
                    )
                    .await,
                Expected::ForbiddenAction,
            )
            .map_err(|error| format!("{} viewer owner edit: {error}", profile.as_str()))?;
            expect_outcome(
                store
                    .authorized_put_resource_share(
                        &viewer,
                        ResourceType::MemoryStore,
                        &viewer_resource,
                        ShareGrantInput {
                            grantee_type: "principal",
                            grantee_id: PEER,
                            role_ref: VIEWER,
                            expires_at: None,
                        },
                    )
                    .await,
                Expected::ForbiddenCode("resource_not_shared"),
            )
            .map_err(|error| format!("{} viewer owner share: {error}", profile.as_str()))?;
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("action matrix");
}

#[tokio::test]
async fn ownership_claim_creator_and_audit_matrix() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_matrix_own").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = seed_fixture(&store).await?;
        let context = context();
        for profile in IsolationProfile::ALL {
            let creator_subject =
                subject_context(&workspace, CREATOR, Role::Developer, false, None);
            let creator = access(&creator_subject, &context, profile);
            let peer_subject = subject_context(&workspace, PEER, Role::Developer, true, None);
            let peer = access(&peer_subject, &context, profile);
            let owner_subject = subject_context(&workspace, OWNER, Role::Owner, true, None);
            let owner = access(&owner_subject, &context, profile);

            // Creator claims its owner-null resource; non-creator gets a
            // claim_not_allowed denial and an audited visible deny.
            let claimable = unique("mem_claimable");
            create_resource(&store, &workspace, &claimable, None, CREATOR).await?;
            expect_outcome(
                store
                    .authorized_claim_resource_owner(&peer, ResourceType::MemoryStore, &claimable)
                    .await,
                Expected::ForbiddenCode("claim_not_allowed"),
            )
            .map_err(|error| format!("{} peer claim ownernull: {error}", profile.as_str()))?;
            let deny_rows = audit_count(
                &store,
                &workspace,
                "memory_store.claim",
                Some(&claimable),
                "deny",
                Some(PEER),
            )
            .await?;
            if deny_rows != 1 {
                return Err(format!(
                    "{} peer claim deny audit rows: {deny_rows}",
                    profile.as_str()
                ));
            }
            expect_outcome(
                store
                    .authorized_claim_resource_owner(
                        &creator,
                        ResourceType::MemoryStore,
                        &claimable,
                    )
                    .await,
                Expected::Allow,
            )
            .map_err(|error| format!("{} creator claim: {error}", profile.as_str()))?;
            let claimed_rows = audit_count(
                &store,
                &workspace,
                "owner.claimed",
                Some(&claimable),
                "allow",
                Some(CREATOR),
            )
            .await?;
            if claimed_rows != 1 {
                return Err(format!(
                    "{} creator claim audit rows: {claimed_rows}",
                    profile.as_str()
                ));
            }

            // Owner-null share and transfer reject with resource_not_owned.
            let unowned = unique("mem_unowned");
            create_resource(&store, &workspace, &unowned, None, CREATOR).await?;
            expect_outcome(
                store
                    .authorized_put_resource_share(
                        &owner,
                        ResourceType::MemoryStore,
                        &unowned,
                        ShareGrantInput {
                            grantee_type: "principal",
                            grantee_id: PEER,
                            role_ref: VIEWER,
                            expires_at: None,
                        },
                    )
                    .await,
                Expected::ConflictCode("resource_not_owned"),
            )
            .map_err(|error| format!("{} share ownernull: {error}", profile.as_str()))?;
            expect_outcome(
                store
                    .authorized_transfer_resource_owner(
                        &owner,
                        ResourceType::MemoryStore,
                        &unowned,
                        PEER,
                    )
                    .await,
                Expected::ConflictCode("resource_not_owned"),
            )
            .map_err(|error| format!("{} transfer ownernull: {error}", profile.as_str()))?;

            // Owner share/transfer audit rows carry the owner reason.
            let owned_share = unique("mem_owned_share");
            create_resource(&store, &workspace, &owned_share, Some(OWNER), OWNER).await?;
            expect_outcome(
                store
                    .authorized_put_resource_share(
                        &owner,
                        ResourceType::MemoryStore,
                        &owned_share,
                        ShareGrantInput {
                            grantee_type: "principal",
                            grantee_id: CREATOR,
                            role_ref: VIEWER,
                            expires_at: None,
                        },
                    )
                    .await,
                Expected::Allow,
            )
            .map_err(|error| format!("{} owner share: {error}", profile.as_str()))?;
            let created_rows = audit_count(
                &store,
                &workspace,
                "grant.created",
                Some(&owned_share),
                "allow",
                Some(OWNER),
            )
            .await?;
            if created_rows != 1 {
                return Err(format!(
                    "{} owner share audit rows: {created_rows}",
                    profile.as_str()
                ));
            }

            // Visible share/claim denials are audited with the grant path.
            if profile.is_owner_scoped() {
                let denied = unique("mem_denied_share");
                create_resource(&store, &workspace, &denied, Some(OWNER), OWNER).await?;
                apply_grant(&store, &workspace, &denied, GrantState::ActiveViewer).await?;
                expect_outcome(
                    store
                        .authorized_put_resource_share(
                            &peer,
                            ResourceType::MemoryStore,
                            &denied,
                            ShareGrantInput {
                                grantee_type: "principal",
                                grantee_id: CREATOR,
                                role_ref: VIEWER,
                                expires_at: None,
                            },
                        )
                        .await,
                    Expected::ForbiddenCode("resource_not_shared"),
                )
                .map_err(|error| format!("{} peer share denied: {error}", profile.as_str()))?;
                let share_deny = audit_count(
                    &store,
                    &workspace,
                    "memory_store.share",
                    Some(&denied),
                    "deny",
                    Some(PEER),
                )
                .await?;
                if share_deny != 1 {
                    return Err(format!(
                        "{} peer share deny audit: {share_deny}",
                        profile.as_str()
                    ));
                }
                expect_outcome(
                    store
                        .authorized_claim_resource_owner(&peer, ResourceType::MemoryStore, &denied)
                        .await,
                    Expected::ConflictCode("resource_already_owned"),
                )
                .map_err(|error| format!("{} peer claim owned: {error}", profile.as_str()))?;
                let claim_deny = audit_count(
                    &store,
                    &workspace,
                    "memory_store.claim",
                    Some(&denied),
                    "deny",
                    Some(PEER),
                )
                .await?;
                if claim_deny != 1 {
                    return Err(format!(
                        "{} peer claim owned deny audit: {claim_deny}",
                        profile.as_str()
                    ));
                }
            }

            // Transfer by a manager grantee carries the grant reason.
            let manager_transfer = unique("mem_manager_transfer");
            create_resource(&store, &workspace, &manager_transfer, Some(OWNER), OWNER).await?;
            apply_grant(
                &store,
                &workspace,
                &manager_transfer,
                GrantState::ActiveManager,
            )
            .await?;
            expect_outcome(
                store
                    .authorized_transfer_resource_owner(
                        &peer,
                        ResourceType::MemoryStore,
                        &manager_transfer,
                        CREATOR,
                    )
                    .await,
                Expected::Allow,
            )
            .map_err(|error| format!("{} manager transfer: {error}", profile.as_str()))?;
            let transfer_rows = audit_count(
                &store,
                &workspace,
                "owner.transferred",
                Some(&manager_transfer),
                "allow",
                Some(PEER),
            )
            .await?;
            if transfer_rows != 1 {
                return Err(format!(
                    "{} manager transfer audit rows: {transfer_rows}",
                    profile.as_str()
                ));
            }
        }

        // Strict profile rejects workspace_members grants on owned resources.
        let strict_owner_subject = subject_context(&workspace, OWNER, Role::Owner, true, None);
        let strict_owner = access(
            &strict_owner_subject,
            &context,
            IsolationProfile::OwnerScopedStrict,
        );
        let strict_resource = unique("mem_strict_wm");
        create_resource(&store, &workspace, &strict_resource, Some(OWNER), OWNER).await?;
        expect_outcome(
            store
                .authorized_put_resource_share(
                    &strict_owner,
                    ResourceType::MemoryStore,
                    &strict_resource,
                    ShareGrantInput {
                        grantee_type: "workspace_members",
                        grantee_id: &workspace,
                        role_ref: VIEWER,
                        expires_at: None,
                    },
                )
                .await,
            Expected::InvalidCode("workspace_members_grant_forbidden"),
        )
        .map_err(|error| format!("strict workspace_members grant: {error}"))?;
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("ownership claim creator audit matrix");
}
