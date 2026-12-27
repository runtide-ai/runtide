// SPDX-License-Identifier: Apache-2.0

//! Share view listing and grant revocation transactions.

use ma_domain::authorization::{Action, ResourceGrant, ResourceType, SubjectType};
use sqlx::{PgConnection, Row};
use time::OffsetDateTime;

use super::ResourceShareView;
use super::ShareGrant;
use super::access::evaluate_capabilities;
use crate::resource_access::ResourceAccess;
use crate::resource_access::grant_activity::ActiveGrant;
use crate::resource_access::resource_authorization::{
    DenialKind, GateAction, GrantSelection, PointGateConfig, WorkspaceGate,
};
use crate::resource_audit::{MutationAudit, append_mutation_audit, mutation_reason};
use crate::{Store, StoreError};

struct LockedGrant {
    id: String,
    grantee_type: SubjectType,
    grantee_id: String,
    role_ref: String,
    revoked_at: Option<OffsetDateTime>,
}

fn share_grant(grant: &ActiveGrant) -> ShareGrant {
    ShareGrant {
        id: grant.id.clone(),
        grantee: grant.grantee.clone(),
        role_ref: grant.role_ref.clone(),
        created_at: grant.created_at,
        expires_at: grant.expires_at,
    }
}

async fn lock_grant_by_id(
    conn: &mut PgConnection,
    workspace_id: &str,
    resource_type: ResourceType,
    resource_id: &str,
    grant_id: &str,
) -> Result<Option<LockedGrant>, StoreError> {
    let row = sqlx::query(
        "SELECT id, grantee_type, grantee_id, role_ref, revoked_at FROM resource_grants \
         WHERE workspace_id = $1 AND resource_type = $2 AND resource_id = $3 AND id = $4 \
         FOR UPDATE",
    )
    .bind(workspace_id)
    .bind(resource_type.as_str())
    .bind(resource_id)
    .bind(grant_id)
    .fetch_optional(conn)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let grantee_type: String = row.try_get("grantee_type")?;
    let grantee_type = SubjectType::parse(&grantee_type)
        .ok_or_else(|| StoreError::Invalid(format!("unknown grantee type {grantee_type:?}")))?;
    Ok(Some(LockedGrant {
        id: row.try_get("id")?,
        grantee_type,
        grantee_id: row.try_get("grantee_id")?,
        role_ref: row.try_get("role_ref")?,
        revoked_at: row.try_get("revoked_at")?,
    }))
}

impl Store {
    /// Lists active grants and caller capabilities for one resource.
    ///
    /// On an owned resource the view is share-management state and requires the
    /// `share` action. An owner-null resource cannot carry grants, so the view
    /// falls back to ordinary resource visibility and reports the `claim`
    /// capability for eligible callers.
    pub async fn authorized_list_resource_shares(
        &self,
        access: &ResourceAccess<'_>,
        resource_type: ResourceType,
        resource_id: &str,
    ) -> Result<ResourceShareView, StoreError> {
        let gate = self
            .begin_authorized_point_operation(
                access,
                PointGateConfig {
                    resource_type,
                    resource_id,
                    action: GateAction::ShareIfOwnedElseView,
                    workspace_gate: WorkspaceGate::Readable,
                    lock_resource: false,
                    post_lock: false,
                    grant_selection: GrantSelection::AllActive,
                    load_creator: true,
                    load_owner: true,
                    denial: DenialKind::ShareView,
                },
            )
            .await?;
        let domain_grants: Vec<ResourceGrant> = gate
            .auth
            .grants
            .iter()
            .map(ActiveGrant::resource_grant)
            .collect();
        let capabilities = evaluate_capabilities(
            access,
            &gate.auth.descriptor,
            &domain_grants,
            gate.auth.recorded_creator.clone(),
            gate.auth.now,
        );
        let owner = gate.auth.descriptor.owner.clone();
        let grants: Vec<ShareGrant> = gate.auth.grants.iter().map(share_grant).collect();
        gate.commit_allowed(self, access).await?;
        Ok(ResourceShareView {
            resource_type,
            resource_id: resource_id.to_owned(),
            owner,
            capabilities,
            grants,
        })
    }

    /// Revokes one grant on an owned resource; repeating is idempotent and
    /// preserves the first revocation metadata.
    pub async fn authorized_revoke_resource_share(
        &self,
        access: &ResourceAccess<'_>,
        resource_type: ResourceType,
        resource_id: &str,
        grant_id: &str,
    ) -> Result<(), StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point_operation(
                access,
                PointGateConfig {
                    resource_type,
                    resource_id,
                    action: GateAction::Fixed(Action::Share),
                    workspace_gate: WorkspaceGate::LockForMutation,
                    lock_resource: true,
                    post_lock: false,
                    grant_selection: GrantSelection::MatchingSubjects,
                    load_creator: false,
                    load_owner: true,
                    denial: DenialKind::Share,
                },
            )
            .await?;
        let now = gate.auth.now;
        let reason = mutation_reason(&gate.auth.explanation);
        let Some(grant) = lock_grant_by_id(
            &mut gate.tx,
            workspace_id,
            resource_type,
            resource_id,
            grant_id,
        )
        .await?
        else {
            return Err(StoreError::NotFound);
        };
        if grant.revoked_at.is_some() {
            gate.commit_mutation().await?;
            return Ok(());
        }
        sqlx::query(
            "UPDATE resource_grants SET revoked_at = $2, revoked_by_principal_id = $3 \
             WHERE workspace_id = $1 AND id = $4",
        )
        .bind(workspace_id)
        .bind(now)
        .bind(access.subject.primary.subject_id.as_str())
        .bind(&grant.id)
        .execute(&mut *gate.tx)
        .await?;
        let details = serde_json::json!({
            "grant_id": grant.id,
            "role_ref": grant.role_ref,
            "grantee_type": grant.grantee_type.as_str(),
            "grantee_id": grant.grantee_id,
            "revocation_reason": "revoked",
        });
        append_mutation_audit(
            self,
            &mut gate.tx,
            access,
            &MutationAudit {
                resource_type,
                resource_id,
                event: "grant.revoked",
                subject_type: grant.grantee_type.as_str(),
                subject_id: &grant.grantee_id,
                reason,
                details: Some(&details),
            },
        )
        .await?;
        gate.commit_mutation().await?;
        Ok(())
    }
}
