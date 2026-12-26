// SPDX-License-Identifier: Apache-2.0

//! Share view listing and grant revocation transactions.

use ma_domain::authorization::{Action, AuthorizationDecision, ResourceType, SubjectType};
use sqlx::{PgConnection, Row};
use time::OffsetDateTime;

use super::ResourceShareView;
use super::access::{
    commit_visible_denial, descriptor, evaluate_action, evaluate_capabilities, load_active_grants,
    load_creator_facts, share_denial_error,
};
use crate::audit::AuthorizationOutcome;
use crate::resource_access::{ResourceAccess, load_resource_attribution, transaction_now};
use crate::resource_audit::{
    MutationAudit, append_mutation_audit, append_visible_point_audit, mutation_reason,
};
use crate::{Store, StoreError};

struct LockedGrant {
    id: String,
    grantee_type: SubjectType,
    grantee_id: String,
    role_ref: String,
    revoked_at: Option<OffsetDateTime>,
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
        let workspace_id = access.subject.workspace_id.as_str();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        crate::mutation_guard::ensure_workspace_readable(&mut tx, workspace_id).await?;
        let now = transaction_now(&mut tx).await?;
        let attribution =
            load_resource_attribution(&mut tx, workspace_id, resource_type, resource_id, false)
                .await?
                .ok_or(StoreError::NotFound)?;
        let descriptor = descriptor(
            workspace_id,
            resource_type,
            resource_id,
            attribution.owner.clone(),
        );
        let grants =
            load_active_grants(&mut tx, workspace_id, resource_type, resource_id, now).await?;
        let creator = load_creator_facts(
            &mut tx,
            workspace_id,
            attribution.created_by_principal_id.as_deref(),
        )
        .await?;
        let gate = if attribution.owner.is_some() {
            Action::Share
        } else {
            Action::View
        };
        let explanation = evaluate_action(access, &descriptor, gate, &grants, creator.clone(), now);
        match explanation.decision {
            AuthorizationDecision::Allow => {
                append_visible_point_audit(
                    self,
                    &mut tx,
                    access,
                    &descriptor,
                    gate,
                    &explanation,
                    AuthorizationOutcome::Allow,
                )
                .await?;
            }
            AuthorizationDecision::NotFound => return Err(StoreError::NotFound),
            AuthorizationDecision::Deny => {
                let error = if matches!(gate, Action::Share) {
                    share_denial_error(&explanation, attribution.owner.as_ref())
                } else if explanation.visible {
                    StoreError::Forbidden("credential may not view this resource".to_owned())
                } else {
                    StoreError::NotFound
                };
                return Err(commit_visible_denial(
                    self,
                    tx,
                    access,
                    &descriptor,
                    gate,
                    &explanation,
                    error,
                )
                .await);
            }
        }
        let capabilities = evaluate_capabilities(access, &descriptor, &grants, creator, now);
        tx.commit().await?;
        Ok(ResourceShareView {
            resource_type,
            resource_id: resource_id.to_owned(),
            owner: attribution.owner,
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
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        crate::mutation_guard::lock_workspace_for_mutation(&mut tx, workspace_id).await?;
        let now = transaction_now(&mut tx).await?;
        let attribution =
            load_resource_attribution(&mut tx, workspace_id, resource_type, resource_id, true)
                .await?
                .ok_or(StoreError::NotFound)?;
        let descriptor = descriptor(
            workspace_id,
            resource_type,
            resource_id,
            attribution.owner.clone(),
        );
        let grants =
            load_active_grants(&mut tx, workspace_id, resource_type, resource_id, now).await?;
        let explanation = evaluate_action(access, &descriptor, Action::Share, &grants, None, now);
        match explanation.decision {
            AuthorizationDecision::Allow => {}
            AuthorizationDecision::NotFound => return Err(StoreError::NotFound),
            AuthorizationDecision::Deny => {
                return Err(commit_visible_denial(
                    self,
                    tx,
                    access,
                    &descriptor,
                    Action::Share,
                    &explanation,
                    share_denial_error(&explanation, attribution.owner.as_ref()),
                )
                .await);
            }
        }
        let Some(grant) =
            lock_grant_by_id(&mut tx, workspace_id, resource_type, resource_id, grant_id).await?
        else {
            return Err(StoreError::NotFound);
        };
        if grant.revoked_at.is_some() {
            tx.commit().await?;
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
        .execute(&mut *tx)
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
            &mut tx,
            access,
            &MutationAudit {
                resource_type,
                resource_id,
                event: "grant.revoked",
                subject_type: grant.grantee_type.as_str(),
                subject_id: &grant.grantee_id,
                reason: mutation_reason(&explanation),
                details: Some(&details),
            },
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }
}
