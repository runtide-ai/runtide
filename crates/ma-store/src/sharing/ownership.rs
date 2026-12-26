// SPDX-License-Identifier: Apache-2.0

//! Ownership transfer and owner-null claim transactions.

use ma_domain::ErrorCode;
use ma_domain::authorization::{Action, AuthorizationDecision, ResourceType, Subject, SubjectType};
use serde_json::json;
use sqlx::PgConnection;

use super::access::{
    commit_visible_denial, descriptor, evaluate_action, load_active_grants, load_creator_facts,
};
use crate::mutation_guard::{LockedPrincipal, lock_principals, sorted_unique_ids};
use crate::resource_access::{
    ResourceAccess, load_resource_attribution, resource_table, transaction_now,
};
use crate::resource_audit::{MutationAudit, append_mutation_audit, mutation_reason};
use crate::{Store, StoreError};

fn invalid_transfer_target(message: impl Into<String>) -> StoreError {
    StoreError::invalid(ErrorCode::InvalidTransferTarget, message)
}

async fn validate_transfer_target(
    conn: &mut PgConnection,
    workspace_id: &str,
    target_id: &str,
    locked: &[LockedPrincipal],
) -> Result<(), StoreError> {
    let Some(principal) = locked.iter().find(|principal| principal.id == target_id) else {
        return Err(invalid_transfer_target(
            "transfer target principal does not exist in this workspace",
        ));
    };
    if principal.disabled_at.is_some() {
        return Err(invalid_transfer_target(
            "transfer target principal is disabled",
        ));
    }
    match principal.kind.as_str() {
        "user" => {
            let active: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM workspace_memberships \
                 WHERE workspace_id = $1 AND principal_id = $2 AND removed_at IS NULL)",
            )
            .bind(workspace_id)
            .bind(target_id)
            .fetch_one(conn)
            .await?;
            if !active {
                return Err(invalid_transfer_target(
                    "transfer target user is not an active workspace member",
                ));
            }
        }
        "service_account" => {}
        _ => {
            return Err(invalid_transfer_target(
                "transfer target must be an active user or service account principal",
            ));
        }
    }
    Ok(())
}

async fn update_owner(
    conn: &mut PgConnection,
    workspace_id: &str,
    resource_type: ResourceType,
    resource_id: &str,
    new_owner_id: &str,
) -> Result<(), StoreError> {
    let table = resource_table(resource_type)?;
    let sql = format!(
        "UPDATE {table} SET owner_subject_type = 'principal', owner_subject_id = $3 \
         WHERE workspace_id = $1 AND id = $2"
    );
    sqlx::query(&sql)
        .bind(workspace_id)
        .bind(resource_id)
        .bind(new_owner_id)
        .execute(conn)
        .await?;
    Ok(())
}

impl Store {
    /// Transfers ownership of an owned resource to an active principal without
    /// rewriting grants or `created_by_principal_id`.
    pub async fn authorized_transfer_resource_owner(
        &self,
        access: &ResourceAccess<'_>,
        resource_type: ResourceType,
        resource_id: &str,
        target_principal_id: &str,
    ) -> Result<Subject, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        crate::mutation_guard::lock_workspace_for_mutation(&mut tx, workspace_id).await?;
        let now = transaction_now(&mut tx).await?;
        let pre =
            load_resource_attribution(&mut tx, workspace_id, resource_type, resource_id, false)
                .await?
                .ok_or(StoreError::NotFound)?;
        let descriptor = descriptor(workspace_id, resource_type, resource_id, pre.owner.clone());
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
                    super::access::share_denial_error(&explanation, pre.owner.as_ref()),
                )
                .await);
            }
        }
        let target_id = target_principal_id.trim();
        if target_id.is_empty() {
            return Err(invalid_transfer_target(
                "target_principal_id must not be empty",
            ));
        }
        let owner = pre.owner.as_ref().ok_or_else(|| {
            StoreError::conflict(
                ErrorCode::ResourceNotOwned,
                "resource has no owner; claim it before transferring",
            )
        })?;
        let ids = sorted_unique_ids([owner.subject_id.as_str(), target_id]);
        let locked = lock_principals(&mut tx, workspace_id, &ids).await?;
        let locked_attr =
            load_resource_attribution(&mut tx, workspace_id, resource_type, resource_id, true)
                .await?
                .ok_or(StoreError::NotFound)?;
        if locked_attr.owner != pre.owner {
            return Err(StoreError::Conflict(
                "resource ownership changed; retry the transfer".to_owned(),
            ));
        }
        validate_transfer_target(&mut tx, workspace_id, target_id, &locked).await?;
        update_owner(&mut tx, workspace_id, resource_type, resource_id, target_id).await?;
        let details = json!({
            "previous_owner_subject_type": owner.subject_type.as_str(),
            "previous_owner_subject_id": owner.subject_id,
            "target_principal_id": target_id,
        });
        append_mutation_audit(
            self,
            &mut tx,
            access,
            &MutationAudit {
                resource_type,
                resource_id,
                event: "owner.transferred",
                subject_type: "principal",
                subject_id: target_id,
                reason: mutation_reason(&explanation),
                details: Some(&details),
            },
        )
        .await?;
        tx.commit().await?;
        Ok(Subject::principal(target_id))
    }

    /// Claims an owner-null resource for the calling principal under the
    /// `claim` policy action.
    pub async fn authorized_claim_resource_owner(
        &self,
        access: &ResourceAccess<'_>,
        resource_type: ResourceType,
        resource_id: &str,
    ) -> Result<Subject, StoreError> {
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
        let creator = load_creator_facts(
            &mut tx,
            workspace_id,
            attribution.created_by_principal_id.as_deref(),
        )
        .await?;
        let creator_claim = creator.as_ref().is_some_and(|facts| {
            facts.active && facts.principal_id == access.subject.primary.subject_id
        });
        let explanation =
            evaluate_action(access, &descriptor, Action::Claim, &grants, creator, now);
        match explanation.decision {
            AuthorizationDecision::Allow => {}
            AuthorizationDecision::NotFound => return Err(StoreError::NotFound),
            AuthorizationDecision::Deny => {
                return Err(commit_visible_denial(
                    self,
                    tx,
                    access,
                    &descriptor,
                    Action::Claim,
                    &explanation,
                    super::access::claim_denial_error(&explanation, attribution.owner.as_ref()),
                )
                .await);
            }
        }
        if access.subject.primary.subject_type != SubjectType::Principal {
            return Err(StoreError::Forbidden(
                "claim requires a principal subject".to_owned(),
            ));
        }
        let claimant = access.subject.primary.subject_id.as_str();
        update_owner(&mut tx, workspace_id, resource_type, resource_id, claimant).await?;
        let reason = if creator_claim {
            crate::audit::AuthorizationReason::Owner
        } else if access
            .subject
            .break_glass
            .as_ref()
            .is_some_and(|context| context.has_reason())
        {
            crate::audit::AuthorizationReason::BreakGlass
        } else {
            crate::audit::AuthorizationReason::AdminOverride
        };
        append_mutation_audit(
            self,
            &mut tx,
            access,
            &MutationAudit {
                resource_type,
                resource_id,
                event: "owner.claimed",
                subject_type: "principal",
                subject_id: claimant,
                reason,
                details: None,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(Subject::principal(claimant))
    }
}
