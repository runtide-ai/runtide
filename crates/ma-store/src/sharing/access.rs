// SPDX-License-Identifier: Apache-2.0

//! Active-grant queries and policy evaluation for ownership-management actions.
//!
//! Shared attribution, principal-activity, and DB-clock queries live in
//! [`crate::resource_access`]; audit writing lives in [`crate::resource_audit`].

use ma_domain::ErrorCode;
use ma_domain::authorization::{
    Action, AuthorizationDecision, AuthorizationExplanation, AuthorizationFacts,
    AuthorizationReason, AuthorizationRequest, BuiltinPolicyProvider, CreatorFacts, PolicyProvider,
    ResourceDescriptor, ResourceGrant, ResourceType, Subject, SubjectType,
};
use sqlx::{PgConnection, Postgres, Row, Transaction};
use time::OffsetDateTime;

use super::{ResourceShareCapabilities, ShareGrant};
use crate::audit::AuthorizationOutcome;
use crate::resource_access::{ResourceAccess, load_principal_activity_facts, parse_timestamp};
use crate::resource_audit::append_visible_point_audit;
use crate::{Store, StoreError};

/// Loads active (unrevoked, unexpired) grants on a resource.
pub(crate) async fn load_active_grants(
    conn: &mut PgConnection,
    workspace_id: &str,
    resource_type: ResourceType,
    resource_id: &str,
    now: OffsetDateTime,
) -> Result<Vec<ShareGrant>, StoreError> {
    let rows = sqlx::query(
        "SELECT id, grantee_type, grantee_id, role_ref, created_at, expires_at \
         FROM resource_grants \
         WHERE workspace_id = $1 AND resource_type = $2 AND resource_id = $3 \
           AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at > $4) \
         ORDER BY created_at ASC, id ASC",
    )
    .bind(workspace_id)
    .bind(resource_type.as_str())
    .bind(resource_id)
    .bind(now)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            let grantee_type: String = row.try_get("grantee_type")?;
            let parsed_type = SubjectType::parse(&grantee_type).ok_or_else(|| {
                StoreError::Invalid(format!("unknown grantee type {grantee_type:?}"))
            })?;
            Ok(ShareGrant {
                id: row.try_get("id")?,
                grantee: Subject::new(parsed_type, row.try_get::<String, _>("grantee_id")?),
                role_ref: row.try_get("role_ref")?,
                created_at: row.try_get("created_at")?,
                expires_at: row.try_get("expires_at")?,
            })
        })
        .collect()
}

/// Loads recorded-creator activity facts for claim eligibility.
pub(crate) async fn load_creator_facts(
    conn: &mut PgConnection,
    workspace_id: &str,
    created_by_principal_id: Option<&str>,
) -> Result<Option<CreatorFacts>, StoreError> {
    let Some(principal_id) = created_by_principal_id else {
        return Ok(None);
    };
    let active = load_principal_activity_facts(conn, workspace_id, principal_id)
        .await?
        .is_some_and(|facts| facts.is_active_grantee());
    Ok(Some(CreatorFacts {
        principal_id: principal_id.to_owned(),
        active,
    }))
}

/// Resolves the global user id for an active human acting principal, for audit rows.
pub(crate) async fn actor_user_id(
    conn: &mut PgConnection,
    workspace_id: &str,
    principal_id: Option<&str>,
) -> Result<Option<String>, StoreError> {
    let Some(principal_id) = principal_id else {
        return Ok(None);
    };
    let facts = load_principal_activity_facts(conn, workspace_id, principal_id).await?;
    Ok(facts
        .filter(|facts| !facts.disabled && facts.active_human_member)
        .and_then(|facts| facts.user_id))
}

/// Builds the unified resource descriptor.
pub(crate) fn descriptor(
    workspace_id: &str,
    resource_type: ResourceType,
    resource_id: &str,
    owner: Option<Subject>,
) -> ResourceDescriptor {
    ResourceDescriptor {
        workspace_id: workspace_id.to_owned(),
        resource_type,
        resource_id: resource_id.to_owned(),
        owner,
    }
}

fn domain_grant(grant: &ShareGrant, descriptor: &ResourceDescriptor) -> ResourceGrant {
    ResourceGrant {
        id: grant.id.clone(),
        workspace_id: descriptor.workspace_id.clone(),
        resource_type: descriptor.resource_type,
        resource_id: descriptor.resource_id.clone(),
        grantee: grant.grantee.clone(),
        role_ref: grant.role_ref.clone(),
        created_by_principal_id: String::new(),
        created_at: parse_timestamp(grant.created_at),
        expires_at: grant.expires_at.map(parse_timestamp),
        revoked_at: None,
        revoked_by_principal_id: None,
    }
}

/// Evaluates one action through the built-in policy provider.
pub(crate) fn evaluate_action(
    access: &ResourceAccess<'_>,
    descriptor: &ResourceDescriptor,
    action: Action,
    grants: &[ShareGrant],
    recorded_creator: Option<CreatorFacts>,
    now: OffsetDateTime,
) -> AuthorizationExplanation {
    let provider = BuiltinPolicyProvider::for_profile(access.profile);
    let request = AuthorizationRequest {
        subject: access.subject.clone(),
        resource: descriptor.clone(),
        action,
        context: access.context.clone(),
    };
    let facts = AuthorizationFacts {
        profile: access.profile,
        workspace_archived: false,
        matching_grants: grants
            .iter()
            .map(|grant| domain_grant(grant, descriptor))
            .collect(),
        recorded_creator,
        now: parse_timestamp(now),
    };
    provider.explain(&request, &facts)
}

/// Records any visible denial audit, commits the transaction so the audit
/// survives, and returns `error`.
pub(crate) async fn commit_visible_denial(
    store: &Store,
    mut tx: Transaction<'_, Postgres>,
    access: &ResourceAccess<'_>,
    descriptor: &ResourceDescriptor,
    action: Action,
    explanation: &AuthorizationExplanation,
    error: StoreError,
) -> StoreError {
    if let Err(audit_error) = append_visible_point_audit(
        store,
        &mut tx,
        access,
        descriptor,
        action,
        explanation,
        AuthorizationOutcome::Deny,
    )
    .await
    {
        return audit_error;
    }
    if let Err(commit_error) = tx.commit().await {
        return commit_error.into();
    }
    error
}

/// Maps a share-action denial to the wire store error.
pub(crate) fn share_denial_error(
    explanation: &AuthorizationExplanation,
    owner: Option<&Subject>,
) -> StoreError {
    if !explanation.visible {
        return StoreError::NotFound;
    }
    if owner.is_none()
        && explanation.reason == AuthorizationReason::OwnerNull
        && explanation.visible_via == Some(AuthorizationReason::OwnerNull)
    {
        return StoreError::conflict(
            ErrorCode::ResourceNotOwned,
            "resource has no owner; claim it before sharing",
        );
    }
    StoreError::forbidden(
        ErrorCode::ResourceNotShared,
        "credential is not allowed to share this resource",
    )
}

/// Maps a claim-action denial to the wire store error.
pub(crate) fn claim_denial_error(
    explanation: &AuthorizationExplanation,
    owner: Option<&Subject>,
) -> StoreError {
    if !explanation.visible {
        return StoreError::NotFound;
    }
    if owner.is_some() {
        return StoreError::conflict(
            ErrorCode::ResourceAlreadyOwned,
            "resource already has an owner",
        );
    }
    StoreError::forbidden(
        ErrorCode::ClaimNotAllowed,
        "credential is not eligible to claim this resource",
    )
}

/// Builds capabilities for every resource action from the policy provider.
pub(crate) fn evaluate_capabilities(
    access: &ResourceAccess<'_>,
    descriptor: &ResourceDescriptor,
    grants: &[ShareGrant],
    recorded_creator: Option<CreatorFacts>,
    now: OffsetDateTime,
) -> ResourceShareCapabilities {
    let allows = |action: Action| {
        evaluate_action(
            access,
            descriptor,
            action,
            grants,
            recorded_creator.clone(),
            now,
        )
        .decision
            == AuthorizationDecision::Allow
    };
    let share = allows(Action::Share);
    ResourceShareCapabilities {
        view: allows(Action::View),
        use_capability: allows(Action::Use),
        edit: allows(Action::Edit),
        delete: allows(Action::Delete),
        share,
        transfer: share,
        claim: allows(Action::Claim),
    }
}
