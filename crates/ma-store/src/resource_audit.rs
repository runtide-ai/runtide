// SPDX-License-Identifier: Apache-2.0

//! Structured authorization audit rows for resource access paths.

use ma_domain::authorization::{
    Action, AuthorizationExplanation, AuthorizationReason, BreakGlassContext, ListAccess,
    ResourceDescriptor, ResourceType, Subject,
};
use serde_json::{Map, Value, json};
use sqlx::{PgConnection, Postgres, Transaction};

use crate::audit::{AuthorizationAudit, AuthorizationOutcome, AuthorizationReason as AuditReason};
use crate::resource_access::{PointAuthorization, ResourceAccess};
use crate::{Store, StoreError};

/// Appends an allow audit row for grant, admin override, or break-glass access.
pub(crate) async fn append_point_allow_audit(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    access: &ResourceAccess<'_>,
    auth: &PointAuthorization,
    action: Action,
) -> Result<(), StoreError> {
    if audit_reason_for_allow(auth.explanation.reason).is_none() {
        return Ok(());
    }
    append_point_audit(
        store,
        tx,
        access,
        &auth.descriptor,
        action,
        &auth.explanation,
        AuthorizationOutcome::Allow,
    )
    .await
}

/// Appends a point audit row only when `explanation.visible` is true.
pub(crate) async fn append_visible_point_audit(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    access: &ResourceAccess<'_>,
    descriptor: &ResourceDescriptor,
    action: Action,
    explanation: &AuthorizationExplanation,
    outcome: AuthorizationOutcome,
) -> Result<(), StoreError> {
    if !explanation.visible {
        return Ok(());
    }
    append_point_audit(store, tx, access, descriptor, action, explanation, outcome).await
}

/// Fields for one ownership-management mutation audit row (`grant.*`,
/// `ownership.*`).
pub(crate) struct MutationAudit<'a> {
    /// Resource type.
    pub(crate) resource_type: ResourceType,
    /// Resource identifier.
    pub(crate) resource_id: &'a str,
    /// Stable action and isolation-action value (`grant.created`, etc.).
    pub(crate) event: &'a str,
    /// Affected subject type.
    pub(crate) subject_type: &'a str,
    /// Affected subject identifier.
    pub(crate) subject_id: &'a str,
    /// Structured authorization reason.
    pub(crate) reason: AuditReason,
    /// Optional supplementary context.
    pub(crate) details: Option<&'a Value>,
}

/// Writes one structured ownership mutation audit row in the caller's transaction.
pub(crate) async fn append_mutation_audit(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    access: &ResourceAccess<'_>,
    audit: &MutationAudit<'_>,
) -> Result<(), StoreError> {
    store
        .append_authorization_audit_tx(
            tx,
            &AuthorizationAudit {
                workspace_id: access.subject.workspace_id.as_str(),
                actor: access.actor,
                action: audit.event,
                resource_type: Some(audit.resource_type.as_str()),
                resource_id: Some(audit.resource_id),
                outcome: AuthorizationOutcome::Allow,
                request_id: access.context.request_id.as_deref(),
                principal_id: Some(access.subject.primary.subject_id.as_str()),
                user_id: access.user_id,
                subject_type: Some(audit.subject_type),
                subject_id: Some(audit.subject_id),
                execution_identity: None,
                isolation_action: Some(audit.event),
                reason: Some(audit.reason),
                details: audit.details,
            },
        )
        .await
}

/// Maps an allowed ownership explanation to the structured audit reason.
pub(crate) fn mutation_reason(explanation: &AuthorizationExplanation) -> AuditReason {
    match explanation.reason {
        AuthorizationReason::Grant => AuditReason::Grant,
        AuthorizationReason::AdminOverride => AuditReason::AdminOverride,
        AuthorizationReason::BreakGlass => AuditReason::BreakGlass,
        _ => AuditReason::Owner,
    }
}

/// Appends one structured point audit row for `explanation`.
pub(crate) async fn append_point_audit(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    access: &ResourceAccess<'_>,
    descriptor: &ResourceDescriptor,
    action: Action,
    explanation: &AuthorizationExplanation,
    outcome: AuthorizationOutcome,
) -> Result<(), StoreError> {
    let reason = match outcome {
        AuthorizationOutcome::Allow => audit_reason_for_allow(explanation.reason),
        AuthorizationOutcome::Deny => explanation
            .visible_via
            .and_then(audit_reason_for_visible)
            .or_else(|| explanation.visible.then_some(AuditReason::Owner)),
    };
    let Some(reason) = reason else {
        return Ok(());
    };
    let isolation_action = match (outcome, explanation.reason) {
        (AuthorizationOutcome::Allow, AuthorizationReason::BreakGlass) => "break_glass",
        (AuthorizationOutcome::Allow, _) => "owner_view",
        (AuthorizationOutcome::Deny, _) => "access_denied",
    };
    let subject = descriptor.owner.as_ref().unwrap_or(&access.subject.primary);
    let include_break_glass = (outcome == AuthorizationOutcome::Allow
        && explanation.reason == AuthorizationReason::BreakGlass)
        || explanation.visible_via == Some(AuthorizationReason::BreakGlass);
    let details = merge_details(
        None,
        access.subject.break_glass.as_ref(),
        include_break_glass,
    );
    let action_name = format!("{}.{}", descriptor.resource_type.as_str(), action.as_str());
    store
        .append_authorization_audit_tx(
            tx,
            &AuthorizationAudit {
                workspace_id: access.subject.workspace_id.as_str(),
                actor: access.actor,
                action: &action_name,
                resource_type: Some(descriptor.resource_type.as_str()),
                resource_id: Some(descriptor.resource_id.as_str()),
                outcome,
                request_id: access.context.request_id.as_deref(),
                principal_id: Some(access.subject.primary.subject_id.as_str()),
                user_id: access.user_id,
                subject_type: Some(subject.subject_type.as_str()),
                subject_id: Some(subject.subject_id.as_str()),
                execution_identity: None,
                isolation_action: Some(isolation_action),
                reason: Some(reason),
                details: details.as_ref(),
            },
        )
        .await
}

/// Appends one list audit row when the list used admin override, break-glass, or
/// an active grant. `resource_ids` is the returned page; grant audits only when
/// a returned row is backed by an applicable grant.
pub(crate) async fn append_list_audit(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    access: &ResourceAccess<'_>,
    list: &ListAccess,
    resource_type: ResourceType,
    resource_ids: &[String],
    details: Option<&Value>,
) -> Result<(), StoreError> {
    let (reason, isolation_action) = match list.reason {
        Some(AuthorizationReason::AdminOverride) => (AuditReason::AdminOverride, "owner_view"),
        Some(AuthorizationReason::BreakGlass) => (AuditReason::BreakGlass, "break_glass"),
        _ => {
            if list.grant_subjects.is_empty()
                || list.grant_allowed_roles.is_empty()
                || resource_ids.is_empty()
            {
                return Ok(());
            }
            if !has_active_grant_for_resources(
                &mut *tx,
                access.subject.workspace_id.as_str(),
                resource_type,
                resource_ids,
                &list.grant_subjects,
                &list.grant_allowed_roles,
            )
            .await?
            {
                return Ok(());
            }
            (AuditReason::Grant, "owner_view")
        }
    };
    let details = merge_details(
        details,
        access.subject.break_glass.as_ref(),
        reason == AuditReason::BreakGlass,
    );
    let action_name = format!("{}.list", resource_type.as_str());
    let primary = &access.subject.primary;
    store
        .append_authorization_audit_tx(
            tx,
            &AuthorizationAudit {
                workspace_id: access.subject.workspace_id.as_str(),
                actor: access.actor,
                action: &action_name,
                resource_type: Some(resource_type.as_str()),
                resource_id: None,
                outcome: AuthorizationOutcome::Allow,
                request_id: access.context.request_id.as_deref(),
                principal_id: Some(primary.subject_id.as_str()),
                user_id: access.user_id,
                subject_type: Some(primary.subject_type.as_str()),
                subject_id: Some(primary.subject_id.as_str()),
                execution_identity: None,
                isolation_action: Some(isolation_action),
                reason: Some(reason),
                details: details.as_ref(),
            },
        )
        .await
}

async fn has_active_grant_for_resources(
    conn: &mut PgConnection,
    workspace_id: &str,
    resource_type: ResourceType,
    resource_ids: &[String],
    subjects: &[Subject],
    allowed_roles: &[String],
) -> Result<bool, StoreError> {
    let grantee_types: Vec<String> = subjects
        .iter()
        .map(|subject| subject.subject_type.as_str().to_owned())
        .collect();
    let grantee_ids: Vec<String> = subjects
        .iter()
        .map(|subject| subject.subject_id.clone())
        .collect();
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM resource_grants g \
         WHERE g.workspace_id = $1 AND g.resource_type = $2 \
           AND g.resource_id = ANY($3::text[]) \
           AND g.revoked_at IS NULL AND (g.expires_at IS NULL OR g.expires_at > now()) \
           AND (g.grantee_type, g.grantee_id) IN \
               (SELECT * FROM unnest($4::text[], $5::text[])) \
           AND g.role_ref = ANY($6::text[]))",
    )
    .bind(workspace_id)
    .bind(resource_type.as_str())
    .bind(resource_ids)
    .bind(grantee_types)
    .bind(grantee_ids)
    .bind(allowed_roles)
    .fetch_one(conn)
    .await?;
    Ok(exists)
}

fn audit_reason_for_allow(reason: AuthorizationReason) -> Option<AuditReason> {
    match reason {
        AuthorizationReason::Grant => Some(AuditReason::Grant),
        AuthorizationReason::AdminOverride => Some(AuditReason::AdminOverride),
        AuthorizationReason::BreakGlass => Some(AuditReason::BreakGlass),
        _ => None,
    }
}

fn audit_reason_for_visible(reason: AuthorizationReason) -> Option<AuditReason> {
    match reason {
        AuthorizationReason::Owner | AuthorizationReason::OwnerNull => Some(AuditReason::Owner),
        AuthorizationReason::Grant => Some(AuditReason::Grant),
        AuthorizationReason::AdminOverride => Some(AuditReason::AdminOverride),
        AuthorizationReason::BreakGlass => Some(AuditReason::BreakGlass),
        _ => None,
    }
}

fn merge_details(
    base: Option<&Value>,
    break_glass: Option<&BreakGlassContext>,
    include_break_glass: bool,
) -> Option<Value> {
    let reason = include_break_glass
        .then(|| break_glass.map(|context| context.reason.as_str()))
        .flatten();
    match (base, reason) {
        (None, None) => None,
        (Some(base), None) => Some(base.clone()),
        (None, Some(reason)) => Some(json!({"break_glass_reason": reason})),
        (Some(base), Some(reason)) => {
            let mut object: Map<String, Value> = base.as_object().cloned().unwrap_or_default();
            object.insert(
                "break_glass_reason".to_owned(),
                Value::String(reason.to_owned()),
            );
            Some(Value::Object(object))
        }
    }
}
