// SPDX-License-Identifier: Apache-2.0

//! Request-scoped resource authorization and scoped existence helpers.
//!
//! This module is the single bridge between the pure domain policy provider,
//! the compiled SQL access scope, and structured authorization audit rows for
//! user-facing privacy resource requests. Resource queries and mutations use
//! `resource_gate` (`Store::begin_authorized_point` /
//! `Store::begin_authorized_list`) rather than open-coding transactions or
//! parallel predicates.

use ma_domain::authorization::{
    AccessScope, Action, AuthorizationContext, AuthorizationDecision, AuthorizationExplanation,
    AuthorizationFacts, AuthorizationRequest, BuiltinPolicyProvider, IsolationProfile,
    PolicyProvider, ResourceDescriptor, ResourceGrant, ResourceType, Subject, SubjectContext,
    SubjectType,
};
use sqlx::{PgConnection, Postgres, Row, Transaction};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::audit::AuthorizationOutcome;
use crate::resource_gate::lock_resource_scoped;
use crate::{Store, StoreError};

/// Resolved identity facts for an authenticated privacy request principal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestSubjectIdentity {
    /// Workspace principal id, or the canonical Workspace service principal.
    pub principal_id: String,
    /// Stored `principals.kind` value (`user`, `service_account`, `system`).
    pub kind: String,
    /// Global human user id when the principal is an active human member.
    pub user_id: Option<String>,
    /// Whether the principal is an active human Workspace member.
    pub active_human_member: bool,
}

/// Acting subject, credential context, and audit identity for one request.
#[derive(Debug, Clone, Copy)]
pub struct ResourceAccess<'a> {
    /// Subject context built at request entry.
    pub subject: &'a SubjectContext,
    /// Request-level credential and request-id context.
    pub context: &'a AuthorizationContext,
    /// Effective deployment isolation profile from the request guard.
    pub profile: IsolationProfile,
    /// Legacy audit actor label for the credential.
    pub actor: &'a str,
    /// Global human user id when the actor is a human identity.
    pub user_id: Option<&'a str>,
}

/// Point authorization result used by authorized store operations.
pub(crate) struct PointAuthorization {
    /// Resource descriptor that was evaluated.
    pub(crate) descriptor: ResourceDescriptor,
    /// Action that was authorized.
    pub(crate) action: Action,
    /// Policy explanation for the requested action.
    pub(crate) explanation: AuthorizationExplanation,
    /// Compiled scope for the requested action.
    pub(crate) scope: AccessScope,
    /// Archived flag read when `lock = true` acquired `workspaces FOR SHARE`.
    pub(crate) workspace_archived: Option<bool>,
}

/// Outcome of point authorization before running a resource query or mutation.
pub(crate) enum PointAuth {
    /// Access is allowed; the caller must still execute the scoped query.
    Allow(PointAuthorization),
    /// Resource is absent or invisible; return the existing 404.
    NotFound,
    /// Visible resource denied with a 403; any deny audit is already written.
    Denied(StoreError),
}

/// Canonical owner pair and recorded creator for one privacy resource row.
#[derive(Debug, Clone)]
pub(crate) struct ResourceAttributionFacts {
    /// Canonical typed owner, or `None` for owner-null resources.
    pub(crate) owner: Option<Subject>,
    /// Recorded `created_by_principal_id`.
    pub(crate) created_by_principal_id: Option<String>,
}

pub(crate) fn resource_table(resource_type: ResourceType) -> Result<&'static str, StoreError> {
    match resource_type {
        ResourceType::Session => Ok("sessions"),
        ResourceType::File => Ok("files"),
        ResourceType::MemoryStore => Ok("memory_stores"),
        ResourceType::Dream => Ok("dreams"),
        ResourceType::Deployment => Ok("deployments"),
    }
}

pub(crate) fn parse_timestamp(value: OffsetDateTime) -> String {
    value
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_owned())
}

/// Returns the transaction-scoped Postgres `now()` instant so grant expiry
/// checks match compiled SQL `AccessScope` predicates on the same clock.
pub(crate) async fn transaction_now(conn: &mut PgConnection) -> Result<OffsetDateTime, StoreError> {
    sqlx::query_scalar("SELECT now()")
        .fetch_one(conn)
        .await
        .map_err(StoreError::from)
}

/// Recorded activity facts for one Workspace principal.
pub(crate) struct PrincipalActivityFacts {
    /// Stored `principals.kind` value.
    pub(crate) kind: String,
    /// Whether the principal is disabled.
    pub(crate) disabled: bool,
    /// Global human user id when the principal is a human identity.
    pub(crate) user_id: Option<String>,
    /// Whether the principal is an active human Workspace member.
    pub(crate) active_human_member: bool,
}

impl PrincipalActivityFacts {
    /// Whether the principal is an active human Workspace member or active
    /// service account eligible for grants, ownership, or claims.
    pub(crate) fn is_active_grantee(&self) -> bool {
        !self.disabled
            && match self.kind.as_str() {
                "user" => self.active_human_member,
                "service_account" => true,
                _ => false,
            }
    }
}

/// Loads `principals` and `workspace_memberships` facts for one principal.
pub(crate) async fn load_principal_activity_facts(
    conn: &mut PgConnection,
    workspace_id: &str,
    principal_id: &str,
) -> Result<Option<PrincipalActivityFacts>, StoreError> {
    let row = sqlx::query(
        "SELECT p.kind, p.disabled_at, m.user_id, m.removed_at \
         FROM principals p \
         LEFT JOIN workspace_memberships m \
           ON m.workspace_id = p.workspace_id AND m.principal_id = p.id \
         WHERE p.workspace_id = $1 AND p.id = $2",
    )
    .bind(workspace_id)
    .bind(principal_id)
    .fetch_optional(conn)
    .await?;
    let Some(row) = row else { return Ok(None) };
    let kind: String = row.try_get("kind")?;
    let disabled_at: Option<OffsetDateTime> = row.try_get("disabled_at")?;
    let user_id: Option<String> = row.try_get("user_id")?;
    let removed_at: Option<OffsetDateTime> = row.try_get("removed_at")?;
    let active_human_member = kind == "user" && user_id.is_some() && removed_at.is_none();
    Ok(Some(PrincipalActivityFacts {
        kind: kind.clone(),
        disabled: disabled_at.is_some(),
        user_id: (kind == "user").then_some(user_id).flatten(),
        active_human_member,
    }))
}

pub(crate) fn parse_owner(
    subject_type: Option<String>,
    subject_id: Option<String>,
) -> Result<Option<Subject>, StoreError> {
    match (subject_type, subject_id) {
        (Some(subject_type), Some(subject_id)) => {
            let parsed = SubjectType::parse(&subject_type).ok_or_else(|| {
                StoreError::Invalid(format!("unknown owner subject type {subject_type:?}"))
            })?;
            Ok(Some(Subject::new(parsed, subject_id)))
        }
        _ => Ok(None),
    }
}

/// Loads owner attribution and creator for a privacy resource row, optionally
/// locking it `FOR UPDATE`.
pub(crate) async fn load_resource_attribution(
    conn: &mut PgConnection,
    workspace_id: &str,
    resource_type: ResourceType,
    resource_id: &str,
    lock: bool,
) -> Result<Option<ResourceAttributionFacts>, StoreError> {
    let table = resource_table(resource_type)?;
    let sql = format!(
        "SELECT owner_subject_type, owner_subject_id, created_by_principal_id \
         FROM {table} WHERE workspace_id = $1 AND id = $2{}",
        if lock { " FOR UPDATE" } else { "" }
    );
    let row = sqlx::query(&sql)
        .bind(workspace_id)
        .bind(resource_id)
        .fetch_optional(conn)
        .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    Ok(Some(ResourceAttributionFacts {
        owner: parse_owner(
            row.try_get("owner_subject_type")?,
            row.try_get("owner_subject_id")?,
        )?,
        created_by_principal_id: row.try_get("created_by_principal_id")?,
    }))
}

impl Store {
    /// Resolves the acting Workspace principal and its human membership facts.
    ///
    /// Historical keys without a recorded principal already resolve to the
    /// canonical Workspace service principal (migration 0013 semantics), so a
    /// missing principal id uses the same lookup as the context route.
    pub async fn resolve_request_subject_identity(
        &self,
        workspace_id: &str,
        principal_id: Option<&str>,
    ) -> Result<RequestSubjectIdentity, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let principal_id = match principal_id {
            Some(principal_id) => principal_id.to_owned(),
            None => {
                crate::identity::canonical_workspace_principal_id(&mut *conn, workspace_id).await?
            }
        };
        let facts = load_principal_activity_facts(&mut conn, workspace_id, &principal_id)
            .await?
            .ok_or_else(|| {
                StoreError::Forbidden("credential principal is no longer active".to_owned())
            })?;
        if facts.disabled {
            return Err(StoreError::Forbidden(
                "credential principal is no longer active".to_owned(),
            ));
        }
        if facts.kind == "user" && !facts.active_human_member {
            return Err(StoreError::Forbidden(
                "workspace membership is not active".to_owned(),
            ));
        }
        Ok(RequestSubjectIdentity {
            principal_id,
            kind: facts.kind,
            user_id: facts.user_id,
            active_human_member: facts.active_human_member,
        })
    }

    pub(crate) async fn load_matching_grants(
        &self,
        conn: &mut PgConnection,
        workspace_id: &str,
        resource_type: ResourceType,
        resource_id: &str,
        subjects: &[Subject],
    ) -> Result<Vec<ResourceGrant>, StoreError> {
        if subjects.is_empty() {
            return Ok(Vec::new());
        }
        let grantee_types: Vec<String> = subjects
            .iter()
            .map(|subject| subject.subject_type.as_str().to_owned())
            .collect();
        let grantee_ids: Vec<String> = subjects
            .iter()
            .map(|subject| subject.subject_id.clone())
            .collect();
        let rows = sqlx::query(
            "SELECT id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, \
                    role_ref, created_by_principal_id, created_at, expires_at, revoked_at, \
                    revoked_by_principal_id \
             FROM resource_grants g \
             WHERE g.workspace_id = $1 AND g.resource_type = $2 AND g.resource_id = $3 \
               AND g.revoked_at IS NULL \
               AND (g.grantee_type, g.grantee_id) IN \
                   (SELECT * FROM unnest($4::text[], $5::text[]))",
        )
        .bind(workspace_id)
        .bind(resource_type.as_str())
        .bind(resource_id)
        .bind(grantee_types)
        .bind(grantee_ids)
        .fetch_all(conn)
        .await?;
        rows.into_iter()
            .map(|row| {
                let grantee_type: String = row.try_get("grantee_type")?;
                let typed_grantee = SubjectType::parse(&grantee_type).ok_or_else(|| {
                    StoreError::Invalid(format!("unknown grantee type {grantee_type:?}"))
                })?;
                let stored_type: String = row.try_get("resource_type")?;
                let stored_type = ResourceType::parse(&stored_type).ok_or_else(|| {
                    StoreError::Invalid(format!("unknown resource type {stored_type:?}"))
                })?;
                let created_at: OffsetDateTime = row.try_get("created_at")?;
                let expires_at: Option<OffsetDateTime> = row.try_get("expires_at")?;
                let revoked_at: Option<OffsetDateTime> = row.try_get("revoked_at")?;
                Ok(ResourceGrant {
                    id: row.try_get("id")?,
                    workspace_id: row.try_get("workspace_id")?,
                    resource_type: stored_type,
                    resource_id: row.try_get("resource_id")?,
                    grantee: Subject::new(typed_grantee, row.try_get::<String, _>("grantee_id")?),
                    role_ref: row.try_get("role_ref")?,
                    created_by_principal_id: row.try_get("created_by_principal_id")?,
                    created_at: parse_timestamp(created_at),
                    expires_at: expires_at.map(parse_timestamp),
                    revoked_at: revoked_at.map(parse_timestamp),
                    revoked_by_principal_id: row.try_get("revoked_by_principal_id")?,
                })
            })
            .collect()
    }
}

/// Evaluates point authorization inside `tx` using Postgres transaction `now()`
/// and writes any mandatory deny audit.
pub(crate) async fn authorize_point_tx(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    access: &ResourceAccess<'_>,
    resource_type: ResourceType,
    resource_id: &str,
    action: Action,
    lock: bool,
) -> Result<PointAuth, StoreError> {
    let workspace_id = access.subject.workspace_id.as_str();
    let provider = BuiltinPolicyProvider::for_profile(access.profile);
    let (owner, grants, now) = if access.profile.is_owner_scoped() {
        let now = transaction_now(&mut *tx).await?;
        let owner = match load_resource_attribution(
            &mut *tx,
            workspace_id,
            resource_type,
            resource_id,
            false,
        )
        .await?
        {
            Some(facts) => facts.owner,
            None => return Ok(PointAuth::NotFound),
        };
        let grants = store
            .load_matching_grants(
                &mut *tx,
                workspace_id,
                resource_type,
                resource_id,
                &access.subject.effective_subjects,
            )
            .await?;
        (owner, grants, parse_timestamp(now))
    } else {
        (None, Vec::new(), String::new())
    };
    let descriptor = ResourceDescriptor {
        workspace_id: workspace_id.to_owned(),
        resource_type,
        resource_id: resource_id.to_owned(),
        owner,
    };
    let request = AuthorizationRequest {
        subject: access.subject.clone(),
        resource: descriptor.clone(),
        action,
        context: access.context.clone(),
    };
    let facts = AuthorizationFacts {
        profile: access.profile,
        workspace_archived: false,
        matching_grants: grants,
        recorded_creator: None,
        now,
    };
    let explanation = provider.explain(&request, &facts);
    match explanation.decision {
        AuthorizationDecision::Allow => {
            let scope = provider.list_scope(access.subject, resource_type, action);
            let workspace_archived = if lock {
                // Keep the canonical lock order: Workspace row before any
                // privacy-resource row, matching grant and membership mutations.
                let archived =
                    crate::mutation_guard::lock_workspace_archived_share(&mut *tx, workspace_id)
                        .await?;
                if !lock_resource_scoped(&mut *tx, &scope, workspace_id, resource_type, resource_id)
                    .await?
                {
                    return Ok(PointAuth::NotFound);
                }
                archived
            } else {
                None
            };
            Ok(PointAuth::Allow(PointAuthorization {
                descriptor,
                action,
                explanation,
                scope,
                workspace_archived,
            }))
        }
        AuthorizationDecision::Deny => {
            if explanation.visible {
                crate::resource_audit::append_point_audit(
                    store,
                    tx,
                    access,
                    &descriptor,
                    action,
                    &explanation,
                    AuthorizationOutcome::Deny,
                )
                .await?;
            }
            Ok(PointAuth::Denied(StoreError::Forbidden(
                "resource action not permitted".to_owned(),
            )))
        }
        AuthorizationDecision::NotFound => Ok(PointAuth::NotFound),
    }
}

/// Revokes every active grant on a resource inside the caller's mutation tx.
pub(crate) async fn revoke_resource_grants_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    resource_type: ResourceType,
    resource_id: &str,
    revoked_by_principal_id: Option<&str>,
) -> Result<(), StoreError> {
    sqlx::query(
        "UPDATE resource_grants \
         SET revoked_at = now(), revoked_by_principal_id = $4 \
         WHERE workspace_id = $1 AND resource_type = $2 AND resource_id = $3 \
           AND revoked_at IS NULL",
    )
    .bind(workspace_id)
    .bind(resource_type.as_str())
    .bind(resource_id)
    .bind(revoked_by_principal_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
