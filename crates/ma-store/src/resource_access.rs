// SPDX-License-Identifier: Apache-2.0

//! Request-scoped resource authorization facts and shared lookup helpers.
//!
//! This module holds the request subject, attribution, and principal-activity
//! facts shared by the authorization gate and resource modules. Resource
//! queries and mutations use `resource_authorization`
//! (`Store::begin_authorized_point` / `Store::begin_authorized_list`) rather
//! than open-coding transactions or parallel predicates.

use ma_domain::AuthContext;
use ma_domain::authorization::{
    AuthorizationContext, IsolationProfile, ResourceType, Subject, SubjectContext, SubjectType,
};
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, Postgres, Row, Transaction};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::StoreError;

pub(crate) mod grant_activity;
pub(crate) mod resource_authorization;
pub(crate) mod resource_denial;
pub(crate) mod resource_policy;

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

impl RequestSubjectIdentity {
    /// Builds identity facts for an OIDC request whose enabled `kind = "user"`
    /// principal and active human membership were validated by OIDC
    /// authentication in the same request.
    ///
    /// Global user ids are deterministic over normalized `(issuer, subject)`
    /// pairs (migration 0054), so authentication already carries every fact
    /// request-entry authorization needs.
    #[must_use]
    pub fn for_oidc_principal(
        principal_id: impl Into<String>,
        identity_provider: &str,
        external_subject: &str,
    ) -> Self {
        Self {
            principal_id: principal_id.into(),
            kind: "user".to_owned(),
            user_id: Some(crate::identity_global::derive_user_id(
                identity_provider,
                external_subject,
            )),
            active_human_member: true,
        }
    }
}

/// Authentication-time principal facts for a Workspace API key request,
/// returned by the same pre-context lookup as the credential context.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiKeySubjectFacts {
    /// Workspace principal bound to the API key.
    pub principal_id: String,
    /// Stored `principals.kind` value (`user`, `service_account`, `system`).
    pub kind: String,
    /// Global human user id when the principal has a membership row.
    pub user_id: Option<String>,
    /// Whether a human principal has an active Workspace membership.
    pub active_human_member: bool,
    /// Whether the principal belongs to the key's Workspace.
    pub principal_workspace_matched: bool,
}

impl ApiKeySubjectFacts {
    /// Converts authenticated API-key facts into request-entry authorization
    /// identity, rejecting a principal outside its Workspace or a human
    /// principal without an active membership.
    pub fn into_request_identity(self) -> Result<RequestSubjectIdentity, StoreError> {
        if !self.principal_workspace_matched {
            return Err(StoreError::Forbidden(
                "credential principal is no longer active".to_owned(),
            ));
        }
        if self.kind == "user" && !self.active_human_member {
            return Err(StoreError::Forbidden(
                "workspace membership is not active".to_owned(),
            ));
        }
        let is_user = self.kind == "user";
        Ok(RequestSubjectIdentity {
            principal_id: self.principal_id,
            kind: self.kind,
            user_id: is_user.then_some(self.user_id).flatten(),
            active_human_member: self.active_human_member,
        })
    }
}

/// Result of authenticating a Workspace API key in one pre-context query.
#[derive(Debug, Clone)]
pub struct ApiKeyAuthentication {
    /// Authenticated credential context.
    pub context: AuthContext,
    /// Whether the owning Workspace is archived.
    pub workspace_archived: bool,
    /// Principal and membership facts for same-request authorization.
    pub subject: ApiKeySubjectFacts,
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

impl<'a> ResourceAccess<'a> {
    /// Builds the store-facing access view from request identity fields.
    #[must_use]
    pub fn from_identity(
        subject: &'a SubjectContext,
        context: &'a AuthorizationContext,
        profile: IsolationProfile,
        actor: &'a str,
        user_id: Option<&'a str>,
    ) -> Self {
        Self {
            subject,
            context,
            profile,
            actor,
            user_id,
        }
    }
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
    fn from_row(row: &PgRow) -> Result<Self, StoreError> {
        let kind: String = row.try_get("kind")?;
        let disabled_at: Option<OffsetDateTime> = row.try_get("disabled_at")?;
        let user_id: Option<String> = row.try_get("user_id")?;
        let removed_at: Option<OffsetDateTime> = row.try_get("removed_at")?;
        let is_user = kind == "user";
        let active_human_member = is_user && user_id.is_some() && removed_at.is_none();
        Ok(Self {
            kind,
            disabled: disabled_at.is_some(),
            user_id: is_user.then_some(user_id).flatten(),
            active_human_member,
        })
    }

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
    Ok(Some(PrincipalActivityFacts::from_row(&row)?))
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
