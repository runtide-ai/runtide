// SPDX-License-Identifier: Apache-2.0

//! Creator attribution for newly created privacy and configuration resources.
//!
//! Human principals (`principals.kind = 'user'`) own what they create; service
//! principals and background paths create owner-null resources. Internal and
//! legacy callers that pass only an audit actor record NULL principal
//! attribution. Background execution that derives a new resource from a parent
//! resource (Dream output stores, deployment run sessions) passes
//! [`InheritedOwnership`] so the new resource copies the parent's owner pair and
//! creator instead of being owned by the background actor.

use ma_domain::{AuthContext, Principal};
use sqlx::PgConnection;

use crate::authority::ActorAuthority;
use crate::{Store, StoreError};

/// Owner pair and creator copied from a parent privacy resource.
///
/// Background execution (workers, the Dream executor, the deployment scheduler)
/// uses this to record ownership of what it creates as inherited from the
/// resource it was executing, never from itself.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InheritedOwnership {
    /// Parent `owner_subject_type`; only `None` or `"principal"` is valid.
    pub owner_subject_type: Option<String>,
    /// Parent `owner_subject_id`.
    pub owner_subject_id: Option<String>,
    /// Parent `created_by_principal_id`.
    pub created_by_principal_id: Option<String>,
}

/// Audit actor and optional Workspace principal for a create mutation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResourceAttribution {
    /// Audit actor label written to `audit_log.actor`.
    pub audit_actor: String,
    /// Authenticated primary principal id when known.
    pub principal_id: Option<String>,
    /// Pre-resolved `principals.kind == "user"` flag when request entry already
    /// loaded the principal row, avoiding a second lookup during insert.
    pub owned_by_principal: Option<bool>,
    /// Ownership copied from a parent resource; when present it replaces the
    /// principal-derived owner and creator.
    pub inherited: Option<InheritedOwnership>,
}

impl ResourceAttribution {
    /// Builds attribution from an authenticated request context.
    #[must_use]
    pub fn from_context(context: &AuthContext) -> Self {
        let (principal_id, audit_actor) = match &context.principal {
            Principal::ApiKey {
                id, principal_id, ..
            } => (principal_id.clone(), format!("api_key:{id}")),
            Principal::Oidc {
                id,
                identity_provider,
                ..
            } => (Some(id.clone()), format!("oidc:{id}:{identity_provider}")),
            Principal::EnvironmentKey { id } => (None, format!("environment_key:{id}")),
            Principal::SessionClaim { work_id } => (None, format!("session_claim:{work_id}")),
        };
        Self {
            audit_actor,
            principal_id,
            owned_by_principal: None,
            inherited: None,
        }
    }

    /// Builds attribution when request entry already resolved whether the
    /// caller principal is a human user (`kind == "user"`).
    #[must_use]
    pub fn resolved(
        audit_actor: impl Into<String>,
        principal_id: Option<String>,
        owned_by_principal: bool,
    ) -> Self {
        Self {
            audit_actor: audit_actor.into(),
            principal_id,
            owned_by_principal: Some(owned_by_principal),
            inherited: None,
        }
    }

    /// Builds attribution from store authority.
    #[must_use]
    pub fn from_authority(authority: &ActorAuthority) -> Self {
        Self {
            audit_actor: authority.audit_actor.clone(),
            principal_id: authority.principal_id.clone(),
            owned_by_principal: None,
            inherited: None,
        }
    }

    /// Builds internal/background attribution with no principal.
    #[must_use]
    pub fn background(audit_actor: impl Into<String>) -> Self {
        Self {
            audit_actor: audit_actor.into(),
            principal_id: None,
            owned_by_principal: None,
            inherited: None,
        }
    }

    /// Builds attribution for background execution that creates a resource from
    /// a parent resource: `audit_actor` stays the background actor while the
    /// owner pair and creator are copied from the parent.
    #[must_use]
    pub fn inherited(audit_actor: impl Into<String>, ownership: InheritedOwnership) -> Self {
        Self {
            audit_actor: audit_actor.into(),
            principal_id: None,
            owned_by_principal: None,
            inherited: Some(ownership),
        }
    }

    /// Returns the principal recorded as `created_by_principal_id`.
    #[must_use]
    pub fn created_by_principal_id(&self) -> Option<&str> {
        self.principal_id.as_deref()
    }
}

impl From<&str> for ResourceAttribution {
    fn from(actor: &str) -> Self {
        Self::background(actor)
    }
}

impl From<String> for ResourceAttribution {
    fn from(actor: String) -> Self {
        Self::background(actor)
    }
}

impl From<&String> for ResourceAttribution {
    fn from(actor: &String) -> Self {
        Self::background(actor.clone())
    }
}

impl From<&AuthContext> for ResourceAttribution {
    fn from(context: &AuthContext) -> Self {
        Self::from_context(context)
    }
}

impl From<&ActorAuthority> for ResourceAttribution {
    fn from(authority: &ActorAuthority) -> Self {
        Self::from_authority(authority)
    }
}

/// Validates ownership copied from a parent resource into insert columns.
fn resolve_inherited_attribution(
    inherited: &InheritedOwnership,
) -> Result<ResolvedPrivacyAttribution<'_>, StoreError> {
    let invalid = |message: &str| StoreError::Invalid(format!("inherited ownership: {message}"));
    let owner_subject_type = match inherited.owner_subject_type.as_deref() {
        None => None,
        Some("principal") => Some("principal"),
        Some(other) => return Err(invalid(&format!("unknown owner subject type {other:?}"))),
    };
    if owner_subject_type.is_some() != inherited.owner_subject_id.is_some() {
        return Err(invalid("owner subject type and id must be set together"));
    }
    Ok(ResolvedPrivacyAttribution {
        owner_subject_type,
        owner_subject_id: inherited.owner_subject_id.as_deref(),
        created_by_principal_id: inherited.created_by_principal_id.as_deref(),
    })
}

/// Resolved privacy attribution columns for one `INSERT`.
pub(crate) struct ResolvedPrivacyAttribution<'a> {
    pub owner_subject_type: Option<&'static str>,
    pub owner_subject_id: Option<&'a str>,
    pub created_by_principal_id: Option<&'a str>,
}

/// Resolves owner and creator columns for a privacy resource.
///
/// The owner pair is `("principal", principal_id)` only when the recorded
/// principal row has `kind = 'user'`. Service accounts, `system` principals,
/// missing principals, and background paths stay owner-null while still
/// recording `created_by_principal_id` when a principal was supplied.
pub(crate) async fn resolve_privacy_attribution<'a>(
    connection: &mut PgConnection,
    workspace_id: &str,
    attribution: &'a ResourceAttribution,
) -> Result<ResolvedPrivacyAttribution<'a>, StoreError> {
    if let Some(inherited) = &attribution.inherited {
        return resolve_inherited_attribution(inherited);
    }
    let Some(principal_id) = attribution.principal_id.as_deref() else {
        return Ok(ResolvedPrivacyAttribution {
            owner_subject_type: None,
            owner_subject_id: None,
            created_by_principal_id: None,
        });
    };
    let owned_by_human = match attribution.owned_by_principal {
        Some(owned) => owned,
        None => {
            let kind: Option<String> = sqlx::query_scalar(
                "SELECT kind FROM principals WHERE workspace_id = $1 AND id = $2",
            )
            .bind(workspace_id)
            .bind(principal_id)
            .fetch_optional(connection)
            .await?;
            kind.as_deref() == Some("user")
        }
    };
    Ok(ResolvedPrivacyAttribution {
        owner_subject_type: owned_by_human.then_some("principal"),
        owner_subject_id: owned_by_human.then_some(principal_id),
        created_by_principal_id: Some(principal_id),
    })
}

impl Store {
    /// Builds attribution for a file or memory store created on behalf of a
    /// session (for example by a worker), copying the session's current owner
    /// pair and recorded creator.
    ///
    /// Background execution actors such as workers, the Dream executor, and the
    /// scheduler never become owners: the returned attribution records the
    /// caller-supplied audit actor while ownership and creator stay those of the
    /// session. Owner-null sessions produce owner-null artifacts.
    pub async fn session_artifact_attribution(
        &self,
        workspace_id: &str,
        session_id: &str,
        audit_actor: impl Into<String>,
    ) -> Result<ResourceAttribution, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let row: Option<(Option<String>, Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT owner_subject_type, owner_subject_id, created_by_principal_id \
             FROM sessions WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *conn)
        .await?;
        let Some((owner_subject_type, owner_subject_id, created_by_principal_id)) = row else {
            return Err(StoreError::NotFound);
        };
        Ok(ResourceAttribution::inherited(
            audit_actor,
            InheritedOwnership {
                owner_subject_type,
                owner_subject_id,
                created_by_principal_id,
            },
        ))
    }
}
