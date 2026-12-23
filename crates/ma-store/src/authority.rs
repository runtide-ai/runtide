// SPDX-License-Identifier: Apache-2.0

//! Explicit caller authority for tenant-owned writes.

use ma_domain::identity::{Permission, Role};
use ma_domain::{AuthContext, Principal, Scope};

use crate::StoreError;

/// Credential family that produced an [`ActorAuthority`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialSource {
    /// Human OIDC authenticated request.
    Oidc,
    /// Workspace API key request.
    WorkspaceApiKey,
    /// Environment service key request.
    EnvironmentKey,
    /// Claim-bound session token request.
    SessionClaim,
    /// Internal/operator bootstrap path.
    Bootstrap,
}

/// Authority passed to privileged store writes so role hierarchy, scope,
/// Workspace binding, archived state, and owner protection are enforced at the
/// persistence boundary rather than only on HTTP routes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorAuthority {
    /// Workspace the authority is bound to.
    pub workspace_id: String,
    /// Acting Workspace principal id when known.
    pub principal_id: Option<String>,
    /// Effective calling role.
    pub role: Role,
    /// Granted credential scopes.
    pub scopes: Vec<Scope>,
    /// Credential family.
    pub source: CredentialSource,
    /// Audit actor label preserved from the authenticated context.
    pub audit_actor: String,
}

impl ActorAuthority {
    /// Builds an authority from explicit fields.
    #[must_use]
    pub fn new(
        workspace_id: impl Into<String>,
        principal_id: Option<String>,
        role: Role,
        scopes: Vec<Scope>,
        source: CredentialSource,
    ) -> Self {
        let workspace_id = workspace_id.into();
        let audit_actor = match source {
            CredentialSource::Oidc => {
                format!("oidc:{}", principal_id.as_deref().unwrap_or("unknown"))
            }
            CredentialSource::WorkspaceApiKey => {
                format!("api_key:{}", principal_id.as_deref().unwrap_or("unknown"))
            }
            CredentialSource::EnvironmentKey => format!(
                "environment_key:{}",
                principal_id.as_deref().unwrap_or("unknown")
            ),
            CredentialSource::SessionClaim => format!(
                "session_claim:{}",
                principal_id.as_deref().unwrap_or("unknown")
            ),
            CredentialSource::Bootstrap => "bootstrap".to_owned(),
        };
        Self {
            workspace_id,
            principal_id,
            role,
            scopes,
            source,
            audit_actor,
        }
    }

    /// Builds an authority from an authenticated Workspace context while
    /// preserving the existing audit actor label.
    #[must_use]
    pub fn from_context(context: &AuthContext) -> Self {
        let (principal_id, source, audit_actor) = match &context.principal {
            Principal::ApiKey {
                id, principal_id, ..
            } => (
                principal_id.clone(),
                CredentialSource::WorkspaceApiKey,
                format!("api_key:{id}"),
            ),
            Principal::Oidc {
                id,
                identity_provider,
                ..
            } => (
                Some(id.clone()),
                CredentialSource::Oidc,
                format!("oidc:{id}:{identity_provider}"),
            ),
            Principal::EnvironmentKey { id } => (
                None,
                CredentialSource::EnvironmentKey,
                format!("environment_key:{id}"),
            ),
            Principal::SessionClaim { work_id } => (
                None,
                CredentialSource::SessionClaim,
                format!("session_claim:{work_id}"),
            ),
        };
        Self {
            workspace_id: context.workspace_id.as_str().to_owned(),
            principal_id,
            role: context.role(),
            scopes: context.scopes.clone(),
            source,
            audit_actor,
        }
    }

    /// Returns `true` when the credential carries `scope`.
    #[must_use]
    pub fn has_scope(&self, scope: Scope) -> bool {
        self.scopes.contains(&scope)
    }

    /// Returns whether the authority's role grants `permission`.
    #[must_use]
    pub fn allows(&self, permission: Permission) -> bool {
        self.role.allows(permission)
    }

    /// Validates that this authority targets `workspace_id` and carries the
    /// WorkspaceAdmin scope and required permission.
    pub fn require_workspace_admin(
        &self,
        workspace_id: &str,
        permission: Permission,
    ) -> Result<(), StoreError> {
        if self.workspace_id != workspace_id {
            return Err(StoreError::NotFound);
        }
        if !self.has_scope(Scope::WorkspaceAdmin) || !self.allows(permission) {
            return Err(StoreError::Forbidden(
                "credential role does not allow this operation".to_owned(),
            ));
        }
        Ok(())
    }
}

impl From<&AuthContext> for ActorAuthority {
    fn from(context: &AuthContext) -> Self {
        Self::from_context(context)
    }
}
