// SPDX-License-Identifier: Apache-2.0

//! Workspace identity, credentials, authorization scopes, and RBAC roles.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Workspace identifier (`ws_<32 hex>`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WorkspaceId(String);

impl WorkspaceId {
    /// Wraps an already validated workspace identifier.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Borrows the raw identifier string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for WorkspaceId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// RBAC role inside one workspace, ordered from least to most privileged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Read-only access to workspace metadata and resources.
    Viewer,
    /// Read/write access to workspace resources and sessions.
    Developer,
    /// Administrative access to credentials, principals, and audit logs.
    Admin,
    /// Full control including owner role assignment.
    Owner,
}

impl Role {
    /// Stable wire and database representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Owner => "owner",
            Self::Admin => "admin",
            Self::Developer => "developer",
            Self::Viewer => "viewer",
        }
    }

    /// Parses a stored or claimed role name (case-insensitive).
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "owner" => Some(Self::Owner),
            "admin" => Some(Self::Admin),
            "developer" => Some(Self::Developer),
            "viewer" => Some(Self::Viewer),
            _ => None,
        }
    }

    /// Returns whether this role grants `permission`.
    #[must_use]
    pub const fn allows(self, permission: Permission) -> bool {
        match permission {
            Permission::ResourceRead | Permission::CredentialRead => true,
            Permission::ResourceWrite
            | Permission::SessionControl
            | Permission::EnvironmentWork => {
                matches!(self, Self::Owner | Self::Admin | Self::Developer)
            }
            Permission::WorkspaceAdmin
            | Permission::AuditRead
            | Permission::PrincipalManage
            | Permission::RoleManage
            | Permission::CredentialRotate => matches!(self, Self::Owner | Self::Admin),
            Permission::AssignOwner => matches!(self, Self::Owner),
        }
    }

    /// Coarse credential scopes implied by this role.
    ///
    /// API keys store an explicit scope subset, which cannot exceed the
    /// principal's role. OIDC callers derive scopes from the internal role.
    #[must_use]
    pub fn scopes(self) -> Vec<Scope> {
        match self {
            Self::Viewer => vec![Scope::WorkspaceRead],
            Self::Developer => vec![Scope::WorkspaceRead, Scope::WorkspaceWrite],
            Self::Admin | Self::Owner => vec![
                Scope::WorkspaceRead,
                Scope::WorkspaceWrite,
                Scope::WorkspaceAdmin,
            ],
        }
    }

    /// Least-privileged role able to back the supplied API-key scopes.
    #[must_use]
    pub fn for_scopes(scopes: &[Scope]) -> Self {
        if scopes.contains(&Scope::WorkspaceAdmin) {
            Self::Admin
        } else if scopes.contains(&Scope::WorkspaceWrite) {
            Self::Developer
        } else {
            Self::Viewer
        }
    }

    /// Highest-privilege role among `roles`, if any.
    #[must_use]
    pub fn highest<'a>(roles: impl IntoIterator<Item = &'a Role>) -> Option<Self> {
        roles.into_iter().copied().max()
    }
}

/// Resource/action permission checked against a workspace [`Role`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Permission {
    /// Read workspace resources.
    ResourceRead,
    /// Create, update, archive, and delete workspace resources.
    ResourceWrite,
    /// Control session work (heartbeat, stop, interrupt).
    SessionControl,
    /// Poll and manage environment work queues.
    EnvironmentWork,
    /// Manage workspace API keys, environment keys, and settings.
    WorkspaceAdmin,
    /// Read append-only audit records.
    AuditRead,
    /// Create, list, and disable principals and service accounts.
    PrincipalManage,
    /// Grant and revoke principal roles.
    RoleManage,
    /// Grant or revoke the owner role.
    AssignOwner,
    /// Read redacted credential metadata.
    CredentialRead,
    /// Rotate or manage credential secrets.
    CredentialRotate,
}

/// The authenticated caller behind a credential.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Principal {
    /// Workspace API key (`ma_key_...`).
    ApiKey {
        /// API key record identifier (`key_...`).
        id: String,
        /// Owning principal identifier (`prin_...`), if attached.
        principal_id: Option<String>,
        /// Role resolved from the owning principal.
        role: Role,
    },
    /// OIDC-authenticated principal.
    Oidc {
        /// Internal principal identifier (`prin_...`).
        id: String,
        /// Issuer that authenticated the subject.
        identity_provider: String,
        /// External subject identifier.
        external_subject: String,
        /// Role resolved from internal role assignments.
        role: Role,
    },
    /// Environment service key (`ma_env_...`).
    EnvironmentKey {
        /// Environment key record identifier (`envkey_...`).
        id: String,
    },
    /// Claim-bound session token (`ma_st_...`).
    SessionClaim {
        /// Work item identifier (`work_...`).
        work_id: String,
    },
}

/// Authorization scope attached to an [`AuthContext`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Scope {
    /// Read workspace resources.
    WorkspaceRead,
    /// Create, update, archive, and delete workspace resources.
    WorkspaceWrite,
    /// Manage workspace API keys and environment keys.
    WorkspaceAdmin,
    /// Poll and manage environment work items.
    EnvironmentWork,
    /// Append tool results for a claimed session.
    SessionClaimed,
}

impl Scope {
    /// Stable wire/database representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WorkspaceRead => "workspace_read",
            Self::WorkspaceWrite => "workspace_write",
            Self::WorkspaceAdmin => "workspace_admin",
            Self::EnvironmentWork => "environment_work",
            Self::SessionClaimed => "session_claimed",
        }
    }

    /// Parses a stored scope name.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "workspace_read" => Some(Self::WorkspaceRead),
            "workspace_write" => Some(Self::WorkspaceWrite),
            "workspace_admin" => Some(Self::WorkspaceAdmin),
            "environment_work" => Some(Self::EnvironmentWork),
            "session_claimed" => Some(Self::SessionClaimed),
            _ => None,
        }
    }
}

/// Resource scope a credential is bound to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Binding {
    /// Whole workspace (API keys and OIDC principals).
    Workspace,
    /// One environment (environment service keys).
    Environment {
        /// Environment identifier.
        environment_id: String,
    },
    /// One claimed session/work item (session tokens).
    Session {
        /// Session identifier.
        session_id: String,
        /// Work item identifier.
        work_id: String,
        /// Session token record identifier.
        token_id: String,
        /// Claim generation the token was issued for.
        claim_generation: i64,
    },
}

/// Authenticated request context produced by the auth extractors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthContext {
    /// Workspace the credential belongs to.
    pub workspace_id: WorkspaceId,
    /// Caller identity.
    pub principal: Principal,
    /// Granted scopes.
    pub scopes: Vec<Scope>,
    /// Resource binding.
    pub binding: Binding,
}

impl AuthContext {
    /// Returns `true` when the context carries `scope`.
    pub fn has_scope(&self, scope: Scope) -> bool {
        self.scopes.contains(&scope)
    }

    /// Returns the effective RBAC role for the authenticated principal.
    ///
    /// Environment keys and session tokens are capability credentials bound to
    /// an environment/session; their route families are constrained separately,
    /// and they check as developers for ordinary resource operations.
    #[must_use]
    pub fn role(&self) -> Role {
        match &self.principal {
            Principal::ApiKey { role, .. } | Principal::Oidc { role, .. } => *role,
            Principal::EnvironmentKey { .. } | Principal::SessionClaim { .. } => Role::Developer,
        }
    }

    /// Returns whether the effective role grants `permission`.
    #[must_use]
    pub fn allows(&self, permission: Permission) -> bool {
        self.role().allows(permission)
    }
}

#[cfg(test)]
mod tests;
