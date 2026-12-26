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

    /// Highest-privilege role among parseable role names, ignoring unknown
    /// values.
    #[must_use]
    pub fn highest(roles: impl IntoIterator<Item = impl AsRef<str>>) -> Option<Self> {
        roles
            .into_iter()
            .filter_map(|role| Self::parse(role.as_ref()))
            .max()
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

/// Credential family reported by `GET /v1/runtide/context`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthSource {
    /// Verified OIDC bearer (direct or BFF-forwarded).
    Oidc,
    /// Workspace API key bound to one Workspace.
    WorkspaceApiKey,
}

impl AuthSource {
    /// Stable wire representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Oidc => "oidc",
            Self::WorkspaceApiKey => "workspace_api_key",
        }
    }
}

/// Stable `details.error_code` values for identity, workspace membership,
/// invitation, and request-lane errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorCode {
    /// Human OIDC request has no Workspace selection.
    WorkspaceSelectionRequired,
    /// Selected Workspace is unknown, removed, or not a membership.
    WorkspaceNotAccessible,
    /// Workspace is archived for the route family.
    WorkspaceArchived,
    /// Non-OIDC credential used on a user-level route.
    HumanIdentityRequired,
    /// Environment or session credential used on the context route.
    ContextCredentialRequired,
    /// `Idempotency-Key` is not supported on this route.
    IdempotencyNotSupported,
    /// Workspace name already exists.
    WorkspaceNameConflict,
    /// Invitation token is unknown, expired, revoked, used, or ineligible.
    InvitationUnavailable,
    /// Low-level human principal creation is not allowed.
    HumanPrincipalViaInvitationRequired,
    /// Human members must be removed through member removal.
    UseMemberRemoval,
    /// Human owner membership/role is immutable.
    OwnerRoleImmutable,
    /// Owner invitation is not allowed once a human owner exists.
    OwnerInvitationNotAllowed,
    /// Only an owner bootstrap invitation is allowed while zero human owners exist.
    OwnerBootstrapRequired,
    /// Per-user user-level request rate limit exceeded.
    UserRateLimited,
    /// The local isolation profile is weaker than the database marker.
    IsolationProfileStale,
    /// The isolation profile marker state cannot be confirmed.
    IsolationProfileUnavailable,
    /// Visible resource lacks the `share` action for share management or transfer.
    ResourceNotShared,
    /// Ordinary member is not eligible to claim an owner-null resource.
    ClaimNotAllowed,
    /// Grant grantee is malformed, unknown, or not active in the Workspace.
    InvalidGrantee,
    /// Grant role reference is unknown or unsupported for the resource type or grantee.
    InvalidRoleRef,
    /// Grant expiry timestamp is malformed or not in the future.
    InvalidExpiresAt,
    /// Active grant limit per resource or grantee was exceeded.
    GrantLimitExceeded,
    /// `workspace_members` grants are forbidden on owned resources in the strict profile.
    WorkspaceMembersGrantForbidden,
    /// Ownership management requires an owned resource; claim the resource first.
    ResourceNotOwned,
    /// Claim was attempted on an already owned or orphaned resource.
    ResourceAlreadyOwned,
    /// Transfer target is malformed, inactive, or ineligible.
    InvalidTransferTarget,
    /// Worker auto-launch is disabled in this deployment.
    WorkerLaunchDisabled,
    /// Requested worker desired state is not `running` or `stopped`.
    WorkerDesiredStateInvalid,
    /// Launcher profile name is malformed.
    WorkerProfileInvalid,
    /// Per-Workspace active auto-launched worker cap reached.
    WorkerActiveQuotaExceeded,
    /// Global launch request queue bound reached.
    WorkerLaunchQueueFull,
    /// Worker launch churn rate lane rejected the request.
    WorkerLaunchRateLimited,
    /// Worker launch admission lock timed out; retryable.
    WorkerLaunchContended,
    /// Worker retry requested while desired state is stopped.
    WorkerDesiredStopped,
    /// The target Environment is archived.
    EnvironmentArchived,
}

impl ErrorCode {
    /// Stable wire value carried in `details.error_code`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WorkspaceSelectionRequired => "workspace_selection_required",
            Self::WorkspaceNotAccessible => "workspace_not_accessible",
            Self::WorkspaceArchived => "workspace_archived",
            Self::HumanIdentityRequired => "human_identity_required",
            Self::ContextCredentialRequired => "context_credential_required",
            Self::IdempotencyNotSupported => "idempotency_not_supported",
            Self::WorkspaceNameConflict => "workspace_name_conflict",
            Self::InvitationUnavailable => "invitation_unavailable",
            Self::HumanPrincipalViaInvitationRequired => "human_principal_via_invitation_required",
            Self::UseMemberRemoval => "use_member_removal",
            Self::OwnerRoleImmutable => "owner_role_immutable",
            Self::OwnerInvitationNotAllowed => "owner_invitation_not_allowed",
            Self::OwnerBootstrapRequired => "owner_bootstrap_required",
            Self::UserRateLimited => "user_rate_limited",
            Self::IsolationProfileStale => "isolation_profile_stale",
            Self::IsolationProfileUnavailable => "isolation_profile_unavailable",
            Self::ResourceNotShared => "resource_not_shared",
            Self::ClaimNotAllowed => "claim_not_allowed",
            Self::InvalidGrantee => "invalid_grantee",
            Self::InvalidRoleRef => "invalid_role_ref",
            Self::InvalidExpiresAt => "invalid_expires_at",
            Self::GrantLimitExceeded => "grant_limit_exceeded",
            Self::WorkspaceMembersGrantForbidden => "workspace_members_grant_forbidden",
            Self::ResourceNotOwned => "resource_not_owned",
            Self::ResourceAlreadyOwned => "resource_already_owned",
            Self::InvalidTransferTarget => "invalid_transfer_target",
            Self::WorkerLaunchDisabled => "worker_launch_disabled",
            Self::WorkerDesiredStateInvalid => "worker_desired_state_invalid",
            Self::WorkerProfileInvalid => "worker_profile_invalid",
            Self::WorkerActiveQuotaExceeded => "worker_active_quota_exceeded",
            Self::WorkerLaunchQueueFull => "worker_launch_queue_full",
            Self::WorkerLaunchRateLimited => "worker_launch_rate_limited",
            Self::WorkerLaunchContended => "worker_launch_contended",
            Self::WorkerDesiredStopped => "worker_desired_stopped",
            Self::EnvironmentArchived => "environment_archived",
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Verified global user identity for the user-level route lane and OIDC
/// context requests. It carries no `workspace_id`; Workspace access is always
/// resolved from credential binding, membership, or an invitation token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserAuthContext {
    /// Global user id (`usr_...`).
    pub user_id: String,
    /// Normalized OIDC issuer.
    pub issuer: String,
    /// Normalized OIDC subject.
    pub subject: String,
    /// Display name from the stored global user.
    pub display_name: String,
    /// Optional verified OIDC email display metadata.
    pub email: Option<String>,
    /// Credential source.
    pub auth_source: AuthSource,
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
