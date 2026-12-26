// SPDX-License-Identifier: Apache-2.0

//! Authorization core data types shared by the policy provider and the store
//! scope compiler.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::identity::{Permission, Scope};

/// Maximum active grants allowed on one resource (ADR 0064, §5.2).
pub const MAX_ACTIVE_GRANTS_PER_RESOURCE: usize = 64;
/// Maximum active grants allowed for one grantee in a Workspace (ADR 0064, §5.2).
pub const MAX_ACTIVE_GRANTS_PER_GRANTEE: usize = 256;

/// Stable subject-type values stored in owner, grant, and audit columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubjectType {
    /// A Workspace principal (`user` or `service_account`).
    Principal,
    /// Synthetic Workspace-wide member subject; grantee/effective only.
    WorkspaceMembers,
}

impl SubjectType {
    /// Stable stored/wire representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Principal => "principal",
            Self::WorkspaceMembers => "workspace_members",
        }
    }

    /// Parses a stored subject type.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "principal" => Some(Self::Principal),
            "workspace_members" => Some(Self::WorkspaceMembers),
            _ => None,
        }
    }
}

impl fmt::Display for SubjectType {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Typed authorization subject.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Subject {
    /// Subject kind.
    pub subject_type: SubjectType,
    /// Principal id, or the Workspace id for `workspace_members`.
    pub subject_id: String,
}

impl Subject {
    /// Builds a typed subject.
    pub fn new(subject_type: SubjectType, subject_id: impl Into<String>) -> Self {
        Self {
            subject_type,
            subject_id: subject_id.into(),
        }
    }

    /// Builds a principal subject.
    pub fn principal(principal_id: impl Into<String>) -> Self {
        Self::new(SubjectType::Principal, principal_id)
    }

    /// Builds the synthetic Workspace-members subject for `workspace_id`.
    pub fn workspace_members(workspace_id: impl Into<String>) -> Self {
        Self::new(SubjectType::WorkspaceMembers, workspace_id)
    }
}

/// Privacy resource types subject to ownership and grants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceType {
    /// Session metadata, events, streams, and threads.
    Session,
    /// Uploaded file metadata and content.
    File,
    /// Memory store, memories, and versions.
    MemoryStore,
    /// Dream job.
    Dream,
    /// Deployment and its runs.
    Deployment,
}

impl ResourceType {
    /// Every privacy resource type.
    pub const ALL: [Self; 5] = [
        Self::Session,
        Self::File,
        Self::MemoryStore,
        Self::Dream,
        Self::Deployment,
    ];

    /// Stable stored/wire representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::File => "file",
            Self::MemoryStore => "memory_store",
            Self::Dream => "dream",
            Self::Deployment => "deployment",
        }
    }

    /// Parses a stored resource type.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "session" => Some(Self::Session),
            "file" => Some(Self::File),
            "memory_store" => Some(Self::MemoryStore),
            "dream" => Some(Self::Dream),
            "deployment" => Some(Self::Deployment),
            _ => None,
        }
    }

    /// Returns whether the resource type supports `action` (ADR 0064 matrix).
    ///
    /// `use` and `edit` are absent for files; `claim` is an ownership-management
    /// action available for every privacy resource type.
    pub const fn supports_action(self, action: Action) -> bool {
        match action {
            Action::View | Action::Delete | Action::Share | Action::Claim => true,
            Action::Use | Action::Edit => !matches!(self, Self::File),
        }
    }
}

impl fmt::Display for ResourceType {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Resource action evaluated by the policy provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    /// Read metadata, content, or streams.
    View,
    /// Trigger execution or append state.
    Use,
    /// Change metadata or mutable state.
    Edit,
    /// Delete the resource or its members.
    Delete,
    /// Manage grants and transfer ownership.
    Share,
    /// Take ownership of an owner-null resource.
    Claim,
}

impl Action {
    /// Every action.
    pub const ALL: [Self; 6] = [
        Self::View,
        Self::Use,
        Self::Edit,
        Self::Delete,
        Self::Share,
        Self::Claim,
    ];

    /// Stable stored/wire representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::View => "view",
            Self::Use => "use",
            Self::Edit => "edit",
            Self::Delete => "delete",
            Self::Share => "share",
            Self::Claim => "claim",
        }
    }

    /// Parses a stored action.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "view" => Some(Self::View),
            "use" => Some(Self::Use),
            "edit" => Some(Self::Edit),
            "delete" => Some(Self::Delete),
            "share" => Some(Self::Share),
            "claim" => Some(Self::Claim),
            _ => None,
        }
    }

    /// Returns whether resource grants may grant this action.
    ///
    /// `claim` is ownership management and is never a resource-role action.
    pub const fn is_resource_role_action(self) -> bool {
        !matches!(self, Self::Claim)
    }

    /// Workspace RBAC permission required to perform this action.
    pub const fn workspace_permission(self) -> Permission {
        match self {
            Self::View => Permission::ResourceRead,
            Self::Use | Self::Edit | Self::Delete | Self::Share | Self::Claim => {
                Permission::ResourceWrite
            }
        }
    }
}

impl fmt::Display for Action {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Unified descriptor for one privacy resource.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceDescriptor {
    /// Workspace owning the resource.
    pub workspace_id: String,
    /// Resource type.
    pub resource_type: ResourceType,
    /// Resource identifier.
    pub resource_id: String,
    /// Canonical typed owner, or `None` for owner-null resources.
    pub owner: Option<Subject>,
}

/// Stored resource grant row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceGrant {
    /// Grant identifier (`grnt_...`).
    pub id: String,
    /// Workspace owning the resource and grant.
    pub workspace_id: String,
    /// Resource type.
    pub resource_type: ResourceType,
    /// Resource identifier.
    pub resource_id: String,
    /// Typed grantee.
    pub grantee: Subject,
    /// Registered role reference (`builtin:...` or custom).
    pub role_ref: String,
    /// Principal that created the grant.
    pub created_by_principal_id: String,
    /// Creation timestamp (RFC 3339).
    pub created_at: String,
    /// Optional expiry timestamp (RFC 3339); expired grants are inactive.
    pub expires_at: Option<String>,
    /// Revocation timestamp (RFC 3339); revoked grants are inactive.
    pub revoked_at: Option<String>,
    /// Principal that revoked the grant, when revoked.
    pub revoked_by_principal_id: Option<String>,
}

/// Credential scopes attached to a subject context.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScopeSet {
    scopes: Vec<Scope>,
}

impl ScopeSet {
    /// Creates an empty scope set.
    #[must_use]
    pub const fn empty() -> Self {
        Self { scopes: Vec::new() }
    }

    /// Creates a scope set from scopes, preserving order and duplicates.
    #[must_use]
    pub fn from_scopes(scopes: impl IntoIterator<Item = Scope>) -> Self {
        Self {
            scopes: scopes.into_iter().collect(),
        }
    }

    /// Returns whether `scope` is present.
    #[must_use]
    pub fn contains(&self, scope: Scope) -> bool {
        self.scopes.contains(&scope)
    }

    /// Returns whether the set has no scopes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.scopes.is_empty()
    }

    /// Borrows all scopes.
    #[must_use]
    pub fn as_slice(&self) -> &[Scope] {
        &self.scopes
    }
}

impl From<Vec<Scope>> for ScopeSet {
    fn from(scopes: Vec<Scope>) -> Self {
        Self { scopes }
    }
}

impl From<&[Scope]> for ScopeSet {
    fn from(scopes: &[Scope]) -> Self {
        Self {
            scopes: scopes.to_vec(),
        }
    }
}

impl FromIterator<Scope> for ScopeSet {
    fn from_iter<T: IntoIterator<Item = Scope>>(iter: T) -> Self {
        Self {
            scopes: iter.into_iter().collect(),
        }
    }
}

/// Isolation profile selected at deployment startup (ADR 0065).
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum IsolationProfile {
    /// Current Workspace-shared RBAC behavior; default.
    #[default]
    WorkspaceShared,
    /// Ownership and grants filter resource access; implicit admin override.
    OwnerScoped,
    /// Ownership and grants filter access; admins require break-glass.
    OwnerScopedStrict,
}

impl IsolationProfile {
    /// Every profile in monotonic rank order.
    pub const ALL: [Self; 3] = [
        Self::WorkspaceShared,
        Self::OwnerScoped,
        Self::OwnerScopedStrict,
    ];

    /// Stable configuration/wire value.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WorkspaceShared => "workspace_shared",
            Self::OwnerScoped => "owner_scoped",
            Self::OwnerScopedStrict => "owner_scoped_strict",
        }
    }

    /// Parses a profile value.
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim() {
            "workspace_shared" => Some(Self::WorkspaceShared),
            "owner_scoped" => Some(Self::OwnerScoped),
            "owner_scoped_strict" => Some(Self::OwnerScopedStrict),
            _ => None,
        }
    }

    /// Monotonic rank used for startup marker comparison.
    #[must_use]
    pub const fn rank(self) -> u8 {
        match self {
            Self::WorkspaceShared => 0,
            Self::OwnerScoped => 1,
            Self::OwnerScopedStrict => 2,
        }
    }

    /// Returns whether ownership and grants filter ordinary resource access.
    #[must_use]
    pub const fn is_owner_scoped(self) -> bool {
        !matches!(self, Self::WorkspaceShared)
    }

    /// Returns whether the strict profile is active.
    #[must_use]
    pub const fn is_strict(self) -> bool {
        matches!(self, Self::OwnerScopedStrict)
    }
}

impl fmt::Display for IsolationProfile {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}
