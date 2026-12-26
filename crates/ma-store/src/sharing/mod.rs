// SPDX-License-Identifier: Apache-2.0

//! Resource sharing, ownership transfer, claim, and grant revocation.
//!
//! All ownership-management operations evaluate the shared domain
//! [`ma_domain::authorization::PolicyProvider`] with `share` or `claim` actions
//! and follow the canonical mutation lock order
//! `workspaces -> invitations -> memberships -> principals -> resource rows -> resource_grants`.

mod access;
mod grant_create;
mod grants;
mod ownership;
mod revocation;
mod validation;

use ma_domain::authorization::{ResourceType, Subject};
use time::OffsetDateTime;

pub(crate) use access::actor_user_id;
pub(crate) use revocation::revoke_grants_for_removed_principal_tx;

/// Active resource grant projection returned by sharing store methods.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareGrant {
    /// Grant identifier (`grnt_...`).
    pub id: String,
    /// Typed grantee.
    pub grantee: Subject,
    /// Registered resource role reference.
    pub role_ref: String,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Optional expiry timestamp.
    pub expires_at: Option<OffsetDateTime>,
}

/// Caller capabilities for one resource reported by the share view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourceShareCapabilities {
    /// Caller may view the resource.
    pub view: bool,
    /// Caller may use the resource (false for files).
    pub use_capability: bool,
    /// Caller may edit the resource (false for files).
    pub edit: bool,
    /// Caller may delete the resource.
    pub delete: bool,
    /// Caller may manage grants and transfer ownership.
    pub share: bool,
    /// Caller may transfer ownership.
    pub transfer: bool,
    /// Caller may claim ownership of an owner-null resource.
    pub claim: bool,
}

/// Resource sharing view returned by listing shares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceShareView {
    /// Resource type.
    pub resource_type: ResourceType,
    /// Resource identifier.
    pub resource_id: String,
    /// Recorded owner pair, or `None` for owner-null resources.
    pub owner: Option<Subject>,
    /// Caller capabilities.
    pub capabilities: ResourceShareCapabilities,
    /// Active grants ordered by creation time.
    pub grants: Vec<ShareGrant>,
}

/// Request fields for creating or replacing an active grant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShareGrantInput<'a> {
    /// Grantee kind (`principal` or `workspace_members`).
    pub grantee_type: &'a str,
    /// Grantee identifier.
    pub grantee_id: &'a str,
    /// Role reference.
    pub role_ref: &'a str,
    /// Optional RFC 3339 expiry timestamp.
    pub expires_at: Option<&'a str>,
}
