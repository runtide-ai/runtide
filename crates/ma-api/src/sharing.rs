// SPDX-License-Identifier: Apache-2.0

//! Wire types for the Runtide resource sharing, transfer, and claim API.
//!
//! These types are Runtide extension contracts under `/v1/runtide/**`; they do
//! not alter the pinned Anthropic `/v1/**` surface.

use serde::{Deserialize, Serialize};

/// Request body for `PUT /v1/runtide/{resource}/{id}/shares`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateShareRequest {
    /// Grantee kind: `principal` or `workspace_members`.
    pub grantee_type: String,
    /// Principal id, or the Workspace id for `workspace_members`.
    pub grantee_id: String,
    /// Registered resource role reference such as `builtin:viewer`.
    pub role_ref: String,
    /// Optional RFC 3339 expiry timestamp.
    #[serde(default)]
    pub expires_at: Option<String>,
}

/// Request body for `POST /v1/runtide/{resource}/{id}/transfer`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransferResourceRequest {
    /// Active principal id that receives ownership.
    pub target_principal_id: String,
}

/// Empty request body for `POST /v1/runtide/{resource}/{id}/claim`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimResourceRequest {}

/// Typed owner pair included in resource sharing responses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceOwnerView {
    /// Stored owner subject type; currently always `principal`.
    pub subject_type: String,
    /// Owning principal id.
    pub subject_id: String,
}

/// Active grant projection returned by share endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShareGrantView {
    /// Grant identifier (`grnt_...`).
    pub id: String,
    /// Grantee kind.
    pub grantee_type: String,
    /// Grantee identifier.
    pub grantee_id: String,
    /// Resource role reference.
    pub role_ref: String,
    /// Grant creation timestamp (RFC 3339).
    pub created_at: String,
    /// Optional expiry timestamp (RFC 3339).
    pub expires_at: Option<String>,
}

/// Caller capabilities for one resource reported by the share view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShareCapabilitiesView {
    /// Caller may view the resource.
    pub view: bool,
    /// Caller may use the resource (false for files).
    #[serde(rename = "use")]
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

/// Response body for `GET /v1/runtide/{resource}/{id}/shares`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShareListResponse {
    /// Stored singular resource type.
    pub resource_type: String,
    /// Resource identifier.
    pub resource_id: String,
    /// Recorded owner pair, or null for an owner-null resource.
    pub owner: Option<ResourceOwnerView>,
    /// Caller resource capabilities.
    pub capabilities: ShareCapabilitiesView,
    /// Active (unrevoked, unexpired) grants ordered by creation time.
    pub grants: Vec<ShareGrantView>,
}

/// Response body for ownership transfer and claim mutations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceOwnerResponse {
    /// Stored singular resource type.
    pub resource_type: String,
    /// Resource identifier.
    pub resource_id: String,
    /// Resulting owner pair.
    pub owner: ResourceOwnerView,
}

/// Sharing capability block advertised by `GET /v1/runtide/context`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharingCapabilities {
    /// Shareable privacy resource types.
    pub resource_types: Vec<String>,
    /// Supported grantee types.
    pub grantee_types: Vec<String>,
    /// Built-in resource roles.
    pub roles: Vec<String>,
    /// Whether `workspace_members` grants apply to owned resources.
    pub workspace_members_grants: bool,
    /// Maximum active grants per resource.
    pub max_active_grants_per_resource: usize,
    /// Maximum active grants per grantee in a Workspace.
    pub max_active_grants_per_grantee: usize,
}
