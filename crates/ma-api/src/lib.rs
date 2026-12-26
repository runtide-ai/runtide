// SPDX-License-Identifier: Apache-2.0

//! Wire-level types shared by the Managed Agents server and worker.
//!
//! This crate is deliberately free of transport and persistence dependencies:
//! it carries the JSON shapes, error taxonomy, identifier format, and list
//! envelopes that the HTTP layer and the database layer both agree on.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

pub mod error;
pub mod ids;
pub mod launcher;
pub mod media;
pub mod pagination;
pub mod resources;
pub mod schedule;
pub mod sessions;
pub mod sharing;
pub mod work;

pub use error::{ApiError, EnvelopeKind, ErrorBody, ErrorDetails, ErrorEnvelope, ErrorKind};
pub use ids::{IdPrefix, new_id};
pub use pagination::ListResponse;
pub use resources::{
    AGENT_MEMORY_BETA, DREAMING_BETA, ListParams, MANAGED_AGENTS_BETA, MCP_TUNNELS_BETA,
    PINNED_SDK_ANTHROPIC_VERSION, SUPPORTED_ANTHROPIC_VERSION, format_timestamp,
    is_supported_anthropic_version,
};
pub use sharing::{
    ClaimResourceRequest, CreateShareRequest, ResourceOwnerResponse, ResourceOwnerView,
    ShareCapabilitiesView, ShareGrantView, ShareListResponse, SharingCapabilities,
    TransferResourceRequest,
};
