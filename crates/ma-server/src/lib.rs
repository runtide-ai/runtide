// SPDX-License-Identifier: Apache-2.0

//! HTTP server for the Anthropic Managed Agents compatible API.
//!
//! HTTP handlers are thin adapters over [`ma_api`] wire types and [`ma_store`]
//! persistence. Every non-success path returns the Anthropic error envelope.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

pub(crate) mod authz;
pub mod config;
pub mod deployment_scheduler;
pub mod deployments;
pub mod doctor;
pub mod dream_executor;
pub(crate) mod error;
pub(crate) mod extract;
pub(crate) mod fence_monitor;
pub(crate) mod handlers;
pub mod harness;
pub mod isolation;
pub(crate) mod launcher_operations;
pub mod logging;
pub mod mcp_oauth;
pub mod metrics;
pub(crate) mod middleware;
pub mod observability;
pub(crate) mod render;
mod router;
pub mod runtime_settings;
pub mod serve_runtime;
pub mod session_fanout;
pub mod startup;
pub mod state;
pub mod wiring;

pub use middleware::{OidcClaims, OidcError, OidcVerifier, PreAuthLimiter};
pub use router::{
    build_router, build_router_with_oidc, build_router_with_shutdown,
    build_router_with_shutdown_and_oidc,
};
pub use state::{AppState, ShutdownSignal};

/// Builds the default unconfigured Models API client used by tests and bare routers.
#[must_use]
pub fn default_models_client() -> std::sync::Arc<ma_provider::ModelsClient> {
    std::sync::Arc::new(ma_provider::ModelsClient::new(
        ma_provider::ProviderConfig::default(),
    ))
}

#[cfg(test)]
#[path = "render/tests.rs"]
mod render_tests;

#[cfg(test)]
#[path = "isolation/tests.rs"]
mod isolation_guard_tests;

#[cfg(test)]
pub(crate) fn test_state(store: ma_store::Store) -> AppState {
    AppState::for_tests(store)
}
