// SPDX-License-Identifier: Apache-2.0

//! Axum HTTP router, resource handlers, and request-pipeline middleware.
//!
//! This crate owns the HTTP boundary and re-exports the shared runtime modules
//! it serves; runtime and configuration types live in `ma-runtime` (ADR 0073).

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

pub mod authz;
pub mod error;
pub mod extract;
pub mod handlers;
pub mod launcher_operations;
pub mod middleware;
pub mod router;

pub use ma_runtime::state::{AppState, ShutdownSignal};
pub use ma_runtime::{
    blob_integrity, config, default_models_client, deployment_scheduler, deployments, doctor,
    dream_executor, dream_inputs, event_materialization, harness, isolation, logging, mcp_oauth,
    metrics, observability, oidc, rate_limit, render, runtime_settings, session_fanout, state,
    wiring, worker_launch_sweep,
};
pub use middleware::{OidcClaims, OidcError, OidcVerifier, PreAuthLimiter};
pub use router::{
    build_router, build_router_with_oidc, build_router_with_shutdown,
    build_router_with_shutdown_and_oidc,
};

#[cfg(test)]
pub(crate) fn test_state(store: ma_store::Store) -> AppState {
    AppState::for_tests(store)
}
