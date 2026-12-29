// SPDX-License-Identifier: Apache-2.0

//! HTTP server for the Anthropic Managed Agents compatible API.
//!
//! HTTP handlers are thin adapters over `ma_api` wire types and `ma_store`
//! persistence. Every non-success path returns the Anthropic error envelope.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

pub mod serve_runtime;
pub mod worker_launch_sweep;

pub use ma_admin::startup;
pub use ma_http::{
    authz, build_router, build_router_with_oidc, build_router_with_shutdown,
    build_router_with_shutdown_and_oidc, error, extract, handlers, launcher_operations, middleware,
    router,
};
pub use ma_runtime::state::{AppState, ShutdownSignal};
pub use ma_runtime::{
    blob_integrity, config, default_models_client, deployment_scheduler, deployments, doctor,
    dream_executor, dream_inputs, event_materialization, harness, logging, mcp_oauth, metrics,
    observability, oidc, rate_limit, render, runtime_settings, session_fanout, state, wiring,
};
pub use middleware::{OidcClaims, OidcError, OidcVerifier, PreAuthLimiter};
