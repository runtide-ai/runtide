// SPDX-License-Identifier: Apache-2.0

//! Server-side runtime primitives extracted from `ma-server` (ADR 0073).
//!
//! This crate intentionally has no `axum` dependency: isolation guards, claim
//! fence liveness monitoring, and maintenance operations are pure runtime
//! concerns consumed by `ma-server`'s HTTP/admin layers.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

pub mod blob_integrity;
pub mod config;
pub mod deployment_scheduler;
pub mod deployments;
pub mod doctor;
pub mod dream_executor;
pub mod dream_inputs;
pub mod event_materialization;
pub mod fence_monitor;
pub mod harness;
pub mod isolation;
pub mod logging;
pub mod mcp_oauth;
pub mod metrics;
pub mod observability;
pub mod oidc;
pub mod rate_limit;
pub mod render;
pub mod runtime_settings;
pub mod session_fanout;
pub mod state;
pub mod wiring;
pub mod worker_launch_sweep;

mod tests;

/// Builds the default unconfigured Models API client used by tests and bare routers.
#[must_use]
pub fn default_models_client() -> std::sync::Arc<ma_provider::ModelsClient> {
    std::sync::Arc::new(ma_provider::ModelsClient::new(
        ma_provider::ProviderConfig::default(),
    ))
}
