// SPDX-License-Identifier: Apache-2.0

//! Reference official-protocol environment worker and local sandbox.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

pub mod cli;
pub mod client;
pub mod config;
pub mod probe;
pub(crate) mod resources;
pub mod sandbox;
pub mod worker;

pub use client::{WorkerClient, WorkerError};
pub use config::{ConfigError, DeploymentProfile, SandboxProvider, WorkerConfig};
pub use sandbox::{
    LocalSandbox, LocalSandboxFactory, LocalSandboxOptions, Sandbox, SandboxCapabilities,
    SandboxError, SandboxFactory, SandboxIsolation, ToolExecution,
};
pub use worker::Worker;

/// Runs the hidden egress proxy child mode when invoked by the worker binary.
pub async fn run_egress_proxy_child_if_requested() -> Option<Result<(), String>> {
    sandbox::run_egress_proxy_child_if_requested().await
}
