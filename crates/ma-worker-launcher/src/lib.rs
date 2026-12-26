// SPDX-License-Identifier: Apache-2.0

//! Runtide environment worker auto-launch reconciler library.
//!
//! The launcher reconciles server-owned launch requests into provider
//! resources (`local-process` child processes and declarative `external-spec`
//! runtime commands), manages the per-launch work root, renews leases,
//! reaps orphan resources, and exposes liveness and metrics probes.

pub mod client;
pub mod config;
pub mod credential;
pub mod metrics;
pub mod placeholder;
pub mod probe;
pub mod provider;
pub mod reconcile;
pub mod work_root;

pub use client::{LauncherApi, LauncherClient};
pub use config::{
    ConfigError, DeploymentProfile, LauncherConfig, ProfileConfig, ProfileProvider,
    SandboxProvider, load_config,
};
pub use credential::{CredentialError, LauncherCredential};
pub use metrics::LauncherMetrics;
pub use reconcile::{ReconcileEngine, ShutdownSummary, StartupSummary};
pub use secrecy::{ExposeSecret, SecretString};
