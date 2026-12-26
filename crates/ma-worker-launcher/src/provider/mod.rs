// SPDX-License-Identifier: Apache-2.0

//! Provider abstraction and configured provider construction.
//!
//! Two real providers are shipped: `local-process` spawns the configured
//! worker executable as a child process, and `external-spec` executes an
//! operator-authored runtime command template without a shell.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use thiserror::Error;

use crate::config::{LauncherConfig, ProfileConfig, ProfileProvider};
use crate::placeholder::PlaceholderError;

pub mod external_spec;
pub mod local_process;

pub use external_spec::ExternalSpecProvider;
pub use local_process::LocalProcessProvider;

pub use ma_domain::worker_launch::{
    LABEL_ENVIRONMENT_ID, LABEL_LAUNCH_REQUEST_ID, LABEL_PROFILE, LABEL_WORKSPACE_ID,
};

/// Provider runtime status from a probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderStatus {
    /// The provider resource is running.
    Running,
    /// The provider resource exited with an optional status code.
    Exited {
        /// Exit code when the runtime reported one.
        code: Option<i32>,
    },
    /// The provider resource no longer exists.
    Missing,
    /// The runtime could not be reached or returned an unrecognized status.
    Unreachable,
}

/// Provider operation errors.
#[derive(Debug, Error)]
pub enum ProviderError {
    /// A launch or id value failed label validation.
    #[error("invalid label value for {field}")]
    InvalidLabel {
        /// Offending field name.
        field: &'static str,
    },
    /// A template could not be rendered.
    #[error("provider argument template error: {0}")]
    Template(#[from] PlaceholderError),
    /// The configured executable could not be spawned.
    #[error("provider command {program:?} could not be spawned: {reason}")]
    Spawn {
        /// Configured executable.
        program: PathBuf,
        /// Secret-free reason.
        reason: String,
    },
    /// The provider command failed.
    #[error("provider command {program:?} failed: {reason}")]
    Command {
        /// Configured executable.
        program: PathBuf,
        /// Bounded, secret-free reason.
        reason: String,
    },
    /// Provider output did not have the documented shape.
    #[error("invalid provider output: {0}")]
    InvalidOutput(String),
    /// Work-root metadata could not be persisted.
    #[error(transparent)]
    WorkRoot(#[from] crate::work_root::WorkRootError),
}

/// Request to start one provider resource for a claimed launch.
#[derive(Debug, Clone)]
pub struct StartRequest {
    /// Launch request id.
    pub launch_request_id: String,
    /// Workspace id.
    pub workspace_id: String,
    /// Environment id.
    pub environment_id: String,
    /// Stable worker id derived for the launch.
    pub worker_id: String,
    /// Profile name.
    pub profile: String,
    /// Per-launch `0600` credential file path.
    pub credential_file: PathBuf,
    /// Server base URL.
    pub api_url: String,
}

/// Resource reference passed to probe and stop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderResource {
    /// Launch request id.
    pub launch_request_id: String,
    /// Provider-specific resource reference.
    pub provider_ref: String,
    /// Workspace id when known.
    pub workspace_id: Option<String>,
    /// Environment id when known.
    pub environment_id: Option<String>,
    /// Stable worker id when known.
    pub worker_id: Option<String>,
    /// Provider labels when known.
    pub labels: BTreeMap<String, String>,
}

/// Result of a successful provider start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartedResource {
    /// Provider-specific resource reference.
    pub provider_ref: String,
    /// Stable worker id.
    pub worker_id: String,
    /// Provider labels.
    pub labels: BTreeMap<String, String>,
}

/// Resource returned by `list_owned`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedResource {
    /// Launch request id from the provider label.
    pub launch_request_id: String,
    /// Provider-specific resource reference.
    pub provider_ref: String,
    /// Stable worker id when known.
    pub worker_id: Option<String>,
    /// Provider labels when known.
    pub labels: BTreeMap<String, String>,
}

/// Provider lifecycle abstraction.
#[async_trait]
pub trait Provider: Send + Sync + std::fmt::Debug {
    /// Starts a provider resource for a launch.
    async fn start(&self, request: &StartRequest) -> Result<StartedResource, ProviderError>;
    /// Probes a provider resource without modifying it.
    async fn probe(&self, resource: &ProviderResource) -> ProviderStatus;
    /// Stops a provider resource idempotently, tolerating a missing resource.
    async fn stop(&self, resource: &ProviderResource) -> Result<(), ProviderError>;
    /// Lists provider resources created for this profile.
    async fn list_owned(&self) -> Result<Vec<OwnedResource>, ProviderError>;
}

/// Builds the four launcher provider labels for a launch.
#[must_use]
pub fn provider_labels(
    workspace_id: &str,
    environment_id: &str,
    launch_request_id: &str,
    profile: &str,
) -> BTreeMap<String, String> {
    BTreeMap::from([
        (LABEL_WORKSPACE_ID.to_owned(), workspace_id.to_owned()),
        (LABEL_ENVIRONMENT_ID.to_owned(), environment_id.to_owned()),
        (
            LABEL_LAUNCH_REQUEST_ID.to_owned(),
            launch_request_id.to_owned(),
        ),
        (LABEL_PROFILE.to_owned(), profile.to_owned()),
    ])
}

/// Creates provider instances for every configured profile.
#[must_use]
pub fn build_providers(config: &LauncherConfig) -> BTreeMap<String, Arc<dyn Provider>> {
    let mut providers: BTreeMap<String, Arc<dyn Provider>> = BTreeMap::new();
    for (name, profile) in &config.profiles {
        let provider: Arc<dyn Provider> = match provider_for(
            profile,
            &config.worker_binary,
            &config.work_root,
            &config.api_url,
        ) {
            Some(provider) => provider,
            None => continue,
        };
        providers.insert(name.clone(), provider);
    }
    providers
}

/// Builds one provider implementation for a profile.
pub fn provider_for(
    profile: &ProfileConfig,
    worker_binary: &Path,
    work_root: &Path,
    api_url: &str,
) -> Option<Arc<dyn Provider>> {
    match profile.provider {
        ProfileProvider::LocalProcess => Some(Arc::new(LocalProcessProvider::new(
            worker_binary.to_path_buf(),
            profile.clone(),
            work_root.to_path_buf(),
        ))),
        ProfileProvider::ExternalSpec => Some(Arc::new(ExternalSpecProvider::new(
            profile.clone(),
            work_root.to_path_buf(),
            api_url.to_owned(),
        ))),
    }
}
