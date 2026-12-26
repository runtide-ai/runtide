// SPDX-License-Identifier: Apache-2.0

//! Launcher profile configuration types.

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;

use ma_domain::worker_launch::is_valid_profile_name;
use serde::Deserialize;

use super::ConfigError;

/// Provider implementation selected by a profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProfileProvider {
    /// Spawns the configured worker binary as a child process.
    LocalProcess,
    /// Executes an operator-authored runtime command template.
    ExternalSpec,
}

impl ProfileProvider {
    /// Parses a provider spelling.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "local-process" => Some(Self::LocalProcess),
            "external-spec" => Some(Self::ExternalSpec),
            _ => None,
        }
    }

    /// Stable configuration spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LocalProcess => "local-process",
            Self::ExternalSpec => "external-spec",
        }
    }
}

/// Profile deployment profile controlling sandbox admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeploymentProfile {
    /// Production requires an isolation sandbox provider.
    Production,
    /// Development allows the local sandbox provider.
    Development,
}

impl DeploymentProfile {
    /// Parses a deployment profile spelling.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "production" => Some(Self::Production),
            "development" => Some(Self::Development),
            _ => None,
        }
    }

    /// Stable configuration spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Production => "production",
            Self::Development => "development",
        }
    }
}

/// Profile sandbox provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SandboxProvider {
    /// Local subprocess sandbox.
    Local,
    /// Container isolation sandbox.
    Container,
    /// Kubernetes Pod isolation sandbox.
    Kubernetes,
}

impl SandboxProvider {
    /// Parses a sandbox provider spelling.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "local" => Some(Self::Local),
            "container" => Some(Self::Container),
            "kubernetes" => Some(Self::Kubernetes),
            _ => None,
        }
    }

    /// Stable configuration spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Container => "container",
            Self::Kubernetes => "kubernetes",
        }
    }

    pub(super) fn is_isolation(self) -> bool {
        matches!(self, Self::Container | Self::Kubernetes)
    }
}

/// Validated launcher profile.
#[derive(Clone, PartialEq, Eq)]
pub struct ProfileConfig {
    /// Profile name (`^[a-z0-9][a-z0-9._-]{0,63}$`).
    pub name: String,
    /// Provider implementation.
    pub provider: ProfileProvider,
    /// Extra worker arguments for `local-process`.
    pub worker_args: Vec<String>,
    /// Extra worker process environment applied by `local-process` profiles (`external-spec` templates carry their own environment flags).
    pub worker_env: BTreeMap<String, String>,
    /// Absolute runtime command for `external-spec`.
    pub command: Option<PathBuf>,
    /// Runtime start arguments template.
    pub run_args: Vec<String>,
    /// Runtime inspect arguments template.
    pub inspect_args: Vec<String>,
    /// Runtime remove arguments template.
    pub remove_args: Vec<String>,
    /// Optional runtime list arguments template.
    pub list_args: Option<Vec<String>>,
    /// Container/Pod image value available as `{image}`.
    pub image: Option<String>,
    /// Worker sandbox provider to expose to the worker.
    pub sandbox_provider: SandboxProvider,
    /// Worker deployment profile to expose to the worker.
    pub deployment_profile: DeploymentProfile,
    /// Whether shutdown stops the provider resource for a non-terminal launch.
    pub stop_on_release: bool,
}

impl fmt::Debug for ProfileConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProfileConfig")
            .field("name", &self.name)
            .field("provider", &self.provider)
            .field("worker_args", &self.worker_args)
            .field(
                "worker_env_keys",
                &self.worker_env.keys().collect::<Vec<_>>(),
            )
            .field("command", &self.command)
            .field("run_args", &self.run_args)
            .field("inspect_args", &self.inspect_args)
            .field("remove_args", &self.remove_args)
            .field("list_args", &self.list_args)
            .field("image", &self.image)
            .field("sandbox_provider", &self.sandbox_provider)
            .field("deployment_profile", &self.deployment_profile)
            .field("stop_on_release", &self.stop_on_release)
            .finish()
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawProfile {
    pub(super) name: Option<String>,
    pub(super) provider: Option<String>,
    pub(super) worker_args: Option<Vec<String>>,
    pub(super) worker_env: Option<BTreeMap<String, String>>,
    pub(super) command: Option<String>,
    pub(super) run_args: Option<Vec<String>>,
    pub(super) inspect_args: Option<Vec<String>>,
    pub(super) remove_args: Option<Vec<String>>,
    pub(super) list_args: Option<Vec<String>>,
    pub(super) image: Option<String>,
    pub(super) sandbox_provider: Option<String>,
    pub(super) deployment_profile: Option<String>,
    pub(super) stop_on_release: Option<bool>,
}

pub(super) fn validate_profile_name(
    field: &str,
    env_name: &str,
    value: &str,
) -> Result<(), ConfigError> {
    if is_valid_profile_name(value) {
        return Ok(());
    }
    Err(ConfigError::Invalid(format!(
        "invalid {field} ({env_name}) value: expected ^[a-z0-9][a-z0-9._-]{{0,63}}$"
    )))
}
