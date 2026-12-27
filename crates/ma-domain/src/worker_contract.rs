// SPDX-License-Identifier: Apache-2.0

//! Shared worker launch contract.
//!
//! The launcher and the worker agree on deployment profile and sandbox provider
//! spellings, worker CLI flag names, environment variable names, launcher
//! credential format, and secret-file permission rules. Keeping them here makes
//! drift between the two processes impossible.

use std::ffi::OsString;
use std::fmt;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// Prefix of a plaintext launcher bearer credential.
pub const LAUNCHER_CREDENTIAL_PREFIX: &str = "ma_lau_";
const LAUNCHER_CREDENTIAL_SUFFIX_LEN: usize = 43;

/// Worker CLI flag selecting the server base URL.
pub const WORKER_FLAG_BASE_URL: &str = "--base-url";
/// Worker CLI flag selecting the environment to poll.
pub const WORKER_FLAG_ENVIRONMENT_ID: &str = "--environment-id";
/// Worker CLI flag selecting the worker identity.
pub const WORKER_FLAG_WORKER_ID: &str = "--worker-id";
/// Worker CLI flag supplying the environment key inline.
pub const WORKER_FLAG_ENVIRONMENT_KEY: &str = "--environment-key";
/// Worker CLI flag supplying the `0600` environment key file.
pub const WORKER_FLAG_ENVIRONMENT_KEY_FILE: &str = "--environment-key-file";
/// Worker CLI flag selecting the deployment profile.
pub const WORKER_FLAG_DEPLOYMENT_PROFILE: &str = "--deployment-profile";
/// Worker CLI flag selecting the sandbox provider.
pub const WORKER_FLAG_SANDBOX_PROVIDER: &str = "--sandbox-provider";

/// Worker environment variable selecting the deployment profile.
pub const WORKER_ENV_DEPLOYMENT_PROFILE: &str = "MA_DEPLOYMENT_PROFILE";
/// Worker environment variable selecting the sandbox provider.
pub const WORKER_ENV_SANDBOX_PROVIDER: &str = "MA_SANDBOX_PROVIDER";
/// Worker environment variable supplying the environment key inline.
pub const WORKER_ENV_ENVIRONMENT_KEY: &str = "MA_WORKER_ENVIRONMENT_KEY";

/// Deployment profile controlling sandbox admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeploymentProfile {
    /// Production profile; refuses the local sandbox provider.
    #[default]
    Production,
    /// Development profile; allows the local sandbox provider.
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

    /// Returns the configuration spelling of this profile.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Production => "production",
            Self::Development => "development",
        }
    }
}

impl fmt::Display for DeploymentProfile {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Sandbox provider selected for worker execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxProvider {
    /// Local subprocess sandbox; allowed only in the development profile.
    #[default]
    Local,
    /// Container sandbox using `docker`/`podman` per command; allowed in production.
    Container,
    /// Kubernetes Pod sandbox provider; allowed in production.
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

    /// Returns the configuration spelling of this sandbox provider.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Container => "container",
            Self::Kubernetes => "kubernetes",
        }
    }

    /// Returns whether this provider is an isolation sandbox suitable for production.
    #[must_use]
    pub const fn is_isolation(self) -> bool {
        matches!(self, Self::Container | Self::Kubernetes)
    }
}

impl fmt::Display for SandboxProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Complete worker invocation rendered by the launcher and parsed by the worker.
///
/// The launcher delivers the launch credential only through the per-launch
/// `0600` credential file; it never renders `--environment-key` or
/// `MA_WORKER_ENVIRONMENT_KEY`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerInvocation {
    /// Server base URL.
    pub base_url: String,
    /// Environment id the worker polls.
    pub environment_id: String,
    /// Worker identity reported on polls and heartbeats.
    pub worker_id: String,
    /// Per-launch `0600` credential file path.
    pub environment_key_file: PathBuf,
    /// Deployment profile controlling sandbox admission.
    pub deployment_profile: DeploymentProfile,
    /// Sandbox provider used for work execution.
    pub sandbox_provider: SandboxProvider,
}

impl WorkerInvocation {
    /// Renders the worker CLI flag arguments in order.
    #[must_use]
    pub fn argv(&self) -> Vec<OsString> {
        vec![
            OsString::from(WORKER_FLAG_BASE_URL),
            OsString::from(&self.base_url),
            OsString::from(WORKER_FLAG_ENVIRONMENT_ID),
            OsString::from(&self.environment_id),
            OsString::from(WORKER_FLAG_WORKER_ID),
            OsString::from(&self.worker_id),
            OsString::from(WORKER_FLAG_ENVIRONMENT_KEY_FILE),
            self.environment_key_file.as_os_str().to_os_string(),
            OsString::from(WORKER_FLAG_DEPLOYMENT_PROFILE),
            OsString::from(self.deployment_profile.as_str()),
            OsString::from(WORKER_FLAG_SANDBOX_PROVIDER),
            OsString::from(self.sandbox_provider.as_str()),
        ]
    }

    /// Renders the launcher-owned worker environment variables.
    #[must_use]
    pub const fn env_vars(&self) -> [(&'static str, &'static str); 2] {
        [
            (
                WORKER_ENV_DEPLOYMENT_PROFILE,
                self.deployment_profile.as_str(),
            ),
            (WORKER_ENV_SANDBOX_PROVIDER, self.sandbox_provider.as_str()),
        ]
    }
}

/// Returns whether a worker environment variable is owned by the launcher or
/// the per-launch credential file.
#[must_use]
pub fn is_launcher_owned_worker_env(name: &str) -> bool {
    name == WORKER_ENV_ENVIRONMENT_KEY
        || name == WORKER_ENV_DEPLOYMENT_PROFILE
        || name == WORKER_ENV_SANDBOX_PROVIDER
}

/// Returns whether an argv token would expose an environment credential.
#[must_use]
pub fn is_forbidden_credential_argv(arg: &str) -> bool {
    arg == WORKER_FLAG_ENVIRONMENT_KEY
        || arg
            .strip_prefix(WORKER_FLAG_ENVIRONMENT_KEY)
            .is_some_and(|rest| rest.starts_with('='))
        || arg.contains(WORKER_ENV_ENVIRONMENT_KEY)
}

/// Returns whether `value` is a plaintext `ma_lau_` credential with a 43
/// character url-safe base64 suffix.
#[must_use]
pub fn is_valid_launcher_credential_plaintext(value: &str) -> bool {
    let Some(suffix) = value.strip_prefix(LAUNCHER_CREDENTIAL_PREFIX) else {
        return false;
    };
    suffix.len() == LAUNCHER_CREDENTIAL_SUFFIX_LEN
        && suffix
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

/// Returns whether a Unix file mode allows only the owner (`mode & 0o077 == 0`),
/// meaning `0600` or stricter.
#[must_use]
pub const fn mode_allows_only_owner(mode: u32) -> bool {
    mode & 0o077 == 0
}

mod tests;
