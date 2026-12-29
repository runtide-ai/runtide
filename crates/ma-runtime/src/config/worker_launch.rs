// SPDX-License-Identifier: Apache-2.0

//! Typed configuration for Environment worker auto-launch.
//!
//! Implements the 16 `MA_WORKER_LAUNCH_*` switch, threshold, and launcher
//! credential variables: `ENABLED`, `CREDENTIAL_FILE`, `CREDENTIAL`,
//! `DEFAULT_PROFILE`, `MAX_ACTIVE_PER_WORKSPACE`, `GLOBAL_CAP`, `QUEUE_CAP`,
//! `FAILURE_THRESHOLD`, `BACKOFF_INITIAL_MS`, `BACKOFF_MAX_MS`,
//! `LEASE_SECONDS`, `PRESENCE_TIMEOUT_SECONDS`, `SWEEP_SECONDS`, `SWEEP_BATCH`,
//! `CHANGE_LIMIT_PER_MINUTE`, and `HISTORY_RETENTION_DAYS`.

use ma_domain::LaunchBackoffConfig;
use ma_store::worker_launch::WorkerLaunchAdmissionConfig;

use super::ConfigError;
use super::env::{optional, parse_bool, parse_non_negative, parse_positive};
use super::worker_launch_credentials::{self, LauncherCredential};

pub(super) const ENV_WORKER_LAUNCH_ENABLED: &str = "MA_WORKER_LAUNCH_ENABLED";
pub(super) const ENV_WORKER_LAUNCH_CREDENTIAL_FILE: &str = "MA_WORKER_LAUNCH_CREDENTIAL_FILE";
pub(super) const ENV_WORKER_LAUNCH_CREDENTIAL: &str = "MA_WORKER_LAUNCH_CREDENTIAL";
pub(super) const ENV_WORKER_LAUNCH_DEFAULT_PROFILE: &str = "MA_WORKER_LAUNCH_DEFAULT_PROFILE";
pub(super) const ENV_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE: &str =
    "MA_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE";
pub(super) const ENV_WORKER_LAUNCH_GLOBAL_CAP: &str = "MA_WORKER_LAUNCH_GLOBAL_CAP";
pub(super) const ENV_WORKER_LAUNCH_QUEUE_CAP: &str = "MA_WORKER_LAUNCH_QUEUE_CAP";
pub(super) const ENV_WORKER_LAUNCH_FAILURE_THRESHOLD: &str = "MA_WORKER_LAUNCH_FAILURE_THRESHOLD";
pub(super) const ENV_WORKER_LAUNCH_BACKOFF_INITIAL_MS: &str = "MA_WORKER_LAUNCH_BACKOFF_INITIAL_MS";
pub(super) const ENV_WORKER_LAUNCH_BACKOFF_MAX_MS: &str = "MA_WORKER_LAUNCH_BACKOFF_MAX_MS";
pub(super) const ENV_WORKER_LAUNCH_LEASE_SECONDS: &str = "MA_WORKER_LAUNCH_LEASE_SECONDS";
pub(super) const ENV_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS: &str =
    "MA_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS";
pub(super) const ENV_WORKER_LAUNCH_SWEEP_SECONDS: &str = "MA_WORKER_LAUNCH_SWEEP_SECONDS";
pub(super) const ENV_WORKER_LAUNCH_SWEEP_BATCH: &str = "MA_WORKER_LAUNCH_SWEEP_BATCH";
pub(super) const ENV_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE: &str =
    "MA_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE";
pub(super) const ENV_WORKER_LAUNCH_HISTORY_RETENTION_DAYS: &str =
    "MA_WORKER_LAUNCH_HISTORY_RETENTION_DAYS";

pub(super) const DEFAULT_WORKER_LAUNCH_DEFAULT_PROFILE: &str = "default";
pub(super) const DEFAULT_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE: i32 = 8;
pub(super) const DEFAULT_WORKER_LAUNCH_GLOBAL_CAP: i64 = 32;
pub(super) const DEFAULT_WORKER_LAUNCH_QUEUE_CAP: i64 = 128;
pub(super) const DEFAULT_WORKER_LAUNCH_FAILURE_THRESHOLD: i32 = 5;
pub(super) const DEFAULT_WORKER_LAUNCH_BACKOFF_INITIAL_MS: u64 = 1_000;
pub(super) const DEFAULT_WORKER_LAUNCH_BACKOFF_MAX_MS: u64 = 600_000;
pub(super) const DEFAULT_WORKER_LAUNCH_LEASE_SECONDS: i64 = 60;
pub(super) const MIN_WORKER_LAUNCH_LEASE_SECONDS: i64 = 15;
pub(super) const MAX_WORKER_LAUNCH_LEASE_SECONDS: i64 = 900;
pub(super) const DEFAULT_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS: i64 = 30;
pub(super) const DEFAULT_WORKER_LAUNCH_SWEEP_SECONDS: u64 = 15;
pub(super) const DEFAULT_WORKER_LAUNCH_SWEEP_BATCH: i64 = 200;
pub(super) const DEFAULT_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE: i32 = 20;
pub(super) const DEFAULT_WORKER_LAUNCH_HISTORY_RETENTION_DAYS: i64 = 30;

/// Server-owned Environment worker auto-launch settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerLaunchConfig {
    /// Enables extension write routes and launcher-plane access.
    pub enabled: bool,
    /// Preferred launcher credential file path; regular, non-symlink, mode 0600 or stricter.
    pub credential_file: Option<String>,
    /// Whether the development-only inline launcher credential was configured.
    pub credential_inline: bool,
    /// Profile name used when `PUT` omits `profile`.
    pub default_profile: String,
    /// Per-Workspace active auto-launched worker cap when unset in limits.
    pub max_active_per_workspace: i32,
    /// Deployment-wide concurrent launch/provisioning/online cap.
    pub global_cap: i64,
    /// Deployment-wide bound on the requested backlog.
    pub queue_cap: i64,
    /// `consecutive_failures` at which the server transitions to `failed`.
    pub failure_threshold: i32,
    /// First retry delay before jitter, in milliseconds.
    pub backoff_initial_ms: u64,
    /// Retry delay ceiling, in milliseconds.
    pub backoff_max_ms: u64,
    /// Claim lease TTL in seconds (`15..=900`).
    pub lease_seconds: i64,
    /// Staleness bound for an `online` launch, in seconds.
    pub presence_timeout_seconds: i64,
    /// Presence sweep cadence in seconds.
    pub sweep_seconds: u64,
    /// Launch rows processed per sweep batch.
    pub sweep_batch: i64,
    /// Churn-lane changes per minute per Workspace.
    pub change_limit_per_minute: i32,
    /// Retention window for terminal launch history and revoked launch credentials.
    pub history_retention_days: i64,
    launcher_credentials: Vec<LauncherCredential>,
}

impl Default for WorkerLaunchConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            credential_file: None,
            credential_inline: false,
            default_profile: DEFAULT_WORKER_LAUNCH_DEFAULT_PROFILE.to_owned(),
            max_active_per_workspace: DEFAULT_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE,
            global_cap: DEFAULT_WORKER_LAUNCH_GLOBAL_CAP,
            queue_cap: DEFAULT_WORKER_LAUNCH_QUEUE_CAP,
            failure_threshold: DEFAULT_WORKER_LAUNCH_FAILURE_THRESHOLD,
            backoff_initial_ms: DEFAULT_WORKER_LAUNCH_BACKOFF_INITIAL_MS,
            backoff_max_ms: DEFAULT_WORKER_LAUNCH_BACKOFF_MAX_MS,
            lease_seconds: DEFAULT_WORKER_LAUNCH_LEASE_SECONDS,
            presence_timeout_seconds: DEFAULT_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS,
            sweep_seconds: DEFAULT_WORKER_LAUNCH_SWEEP_SECONDS,
            sweep_batch: DEFAULT_WORKER_LAUNCH_SWEEP_BATCH,
            change_limit_per_minute: DEFAULT_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE,
            history_retention_days: DEFAULT_WORKER_LAUNCH_HISTORY_RETENTION_DAYS,
            launcher_credentials: Vec::new(),
        }
    }
}

impl WorkerLaunchConfig {
    /// Builds the store admission limits snapshot.
    #[must_use]
    pub const fn admission(&self) -> WorkerLaunchAdmissionConfig {
        WorkerLaunchAdmissionConfig {
            default_max_active_per_workspace: self.max_active_per_workspace,
            global_cap: self.global_cap,
            queue_cap: self.queue_cap,
        }
    }

    /// Builds the domain crash-loop backoff snapshot.
    #[must_use]
    pub const fn backoff(&self) -> LaunchBackoffConfig {
        LaunchBackoffConfig {
            initial_ms: self.backoff_initial_ms,
            max_ms: self.backoff_max_ms,
            failure_threshold: self.failure_threshold,
        }
    }

    /// Number of accepted launcher credentials loaded from configuration.
    #[must_use]
    pub fn accepted_credential_count(&self) -> usize {
        self.launcher_credentials.len()
    }

    /// Whether a launcher credential source was configured.
    #[must_use]
    pub fn has_credential_source(&self) -> bool {
        self.credential_file.is_some() || self.credential_inline
    }

    /// Returns the stable `launcher_id` label for a presented bearer credential.
    ///
    /// Every accepted digest is compared in constant time without early exit.
    #[must_use]
    pub fn authenticate_launcher(&self, presented: &str) -> Option<String> {
        worker_launch_credentials::authenticate_launcher(&self.launcher_credentials, presented)
    }

    /// Appends an accepted credential (plaintext `ma_lau_...` or `sha256:<64 hex>`)
    /// with the next stable label.
    pub fn add_launcher_credential(&mut self, credential: &str) -> Result<(), String> {
        let digest = worker_launch_credentials::parse_credential_value(credential.trim())
            .map_err(str::to_owned)?;
        if self
            .launcher_credentials
            .iter()
            .any(|existing| existing.digest() == &digest)
        {
            return Err("duplicate launcher credential".to_owned());
        }
        let label = if self.launcher_credentials.is_empty() {
            "default".to_owned()
        } else {
            format!("credential-{}", self.launcher_credentials.len() + 1)
        };
        self.launcher_credentials
            .push(LauncherCredential::new(label, digest));
        Ok(())
    }

    pub(crate) fn set_launcher_credentials(&mut self, credentials: Vec<LauncherCredential>) {
        self.launcher_credentials = credentials;
    }

    pub(crate) fn validate_credentials(&self, production: bool) -> Result<(), ConfigError> {
        if production && self.credential_inline {
            return Err(ConfigError::Invalid {
                name: ENV_WORKER_LAUNCH_CREDENTIAL,
                reason: format!(
                    "development-only; use {ENV_WORKER_LAUNCH_CREDENTIAL_FILE} in the production deployment profile"
                ),
            });
        }
        if self.enabled && !self.has_credential_source() {
            return Err(ConfigError::Invalid {
                name: ENV_WORKER_LAUNCH_CREDENTIAL_FILE,
                reason: format!(
                    "required when {ENV_WORKER_LAUNCH_ENABLED}=true; set it or the development-only {ENV_WORKER_LAUNCH_CREDENTIAL}"
                ),
            });
        }
        Ok(())
    }
}

fn parse_max_active_per_workspace<F>(lookup: &F) -> Result<i32, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let value = parse_non_negative::<i32>(
        ENV_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE,
        optional(lookup, ENV_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE),
        DEFAULT_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE,
    )?;
    if value < 0 {
        return Err(ConfigError::Invalid {
            name: ENV_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE,
            reason: "must be zero or greater".to_owned(),
        });
    }
    Ok(value)
}

pub(super) fn lease_within_presence_ratio(
    lease_seconds: i64,
    presence_timeout_seconds: i64,
) -> bool {
    lease_seconds >= presence_timeout_seconds.saturating_mul(2)
}

fn validate_lease_presence_ratio(
    lease_raw: i64,
    lease_seconds: i64,
    presence_timeout_seconds: i64,
) -> Result<(), ConfigError> {
    if !lease_within_presence_ratio(lease_seconds, presence_timeout_seconds) {
        let lease_description = if lease_raw == lease_seconds {
            lease_seconds.to_string()
        } else {
            format!(
                "{lease_raw} (clamped to {lease_seconds} within \
                 {MIN_WORKER_LAUNCH_LEASE_SECONDS}..={MAX_WORKER_LAUNCH_LEASE_SECONDS})"
            )
        };
        return Err(ConfigError::Invalid {
            name: ENV_WORKER_LAUNCH_LEASE_SECONDS,
            reason: format!(
                "must be at least 2 * {ENV_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS} \
                 ({presence_timeout_seconds}); got {lease_description}"
            ),
        });
    }
    Ok(())
}

pub(super) fn parse<F>(lookup: &F) -> Result<WorkerLaunchConfig, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let enabled = match optional(lookup, ENV_WORKER_LAUNCH_ENABLED) {
        None => false,
        Some(value) => parse_bool(ENV_WORKER_LAUNCH_ENABLED, &value)?,
    };
    let credential_file = optional(lookup, ENV_WORKER_LAUNCH_CREDENTIAL_FILE);
    let inline_credential = optional(lookup, ENV_WORKER_LAUNCH_CREDENTIAL);
    let credential_inline = inline_credential.is_some();
    let launcher_credentials = if credential_file.is_none() {
        match inline_credential.as_deref() {
            Some(value) => {
                worker_launch_credentials::parse_single_credential(value).map_err(|reason| {
                    ConfigError::Invalid {
                        name: ENV_WORKER_LAUNCH_CREDENTIAL,
                        reason,
                    }
                })?
            }
            None => Vec::new(),
        }
    } else {
        Vec::new()
    };
    let default_profile = optional(lookup, ENV_WORKER_LAUNCH_DEFAULT_PROFILE)
        .unwrap_or_else(|| DEFAULT_WORKER_LAUNCH_DEFAULT_PROFILE.to_owned());
    if !ma_domain::worker_launch::is_valid_profile_name(&default_profile) {
        return Err(ConfigError::Invalid {
            name: ENV_WORKER_LAUNCH_DEFAULT_PROFILE,
            reason: "must match ^[a-z0-9][a-z0-9._-]{0,63}$".to_owned(),
        });
    }
    let max_active_per_workspace = parse_max_active_per_workspace(lookup)?;
    let global_cap = parse_positive::<i64>(
        ENV_WORKER_LAUNCH_GLOBAL_CAP,
        optional(lookup, ENV_WORKER_LAUNCH_GLOBAL_CAP),
        DEFAULT_WORKER_LAUNCH_GLOBAL_CAP,
    )?;
    let queue_cap = parse_positive::<i64>(
        ENV_WORKER_LAUNCH_QUEUE_CAP,
        optional(lookup, ENV_WORKER_LAUNCH_QUEUE_CAP),
        DEFAULT_WORKER_LAUNCH_QUEUE_CAP,
    )?;
    let failure_threshold = parse_positive::<i32>(
        ENV_WORKER_LAUNCH_FAILURE_THRESHOLD,
        optional(lookup, ENV_WORKER_LAUNCH_FAILURE_THRESHOLD),
        DEFAULT_WORKER_LAUNCH_FAILURE_THRESHOLD,
    )?;
    let backoff_initial_ms = parse_positive::<u64>(
        ENV_WORKER_LAUNCH_BACKOFF_INITIAL_MS,
        optional(lookup, ENV_WORKER_LAUNCH_BACKOFF_INITIAL_MS),
        DEFAULT_WORKER_LAUNCH_BACKOFF_INITIAL_MS,
    )?;
    let backoff_max_ms = parse_positive::<u64>(
        ENV_WORKER_LAUNCH_BACKOFF_MAX_MS,
        optional(lookup, ENV_WORKER_LAUNCH_BACKOFF_MAX_MS),
        DEFAULT_WORKER_LAUNCH_BACKOFF_MAX_MS,
    )?;
    if backoff_max_ms < backoff_initial_ms {
        return Err(ConfigError::Invalid {
            name: ENV_WORKER_LAUNCH_BACKOFF_MAX_MS,
            reason: format!(
                "must be greater than or equal to {ENV_WORKER_LAUNCH_BACKOFF_INITIAL_MS} \
                 ({backoff_initial_ms}); got {backoff_max_ms}"
            ),
        });
    }
    let lease_raw = parse_positive::<i64>(
        ENV_WORKER_LAUNCH_LEASE_SECONDS,
        optional(lookup, ENV_WORKER_LAUNCH_LEASE_SECONDS),
        DEFAULT_WORKER_LAUNCH_LEASE_SECONDS,
    )?;
    let lease_seconds = lease_raw.clamp(
        MIN_WORKER_LAUNCH_LEASE_SECONDS,
        MAX_WORKER_LAUNCH_LEASE_SECONDS,
    );
    let presence_timeout_seconds = parse_positive::<i64>(
        ENV_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS,
        optional(lookup, ENV_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS),
        DEFAULT_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS,
    )?;
    validate_lease_presence_ratio(lease_raw, lease_seconds, presence_timeout_seconds)?;
    let sweep_seconds = parse_positive::<u64>(
        ENV_WORKER_LAUNCH_SWEEP_SECONDS,
        optional(lookup, ENV_WORKER_LAUNCH_SWEEP_SECONDS),
        DEFAULT_WORKER_LAUNCH_SWEEP_SECONDS,
    )?;
    let sweep_batch = parse_positive::<i64>(
        ENV_WORKER_LAUNCH_SWEEP_BATCH,
        optional(lookup, ENV_WORKER_LAUNCH_SWEEP_BATCH),
        DEFAULT_WORKER_LAUNCH_SWEEP_BATCH,
    )?;
    let change_limit_per_minute = parse_positive::<i32>(
        ENV_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE,
        optional(lookup, ENV_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE),
        DEFAULT_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE,
    )?;
    let history_retention_days = parse_positive::<i64>(
        ENV_WORKER_LAUNCH_HISTORY_RETENTION_DAYS,
        optional(lookup, ENV_WORKER_LAUNCH_HISTORY_RETENTION_DAYS),
        DEFAULT_WORKER_LAUNCH_HISTORY_RETENTION_DAYS,
    )?;
    Ok(WorkerLaunchConfig {
        enabled,
        credential_file,
        credential_inline,
        default_profile,
        max_active_per_workspace,
        global_cap,
        queue_cap,
        failure_threshold,
        backoff_initial_ms,
        backoff_max_ms,
        lease_seconds,
        presence_timeout_seconds,
        sweep_seconds,
        sweep_batch,
        change_limit_per_minute,
        history_retention_days,
        launcher_credentials,
    })
}
