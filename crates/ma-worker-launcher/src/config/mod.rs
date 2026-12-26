// SPDX-License-Identifier: Apache-2.0

//! Launcher configuration loading, precedence, and validation.
//!
//! Precedence is `--config <path>` (CLI), then `MA_LAUNCHER_*` environment
//! overrides, then the TOML file (default `runtide-launcher.toml` when
//! present), then built-in defaults.

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use thiserror::Error;

pub use profiles::{DeploymentProfile, ProfileConfig, ProfileProvider, SandboxProvider};

mod profile_validation;
mod profiles;
mod validate;

use profile_validation::build_profile;
use profiles::{RawProfile, validate_profile_name};
use validate::{
    EnvNames, parse_probe_addr, path_field, required_string, validate_api_url, validate_executable,
    validate_numbers,
};

const ENV_CONFIG_FILE: &str = "MA_LAUNCHER_CONFIG_FILE";
const ENV_API_URL: &str = "MA_LAUNCHER_API_URL";
const ENV_ID: &str = "MA_LAUNCHER_ID";
const ENV_CREDENTIAL_FILE: &str = "MA_LAUNCHER_CREDENTIAL_FILE";
const ENV_WORKER_BINARY: &str = "MA_LAUNCHER_WORKER_BINARY";
const ENV_WORK_ROOT: &str = "MA_LAUNCHER_WORK_ROOT";
const ENV_RECONCILE_SECONDS: &str = "MA_LAUNCHER_RECONCILE_SECONDS";
const ENV_CLAIM_BATCH: &str = "MA_LAUNCHER_CLAIM_BATCH";
const ENV_MAX_CONCURRENT: &str = "MA_LAUNCHER_MAX_CONCURRENT";
const ENV_ONLINE_TIMEOUT_SECONDS: &str = "MA_LAUNCHER_ONLINE_TIMEOUT_SECONDS";
const ENV_REAPER_BATCH: &str = "MA_LAUNCHER_REAPER_BATCH";
const ENV_SHUTDOWN_GRACE_SECONDS: &str = "MA_LAUNCHER_SHUTDOWN_GRACE_SECONDS";
const ENV_PROBE_ADDR: &str = "MA_LAUNCHER_PROBE_ADDR";
const ENV_DEFAULT_PROFILE: &str = "MA_LAUNCHER_DEFAULT_PROFILE";

/// Default top-level configuration file name.
pub const DEFAULT_CONFIG_FILE: &str = "runtide-launcher.toml";
/// Default `default_profile` value.
pub const DEFAULT_PROFILE_NAME: &str = "default";
/// Default worker executable path.
pub const DEFAULT_WORKER_BINARY: &str = "/usr/local/bin/ma-worker";
/// Default work root.
pub const DEFAULT_WORK_ROOT: &str = "/var/lib/runtide/launcher";
const DEFAULT_RECONCILE_SECONDS: u64 = 5;
const DEFAULT_CLAIM_BATCH: usize = 4;
const DEFAULT_MAX_CONCURRENT: usize = 8;
const DEFAULT_ONLINE_TIMEOUT_SECONDS: u64 = 120;
const DEFAULT_REAPER_BATCH: usize = 32;
const DEFAULT_SHUTDOWN_GRACE_SECONDS: u64 = 30;

/// Configuration loading or validation errors.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// The configuration file could not be read.
    #[error("configuration file {path:?} could not be read: {reason}")]
    Read {
        /// Configuration path.
        path: String,
        /// Secret-free reason.
        reason: String,
    },
    /// The configuration file was not valid TOML or had unknown fields.
    #[error("configuration file {path:?} is invalid: {message}")]
    Parse {
        /// Configuration path.
        path: String,
        /// Parser message.
        message: String,
    },
    /// A field value failed validation.
    #[error("{0}")]
    Invalid(String),
}

/// Validated launcher configuration.
#[derive(Clone, PartialEq, Eq)]
pub struct LauncherConfig {
    /// Server base URL for `/internal/launcher/**`.
    pub api_url: String,
    /// Stable launcher identity used as the claim lease owner.
    pub launcher_id: String,
    /// Operator-provisioned launcher credential file.
    pub credential_file: PathBuf,
    /// Worker executable for `local-process` profiles.
    pub worker_binary: PathBuf,
    /// Root directory for per-launch local state.
    pub work_root: PathBuf,
    /// Informational default profile; must exist in `profiles`.
    pub default_profile: String,
    /// Reconcile loop period in seconds.
    pub reconcile_seconds: u64,
    /// Maximum claims requested per reconcile iteration.
    pub claim_batch: usize,
    /// Local cap on concurrently managed launches.
    pub max_concurrent: usize,
    /// Wait for presence after start before reporting `presence_timeout`.
    pub online_timeout_seconds: u64,
    /// Maximum provider resources stopped per reaper pass.
    pub reaper_batch: usize,
    /// Shutdown stop window in seconds.
    pub shutdown_grace_seconds: u64,
    /// Optional probe/metrics listener address.
    pub probe_addr: Option<SocketAddr>,
    /// Configured profiles keyed by name.
    pub profiles: BTreeMap<String, ProfileConfig>,
}

impl fmt::Debug for LauncherConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LauncherConfig")
            .field("api_url", &self.api_url)
            .field("launcher_id", &self.launcher_id)
            .field("credential_file", &self.credential_file)
            .field("worker_binary", &self.worker_binary)
            .field("work_root", &self.work_root)
            .field("default_profile", &self.default_profile)
            .field("reconcile_seconds", &self.reconcile_seconds)
            .field("claim_batch", &self.claim_batch)
            .field("max_concurrent", &self.max_concurrent)
            .field("online_timeout_seconds", &self.online_timeout_seconds)
            .field("reaper_batch", &self.reaper_batch)
            .field("shutdown_grace_seconds", &self.shutdown_grace_seconds)
            .field("probe_addr", &self.probe_addr)
            .field("profiles", &self.profiles)
            .finish()
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    api_url: Option<String>,
    launcher_id: Option<String>,
    credential_file: Option<String>,
    worker_binary: Option<String>,
    work_root: Option<String>,
    default_profile: Option<String>,
    reconcile_seconds: Option<u64>,
    claim_batch: Option<usize>,
    max_concurrent: Option<usize>,
    online_timeout_seconds: Option<u64>,
    reaper_batch: Option<usize>,
    shutdown_grace_seconds: Option<u64>,
    probe_addr: Option<String>,
    profiles: Option<Vec<RawProfile>>,
}

/// Reads one environment variable through `std::env::var`.
///
/// This is the single environment-read boundary for the launcher.
#[allow(clippy::disallowed_methods)] // typed config boundary for launcher configuration
pub fn env_lookup(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

fn env_string(lookup: &dyn Fn(&str) -> Option<String>, name: &str) -> Option<String> {
    lookup(name)
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn env_u64(
    lookup: &dyn Fn(&str) -> Option<String>,
    name: &str,
) -> Result<Option<u64>, ConfigError> {
    match env_string(lookup, name) {
        None => Ok(None),
        Some(value) => value.parse::<u64>().map(Some).map_err(|_| {
            ConfigError::Invalid(format!(
                "invalid {name} value: expected a non-negative integer"
            ))
        }),
    }
}

fn env_usize(
    lookup: &dyn Fn(&str) -> Option<String>,
    name: &str,
) -> Result<Option<usize>, ConfigError> {
    match env_string(lookup, name) {
        None => Ok(None),
        Some(value) => value.parse::<usize>().map(Some).map_err(|_| {
            ConfigError::Invalid(format!(
                "invalid {name} value: expected a non-negative integer"
            ))
        }),
    }
}

fn default_launcher_id(lookup: &dyn Fn(&str) -> Option<String>) -> String {
    lookup("HOSTNAME")
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "launcher".to_owned())
}

async fn read_config_file(
    path: &Path,
    required: bool,
    field: &str,
) -> Result<Option<RawConfig>, ConfigError> {
    let path_text = path.to_string_lossy().into_owned();
    match tokio::fs::read_to_string(path).await {
        Ok(text) => toml::from_str::<RawConfig>(&text)
            .map(Some)
            .map_err(|error| ConfigError::Parse {
                path: path_text,
                message: error.message().to_owned(),
            }),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && !required => Ok(None),
        Err(error) => Err(ConfigError::Read {
            path: format!("{path_text} ({field})"),
            reason: match error.kind() {
                std::io::ErrorKind::NotFound => "file not found".to_owned(),
                std::io::ErrorKind::PermissionDenied => "permission denied".to_owned(),
                _ => "I/O error".to_owned(),
            },
        }),
    }
}

/// Loads and validates launcher configuration.
///
/// `cli_config` is the `--config` path; `default_config_path` is consulted only
/// when neither the CLI flag nor `MA_LAUNCHER_CONFIG_FILE` selects a path.
pub async fn load_config(
    cli_config: Option<&Path>,
    lookup: &dyn Fn(&str) -> Option<String>,
    default_config_path: &Path,
) -> Result<LauncherConfig, ConfigError> {
    let env_path = env_string(lookup, ENV_CONFIG_FILE);
    let (config_path, required, source_field) = if let Some(cli) = cli_config {
        (cli.to_path_buf(), true, "--config")
    } else if let Some(env) = env_path {
        (PathBuf::from(env), true, ENV_CONFIG_FILE)
    } else {
        (
            default_config_path.to_path_buf(),
            false,
            DEFAULT_CONFIG_FILE,
        )
    };
    let raw = read_config_file(&config_path, required, source_field)
        .await?
        .unwrap_or_default();

    let api_url = required_string(
        "api_url",
        ENV_API_URL,
        env_string(lookup, ENV_API_URL),
        raw.api_url,
    )?;
    validate_api_url(&api_url, ENV_API_URL)?;
    let launcher_id = env_string(lookup, ENV_ID)
        .or(raw.launcher_id)
        .unwrap_or_else(|| default_launcher_id(lookup));
    if !crate::placeholder::is_label_safe(&launcher_id) {
        return Err(ConfigError::Invalid(format!(
            "invalid launcher_id ({ENV_ID}) value: expected ^[A-Za-z0-9._-]{{1,128}}$"
        )));
    }
    let credential_file = required_string(
        "credential_file",
        ENV_CREDENTIAL_FILE,
        env_string(lookup, ENV_CREDENTIAL_FILE),
        raw.credential_file,
    )?;
    let credential_file = path_field(
        "credential_file",
        ENV_CREDENTIAL_FILE,
        &credential_file,
        true,
    )?;
    let worker_binary = env_string(lookup, ENV_WORKER_BINARY)
        .or(raw.worker_binary)
        .unwrap_or_else(|| DEFAULT_WORKER_BINARY.to_owned());
    let worker_binary = path_field("worker_binary", ENV_WORKER_BINARY, &worker_binary, true)?;
    validate_executable(&worker_binary, "worker_binary", ENV_WORKER_BINARY)?;
    let work_root = env_string(lookup, ENV_WORK_ROOT)
        .or(raw.work_root)
        .unwrap_or_else(|| DEFAULT_WORK_ROOT.to_owned());
    let work_root = path_field("work_root", ENV_WORK_ROOT, &work_root, true)?;
    let default_profile = env_string(lookup, ENV_DEFAULT_PROFILE)
        .or(raw.default_profile)
        .unwrap_or_else(|| DEFAULT_PROFILE_NAME.to_owned());
    validate_profile_name("default_profile", ENV_DEFAULT_PROFILE, &default_profile)?;

    let reconcile_seconds = env_u64(lookup, ENV_RECONCILE_SECONDS)?
        .or(raw.reconcile_seconds)
        .unwrap_or(DEFAULT_RECONCILE_SECONDS);
    let claim_batch = env_usize(lookup, ENV_CLAIM_BATCH)?
        .or(raw.claim_batch)
        .unwrap_or(DEFAULT_CLAIM_BATCH);
    let max_concurrent = env_usize(lookup, ENV_MAX_CONCURRENT)?
        .or(raw.max_concurrent)
        .unwrap_or(DEFAULT_MAX_CONCURRENT);
    let online_timeout_seconds = env_u64(lookup, ENV_ONLINE_TIMEOUT_SECONDS)?
        .or(raw.online_timeout_seconds)
        .unwrap_or(DEFAULT_ONLINE_TIMEOUT_SECONDS);
    let reaper_batch = env_usize(lookup, ENV_REAPER_BATCH)?
        .or(raw.reaper_batch)
        .unwrap_or(DEFAULT_REAPER_BATCH);
    let shutdown_grace_seconds = env_u64(lookup, ENV_SHUTDOWN_GRACE_SECONDS)?
        .or(raw.shutdown_grace_seconds)
        .unwrap_or(DEFAULT_SHUTDOWN_GRACE_SECONDS);
    let probe_addr = match lookup(ENV_PROBE_ADDR) {
        Some(value) => parse_probe_addr(&value, ENV_PROBE_ADDR)?,
        None => match raw.probe_addr {
            Some(value) => parse_probe_addr(&value, ENV_PROBE_ADDR)?,
            None => None,
        },
    };
    let names = EnvNames {
        reconcile_seconds: ENV_RECONCILE_SECONDS,
        claim_batch: ENV_CLAIM_BATCH,
        max_concurrent: ENV_MAX_CONCURRENT,
        online_timeout_seconds: ENV_ONLINE_TIMEOUT_SECONDS,
        reaper_batch: ENV_REAPER_BATCH,
        shutdown_grace_seconds: ENV_SHUTDOWN_GRACE_SECONDS,
    };
    validate_numbers(
        reconcile_seconds,
        claim_batch,
        max_concurrent,
        online_timeout_seconds,
        reaper_batch,
        shutdown_grace_seconds,
        &names,
    )?;
    let profiles = build_profiles(raw.profiles.unwrap_or_default(), &default_profile)?;

    Ok(LauncherConfig {
        api_url,
        launcher_id,
        credential_file,
        worker_binary,
        work_root,
        default_profile,
        reconcile_seconds,
        claim_batch,
        max_concurrent,
        online_timeout_seconds,
        reaper_batch,
        shutdown_grace_seconds,
        probe_addr,
        profiles,
    })
}

fn build_profiles(
    raw_profiles: Vec<RawProfile>,
    default_profile: &str,
) -> Result<BTreeMap<String, ProfileConfig>, ConfigError> {
    if raw_profiles.is_empty() {
        return Err(ConfigError::Invalid(
            "profiles: at least one [[profiles]] entry is required".to_owned(),
        ));
    }
    let mut profiles = BTreeMap::new();
    for (index, raw) in raw_profiles.into_iter().enumerate() {
        let profile = build_profile(index, raw)?;
        if profiles.contains_key(&profile.name) {
            return Err(ConfigError::Invalid(format!(
                "profiles[{index}].name: duplicate profile name {:?}",
                profile.name
            )));
        }
        profiles.insert(profile.name.clone(), profile);
    }
    if !profiles.contains_key(default_profile) {
        return Err(ConfigError::Invalid(format!(
            "default_profile: profile {default_profile:?} is not defined in [[profiles]]"
        )));
    }
    Ok(profiles)
}
