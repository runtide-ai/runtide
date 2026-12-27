// SPDX-License-Identifier: Apache-2.0

//! Worker configuration.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use secrecy::{ExposeSecret, SecretString};
use thiserror::Error;
use url::Url;

use ma_domain::worker_contract::{
    WORKER_ENV_DEPLOYMENT_PROFILE as ENV_DEPLOYMENT_PROFILE,
    WORKER_ENV_SANDBOX_PROVIDER as ENV_SANDBOX_PROVIDER,
};

pub use ma_domain::worker_contract::{DeploymentProfile, SandboxProvider};

use crate::probe::parse_probe_addr;
mod attachment;
mod container;
mod kubernetes;
mod validation;
#[cfg(test)]
mod worker_identity_tests;
use crate::sandbox::{
    DEFAULT_CONTAINER_CPUS, DEFAULT_CONTAINER_MEMORY_MB, DEFAULT_CONTAINER_PIDS_LIMIT,
    DEFAULT_CONTAINER_RUNTIME, DEFAULT_KUBERNETES_API_URL, DEFAULT_KUBERNETES_CA_CERT_FILE,
    DEFAULT_KUBERNETES_TOKEN_FILE, DEFAULT_MAX_SESSION_CONTAINERS_PER_WORKER,
    DEFAULT_SESSION_CLEANUP_TIMEOUT, DEFAULT_SESSION_CONTAINER_DISK_MB,
    DEFAULT_SESSION_IDLE_TIMEOUT, EgressConfig, KubernetesWorkVolume, MAX_LABEL_VALUE_LENGTH,
    MAX_TOOL_TIMEOUT_MS, SandboxEgressMode, SessionLifecyclePolicy,
};
use validation::{SchemeVerdict, UrlPart, classify_scheme, first_disallowed_url_part};

const ENV_WORKER_ID: &str = "MA_WORKER_ID";
const ENV_CONCURRENCY: &str = "MA_WORKER_CONCURRENCY";
const ENV_MAX_ATTACHMENTS: &str = "MA_WORKER_MAX_ATTACHMENTS";
const ENV_STREAM_CONNECT_TIMEOUT_SECONDS: &str = "MA_WORKER_STREAM_CONNECT_TIMEOUT_SECONDS";
const ENV_STREAM_IDLE_TIMEOUT_SECONDS: &str = "MA_WORKER_STREAM_IDLE_TIMEOUT_SECONDS";
const ENV_LOG_FORMAT: &str = "MA_LOG_FORMAT";
const ENV_WORKER_PROBE_ADDR: &str = "MA_WORKER_PROBE_ADDR";

/// Configuration errors.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    /// A required field is empty or invalid.
    #[error("{0}")]
    Invalid(String),
}

/// Log output format selected by `MA_LOG_FORMAT`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LogFormat {
    /// Human-readable text output (default).
    #[default]
    Text,
    /// One structured JSON object per log line.
    Json,
}

impl LogFormat {
    /// Parses `text` or `json`.
    pub fn parse(value: &str) -> Result<Self, ConfigError> {
        match value.trim() {
            "text" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            other => Err(ConfigError::Invalid(format!(
                "invalid {ENV_LOG_FORMAT} value {other:?}: expected text or json"
            ))),
        }
    }

    /// Returns the configuration spelling of this format.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Json => "json",
        }
    }
}

/// Reads `MA_LOG_FORMAT` for early worker startup logging configuration.
#[allow(clippy::disallowed_methods)] // typed config boundary for worker logging configuration
pub fn log_format_from_env() -> Result<LogFormat, ConfigError> {
    match std::env::var(ENV_LOG_FORMAT).ok().as_deref().map(str::trim) {
        None | Some("") => Ok(LogFormat::Text),
        Some(value) => LogFormat::parse(value),
    }
}

/// Configuration for one reference worker process.
#[derive(Clone)]
pub struct WorkerConfig {
    /// Server base URL, for example `http://127.0.0.1:8080`.
    pub base_url: String,
    /// Environment id the worker polls.
    pub environment_id: String,
    /// Environment service key (`ma_env_...`).
    pub environment_key: SecretString,
    /// Worker identity reported on polls and heartbeats.
    pub worker_id: String,
    /// Number of concurrent sandbox execution units hosted by one process.
    pub concurrency: usize,
    /// Explicit live-attachment cap (`MA_WORKER_MAX_ATTACHMENTS`; unset uses
    /// `max(8, concurrency)` clamped by the provider cap when finite).
    pub max_attachments: Option<usize>,
    /// Root directory for per-work sandboxes.
    pub work_root: PathBuf,
    /// Long-poll block time in milliseconds (`0` disables long polling).
    pub poll_block_ms: u64,
    /// Reclaim age threshold for stale claims in milliseconds.
    pub reclaim_older_than_ms: i64,
    /// Requested heartbeat lease TTL in seconds.
    pub heartbeat_ttl_seconds: i32,
    /// Heartbeat send interval in seconds.
    pub heartbeat_interval_seconds: u64,
    /// Timeout for opening the session event stream in seconds.
    pub stream_connect_timeout_seconds: u64,
    /// Idle timeout between session event stream frames in seconds.
    pub stream_idle_timeout_seconds: u64,
    /// Keep sandbox workdirs after cleanup for debugging.
    pub keep_workdirs: bool,
    /// Default bash timeout in milliseconds.
    pub bash_timeout_ms: u64,
    /// Maximum tool output bytes.
    pub max_output_bytes: usize,
    /// Maximum glob/grep results.
    pub max_search_results: usize,
    /// Deployment profile controlling sandbox admission.
    pub deployment_profile: DeploymentProfile,
    /// Sandbox provider used for work execution.
    pub sandbox_provider: SandboxProvider,
    /// Container image for the container sandbox provider (`MA_SANDBOX_CONTAINER_IMAGE`).
    ///
    /// Required when `sandbox_provider` is container. Not a secret.
    pub sandbox_container_image: Option<String>,
    /// Container runtime binary: `docker`, `podman`, or an absolute path to one
    /// (`MA_SANDBOX_CONTAINER_RUNTIME`; default `docker`). Not a secret.
    pub sandbox_container_runtime: String,
    /// Optional `DOCKER_HOST` passed to the Docker CLI fallback.
    pub sandbox_container_docker_host: Option<String>,
    /// Optional `CONTAINER_HOST` passed to the Podman CLI fallback.
    pub sandbox_container_container_host: Option<String>,
    /// Container CPU limit in cores (`MA_SANDBOX_CONTAINER_CPUS`; default 1.0).
    pub sandbox_container_cpus: f64,
    /// Container memory limit in MiB (`MA_SANDBOX_CONTAINER_MEMORY_MB`; default 512).
    pub sandbox_container_memory_mb: u64,
    /// Container PID limit (`MA_SANDBOX_CONTAINER_PIDS_LIMIT`; default 256).
    pub sandbox_container_pids_limit: u64,
    /// Container disk quota in MiB (`MA_SANDBOX_CONTAINER_DISK_MB`; default 1024).
    pub sandbox_container_disk_mb: u64,
    /// Maximum concurrent session containers per worker
    /// (`MA_SANDBOX_CONTAINER_SESSION_MAX_CONTAINERS`; default 8).
    pub sandbox_container_session_max_containers: usize,
    /// Idle timeout in seconds before a session container is reclaimed
    /// (`MA_SANDBOX_CONTAINER_SESSION_IDLE_TIMEOUT_SECONDS`; default 1800).
    pub sandbox_container_session_idle_timeout_seconds: u64,
    /// Cleanup timeout in seconds for force-removing a session container
    /// (`MA_SANDBOX_CONTAINER_SESSION_CLEANUP_TIMEOUT_SECONDS`; default 10).
    pub sandbox_container_session_cleanup_timeout_seconds: u64,
    /// Container egress policy (`MA_SANDBOX_CONTAINER_EGRESS`; default `none`).
    ///
    /// Supports `none` (no network) and `proxied` (per-session internal network and host-side
    /// credential-injecting HTTP(S) egress proxy).
    pub sandbox_container_egress: SandboxEgressMode,
    /// Bounded proxied-egress allowlist, timeouts, port, and byte limits.
    pub sandbox_container_egress_config: EgressConfig,
    /// Operator acknowledgement that the mandatory host/network firewall prerequisite for
    /// proxied egress is enforced (ADR 0042). Required when egress is `proxied`.
    pub sandbox_container_egress_host_gateway_firewall_acknowledged: bool,
    /// Kubernetes sandbox image (`MA_SANDBOX_KUBERNETES_IMAGE`).
    pub sandbox_kubernetes_image: Option<String>,
    /// Sandbox namespace (`MA_SANDBOX_KUBERNETES_NAMESPACE`).
    pub sandbox_kubernetes_namespace: String,
    /// Kubernetes API base URL (`MA_SANDBOX_KUBERNETES_API_URL`).
    pub sandbox_kubernetes_api_url: String,
    /// ServiceAccount token file read per API request (`MA_SANDBOX_KUBERNETES_TOKEN_FILE`).
    pub sandbox_kubernetes_token_file: PathBuf,
    /// ServiceAccount CA bundle used for API TLS (`MA_SANDBOX_KUBERNETES_CA_CERT_FILE`).
    pub sandbox_kubernetes_ca_cert_file: Option<PathBuf>,
    /// Shared workspace volume (`MA_SANDBOX_KUBERNETES_WORK_VOLUME`: `pvc:<claim>` or
    /// `hostPath:<absolute path>`).
    pub sandbox_kubernetes_work_volume: Option<KubernetesWorkVolume>,
    /// Worker node name for `hostPath` Pod pinning (`MA_SANDBOX_KUBERNETES_NODE_NAME`).
    pub sandbox_kubernetes_node_name: Option<String>,
    /// Operator acknowledgement that PID/disk quota and NetworkPolicy controls are enforced
    /// (`MA_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED`).
    pub sandbox_kubernetes_quota_enforcement_acknowledged: bool,
    /// Optional worker HTTP probe listen address (`MA_WORKER_PROBE_ADDR`; unset disables it).
    pub probe_addr: Option<SocketAddr>,
}

impl std::fmt::Debug for WorkerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerConfig")
            .field("base_url", &self.base_url)
            .field("environment_id", &self.environment_id)
            .field("environment_key", &"<redacted>")
            .field("worker_id", &self.worker_id)
            .field("concurrency", &self.concurrency)
            .field("max_attachments", &self.max_attachments)
            .field("work_root", &self.work_root)
            .field("poll_block_ms", &self.poll_block_ms)
            .field("reclaim_older_than_ms", &self.reclaim_older_than_ms)
            .field("heartbeat_ttl_seconds", &self.heartbeat_ttl_seconds)
            .field(
                "heartbeat_interval_seconds",
                &self.heartbeat_interval_seconds,
            )
            .field(
                "stream_connect_timeout_seconds",
                &self.stream_connect_timeout_seconds,
            )
            .field(
                "stream_idle_timeout_seconds",
                &self.stream_idle_timeout_seconds,
            )
            .field("keep_workdirs", &self.keep_workdirs)
            .field("bash_timeout_ms", &self.bash_timeout_ms)
            .field("max_output_bytes", &self.max_output_bytes)
            .field("max_search_results", &self.max_search_results)
            .field("deployment_profile", &self.deployment_profile)
            .field("sandbox_provider", &self.sandbox_provider)
            .field("sandbox_container_image", &self.sandbox_container_image)
            .field("sandbox_container_runtime", &self.sandbox_container_runtime)
            .field("sandbox_container_cpus", &self.sandbox_container_cpus)
            .field(
                "sandbox_container_memory_mb",
                &self.sandbox_container_memory_mb,
            )
            .field(
                "sandbox_container_pids_limit",
                &self.sandbox_container_pids_limit,
            )
            .field("sandbox_container_disk_mb", &self.sandbox_container_disk_mb)
            .field(
                "sandbox_container_session_max_containers",
                &self.sandbox_container_session_max_containers,
            )
            .field(
                "sandbox_container_session_idle_timeout_seconds",
                &self.sandbox_container_session_idle_timeout_seconds,
            )
            .field(
                "sandbox_container_session_cleanup_timeout_seconds",
                &self.sandbox_container_session_cleanup_timeout_seconds,
            )
            .field("sandbox_container_egress", &self.sandbox_container_egress)
            .field(
                "sandbox_container_egress_config",
                &self.sandbox_container_egress_config,
            )
            .field(
                "sandbox_container_egress_host_gateway_firewall_acknowledged",
                &self.sandbox_container_egress_host_gateway_firewall_acknowledged,
            )
            .field("sandbox_kubernetes_image", &self.sandbox_kubernetes_image)
            .field(
                "sandbox_kubernetes_namespace",
                &self.sandbox_kubernetes_namespace,
            )
            .field(
                "sandbox_kubernetes_api_url",
                &self.sandbox_kubernetes_api_url,
            )
            .field(
                "sandbox_kubernetes_token_file",
                &self.sandbox_kubernetes_token_file,
            )
            .field(
                "sandbox_kubernetes_ca_cert_file",
                &self.sandbox_kubernetes_ca_cert_file,
            )
            .field(
                "sandbox_kubernetes_work_volume",
                &self.sandbox_kubernetes_work_volume,
            )
            .field(
                "sandbox_kubernetes_node_name",
                &self.sandbox_kubernetes_node_name,
            )
            .field(
                "sandbox_kubernetes_quota_enforcement_acknowledged",
                &self.sandbox_kubernetes_quota_enforcement_acknowledged,
            )
            .field("probe_addr", &self.probe_addr)
            .finish()
    }
}

impl WorkerConfig {
    /// Creates a configuration with defaults for optional fields.
    #[must_use]
    pub fn new(
        base_url: impl Into<String>,
        environment_id: impl Into<String>,
        environment_key: impl Into<String>,
    ) -> Self {
        Self {
            base_url: base_url.into(),
            environment_id: environment_id.into(),
            environment_key: SecretString::from(environment_key.into()),
            worker_id: format!("ma-worker-{}", uuid::Uuid::now_v7().simple()),
            concurrency: 1,
            max_attachments: None,
            work_root: std::env::temp_dir()
                .join(format!("ma-worker-{}", uuid::Uuid::now_v7().simple())),
            poll_block_ms: 900,
            reclaim_older_than_ms: 5_000,
            heartbeat_ttl_seconds: 30,
            heartbeat_interval_seconds: 10,
            stream_connect_timeout_seconds: 15,
            stream_idle_timeout_seconds: 60,
            keep_workdirs: false,
            bash_timeout_ms: 120_000,
            max_output_bytes: 64 * 1024,
            max_search_results: 200,
            deployment_profile: DeploymentProfile::default(),
            sandbox_provider: SandboxProvider::default(),
            sandbox_container_image: None,
            sandbox_container_runtime: DEFAULT_CONTAINER_RUNTIME.to_owned(),
            sandbox_container_docker_host: None,
            sandbox_container_container_host: None,
            sandbox_container_cpus: DEFAULT_CONTAINER_CPUS,
            sandbox_container_memory_mb: DEFAULT_CONTAINER_MEMORY_MB,
            sandbox_container_pids_limit: DEFAULT_CONTAINER_PIDS_LIMIT,
            sandbox_container_disk_mb: DEFAULT_SESSION_CONTAINER_DISK_MB,
            sandbox_container_session_max_containers: DEFAULT_MAX_SESSION_CONTAINERS_PER_WORKER,
            sandbox_container_session_idle_timeout_seconds: DEFAULT_SESSION_IDLE_TIMEOUT.as_secs(),
            sandbox_container_session_cleanup_timeout_seconds: DEFAULT_SESSION_CLEANUP_TIMEOUT
                .as_secs(),
            sandbox_container_egress: SandboxEgressMode::default(),
            sandbox_container_egress_config: EgressConfig::default(),
            sandbox_container_egress_host_gateway_firewall_acknowledged: false,
            sandbox_kubernetes_image: None,
            sandbox_kubernetes_namespace: String::new(),
            sandbox_kubernetes_api_url: DEFAULT_KUBERNETES_API_URL.to_owned(),
            sandbox_kubernetes_token_file: PathBuf::from(DEFAULT_KUBERNETES_TOKEN_FILE),
            sandbox_kubernetes_ca_cert_file: Some(PathBuf::from(DEFAULT_KUBERNETES_CA_CERT_FILE)),
            sandbox_kubernetes_work_volume: None,
            sandbox_kubernetes_node_name: None,
            sandbox_kubernetes_quota_enforcement_acknowledged: false,
            probe_addr: None,
        }
    }

    pub(crate) fn apply_env_source<F>(&mut self, lookup: F) -> Result<(), ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        if let Some(value) = lookup(ENV_DEPLOYMENT_PROFILE) {
            self.deployment_profile = DeploymentProfile::parse(&value).ok_or_else(|| {
                ConfigError::Invalid(format!(
                    "invalid {ENV_DEPLOYMENT_PROFILE} value {value:?}: expected production or development"
                ))
            })?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_PROVIDER) {
            self.sandbox_provider = SandboxProvider::parse(&value).ok_or_else(|| {
                ConfigError::Invalid(format!(
                    "invalid {ENV_SANDBOX_PROVIDER} value {value:?}: expected local, container, or kubernetes"
                ))
            })?;
        }
        if let Some(value) = lookup(ENV_WORKER_ID) {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                self.worker_id = trimmed.to_owned();
            }
        }
        self.apply_container_env_source(&lookup)?;
        self.apply_kubernetes_env_source(&lookup)?;
        if let Some(value) = lookup(ENV_CONCURRENCY) {
            self.concurrency = value
                .parse::<usize>()
                .ok()
                .filter(|&count| count > 0)
                .ok_or_else(|| {
                    ConfigError::Invalid(format!(
                        "invalid {ENV_CONCURRENCY} value {value:?}: expected a positive integer"
                    ))
                })?;
        }
        if let Some(value) = lookup(ENV_MAX_ATTACHMENTS) {
            self.max_attachments = Some(
                value
                    .parse::<usize>()
                    .ok()
                    .filter(|&count| count > 0)
                    .ok_or_else(|| {
                        ConfigError::Invalid(format!(
                            "invalid {ENV_MAX_ATTACHMENTS} value {value:?}: expected a positive integer"
                        ))
                    })?,
            );
        }
        if let Some(value) = lookup(ENV_STREAM_CONNECT_TIMEOUT_SECONDS) {
            self.stream_connect_timeout_seconds = value
                .parse::<u64>()
                .map_err(|_| invalid_stream_timeout(ENV_STREAM_CONNECT_TIMEOUT_SECONDS, &value))?;
        }
        if let Some(value) = lookup(ENV_STREAM_IDLE_TIMEOUT_SECONDS) {
            self.stream_idle_timeout_seconds = value
                .parse::<u64>()
                .map_err(|_| invalid_stream_timeout(ENV_STREAM_IDLE_TIMEOUT_SECONDS, &value))?;
        }
        if let Some(value) = lookup(ENV_WORKER_PROBE_ADDR) {
            self.probe_addr = parse_probe_addr(&value)?;
        }
        Ok(())
    }

    /// Builds the validated session container lifecycle policy from configuration.
    #[must_use]
    pub(crate) fn session_lifecycle_policy(&self) -> SessionLifecyclePolicy {
        SessionLifecyclePolicy {
            max_containers_per_worker: self.sandbox_container_session_max_containers,
            idle_timeout: Duration::from_secs(self.sandbox_container_session_idle_timeout_seconds),
            cleanup_timeout: Duration::from_secs(
                self.sandbox_container_session_cleanup_timeout_seconds,
            ),
        }
    }
}

fn invalid_stream_timeout(name: &str, value: &str) -> ConfigError {
    ConfigError::Invalid(format!(
        "invalid {name} value {value:?}: expected a positive integer"
    ))
}

fn validate_base_url(raw: &str, profile: DeploymentProfile) -> Result<(), ConfigError> {
    if raw.trim().is_empty() {
        return Err(ConfigError::Invalid("base_url is required".to_owned()));
    }
    let parsed = Url::parse(raw)
        .map_err(|_| ConfigError::Invalid("base_url must be a valid URL".to_owned()))?;
    let rejection = match first_disallowed_url_part(&parsed) {
        Some(UrlPart::Credentials) => "must not contain credentials",
        Some(UrlPart::Query) => "must not contain a query string",
        Some(UrlPart::Fragment) => "must not contain a fragment",
        None => match classify_scheme(&parsed, profile) {
            SchemeVerdict::Accepted => return Ok(()),
            SchemeVerdict::PlaintextInProduction => {
                "must use https in the production deployment profile"
            }
            SchemeVerdict::PlaintextOffLoopback => {
                "may use http only for localhost in the development deployment profile"
            }
            SchemeVerdict::Unsupported => "must use http or https",
        },
    };
    Err(ConfigError::Invalid(format!("base_url {rejection}")))
}

#[cfg(test)]
mod container_env_tests;
#[cfg(test)]
mod kubernetes_env_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod worker_attachment_tests;
