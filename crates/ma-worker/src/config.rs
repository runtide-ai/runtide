// SPDX-License-Identifier: Apache-2.0

//! Worker configuration.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use secrecy::{ExposeSecret, SecretString};
use thiserror::Error;
use url::{Host, Url};

use crate::probe::parse_probe_addr;
mod container;
mod kubernetes;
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

const ENV_DEPLOYMENT_PROFILE: &str = "MA_DEPLOYMENT_PROFILE";
const ENV_SANDBOX_PROVIDER: &str = "MA_SANDBOX_PROVIDER";
const ENV_WORKER_ID: &str = "MA_WORKER_ID";
const ENV_CONCURRENCY: &str = "MA_WORKER_CONCURRENCY";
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

/// Deployment profile controlling sandbox admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DeploymentProfile {
    /// Production profile; refuses the local sandbox provider.
    #[default]
    Production,
    /// Development profile; allows the local sandbox provider.
    Development,
}

impl DeploymentProfile {
    /// Parses a deployment profile value.
    pub fn parse(value: &str) -> Result<Self, ConfigError> {
        match value {
            "production" => Ok(Self::Production),
            "development" => Ok(Self::Development),
            other => Err(ConfigError::Invalid(format!(
                "invalid {ENV_DEPLOYMENT_PROFILE} value {other:?}: expected production or development"
            ))),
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

impl FromStr for DeploymentProfile {
    type Err = ConfigError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

/// Sandbox provider selected for worker execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SandboxProvider {
    /// Local subprocess sandbox; allowed only in the development profile.
    #[default]
    Local,
    /// Container sandbox using `docker`/`podman` per command; allowed in production.
    Container,
    /// Kubernetes Pod sandbox provider; allowed in production (ADR 0043).
    Kubernetes,
}

impl SandboxProvider {
    /// Parses a sandbox provider value.
    pub fn parse(value: &str) -> Result<Self, ConfigError> {
        match value {
            "local" => Ok(Self::Local),
            "container" => Ok(Self::Container),
            "kubernetes" => Ok(Self::Kubernetes),
            other => Err(ConfigError::Invalid(format!(
                "invalid {ENV_SANDBOX_PROVIDER} value {other:?}: expected local, container, or kubernetes"
            ))),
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
}

impl FromStr for SandboxProvider {
    type Err = ConfigError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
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
    /// Number of independent claim/run loops hosted by one process.
    pub concurrency: usize,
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

    /// Applies deployment profile and sandbox provider values from the process environment.
    #[allow(clippy::disallowed_methods)] // typed config boundary: reads MA_DEPLOYMENT_PROFILE, MA_SANDBOX_*, and worker env vars
    pub fn apply_env(&mut self) -> Result<(), ConfigError> {
        self.apply_env_source(|name| std::env::var(name).ok())
    }

    pub(crate) fn apply_env_source<F>(&mut self, lookup: F) -> Result<(), ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        if let Some(value) = lookup(ENV_DEPLOYMENT_PROFILE) {
            self.deployment_profile = DeploymentProfile::parse(&value)?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_PROVIDER) {
            self.sandbox_provider = SandboxProvider::parse(&value)?;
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

    /// Validates configuration values.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_with_sandbox_provider(true)
    }

    /// Validates configuration values for an explicitly injected sandbox factory.
    ///
    /// The configured provider name is only metadata for the default local factory; an injected
    /// factory is admitted at claim time from its declared capabilities instead.
    pub(crate) fn validate_for_injected_sandbox(&self) -> Result<(), ConfigError> {
        self.validate_with_sandbox_provider(false)
    }

    fn validate_with_sandbox_provider(
        &self,
        check_local_provider: bool,
    ) -> Result<(), ConfigError> {
        if check_local_provider {
            match self.sandbox_provider {
                SandboxProvider::Local => {
                    if self.deployment_profile == DeploymentProfile::Production {
                        return Err(ConfigError::Invalid(
                            "production deployment profile refuses the local sandbox provider; set MA_DEPLOYMENT_PROFILE=development to allow local sandboxes".to_owned(),
                        ));
                    }
                }
                SandboxProvider::Container => self.validate_container_image()?,
                SandboxProvider::Kubernetes => self.validate_kubernetes_settings()?,
            }
        }
        if self.sandbox_container_egress.is_proxied()
            && self.sandbox_provider != SandboxProvider::Container
        {
            return Err(ConfigError::Invalid(
                "sandbox container egress proxied requires the container sandbox provider"
                    .to_owned(),
            ));
        }
        if self.sandbox_container_egress.is_proxied()
            && !self.sandbox_container_egress_host_gateway_firewall_acknowledged
        {
            return Err(ConfigError::Invalid(
                "sandbox container egress proxied requires MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED=true after enforcing the host/network firewall prerequisite (see docs/adr/0042-proxied-egress-host-firewall-prerequisite.md)".to_owned(),
            ));
        }
        if self.deployment_profile == DeploymentProfile::Production
            && self.sandbox_container_egress_config.allow_plaintext_http
        {
            return Err(ConfigError::Invalid(
                "MA_SANDBOX_CONTAINER_EGRESS_ALLOW_HTTP is not allowed in the production deployment profile".to_owned(),
            ));
        }
        self.validate_container_settings()?;
        validate_base_url(&self.base_url, self.deployment_profile)?;
        if self.environment_id.trim().is_empty() {
            return Err(ConfigError::Invalid(
                "environment_id is required".to_owned(),
            ));
        }
        if self.environment_key.expose_secret().trim().is_empty() {
            return Err(ConfigError::Invalid(
                "environment_key is required".to_owned(),
            ));
        }
        if self.worker_id.trim().is_empty() {
            return Err(ConfigError::Invalid("worker_id is required".to_owned()));
        }
        if self.worker_id.len() > MAX_LABEL_VALUE_LENGTH
            || self
                .worker_id
                .chars()
                .any(|character| character.is_control() || character.is_whitespace())
        {
            return Err(ConfigError::Invalid(
                "worker_id must not contain whitespace or control characters and must be at most 256 bytes".to_owned(),
            ));
        }
        if self.concurrency == 0 {
            return Err(ConfigError::Invalid(
                "concurrency must be positive".to_owned(),
            ));
        }
        if self.poll_block_ms > 999 {
            return Err(ConfigError::Invalid(
                "poll_block_ms must be between 0 and 999".to_owned(),
            ));
        }
        if self.reclaim_older_than_ms < 1 {
            return Err(ConfigError::Invalid(
                "reclaim_older_than_ms must be at least 1".to_owned(),
            ));
        }
        if self.heartbeat_ttl_seconds < 1 {
            return Err(ConfigError::Invalid(
                "heartbeat_ttl_seconds must be positive".to_owned(),
            ));
        }
        if self.heartbeat_interval_seconds < 1
            || self.heartbeat_interval_seconds >= self.heartbeat_ttl_seconds as u64
        {
            return Err(ConfigError::Invalid(
                "heartbeat_interval_seconds must be positive and less than heartbeat_ttl_seconds"
                    .to_owned(),
            ));
        }
        if self.stream_connect_timeout_seconds < 1 {
            return Err(ConfigError::Invalid(
                "stream_connect_timeout_seconds must be positive".to_owned(),
            ));
        }
        if self.stream_idle_timeout_seconds < 1 {
            return Err(ConfigError::Invalid(
                "stream_idle_timeout_seconds must be positive".to_owned(),
            ));
        }
        if self.bash_timeout_ms < 1 || self.bash_timeout_ms > MAX_TOOL_TIMEOUT_MS {
            return Err(ConfigError::Invalid(format!(
                "bash_timeout_ms must be between 1 and {MAX_TOOL_TIMEOUT_MS}"
            )));
        }
        if self.max_output_bytes < 1 {
            return Err(ConfigError::Invalid(
                "max_output_bytes must be positive".to_owned(),
            ));
        }
        if self.max_search_results < 1 {
            return Err(ConfigError::Invalid(
                "max_search_results must be positive".to_owned(),
            ));
        }
        Ok(())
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
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(ConfigError::Invalid(
            "base_url must not contain credentials".to_owned(),
        ));
    }
    if parsed.query().is_some() {
        return Err(ConfigError::Invalid(
            "base_url must not contain a query string".to_owned(),
        ));
    }
    if parsed.fragment().is_some() {
        return Err(ConfigError::Invalid(
            "base_url must not contain a fragment".to_owned(),
        ));
    }
    let loopback = matches!(
        parsed.host(),
        Some(Host::Domain(domain)) if domain.eq_ignore_ascii_case("localhost")
    ) || matches!(
        parsed.host(),
        Some(Host::Ipv4(ip)) if ip.is_loopback()
    ) || matches!(
        parsed.host(),
        Some(Host::Ipv6(ip)) if ip.is_loopback()
    );
    match parsed.scheme() {
        "https" => Ok(()),
        "http" => {
            if profile == DeploymentProfile::Production {
                return Err(ConfigError::Invalid(
                    "base_url must use https in the production deployment profile".to_owned(),
                ));
            }
            if !loopback {
                return Err(ConfigError::Invalid(
                    "base_url may use http only for localhost in the development deployment profile"
                        .to_owned(),
                ));
            }
            Ok(())
        }
        _ => Err(ConfigError::Invalid(
            "base_url must use http or https".to_owned(),
        )),
    }
}

#[cfg(test)]
mod container_env_tests;
#[cfg(test)]
mod kubernetes_env_tests;
#[cfg(test)]
mod tests;
