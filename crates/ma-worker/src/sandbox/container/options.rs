// SPDX-License-Identifier: Apache-2.0
//! Options for the container sandbox implementation.

use std::path::PathBuf;
use std::sync::Arc;

use super::super::contract::LocalSandboxOptions;
use super::super::egress::{EgressConfig, EgressResolver};
use super::super::session::DEFAULT_SESSION_CONTAINER_DISK_MB;
use super::spec::{
    validate_container_cpus, validate_container_disk_mb, validate_container_image,
    validate_container_memory_mb, validate_container_pids_limit, validate_container_runtime,
};
use super::{
    DEFAULT_CONTAINER_CPUS, DEFAULT_CONTAINER_MEMORY_MB, DEFAULT_CONTAINER_PIDS_LIMIT,
    DEFAULT_CONTAINER_RUNTIME, SandboxEgressMode,
};

/// Options for [`super::ContainerSandbox`].
#[derive(Debug, Clone)]
pub struct ContainerSandboxOptions {
    /// Host-side file tool and output options.
    pub local: LocalSandboxOptions,
    /// Container image used for every bash command.
    pub image: String,
    /// Container runtime binary (`docker`, `podman`, or an absolute path to one).
    pub runtime: String,
    /// Optional `DOCKER_HOST` passed to the Docker CLI fallback.
    pub docker_host: Option<String>,
    /// Optional `CONTAINER_HOST` passed to the Podman CLI fallback.
    pub container_host: Option<String>,
    /// CPU limit in cores passed as `--cpus`.
    pub cpus: f64,
    /// Memory limit in MiB passed as `--memory <n>m`.
    pub memory_mb: u64,
    /// Maximum process count passed as `--pids-limit`.
    pub pids_limit: u64,
    /// Disk quota in MiB passed as the runtime storage quota.
    pub disk_mb: u64,
    /// Network egress policy: `none` or `proxied`.
    pub egress: SandboxEgressMode,
    /// Bounded allowlist, timeout, and byte-limit configuration for proxied egress.
    pub egress_config: EgressConfig,
    /// Optional DNS resolver override used by tests; production uses the isolated proxy process.
    pub egress_resolver: Option<Arc<dyn EgressResolver>>,
    /// Optional worker executable path for the isolated proxy child process (defaults to the
    /// current executable).
    pub egress_proxy_executable: Option<PathBuf>,
}

impl ContainerSandboxOptions {
    /// Creates container options with safe defaults for runtime and limits.
    #[must_use]
    pub fn new(image: impl Into<String>, local: LocalSandboxOptions) -> Self {
        Self {
            local,
            image: image.into(),
            runtime: DEFAULT_CONTAINER_RUNTIME.to_owned(),
            docker_host: None,
            container_host: None,
            cpus: DEFAULT_CONTAINER_CPUS,
            memory_mb: DEFAULT_CONTAINER_MEMORY_MB,
            pids_limit: DEFAULT_CONTAINER_PIDS_LIMIT,
            disk_mb: DEFAULT_SESSION_CONTAINER_DISK_MB,
            egress: SandboxEgressMode::None,
            egress_config: EgressConfig::default(),
            egress_resolver: None,
            egress_proxy_executable: None,
        }
    }

    /// Validates image, runtime, and resource limits.
    pub fn validate(&self) -> Result<(), String> {
        validate_container_image(&self.image)?;
        validate_container_runtime(&self.runtime)?;
        validate_container_cpus(self.cpus)?;
        validate_container_memory_mb(self.memory_mb)?;
        validate_container_pids_limit(self.pids_limit)?;
        validate_container_disk_mb(self.disk_mb)?;
        self.egress_config
            .validate()
            .map_err(|error| format!("invalid egress configuration: {error}"))?;
        Ok(())
    }
}
