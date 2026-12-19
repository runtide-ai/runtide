// SPDX-License-Identifier: Apache-2.0

//! Container runtime availability seam for session containers (ADR 0040).
//!
//! The production probe talks to the local Docker daemon through `bollard`. Tests substitute the
//! [`ContainerRuntimeProbe`] trait with Docker-available and Docker-unavailable fixtures so
//! admission and lifecycle decisions run without a daemon.

use std::time::Duration;

use async_trait::async_trait;
use bollard::Docker;

/// Timeout for the one-shot local Docker daemon reachability probe.
pub(crate) const DOCKER_PROBE_TIMEOUT: Duration = Duration::from_secs(3);

/// Availability of the container runtime backing session sandboxes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContainerRuntimeAvailability {
    /// The runtime daemon answered its probe and can accept container operations.
    Available,
    /// The runtime is unreachable or failed its probe; callers must fail closed.
    Unavailable(ContainerRuntimeUnavailableReason),
}

impl ContainerRuntimeAvailability {
    /// Whether the runtime is ready for session container admission.
    #[must_use]
    pub const fn is_available(self) -> bool {
        matches!(self, Self::Available)
    }
}

/// Reason a container runtime probe failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContainerRuntimeUnavailableReason {
    /// The local runtime socket could not be opened.
    SocketUnavailable,
    /// The daemon connection failed.
    ConnectionFailed,
    /// The daemon did not answer before the probe timeout.
    TimedOut,
}

/// Probes whether the container runtime is usable without exposing daemon internals.
#[async_trait]
pub trait ContainerRuntimeProbe: Send + Sync {
    /// Runs a bounded availability probe.
    async fn probe(&self) -> ContainerRuntimeAvailability;
}

/// Production probe for the local Docker daemon.
#[derive(Debug, Clone)]
pub struct DockerRuntimeProbe {
    timeout: Duration,
}

impl Default for DockerRuntimeProbe {
    fn default() -> Self {
        Self::new(DOCKER_PROBE_TIMEOUT)
    }
}

impl DockerRuntimeProbe {
    /// Creates a Docker daemon probe with the given timeout.
    #[must_use]
    pub fn new(timeout: Duration) -> Self {
        Self { timeout }
    }
}

#[async_trait]
impl ContainerRuntimeProbe for DockerRuntimeProbe {
    async fn probe(&self) -> ContainerRuntimeAvailability {
        match connect_local_docker(self.timeout).await {
            Ok(_) => ContainerRuntimeAvailability::Available,
            Err(reason) => ContainerRuntimeAvailability::Unavailable(reason),
        }
    }
}

/// Connects to the local Docker daemon and verifies it answers a ping within `timeout`.
pub(crate) async fn connect_local_docker(
    timeout: Duration,
) -> Result<Docker, ContainerRuntimeUnavailableReason> {
    let docker = Docker::connect_with_local_defaults()
        .map_err(|_| ContainerRuntimeUnavailableReason::SocketUnavailable)?;
    match tokio::time::timeout(timeout, docker.ping()).await {
        Ok(Ok(_)) => Ok(docker),
        Ok(Err(_)) => Err(ContainerRuntimeUnavailableReason::ConnectionFailed),
        Err(_) => Err(ContainerRuntimeUnavailableReason::TimedOut),
    }
}
