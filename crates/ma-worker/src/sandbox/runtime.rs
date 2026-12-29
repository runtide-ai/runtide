// SPDX-License-Identifier: Apache-2.0

//! Container runtime availability types and the local Docker probe for session containers
//! (ADR 0040).

use std::time::Duration;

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
