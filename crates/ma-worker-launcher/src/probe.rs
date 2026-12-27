// SPDX-License-Identifier: Apache-2.0

//! Lightweight HTTP/1.1 liveness and metrics listener for the launcher.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use ma_probe::{ProbeHandler, ProbeResponse};
use thiserror::Error;

use crate::metrics::LauncherMetrics;

pub use ma_probe::ProbeHandle;

/// Errors returned when the launcher probe listener cannot start.
#[derive(Debug, Error)]
pub enum ProbeError {
    /// The configured probe address could not be bound.
    #[error("cannot bind launcher probe listener on {addr}: {source}")]
    Bind {
        /// Address that failed to bind.
        addr: SocketAddr,
        /// Underlying bind error.
        #[source]
        source: std::io::Error,
    },
}

impl From<ma_probe::ProbeError> for ProbeError {
    fn from(error: ma_probe::ProbeError) -> Self {
        match error {
            ma_probe::ProbeError::Bind { addr, source } => Self::Bind { addr, source },
        }
    }
}

/// Shared state exposed by the launcher probe listener.
#[derive(Debug, Clone)]
pub struct ProbeState {
    /// Launcher metrics registry.
    pub metrics: Arc<LauncherMetrics>,
    /// Whether the reconcile loop is currently scheduling.
    pub scheduling: Arc<AtomicBool>,
}

impl ProbeState {
    /// Creates probe state from shared metrics and scheduling flag.
    #[must_use]
    pub fn new(metrics: Arc<LauncherMetrics>, scheduling: Arc<AtomicBool>) -> Self {
        Self {
            metrics,
            scheduling,
        }
    }
}

impl ProbeHandler for ProbeState {
    fn respond(&self, path: &str) -> ProbeResponse {
        match path {
            "/healthz" => {
                if self.scheduling.load(Ordering::Relaxed) {
                    ProbeResponse::ok("ok\n")
                } else {
                    ProbeResponse::service_unavailable("not scheduling\n")
                }
            }
            "/metrics" => ProbeResponse::metrics(self.metrics.render()),
            _ => ProbeResponse::not_found(),
        }
    }
}

/// Starts the probe listener when an address is configured.
pub async fn start_probe(
    addr: Option<SocketAddr>,
    state: ProbeState,
) -> Result<Option<ProbeHandle>, ProbeError> {
    let Some(addr) = addr else {
        return Ok(None);
    };
    Ok(Some(ma_probe::start_probe(addr, "launcher", state).await?))
}
