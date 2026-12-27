// SPDX-License-Identifier: Apache-2.0

//! Lightweight HTTP/1.1 probe and metrics listener for the worker process.

use std::net::SocketAddr;
use std::sync::Arc;

use ma_probe::{ProbeHandler, ProbeResponse};
use thiserror::Error;
use tokio::sync::watch;

use crate::config::{ConfigError, WorkerConfig};
use crate::worker::WorkerRuntimeMetrics;

const ENV_WORKER_PROBE_ADDR: &str = "MA_WORKER_PROBE_ADDR";

pub use ma_probe::ProbeHandle;

/// Errors returned when the worker probe listener cannot start or serve.
#[derive(Debug, Error)]
pub enum ProbeError {
    /// The configured probe address could not be bound.
    #[error(
        "cannot bind worker probe listener on {addr}: {source}; set {ENV_WORKER_PROBE_ADDR} to an available address such as 0.0.0.0:9090 or unset it to disable the probe listener"
    )]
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

/// Parses `MA_WORKER_PROBE_ADDR`; an empty value disables the listener.
pub(crate) fn parse_probe_addr(raw: &str) -> Result<Option<SocketAddr>, ConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let addr = trimmed.parse::<SocketAddr>().map_err(|_| {
        ConfigError::Invalid(format!(
            "invalid {ENV_WORKER_PROBE_ADDR} value {trimmed:?}: expected a socket address such as 0.0.0.0:9090"
        ))
    })?;
    if addr.port() == 0 {
        return Err(ConfigError::Invalid(format!(
            "invalid {ENV_WORKER_PROBE_ADDR} value {trimmed:?}: port 0 is not allowed"
        )));
    }
    Ok(Some(addr))
}

/// Metadata and metric values exposed by the worker probe listener.
#[derive(Debug, Clone)]
pub struct WorkerProbe {
    worker_id: String,
    environment_id: String,
    concurrency: usize,
    max_attachments: usize,
    metrics: Arc<WorkerRuntimeMetrics>,
}

impl WorkerProbe {
    /// Builds probe metadata from validated worker configuration with fresh runtime metrics.
    #[must_use]
    pub fn new(config: &WorkerConfig) -> Self {
        Self::with_metrics(config, Arc::new(WorkerRuntimeMetrics::default()))
    }

    /// Builds probe metadata bound to the worker process runtime metrics.
    #[must_use]
    pub fn with_metrics(config: &WorkerConfig, metrics: Arc<WorkerRuntimeMetrics>) -> Self {
        let max_attachments = config
            .effective_max_attachments()
            .unwrap_or_else(|_| 8.max(config.concurrency.max(1)));
        Self {
            worker_id: config.worker_id.clone(),
            environment_id: config.environment_id.clone(),
            concurrency: config.concurrency,
            max_attachments,
            metrics,
        }
    }

    /// Renders the Prometheus text exposition.
    #[must_use]
    pub fn render_metrics(&self, active: bool) -> String {
        let active_value = u8::from(active);
        let metrics = &self.metrics;
        format!(
            "# HELP runtide_worker_up Whether the worker probe listener is serving.\n\
             # TYPE runtide_worker_up gauge\n\
             runtide_worker_up 1\n\
             # HELP runtide_worker_active Whether the worker is accepting and processing work (0 while shutting down).\n\
             # TYPE runtide_worker_active gauge\n\
             runtide_worker_active {active_value}\n\
             # HELP runtide_worker_concurrency Configured concurrent sandbox execution units.\n\
             # TYPE runtide_worker_concurrency gauge\n\
             runtide_worker_concurrency {}\n\
             # HELP runtide_worker_max_attachments Effective live attachment cap including poll reservations.\n\
             # TYPE runtide_worker_max_attachments gauge\n\
             runtide_worker_max_attachments {}\n\
             # HELP runtide_worker_info Worker identity metadata.\n\
             # TYPE runtide_worker_info gauge\n\
             runtide_worker_info{{worker_id=\"{}\",environment_id=\"{}\"}} 1\n\
             # HELP runtide_worker_attachments Live attachments including stopping and cleanup-failed entries.\n\
             # TYPE runtide_worker_attachments gauge\n\
             runtide_worker_attachments {}\n\
             # HELP runtide_worker_attachment_reservations In-flight poll attachment-capacity reservations.\n\
             # TYPE runtide_worker_attachment_reservations gauge\n\
             runtide_worker_attachment_reservations {}\n\
             # HELP runtide_worker_initial_admission_waiting Claimed attachments waiting for initial admission permit.\n\
             # TYPE runtide_worker_initial_admission_waiting gauge\n\
             runtide_worker_initial_admission_waiting {}\n\
             # HELP runtide_worker_executing_units Execution units holding a permit.\n\
             # TYPE runtide_worker_executing_units gauge\n\
             runtide_worker_executing_units {}\n\
             # HELP runtide_worker_parked_attachments Parked attachments holding no execution permit.\n\
             # TYPE runtide_worker_parked_attachments gauge\n\
             runtide_worker_parked_attachments {}\n\
             # HELP runtide_worker_waiting_permit_attachments Attachments waiting for a FIFO execution permit.\n\
             # TYPE runtide_worker_waiting_permit_attachments gauge\n\
             runtide_worker_waiting_permit_attachments {}\n\
             # HELP runtide_worker_cleanup_failed_attachments Attachments retaining capacity in CleanupFailed.\n\
             # TYPE runtide_worker_cleanup_failed_attachments gauge\n\
             runtide_worker_cleanup_failed_attachments {}\n\
             # HELP runtide_worker_stopping_attachments Attachments stopping or cleaning up.\n\
             # TYPE runtide_worker_stopping_attachments gauge\n\
             runtide_worker_stopping_attachments {}\n\
             # HELP runtide_worker_execution_permit_limit Configured execution permit pool size.\n\
             # TYPE runtide_worker_execution_permit_limit gauge\n\
             runtide_worker_execution_permit_limit {}\n\
             # HELP runtide_worker_execution_permits_in_use Acquired execution permits.\n\
             # TYPE runtide_worker_execution_permits_in_use gauge\n\
             runtide_worker_execution_permits_in_use {}\n\
             # HELP runtide_worker_execution_queue_depth Execution requests queued for a permit.\n\
             # TYPE runtide_worker_execution_queue_depth gauge\n\
             runtide_worker_execution_queue_depth {}\n\
             # HELP runtide_worker_permit_wait_seconds_total Total execution permit wait time.\n\
             # TYPE runtide_worker_permit_wait_seconds_total counter\n\
             runtide_worker_permit_wait_seconds_total {:.6}\n\
             # HELP runtide_worker_permit_wait_count Total execution permit acquisitions.\n\
             # TYPE runtide_worker_permit_wait_count counter\n\
             runtide_worker_permit_wait_count {}\n\
             # HELP runtide_worker_permit_hold_seconds_total Total execution permit hold time.\n\
             # TYPE runtide_worker_permit_hold_seconds_total counter\n\
             runtide_worker_permit_hold_seconds_total {:.6}\n\
             # HELP runtide_worker_permit_hold_count Total execution permit releases.\n\
             # TYPE runtide_worker_permit_hold_count counter\n\
             runtide_worker_permit_hold_count {}\n\
             # HELP runtide_worker_reaper_reports_total Provider idle-reaper reports received.\n\
             # TYPE runtide_worker_reaper_reports_total counter\n\
             runtide_worker_reaper_reports_total {}\n\
             # HELP runtide_worker_reaper_matched_total Reaper reports matched to a live attachment.\n\
             # TYPE runtide_worker_reaper_matched_total counter\n\
             runtide_worker_reaper_matched_total {}\n\
             # HELP runtide_worker_reaper_ignored_total Reaper reports ignored as unmatched, stale, replaced, or inactive.\n\
             # TYPE runtide_worker_reaper_ignored_total counter\n\
             runtide_worker_reaper_ignored_total {}\n\
             # HELP runtide_worker_reaper_ignored_unmatched_total Reaper reports ignored with no matching attachment.\n\
             # TYPE runtide_worker_reaper_ignored_unmatched_total counter\n\
             runtide_worker_reaper_ignored_unmatched_total {}\n\
             # HELP runtide_worker_reaper_ignored_stale_total Reaper reports ignored for a stale claim generation.\n\
             # TYPE runtide_worker_reaper_ignored_stale_total counter\n\
             runtide_worker_reaper_ignored_stale_total {}\n\
             # HELP runtide_worker_reaper_ignored_replaced_total Reaper reports ignored for a replaced instance identity.\n\
             # TYPE runtide_worker_reaper_ignored_replaced_total counter\n\
             runtide_worker_reaper_ignored_replaced_total {}\n\
             # HELP runtide_worker_reaper_ignored_inactive_total Reaper reports ignored for a stopping or lost attachment.\n\
             # TYPE runtide_worker_reaper_ignored_inactive_total counter\n\
             runtide_worker_reaper_ignored_inactive_total {}\n\
             # HELP runtide_worker_cleanup_failures_total Attachment cleanup failures including retries.\n\
             # TYPE runtide_worker_cleanup_failures_total counter\n\
             runtide_worker_cleanup_failures_total {}\n\
             # HELP runtide_worker_lease_losses_total Lease losses observed.\n\
             # TYPE runtide_worker_lease_losses_total counter\n\
             runtide_worker_lease_losses_total {}\n\
             # HELP runtide_worker_admission_successes_total Successful initial admission or re-admission hydration passes.\n\
             # TYPE runtide_worker_admission_successes_total counter\n\
             runtide_worker_admission_successes_total {}\n\
             # HELP runtide_worker_admission_failures_total Failed admission or rehydration passes.\n\
             # TYPE runtide_worker_admission_failures_total counter\n\
             runtide_worker_admission_failures_total {}\n\
             # HELP runtide_worker_execution_units_total Execution units started.\n\
             # TYPE runtide_worker_execution_units_total counter\n\
             runtide_worker_execution_units_total {}\n\
             # HELP runtide_worker_canonical_backpressure_total Canonical SSE inbox backpressure events.\n\
             # TYPE runtide_worker_canonical_backpressure_total counter\n\
             runtide_worker_canonical_backpressure_total {}\n",
            self.concurrency,
            self.max_attachments,
            escape_label_value(&self.worker_id),
            escape_label_value(&self.environment_id),
            metrics.attachments(),
            metrics.reservations(),
            metrics.initial_admission_waiting(),
            metrics.executing_units(),
            metrics.parked_attachments(),
            metrics.waiting_permit_attachments(),
            metrics.cleanup_failed_attachments(),
            metrics.stopping_attachments(),
            self.concurrency,
            metrics.permits_in_use(),
            metrics.queue_depth(),
            metrics.permit_wait_nanos() as f64 / 1_000_000_000.0,
            metrics.permit_wait_count(),
            metrics.permit_hold_nanos() as f64 / 1_000_000_000.0,
            metrics.permit_hold_count(),
            metrics.reaper_reports(),
            metrics.reaper_matched(),
            metrics.reaper_ignored(),
            metrics.reaper_ignored_unmatched_count(),
            metrics.reaper_ignored_stale_count(),
            metrics.reaper_ignored_replaced_count(),
            metrics.reaper_ignored_inactive_count(),
            metrics.cleanup_failures(),
            metrics.lease_losses(),
            metrics.admission_successes(),
            metrics.admission_failures(),
            metrics.execution_units_total(),
            metrics.canonical_backpressure_events(),
        )
    }
}

fn escape_label_value(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            other => escaped.push(other),
        }
    }
    escaped
}

/// Starts the probe listener when `MA_WORKER_PROBE_ADDR` is configured.
pub async fn start_probe(
    config: &WorkerConfig,
    shutdown: watch::Receiver<bool>,
) -> Result<Option<ProbeHandle>, ProbeError> {
    start_probe_with_metrics(config, shutdown, Arc::new(WorkerRuntimeMetrics::default())).await
}

/// Starts the probe listener bound to the worker process runtime metrics.
pub async fn start_probe_with_metrics(
    config: &WorkerConfig,
    shutdown: watch::Receiver<bool>,
    metrics: Arc<WorkerRuntimeMetrics>,
) -> Result<Option<ProbeHandle>, ProbeError> {
    let Some(addr) = config.probe_addr else {
        return Ok(None);
    };
    let handler = WorkerProbeHandler {
        probe: Arc::new(WorkerProbe::with_metrics(config, metrics)),
        shutdown,
    };
    Ok(Some(ma_probe::start_probe(addr, "worker", handler).await?))
}

#[derive(Debug)]
struct WorkerProbeHandler {
    probe: Arc<WorkerProbe>,
    shutdown: watch::Receiver<bool>,
}

impl ProbeHandler for WorkerProbeHandler {
    fn respond(&self, path: &str) -> ProbeResponse {
        let shutting_down = *self.shutdown.borrow();
        match path {
            "/healthz" => ProbeResponse::ok("ok\n"),
            "/readyz" if shutting_down => ProbeResponse::service_unavailable("shutting down\n"),
            "/readyz" => ProbeResponse::ok("ready\n"),
            "/metrics" => ProbeResponse::metrics(self.probe.render_metrics(!shutting_down)),
            _ => ProbeResponse::not_found(),
        }
    }
}

mod tests;
