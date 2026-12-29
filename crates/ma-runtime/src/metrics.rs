// SPDX-License-Identifier: Apache-2.0

//! In-process Prometheus metrics registry.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use ma_store::PoolStats;
use ma_store::worker_launch::WorkerLaunchStats;

mod auth;
mod histogram;
mod pool;
mod transport;
mod worker_launch;

pub use auth::metrics_authorized;
use histogram::{Histogram, write_histogram};
use pool::write_pool_stats;
pub use transport::ConnectionGuard;
use transport::TransportMetrics;
use worker_launch::WorkerLaunchMetrics;

/// RAII guard for one in-flight HTTP request.
#[derive(Debug)]
pub struct InFlightGuard<'a> {
    metrics: &'a Metrics,
    active: bool,
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            self.metrics.in_flight.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

/// RAII guard for one active harness run.
#[derive(Debug)]
pub struct HarnessRunGuard<'a> {
    metrics: &'a Metrics,
    started: Instant,
    active: bool,
}

impl HarnessRunGuard<'_> {
    /// Records a completed run and releases the active gauge.
    pub fn finish(mut self) {
        self.active = false;
        self.metrics.harness_run_finished(self.started.elapsed());
    }
}

impl Drop for HarnessRunGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            self.metrics
                .harness_runs_active
                .fetch_sub(1, Ordering::Relaxed);
        }
    }
}

/// Process-wide HTTP, stream, and capacity metrics.
#[derive(Debug)]
pub struct Metrics {
    requests_total: AtomicU64,
    errors_total: AtomicU64,
    rate_limited_total: AtomicU64,
    sse_fanout_queries_total: AtomicU64,
    sse_fanout_frames_total: AtomicU64,
    events_appended_total: AtomicU64,
    harness_runs_total: AtomicU64,
    harness_interrupt_checks: AtomicU64,
    harness_interrupt_db_checks: AtomicU64,
    worker_polls_total: AtomicU64,
    worker_heartbeats_total: AtomicU64,
    in_flight: AtomicI64,
    transport: TransportMetrics,
    sse_streams_active: AtomicI64,
    harness_runs_active: AtomicI64,
    latency: Histogram,
    event_append_duration: Histogram,
    harness_run_duration: Histogram,
    worker_poll_duration: Histogram,
    worker_heartbeat_duration: Histogram,
    worker_launch: WorkerLaunchMetrics,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    /// Creates an empty metrics registry.
    #[must_use]
    pub fn new() -> Self {
        Self {
            requests_total: AtomicU64::new(0),
            errors_total: AtomicU64::new(0),
            rate_limited_total: AtomicU64::new(0),
            sse_fanout_queries_total: AtomicU64::new(0),
            sse_fanout_frames_total: AtomicU64::new(0),
            events_appended_total: AtomicU64::new(0),
            harness_runs_total: AtomicU64::new(0),
            harness_interrupt_checks: AtomicU64::new(0),
            harness_interrupt_db_checks: AtomicU64::new(0),
            worker_polls_total: AtomicU64::new(0),
            worker_heartbeats_total: AtomicU64::new(0),
            in_flight: AtomicI64::new(0),
            transport: TransportMetrics::default(),
            sse_streams_active: AtomicI64::new(0),
            harness_runs_active: AtomicI64::new(0),
            latency: Histogram::new(),
            event_append_duration: Histogram::new(),
            harness_run_duration: Histogram::new(),
            worker_poll_duration: Histogram::new(),
            worker_heartbeat_duration: Histogram::new(),
            worker_launch: WorkerLaunchMetrics::default(),
        }
    }

    /// Records one internal launcher API operation outcome.
    pub fn record_launcher_operation(&self, operation: &'static str, outcome: &'static str) {
        self.worker_launch
            .record_launcher_operation(operation, outcome);
    }

    /// Records one worker auto-launch extension route request outcome.
    pub fn record_worker_launch_request(&self, route: &'static str, outcome: &'static str) {
        self.worker_launch.record_request(route, outcome);
    }

    /// Records one worker launch admission outcome.
    pub fn record_worker_launch_admission(&self, outcome: &'static str) {
        self.worker_launch.record_admission(outcome);
    }

    /// Records one internal launcher claim outcome.
    pub fn record_worker_launch_claim(&self, outcome: &'static str) {
        self.worker_launch.record_claim(outcome);
    }

    /// Records one internal launcher report outcome for an event.
    pub fn record_worker_launch_report(&self, event: &'static str, outcome: &'static str) {
        self.worker_launch.record_report(event, outcome);
    }

    /// Records one launch worker credential endpoint action.
    pub fn record_worker_launch_credential(&self, action: &'static str) {
        self.worker_launch.record_credential(action);
    }

    /// Records one worker launch state transition observed from claim/report.
    pub fn record_worker_launch_transition(&self, from: &'static str, to: &'static str) {
        self.worker_launch.record_transition(from, to);
    }

    /// Records worker launches expired by the server-side presence sweep.
    pub fn record_worker_launch_presence_expired(&self, count: u64) {
        self.worker_launch.record_presence_expired(count);
    }

    /// Observes one computed worker crash-loop backoff delay in seconds.
    pub fn observe_worker_launch_backoff_seconds(&self, seconds: f64) {
        self.worker_launch.observe_backoff_seconds(seconds);
    }

    /// Records one completed HTTP request.
    pub fn record_request(&self, status: u16, duration: Duration) {
        self.requests_total.fetch_add(1, Ordering::Relaxed);
        if status >= 400 {
            self.errors_total.fetch_add(1, Ordering::Relaxed);
        }
        if status == 429 {
            self.rate_limited_total.fetch_add(1, Ordering::Relaxed);
        }
        self.latency.record(duration);
    }

    /// Tracks one in-flight request until the returned guard is dropped.
    pub fn track_in_flight(&self) -> InFlightGuard<'_> {
        self.in_flight.fetch_add(1, Ordering::Relaxed);
        InFlightGuard {
            metrics: self,
            active: true,
        }
    }

    /// Tracks one accepted listener connection until the returned guard is dropped.
    pub fn track_connection(&self) -> ConnectionGuard<'_> {
        self.transport.track_connection()
    }

    /// Records one accepted listener connection rejected by the connection cap.
    pub fn record_connection_rejected(&self) {
        self.transport.record_rejected();
    }

    /// Records one shared session fan-out database query.
    pub fn sse_fanout_query(&self) {
        self.sse_fanout_queries_total
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Records one canonical frame serialized for fan-out.
    pub fn sse_fanout_frame(&self) {
        self.sse_fanout_frames_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Marks one SSE stream as active.
    pub fn sse_started(&self) {
        self.sse_streams_active.fetch_add(1, Ordering::Relaxed);
    }

    /// Marks one SSE stream as finished.
    pub fn sse_finished(&self) {
        self.sse_streams_active.fetch_sub(1, Ordering::Relaxed);
    }

    /// Records one canonical event append batch and its latency.
    pub fn record_event_append(&self, events: u64, duration: Duration) {
        self.events_appended_total
            .fetch_add(events, Ordering::Relaxed);
        self.event_append_duration.record(duration);
    }

    /// Tracks one active harness run until finished or dropped.
    pub fn track_harness_run(&self) -> HarnessRunGuard<'_> {
        self.harness_runs_active.fetch_add(1, Ordering::Relaxed);
        HarnessRunGuard {
            metrics: self,
            started: Instant::now(),
            active: true,
        }
    }

    fn harness_run_finished(&self, duration: Duration) {
        self.harness_runs_total.fetch_add(1, Ordering::Relaxed);
        self.harness_runs_active.fetch_sub(1, Ordering::Relaxed);
        self.harness_run_duration.record(duration);
    }

    /// Records one harness interrupt check and whether it queried Postgres.
    pub fn record_interrupt_check(&self, queried_db: bool) {
        self.harness_interrupt_checks
            .fetch_add(1, Ordering::Relaxed);
        if queried_db {
            self.harness_interrupt_db_checks
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Records one worker work-queue poll claim latency.
    pub fn record_worker_poll(&self, duration: Duration) {
        self.worker_polls_total.fetch_add(1, Ordering::Relaxed);
        self.worker_poll_duration.record(duration);
    }

    /// Records one worker work-queue heartbeat latency.
    pub fn record_worker_heartbeat(&self, duration: Duration) {
        self.worker_heartbeats_total.fetch_add(1, Ordering::Relaxed);
        self.worker_heartbeat_duration.record(duration);
    }

    /// Renders the registry in Prometheus text exposition format.
    #[must_use]
    pub fn render_prometheus(&self) -> String {
        self.render_prometheus_with_pools(None, None)
    }

    /// Renders the registry, optionally including Postgres pool gauges.
    #[must_use]
    pub fn render_prometheus_with_pools(
        &self,
        primary_pool: Option<PoolStats>,
        lock_pool: Option<PoolStats>,
    ) -> String {
        self.render_prometheus_with_pools_and_isolation(primary_pool, lock_pool, None)
    }

    /// Renders the registry with Postgres pool gauges and the effective
    /// isolation profile observation.
    #[must_use]
    pub fn render_prometheus_with_pools_and_isolation(
        &self,
        primary_pool: Option<PoolStats>,
        lock_pool: Option<PoolStats>,
        isolation: Option<(&str, bool)>,
    ) -> String {
        self.render_prometheus_with_pools_isolation_and_launch(
            primary_pool,
            lock_pool,
            isolation,
            None,
        )
    }

    /// Renders the registry with Postgres pool gauges, the effective isolation
    /// profile observation, and optional worker-launch state gauges.
    #[must_use]
    pub fn render_prometheus_with_pools_isolation_and_launch(
        &self,
        primary_pool: Option<PoolStats>,
        lock_pool: Option<PoolStats>,
        isolation: Option<(&str, bool)>,
        launch_stats: Option<&WorkerLaunchStats>,
    ) -> String {
        let requests = self.requests_total.load(Ordering::Relaxed);
        let errors = self.errors_total.load(Ordering::Relaxed);
        let rate_limited = self.rate_limited_total.load(Ordering::Relaxed);
        let fanout_queries = self.sse_fanout_queries_total.load(Ordering::Relaxed);
        let fanout_frames = self.sse_fanout_frames_total.load(Ordering::Relaxed);
        let events_appended = self.events_appended_total.load(Ordering::Relaxed);
        let harness_runs = self.harness_runs_total.load(Ordering::Relaxed);
        let interrupt_checks = self.harness_interrupt_checks.load(Ordering::Relaxed);
        let interrupt_db_checks = self.harness_interrupt_db_checks.load(Ordering::Relaxed);
        let worker_polls = self.worker_polls_total.load(Ordering::Relaxed);
        let worker_heartbeats = self.worker_heartbeats_total.load(Ordering::Relaxed);
        let in_flight = self.in_flight.load(Ordering::Relaxed);
        let sse_active = self.sse_streams_active.load(Ordering::Relaxed);
        let harness_active = self.harness_runs_active.load(Ordering::Relaxed);
        let mut output = String::new();
        output.push_str(
            "# HELP runtide_http_requests_total Total HTTP requests through the API pipeline.\n\
             # TYPE runtide_http_requests_total counter\n",
        );
        let _ = writeln!(output, "runtide_http_requests_total {requests}");
        output.push_str(
            "# HELP runtide_http_errors_total Total HTTP requests with status >= 400.\n\
             # TYPE runtide_http_errors_total counter\n",
        );
        let _ = writeln!(output, "runtide_http_errors_total {errors}");
        output.push_str(
            "# HELP runtide_http_rate_limited_total Total HTTP requests rejected with 429.\n\
             # TYPE runtide_http_rate_limited_total counter\n",
        );
        let _ = writeln!(output, "runtide_http_rate_limited_total {rate_limited}");
        output.push_str(
            "# HELP runtide_sse_fanout_queries_total Shared session fan-out database queries.\n\
             # TYPE runtide_sse_fanout_queries_total counter\n",
        );
        let _ = writeln!(output, "runtide_sse_fanout_queries_total {fanout_queries}");
        output.push_str(
            "# HELP runtide_sse_fanout_frames_total Canonical SSE frames serialized once for fan-out.\n\
             # TYPE runtide_sse_fanout_frames_total counter\n",
        );
        let _ = writeln!(output, "runtide_sse_fanout_frames_total {fanout_frames}");
        output.push_str(
            "# HELP runtide_events_appended_total Total canonical session events appended.\n\
             # TYPE runtide_events_appended_total counter\n",
        );
        let _ = writeln!(output, "runtide_events_appended_total {events_appended}");
        output.push_str(
            "# HELP runtide_harness_runs_total Total claimed harness runs processed.\n\
             # TYPE runtide_harness_runs_total counter\n",
        );
        let _ = writeln!(output, "runtide_harness_runs_total {harness_runs}");
        output.push_str(
            "# HELP runtide_harness_interrupt_checks_total Total harness interrupt checks.\n\
             # TYPE runtide_harness_interrupt_checks_total counter\n",
        );
        let _ = writeln!(
            output,
            "runtide_harness_interrupt_checks_total {interrupt_checks}"
        );
        output.push_str(
            "# HELP runtide_harness_interrupt_db_checks_total Harness interrupt checks that queried Postgres.\n\
             # TYPE runtide_harness_interrupt_db_checks_total counter\n",
        );
        let _ = writeln!(
            output,
            "runtide_harness_interrupt_db_checks_total {interrupt_db_checks}"
        );
        output.push_str(
            "# HELP runtide_worker_polls_total Total worker work-queue poll claims.\n\
             # TYPE runtide_worker_polls_total counter\n",
        );
        let _ = writeln!(output, "runtide_worker_polls_total {worker_polls}");
        output.push_str(
            "# HELP runtide_worker_heartbeats_total Total worker work-queue heartbeats.\n\
             # TYPE runtide_worker_heartbeats_total counter\n",
        );
        let _ = writeln!(
            output,
            "runtide_worker_heartbeats_total {worker_heartbeats}"
        );
        output.push_str(
            "# HELP runtide_http_requests_in_flight Current in-flight HTTP requests.\n\
             # TYPE runtide_http_requests_in_flight gauge\n",
        );
        let _ = writeln!(output, "runtide_http_requests_in_flight {in_flight}");
        self.transport.render(&mut output);
        output.push_str(
            "# HELP runtide_sse_streams_active Current active SSE response streams.\n\
             # TYPE runtide_sse_streams_active gauge\n",
        );
        let _ = writeln!(output, "runtide_sse_streams_active {sse_active}");
        output.push_str(
            "# HELP runtide_harness_runs_active Current active harness runs.\n\
             # TYPE runtide_harness_runs_active gauge\n",
        );
        let _ = writeln!(output, "runtide_harness_runs_active {harness_active}");
        write_isolation_metrics(&mut output, isolation);
        if primary_pool.is_some() || lock_pool.is_some() {
            output.push_str(
                "# HELP runtide_db_pool_connections Postgres pool connections by pool and state.\n\
                 # TYPE runtide_db_pool_connections gauge\n",
            );
            if let Some(stats) = primary_pool {
                write_pool_stats(&mut output, "primary", &stats);
            }
            if let Some(stats) = lock_pool {
                write_pool_stats(&mut output, "lock", &stats);
            }
        }
        write_histogram(
            &mut output,
            "runtide_http_request_duration_seconds",
            "HTTP request latency in seconds.",
            &self.latency,
        );
        write_histogram(
            &mut output,
            "runtide_event_append_duration_seconds",
            "Canonical session event append latency in seconds.",
            &self.event_append_duration,
        );
        write_histogram(
            &mut output,
            "runtide_harness_run_duration_seconds",
            "Harness run processing latency in seconds.",
            &self.harness_run_duration,
        );
        write_histogram(
            &mut output,
            "runtide_worker_poll_duration_seconds",
            "Worker work-queue poll claim latency in seconds.",
            &self.worker_poll_duration,
        );
        write_histogram(
            &mut output,
            "runtide_worker_heartbeat_duration_seconds",
            "Worker work-queue heartbeat latency in seconds.",
            &self.worker_heartbeat_duration,
        );
        self.worker_launch.render(&mut output, launch_stats);
        output
    }
}

fn write_isolation_metrics(output: &mut String, isolation: Option<(&str, bool)>) {
    let Some((profile, matches_marker)) = isolation else {
        return;
    };
    let matches_marker = u8::from(matches_marker);
    output.push_str(
        "# HELP runtide_isolation_profile Effective deployment isolation profile (1 for the configured profile).\n\
         # TYPE runtide_isolation_profile gauge\n",
    );
    let _ = writeln!(
        output,
        "runtide_isolation_profile{{profile=\"{profile}\"}} 1"
    );
    output.push_str(
        "# HELP runtide_isolation_profile_matches_db_marker Whether the local isolation profile matches the database marker.\n\
         # TYPE runtide_isolation_profile_matches_db_marker gauge\n",
    );
    let _ = writeln!(
        output,
        "runtide_isolation_profile_matches_db_marker {matches_marker}"
    );
}

#[allow(clippy::disallowed_types)]
static GLOBAL_METRICS: std::sync::LazyLock<Metrics> = std::sync::LazyLock::new(Metrics::new);

/// Returns the process-wide metrics registry.
#[must_use]
pub fn global() -> &'static Metrics {
    &GLOBAL_METRICS
}

#[cfg(test)]
mod tests;
