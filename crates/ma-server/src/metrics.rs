// SPDX-License-Identifier: Apache-2.0

//! In-process Prometheus metrics registry.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use ma_store::PoolStats;

/// Latency histogram upper bounds in seconds.
const LATENCY_BUCKETS_SECONDS: [f64; 11] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// Monotonic counter histogram with fixed latency buckets.
#[derive(Debug)]
struct Histogram {
    sum_nanos: AtomicU64,
    count: AtomicU64,
    buckets: [AtomicU64; 11],
}

impl Histogram {
    fn new() -> Self {
        Self {
            sum_nanos: AtomicU64::new(0),
            count: AtomicU64::new(0),
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }

    fn record(&self, duration: Duration) {
        let nanos = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        self.sum_nanos.fetch_add(nanos, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
        let seconds = duration.as_secs_f64();
        if let Some(index) = LATENCY_BUCKETS_SECONDS
            .iter()
            .position(|bound| seconds <= *bound)
        {
            self.buckets[index].fetch_add(1, Ordering::Relaxed);
        }
    }
}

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
    sse_streams_active: AtomicI64,
    harness_runs_active: AtomicI64,
    latency: Histogram,
    event_append_duration: Histogram,
    harness_run_duration: Histogram,
    worker_poll_duration: Histogram,
    worker_heartbeat_duration: Histogram,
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
            sse_streams_active: AtomicI64::new(0),
            harness_runs_active: AtomicI64::new(0),
            latency: Histogram::new(),
            event_append_duration: Histogram::new(),
            harness_run_duration: Histogram::new(),
            worker_poll_duration: Histogram::new(),
            worker_heartbeat_duration: Histogram::new(),
        }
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
        if primary_pool.is_some() || lock_pool.is_some() {
            output.push_str(
                "# HELP runtide_db_pool_connections Postgres pool connections by pool and state.\n\
                 # TYPE runtide_db_pool_connections gauge\n",
            );
            if let Some(stats) = primary_pool {
                write_pool_stats(&mut output, "primary", stats);
            }
            if let Some(stats) = lock_pool {
                write_pool_stats(&mut output, "lock", stats);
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
        output
    }
}

fn write_pool_stats(output: &mut String, pool: &str, stats: PoolStats) {
    let _ = writeln!(
        output,
        "runtide_db_pool_connections{{pool=\"{pool}\",state=\"size\"}} {}",
        stats.size
    );
    let _ = writeln!(
        output,
        "runtide_db_pool_connections{{pool=\"{pool}\",state=\"idle\"}} {}",
        stats.idle
    );
    let _ = writeln!(
        output,
        "runtide_db_pool_connections{{pool=\"{pool}\",state=\"max\"}} {}",
        stats.max
    );
}

fn write_histogram(output: &mut String, name: &str, help: &str, histogram: &Histogram) {
    let _ = writeln!(output, "# HELP {name} {help}");
    let _ = writeln!(output, "# TYPE {name} histogram");
    let mut cumulative = 0u64;
    for (index, bound) in LATENCY_BUCKETS_SECONDS.iter().enumerate() {
        cumulative = cumulative.saturating_add(histogram.buckets[index].load(Ordering::Relaxed));
        let _ = writeln!(output, "{name}_bucket{{le=\"{bound}\"}} {cumulative}");
    }
    // Read the total after all buckets so concurrent records cannot make a
    // finite bucket exceed the +Inf total in the rendered snapshot.
    let count = histogram.count.load(Ordering::Relaxed).max(cumulative);
    let _ = writeln!(output, "{name}_bucket{{le=\"+Inf\"}} {count}");
    let sum_seconds = histogram.sum_nanos.load(Ordering::Relaxed) as f64 / 1_000_000_000.0;
    let _ = writeln!(output, "{name}_sum {sum_seconds:.6}");
    let _ = writeln!(output, "{name}_count {count}");
}

#[allow(clippy::disallowed_types)]
static GLOBAL_METRICS: std::sync::LazyLock<Metrics> = std::sync::LazyLock::new(Metrics::new);

/// Returns the process-wide metrics registry.
#[must_use]
pub fn global() -> &'static Metrics {
    &GLOBAL_METRICS
}

/// Returns whether a `/metrics` request is authorized for the optional token.
///
/// When `token` is `None` or empty, metrics are open. Otherwise the request
/// must present `Authorization: Bearer <token>`.
#[must_use]
pub fn metrics_authorized(authorization: Option<&str>, token: Option<&str>) -> bool {
    let Some(token) = token.filter(|value| !value.trim().is_empty()) else {
        return true;
    };
    let Some(authorization) = authorization else {
        return false;
    };
    let Some(provided) = authorization
        .strip_prefix("Bearer ")
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return false;
    };
    constant_time_eq(token.as_bytes(), provided.as_bytes())
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (left, right) in left.iter().zip(right) {
        difference |= left ^ right;
    }
    difference == 0
}

#[cfg(test)]
mod tests;
