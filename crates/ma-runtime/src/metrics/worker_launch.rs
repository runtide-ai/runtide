// SPDX-License-Identifier: Apache-2.0

//! Environment worker-launch and internal launcher API metrics.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};

use ma_store::worker_launch::WorkerLaunchStats;

const BACKOFF_BUCKETS_SECONDS: [f64; 11] = [
    1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 512.0, 1024.0,
];

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

#[derive(Debug, Default)]
struct BackoffState {
    count: u64,
    sum_seconds: f64,
    buckets: [u64; 11],
}

#[derive(Debug, Default)]
struct BackoffHistogram {
    state: Mutex<BackoffState>,
}

impl BackoffHistogram {
    fn observe(&self, seconds: f64) {
        if !seconds.is_finite() || seconds < 0.0 {
            return;
        }
        let mut state = lock(&self.state);
        state.count += 1;
        state.sum_seconds += seconds;
        if let Some(index) = BACKOFF_BUCKETS_SECONDS
            .iter()
            .position(|bound| seconds <= *bound)
        {
            state.buckets[index] += 1;
        }
    }

    fn render(&self, output: &mut String) {
        output.push_str(
            "# HELP runtide_worker_launch_backoff_seconds Computed crash-loop backoff delays in seconds.\n\
             # TYPE runtide_worker_launch_backoff_seconds histogram\n",
        );
        let state = lock(&self.state);
        let mut cumulative = 0_u64;
        for (index, bound) in BACKOFF_BUCKETS_SECONDS.iter().enumerate() {
            cumulative = cumulative.saturating_add(state.buckets[index]);
            let _ = writeln!(
                output,
                "runtide_worker_launch_backoff_seconds_bucket{{le=\"{bound}\"}} {cumulative}"
            );
        }
        let count = state.count.max(cumulative);
        let _ = writeln!(
            output,
            "runtide_worker_launch_backoff_seconds_bucket{{le=\"+Inf\"}} {count}"
        );
        let _ = writeln!(
            output,
            "runtide_worker_launch_backoff_seconds_sum {:.6}",
            state.sum_seconds
        );
        let _ = writeln!(
            output,
            "runtide_worker_launch_backoff_seconds_count {count}"
        );
    }
}

#[derive(Debug, Default)]
struct LabeledCounters {
    counts: Mutex<BTreeMap<(&'static str, &'static str), u64>>,
}

impl LabeledCounters {
    fn increment(&self, first: &'static str, second: &'static str) {
        let mut counts = lock(&self.counts);
        *counts.entry((first, second)).or_insert(0) += 1;
    }

    fn render(&self, output: &mut String, name: &str, help: &str, labels: &[&str]) {
        let _ = writeln!(output, "# HELP {name} {help}");
        let _ = writeln!(output, "# TYPE {name} counter");
        let counts = lock(&self.counts);
        for ((first, second), value) in counts.iter() {
            match labels {
                [label] => {
                    let _ = writeln!(output, "{name}{{{label}=\"{first}\"}} {value}");
                }
                [first_label, second_label] => {
                    let _ = writeln!(
                        output,
                        "{name}{{{first_label}=\"{first}\",{second_label}=\"{second}\"}} {value}"
                    );
                }
                _ => {}
            }
        }
    }
}

/// Labeled counters and state gauges for worker launch and the internal launcher API.
#[derive(Debug, Default)]
pub(super) struct WorkerLaunchMetrics {
    launcher_operations: LabeledCounters,
    requests: LabeledCounters,
    admission: LabeledCounters,
    claims: LabeledCounters,
    reports: LabeledCounters,
    credentials: LabeledCounters,
    transitions: LabeledCounters,
    presence_expired: AtomicU64,
    backoff: BackoffHistogram,
}

impl WorkerLaunchMetrics {
    pub(super) fn record_launcher_operation(&self, operation: &'static str, outcome: &'static str) {
        self.launcher_operations.increment(operation, outcome);
    }

    pub(super) fn record_request(&self, route: &'static str, outcome: &'static str) {
        self.requests.increment(route, outcome);
    }

    pub(super) fn record_admission(&self, outcome: &'static str) {
        self.admission.increment(outcome, "");
    }

    pub(super) fn record_claim(&self, outcome: &'static str) {
        self.claims.increment(outcome, "");
    }

    pub(super) fn record_report(&self, event: &'static str, outcome: &'static str) {
        self.reports.increment(event, outcome);
    }

    pub(super) fn record_credential(&self, action: &'static str) {
        self.credentials.increment(action, "");
    }

    pub(super) fn record_transition(&self, from: &'static str, to: &'static str) {
        self.transitions.increment(from, to);
    }

    pub(super) fn record_presence_expired(&self, count: u64) {
        self.presence_expired.fetch_add(count, Ordering::Relaxed);
    }

    pub(super) fn observe_backoff_seconds(&self, seconds: f64) {
        self.backoff.observe(seconds);
    }

    pub(super) fn render(&self, output: &mut String, stats: Option<&WorkerLaunchStats>) {
        self.launcher_operations.render(
            output,
            "runtide_launcher_operations_total",
            "Internal launcher API operations by operation and outcome.",
            &["operation", "outcome"],
        );
        self.requests.render(
            output,
            "runtide_worker_launch_requests_total",
            "Environment worker auto-launch extension requests by route and outcome.",
            &["route", "outcome"],
        );
        self.admission.render(
            output,
            "runtide_worker_launch_admission_total",
            "Worker launch admission outcomes.",
            &["outcome"],
        );
        self.claims.render(
            output,
            "runtide_worker_launch_claims_total",
            "Internal launcher claim outcomes.",
            &["outcome"],
        );
        self.reports.render(
            output,
            "runtide_worker_launch_report_total",
            "Internal launcher report outcomes by event.",
            &["event", "outcome"],
        );
        self.credentials.render(
            output,
            "runtide_worker_launch_credentials_total",
            "Launch worker credential endpoint actions.",
            &["action"],
        );
        self.transitions.render(
            output,
            "runtide_worker_launch_transitions_total",
            "Worker launch state transitions observed from claim and report paths.",
            &["from", "to"],
        );
        output.push_str(
            "# HELP runtide_worker_launch_presence_expired_total Stale online worker launches expired by the presence sweep.\n\
             # TYPE runtide_worker_launch_presence_expired_total counter\n",
        );
        let _ = writeln!(
            output,
            "runtide_worker_launch_presence_expired_total {}",
            self.presence_expired.load(Ordering::Relaxed)
        );
        self.backoff.render(output);
        render_state_gauges(output, stats);
    }
}

fn render_state_gauges(output: &mut String, stats: Option<&WorkerLaunchStats>) {
    let Some(stats) = stats else {
        return;
    };
    output.push_str(
        "# HELP runtide_worker_launch_active Launch rows in requested, provisioning, or online.\n\
         # TYPE runtide_worker_launch_active gauge\n",
    );
    let _ = writeln!(
        output,
        "runtide_worker_launch_active {}",
        stats.counts.active()
    );
    output.push_str(
        "# HELP runtide_worker_launch_state Launch rows by lifecycle state.\n\
         # TYPE runtide_worker_launch_state gauge\n",
    );
    let states = [
        ("requested", stats.counts.requested),
        ("provisioning", stats.counts.provisioning),
        ("online", stats.counts.online),
        ("failed", stats.counts.failed),
        ("stopped", stats.counts.stopped),
    ];
    for (state, count) in states {
        let _ = writeln!(
            output,
            "runtide_worker_launch_state{{state=\"{state}\"}} {count}"
        );
    }
    output.push_str(
        "# HELP runtide_worker_launch_stuck Launches stuck in requested or pending cleanup past the lease TTL.\n\
         # TYPE runtide_worker_launch_stuck gauge\n",
    );
    let _ = writeln!(
        output,
        "runtide_worker_launch_stuck{{kind=\"requested\"}} {}",
        stats.stuck_requested
    );
    let _ = writeln!(
        output,
        "runtide_worker_launch_stuck{{kind=\"cleanup\"}} {}",
        stats.stuck_cleanup
    );
}
