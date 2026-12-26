// SPDX-License-Identifier: Apache-2.0

//! Launcher Prometheus metrics.

use std::collections::BTreeMap;
use std::sync::Mutex;

const HISTOGRAM_BUCKETS: [f64; 10] = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0];
const MANAGED_STATES: [&str; 3] = ["backoff", "running", "adopted"];

#[derive(Debug, Default)]
struct Histogram {
    buckets: [u64; 10],
    sum: f64,
    count: u64,
}

impl Histogram {
    fn observe(&mut self, value: f64) {
        let value = if value.is_finite() && value >= 0.0 {
            value
        } else {
            0.0
        };
        for (index, bound) in HISTOGRAM_BUCKETS.iter().enumerate() {
            if value <= *bound {
                self.buckets[index] += 1;
            }
        }
        self.sum += value;
        self.count += 1;
    }
}

#[derive(Debug, Default)]
struct Inner {
    reconciles: BTreeMap<String, u64>,
    claims: BTreeMap<String, u64>,
    managed: BTreeMap<String, usize>,
    starts: BTreeMap<(String, String), u64>,
    reports: BTreeMap<(String, String), u64>,
    reaped: BTreeMap<String, u64>,
    durations: BTreeMap<String, Histogram>,
}

/// Launcher observability metric registry.
#[derive(Debug, Default)]
pub struct LauncherMetrics {
    inner: Mutex<Inner>,
}

fn lock_inner(inner: &Mutex<Inner>) -> std::sync::MutexGuard<'_, Inner> {
    inner
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn escape_label(value: &str) -> String {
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

fn increment(map: &mut BTreeMap<String, u64>, key: &str) {
    *map.entry(key.to_owned()).or_default() += 1;
}

impl LauncherMetrics {
    /// Creates an empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Counts one reconcile pass by outcome (`ok` or `error`).
    pub fn record_reconcile(&self, outcome: &str) {
        increment(&mut lock_inner(&self.inner).reconciles, outcome);
    }

    /// Counts one claim request by outcome (`claimed`, `empty`, `error`).
    pub fn record_claim(&self, outcome: &str) {
        increment(&mut lock_inner(&self.inner).claims, outcome);
    }

    /// Replaces the managed-launch gauge counts by phase.
    pub fn set_managed(&self, counts: &[(&str, usize)]) {
        let mut inner = lock_inner(&self.inner);
        inner.managed.clear();
        for state in MANAGED_STATES {
            let value = counts
                .iter()
                .find(|(name, _)| *name == state)
                .map_or(0, |(_, value)| *value);
            inner.managed.insert(state.to_owned(), value);
        }
        for (name, value) in counts {
            inner.managed.entry((*name).to_owned()).or_insert(*value);
        }
    }

    /// Counts one provider start attempt by profile and outcome (`ok` or `error`).
    pub fn record_start(&self, profile: &str, outcome: &str) {
        let mut inner = lock_inner(&self.inner);
        *inner
            .starts
            .entry((profile.to_owned(), outcome.to_owned()))
            .or_default() += 1;
    }

    /// Counts one report by event and outcome (`ok`, an API error code, or `error`).
    pub fn record_report(&self, event: &str, outcome: &str) {
        let mut inner = lock_inner(&self.inner);
        *inner
            .reports
            .entry((event.to_owned(), outcome.to_owned()))
            .or_default() += 1;
    }

    /// Counts one reaped provider resource by reason (`terminal`, `orphan`, or `error`).
    pub fn record_reaped(&self, reason: &str) {
        increment(&mut lock_inner(&self.inner).reaped, reason);
    }

    /// Observes one internal client request duration in seconds by operation.
    pub fn observe_request_duration(&self, operation: &str, seconds: f64) {
        let mut inner = lock_inner(&self.inner);
        inner
            .durations
            .entry(operation.to_owned())
            .or_default()
            .observe(seconds);
    }

    /// Renders Prometheus text exposition.
    #[must_use]
    pub fn render(&self) -> String {
        let inner = lock_inner(&self.inner);
        let mut output = String::new();

        output.push_str(
            "# HELP runtide_launcher_reconciles_total Reconcile loop passes.\n\
             # TYPE runtide_launcher_reconciles_total counter\n",
        );
        for (outcome, value) in &inner.reconciles {
            output.push_str(&format!(
                "runtide_launcher_reconciles_total{{outcome=\"{}\"}} {value}\n",
                escape_label(outcome)
            ));
        }

        output.push_str(
            "# HELP runtide_launcher_claims_total Claim requests by outcome.\n\
             # TYPE runtide_launcher_claims_total counter\n",
        );
        for (outcome, value) in &inner.claims {
            output.push_str(&format!(
                "runtide_launcher_claims_total{{outcome=\"{}\"}} {value}\n",
                escape_label(outcome)
            ));
        }

        output.push_str(
            "# HELP runtide_launcher_managed_launches Locally managed launches by phase.\n\
             # TYPE runtide_launcher_managed_launches gauge\n",
        );
        for (state, value) in &inner.managed {
            output.push_str(&format!(
                "runtide_launcher_managed_launches{{state=\"{}\"}} {value}\n",
                escape_label(state)
            ));
        }

        output.push_str(
            "# HELP runtide_launcher_starts_total Provider start attempts.\n\
             # TYPE runtide_launcher_starts_total counter\n",
        );
        for ((profile, outcome), value) in &inner.starts {
            output.push_str(&format!(
                "runtide_launcher_starts_total{{profile=\"{}\",outcome=\"{}\"}} {value}\n",
                escape_label(profile),
                escape_label(outcome)
            ));
        }

        output.push_str(
            "# HELP runtide_launcher_reports_total Report submissions.\n\
             # TYPE runtide_launcher_reports_total counter\n",
        );
        for ((event, outcome), value) in &inner.reports {
            output.push_str(&format!(
                "runtide_launcher_reports_total{{event=\"{}\",outcome=\"{}\"}} {value}\n",
                escape_label(event),
                escape_label(outcome)
            ));
        }

        output.push_str(
            "# HELP runtide_launcher_reaped_total Reaped provider resources.\n\
             # TYPE runtide_launcher_reaped_total counter\n",
        );
        for (reason, value) in &inner.reaped {
            output.push_str(&format!(
                "runtide_launcher_reaped_total{{reason=\"{}\"}} {value}\n",
                escape_label(reason)
            ));
        }

        output.push_str(
            "# HELP runtide_launcher_request_duration_seconds Internal client request latency.\n\
             # TYPE runtide_launcher_request_duration_seconds histogram\n",
        );
        for (operation, histogram) in &inner.durations {
            let operation = escape_label(operation);
            for (index, bound) in HISTOGRAM_BUCKETS.iter().enumerate() {
                output.push_str(&format!(
                    "runtide_launcher_request_duration_seconds_bucket{{operation=\"{operation}\",le=\"{bound}\"}} {}\n",
                    histogram.buckets[index]
                ));
            }
            output.push_str(&format!(
                "runtide_launcher_request_duration_seconds_bucket{{operation=\"{operation}\",le=\"+Inf\"}} {}\n",
                histogram.count
            ));
            output.push_str(&format!(
                "runtide_launcher_request_duration_seconds_sum{{operation=\"{operation}\"}} {}\n",
                histogram.sum
            ));
            output.push_str(&format!(
                "runtide_launcher_request_duration_seconds_count{{operation=\"{operation}\"}} {}\n",
                histogram.count
            ));
        }

        output
    }
}
