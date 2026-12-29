// SPDX-License-Identifier: Apache-2.0

//! Fixed-bucket latency histogram and Prometheus rendering.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Latency histogram upper bounds in seconds.
const LATENCY_BUCKETS_SECONDS: [f64; 11] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// Monotonic counter histogram with fixed latency buckets.
#[derive(Debug)]
pub(super) struct Histogram {
    sum_nanos: AtomicU64,
    count: AtomicU64,
    buckets: [AtomicU64; 11],
}

impl Histogram {
    pub(super) fn new() -> Self {
        Self {
            sum_nanos: AtomicU64::new(0),
            count: AtomicU64::new(0),
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }

    pub(super) fn record(&self, duration: Duration) {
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

pub(super) fn write_histogram(output: &mut String, name: &str, help: &str, histogram: &Histogram) {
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
