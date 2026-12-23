// SPDX-License-Identifier: Apache-2.0

//! Low-cardinality worker runtime gauges and counters shared with the probe listener.

use std::sync::atomic::{AtomicU64, Ordering};

/// Atomic runtime metrics for one worker process.
///
/// Labels are never derived from session, work, or sandbox identifiers; probes render only
/// process-wide gauges and counters.
#[derive(Debug, Default)]
pub struct WorkerRuntimeMetrics {
    attachments: AtomicU64,
    reservations: AtomicU64,
    initial_admission_waiting: AtomicU64,
    executing_units: AtomicU64,
    parked_attachments: AtomicU64,
    waiting_permit_attachments: AtomicU64,
    cleanup_failed_attachments: AtomicU64,
    stopping_attachments: AtomicU64,
    permit_in_use: AtomicU64,
    queue_depth: AtomicU64,
    permit_wait_nanos: AtomicU64,
    permit_wait_count: AtomicU64,
    permit_hold_nanos: AtomicU64,
    permit_hold_count: AtomicU64,
    reaper_reports: AtomicU64,
    reaper_matched: AtomicU64,
    reaper_ignored_unmatched: AtomicU64,
    reaper_ignored_stale: AtomicU64,
    reaper_ignored_replaced: AtomicU64,
    reaper_ignored_inactive: AtomicU64,
    cleanup_failures: AtomicU64,
    lease_losses: AtomicU64,
    admission_successes: AtomicU64,
    admission_failures: AtomicU64,
    execution_units_total: AtomicU64,
    canonical_backpressure: AtomicU64,
}

impl WorkerRuntimeMetrics {
    fn add(counter: &AtomicU64, delta: u64) {
        counter.fetch_add(delta, Ordering::Relaxed);
    }

    fn sub(counter: &AtomicU64, delta: u64) {
        let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            Some(current.saturating_sub(delta))
        });
    }

    pub(crate) fn attachment_added(&self) {
        Self::add(&self.attachments, 1);
    }

    pub(crate) fn attachment_removed(&self) {
        Self::sub(&self.attachments, 1);
    }

    pub(crate) fn reservation_added(&self) {
        Self::add(&self.reservations, 1);
    }

    pub(crate) fn reservation_removed(&self) {
        Self::sub(&self.reservations, 1);
    }

    pub(crate) fn initial_waiting_added(&self) {
        Self::add(&self.initial_admission_waiting, 1);
    }

    pub(crate) fn initial_waiting_removed(&self) {
        Self::sub(&self.initial_admission_waiting, 1);
    }

    pub(crate) fn executing_added(&self) {
        Self::add(&self.executing_units, 1);
    }

    pub(crate) fn executing_removed(&self) {
        Self::sub(&self.executing_units, 1);
    }

    pub(crate) fn park_changed(&self, parked: bool) {
        if parked {
            Self::add(&self.parked_attachments, 1);
        } else {
            Self::sub(&self.parked_attachments, 1);
        }
    }

    pub(crate) fn waiting_permit_changed(&self, waiting: bool) {
        if waiting {
            Self::add(&self.waiting_permit_attachments, 1);
        } else {
            Self::sub(&self.waiting_permit_attachments, 1);
        }
    }

    pub(crate) fn cleanup_failed_changed(&self, failed: bool) {
        if failed {
            Self::add(&self.cleanup_failed_attachments, 1);
        } else {
            Self::sub(&self.cleanup_failed_attachments, 1);
        }
    }

    pub(crate) fn stopping_changed(&self, stopping: bool) {
        if stopping {
            Self::add(&self.stopping_attachments, 1);
        } else {
            Self::sub(&self.stopping_attachments, 1);
        }
    }

    pub(crate) fn permit_acquired(&self, wait: std::time::Duration) {
        Self::add(&self.permit_in_use, 1);
        Self::add(&self.queue_depth, 0);
        Self::add(&self.permit_wait_nanos, nanos(wait));
        Self::add(&self.permit_wait_count, 1);
    }

    pub(crate) fn permit_released(&self, hold: std::time::Duration) {
        Self::sub(&self.permit_in_use, 1);
        Self::add(&self.permit_hold_nanos, nanos(hold));
        Self::add(&self.permit_hold_count, 1);
    }

    pub(crate) fn queue_depth_added(&self) {
        Self::add(&self.queue_depth, 1);
    }

    pub(crate) fn queue_depth_removed(&self) {
        Self::sub(&self.queue_depth, 1);
    }

    pub(crate) fn record_reaper_report(&self) {
        Self::add(&self.reaper_reports, 1);
    }

    pub(crate) fn record_reaper_matched(&self) {
        Self::add(&self.reaper_matched, 1);
    }

    pub(crate) fn record_reaper_ignored_unmatched(&self) {
        Self::add(&self.reaper_ignored_unmatched, 1);
    }

    pub(crate) fn record_reaper_ignored_stale(&self) {
        Self::add(&self.reaper_ignored_stale, 1);
    }

    pub(crate) fn record_reaper_ignored_replaced(&self) {
        Self::add(&self.reaper_ignored_replaced, 1);
    }

    pub(crate) fn record_reaper_ignored_inactive(&self) {
        Self::add(&self.reaper_ignored_inactive, 1);
    }

    pub(crate) fn cleanup_failure(&self) {
        Self::add(&self.cleanup_failures, 1);
    }

    pub(crate) fn lease_loss(&self) {
        Self::add(&self.lease_losses, 1);
    }

    pub(crate) fn admission_succeeded(&self) {
        Self::add(&self.admission_successes, 1);
    }

    pub(crate) fn admission_failed(&self) {
        Self::add(&self.admission_failures, 1);
    }

    pub(crate) fn execution_unit_started(&self) {
        Self::add(&self.execution_units_total, 1);
    }

    pub(crate) fn canonical_backpressure(&self) {
        Self::add(&self.canonical_backpressure, 1);
    }

    /// Canonical-event backpressure events observed by the SSE pump.
    #[must_use]
    pub fn canonical_backpressure_events(&self) -> u64 {
        self.canonical_backpressure.load(Ordering::Relaxed)
    }

    /// Current live attachment count including stopping and cleanup-failed attachments.
    #[must_use]
    pub fn attachments(&self) -> u64 {
        self.attachments.load(Ordering::Relaxed)
    }

    /// Current in-flight poll reservations.
    #[must_use]
    pub fn reservations(&self) -> u64 {
        self.reservations.load(Ordering::Relaxed)
    }

    /// Current initial-admission attachments waiting for a permit.
    #[must_use]
    pub fn initial_admission_waiting(&self) -> u64 {
        self.initial_admission_waiting.load(Ordering::Relaxed)
    }

    /// Current execution units holding permits.
    #[must_use]
    pub fn executing_units(&self) -> u64 {
        self.executing_units.load(Ordering::Relaxed)
    }

    /// Current parked attachments.
    #[must_use]
    pub fn parked_attachments(&self) -> u64 {
        self.parked_attachments.load(Ordering::Relaxed)
    }

    /// Current attachments waiting for an execution permit.
    #[must_use]
    pub fn waiting_permit_attachments(&self) -> u64 {
        self.waiting_permit_attachments.load(Ordering::Relaxed)
    }

    /// Current attachments in cleanup failure.
    #[must_use]
    pub fn cleanup_failed_attachments(&self) -> u64 {
        self.cleanup_failed_attachments.load(Ordering::Relaxed)
    }

    /// Current attachments stopping or cleaning up.
    #[must_use]
    pub fn stopping_attachments(&self) -> u64 {
        self.stopping_attachments.load(Ordering::Relaxed)
    }

    /// Current acquired execution permits.
    #[must_use]
    pub fn permits_in_use(&self) -> u64 {
        self.permit_in_use.load(Ordering::Relaxed)
    }

    /// Current execution requests queued for a permit.
    #[must_use]
    pub fn queue_depth(&self) -> u64 {
        self.queue_depth.load(Ordering::Relaxed)
    }

    /// Total permit wait time in nanoseconds.
    #[must_use]
    pub fn permit_wait_nanos(&self) -> u64 {
        self.permit_wait_nanos.load(Ordering::Relaxed)
    }

    /// Number of permits acquired.
    #[must_use]
    pub fn permit_wait_count(&self) -> u64 {
        self.permit_wait_count.load(Ordering::Relaxed)
    }

    /// Total permit hold time in nanoseconds.
    #[must_use]
    pub fn permit_hold_nanos(&self) -> u64 {
        self.permit_hold_nanos.load(Ordering::Relaxed)
    }

    /// Number of permits released.
    #[must_use]
    pub fn permit_hold_count(&self) -> u64 {
        self.permit_hold_count.load(Ordering::Relaxed)
    }

    /// Provider reaper reports received.
    #[must_use]
    pub fn reaper_reports(&self) -> u64 {
        self.reaper_reports.load(Ordering::Relaxed)
    }

    /// Reaper reports matched to a live attachment.
    #[must_use]
    pub fn reaper_matched(&self) -> u64 {
        self.reaper_matched.load(Ordering::Relaxed)
    }

    /// Reaper reports ignored as unmatched/stale/replaced/inactive.
    #[must_use]
    pub fn reaper_ignored(&self) -> u64 {
        self.reaper_ignored_unmatched.load(Ordering::Relaxed)
            + self.reaper_ignored_stale.load(Ordering::Relaxed)
            + self.reaper_ignored_replaced.load(Ordering::Relaxed)
            + self.reaper_ignored_inactive.load(Ordering::Relaxed)
    }

    /// Cleanup failures observed (including retried failures).
    #[must_use]
    pub fn cleanup_failures(&self) -> u64 {
        self.cleanup_failures.load(Ordering::Relaxed)
    }

    /// Lease losses observed.
    #[must_use]
    pub fn lease_losses(&self) -> u64 {
        self.lease_losses.load(Ordering::Relaxed)
    }

    /// Successful initial-admission or re-admission hydration passes.
    #[must_use]
    pub fn admission_successes(&self) -> u64 {
        self.admission_successes.load(Ordering::Relaxed)
    }

    /// Failed initial-admission or re-admission hydration passes.
    #[must_use]
    pub fn admission_failures(&self) -> u64 {
        self.admission_failures.load(Ordering::Relaxed)
    }

    /// Total execution units started.
    #[must_use]
    pub fn execution_units_total(&self) -> u64 {
        self.execution_units_total.load(Ordering::Relaxed)
    }

    pub(crate) fn reaper_ignored_unmatched_count(&self) -> u64 {
        self.reaper_ignored_unmatched.load(Ordering::Relaxed)
    }

    pub(crate) fn reaper_ignored_stale_count(&self) -> u64 {
        self.reaper_ignored_stale.load(Ordering::Relaxed)
    }

    pub(crate) fn reaper_ignored_replaced_count(&self) -> u64 {
        self.reaper_ignored_replaced.load(Ordering::Relaxed)
    }

    pub(crate) fn reaper_ignored_inactive_count(&self) -> u64 {
        self.reaper_ignored_inactive.load(Ordering::Relaxed)
    }
}

fn nanos(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}
