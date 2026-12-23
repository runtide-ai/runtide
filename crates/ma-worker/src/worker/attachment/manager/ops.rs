// SPDX-License-Identifier: Apache-2.0

//! Reaper matching, snapshots, invariants, and bounded shutdown.

use super::*;

enum ReaperIgnore {
    Stale,
    NoEntry,
    SessionMismatch,
    Inactive,
    NoIdentity,
    Replaced,
}

fn reaper_ignore_reason(state: &ManagerState, report: &ReapedSandbox) -> Option<ReaperIgnore> {
    let entry = state.entries.values().find(|entry| {
        entry.work_id == report.work_id && entry.claim_generation == report.claim_generation
    });
    let Some(entry) = entry else {
        let same_work = state
            .entries
            .values()
            .any(|entry| entry.work_id == report.work_id);
        return Some(if same_work {
            ReaperIgnore::Stale
        } else {
            ReaperIgnore::NoEntry
        });
    };
    if entry.session_id != report.session_id {
        return Some(ReaperIgnore::SessionMismatch);
    }
    if matches!(
        entry.state,
        AttachmentState::Stopping
            | AttachmentState::CleanupFailed
            | AttachmentState::CleanupRetry
            | AttachmentState::Cleaned
    ) {
        return Some(ReaperIgnore::Inactive);
    }
    let Some(expected) = entry.instance_identity.as_deref() else {
        return Some(ReaperIgnore::NoIdentity);
    };
    if expected != report.instance_identity {
        return Some(ReaperIgnore::Replaced);
    }
    None
}

impl AttachmentManager {
    /// Matches provider reaper reports against live attachments and forwards only exact
    /// `(work_id, claim_generation, session_id, instance_identity)` matches to their actors.
    pub(crate) async fn handle_reaper_reports(&self, reports: Vec<ReapedSandbox>) {
        let mut matched = Vec::new();
        for report in reports {
            self.inner.metrics.record_reaper_report();
            if let Some(control_tx) = self.match_reaper_report(&report) {
                matched.push(control_tx);
            }
        }
        for control_tx in matched {
            if control_tx
                .send(ControlMessage::ProviderReaperObserved)
                .await
                .is_err()
            {
                debug!("attachment actor closed before reaper notification");
            }
        }
    }

    fn match_reaper_report(&self, report: &ReapedSandbox) -> Option<mpsc::Sender<ControlMessage>> {
        let mut state = self.lock_state();
        if let Some(ignore) = reaper_ignore_reason(&state, report) {
            drop(state);
            self.record_reaper_ignore(ignore, report);
            return None;
        }
        let entry = state.entries.values_mut().find(|entry| {
            entry.work_id == report.work_id && entry.claim_generation == report.claim_generation
        })?;
        entry.binding_missing = true;
        self.inner.metrics.record_reaper_matched();
        Some(entry.control_tx.clone())
    }

    fn record_reaper_ignore(&self, ignore: ReaperIgnore, report: &ReapedSandbox) {
        match ignore {
            ReaperIgnore::Stale => self.record_reaper_stale(report),
            ReaperIgnore::NoEntry => self.record_reaper_unmatched(report, "no matching attachment"),
            ReaperIgnore::SessionMismatch => {
                self.record_reaper_unmatched(report, "session mismatch")
            }
            ReaperIgnore::Inactive => self.record_reaper_inactive(report),
            ReaperIgnore::NoIdentity => {
                self.record_reaper_unmatched(report, "attachment has no bound instance identity")
            }
            ReaperIgnore::Replaced => self.record_reaper_replaced(report),
        }
    }

    fn record_reaper_stale(&self, report: &ReapedSandbox) {
        self.inner.metrics.record_reaper_ignored_stale();
        debug!(work_id = %report.work_id, claim_generation = report.claim_generation, "ignored reaper report: stale claim generation");
    }

    fn record_reaper_unmatched(&self, report: &ReapedSandbox, reason: &'static str) {
        self.inner.metrics.record_reaper_ignored_unmatched();
        debug!(work_id = %report.work_id, "ignored reaper report: {reason}");
    }

    fn record_reaper_inactive(&self, report: &ReapedSandbox) {
        self.inner.metrics.record_reaper_ignored_inactive();
        debug!(work_id = %report.work_id, "ignored reaper report: attachment stopping or lost");
    }

    fn record_reaper_replaced(&self, report: &ReapedSandbox) {
        self.inner.metrics.record_reaper_ignored_replaced();
        debug!(work_id = %report.work_id, "ignored reaper report: instance identity replaced");
    }

    pub(crate) fn snapshot(&self) -> ManagerSnapshot {
        let state = self.lock_state();
        let entries: Vec<AttachmentSummary> = state
            .entries
            .iter()
            .map(|(id, entry)| AttachmentSummary {
                id: *id,
                work_id: entry.work_id.clone(),
                state: entry.state,
                initial_waiting: entry.initial_waiting,
                executing: entry.executing,
                waiting_permit: entry.waiting_permit,
                binding_missing: entry.binding_missing,
                instance_identity: entry.instance_identity.clone(),
            })
            .collect();
        ManagerSnapshot {
            attachments: state
                .entries
                .values()
                .filter(|e| e.count_capacity())
                .count(),
            reservations: state.reservations,
            poll_in_flight: state.poll_in_flight,
            initial_admission_waiting: state.entries.values().filter(|e| e.initial_waiting).count(),
            executing_units: state.entries.values().filter(|e| e.executing).count(),
            waiting_permit: state.entries.values().filter(|e| e.waiting_permit).count(),
            parked: state
                .entries
                .values()
                .filter(|e| e.state == AttachmentState::Parked)
                .count(),
            cleanup_failed: state
                .entries
                .values()
                .filter(|e| e.state == AttachmentState::CleanupFailed)
                .count(),
            entries,
        }
    }

    /// Verifies the ADR 0058 capacity and disjointness invariants.
    pub(crate) fn check_invariants(&self) -> Result<(), String> {
        let snapshot = self.snapshot();
        if snapshot.attachments + snapshot.reservations > self.inner.max_attachments {
            return Err(format!(
                "attachments {} + reservations {} exceeds max attachments {}",
                snapshot.attachments, snapshot.reservations, self.inner.max_attachments
            ));
        }
        if snapshot.executing_units > self.inner.concurrency {
            return Err(format!(
                "executing units {} exceeds concurrency {}",
                snapshot.executing_units, self.inner.concurrency
            ));
        }
        if snapshot.initial_admission_waiting > self.inner.concurrency {
            return Err(format!(
                "initial admission waiting {} exceeds concurrency {}",
                snapshot.initial_admission_waiting, self.inner.concurrency
            ));
        }
        for entry in &snapshot.entries {
            if entry.initial_waiting && entry.executing {
                return Err(format!(
                    "attachment {} counted in both initial waiting and executing",
                    entry.id
                ));
            }
            if entry.waiting_permit && entry.executing {
                return Err(format!(
                    "attachment {} waiting for permit while executing",
                    entry.id
                ));
            }
        }
        Ok(())
    }

    /// Signals shutdown to every attachment and waits a bounded time for cleanup.
    pub(crate) async fn shutdown(&self, timeout: Duration) {
        let targets: Vec<(watch::Sender<bool>, mpsc::Sender<ControlMessage>, StopSlot)> = {
            let state = self.lock_state();
            state
                .entries
                .values()
                .map(|entry| {
                    (
                        entry.cancel_tx.clone(),
                        entry.control_tx.clone(),
                        Arc::clone(&entry.stop_slot),
                    )
                })
                .collect()
        };
        for (_, _, slot) in &targets {
            set_stop_reason(slot, StopReason::Shutdown);
        }
        for (cancel_tx, control_tx, _) in targets {
            let _ = cancel_tx.send(true);
            if control_tx
                .send(ControlMessage::Stop(StopReason::Shutdown))
                .await
                .is_err()
            {
                debug!("attachment actor closed during shutdown");
            }
        }
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let mut signal = self.state_signal();
            let attachments = self.snapshot().attachments;
            if attachments == 0 {
                return;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                warn!(
                    attachments,
                    "worker shutdown timed out waiting for parked attachment cleanup"
                );
                let aborts: Vec<tokio::task::AbortHandle> = {
                    let state = self.lock_state();
                    state
                        .entries
                        .values()
                        .filter_map(|entry| entry.abort_handle.clone())
                        .collect()
                };
                for abort in aborts {
                    abort.abort();
                }
                return;
            }
            let _ = tokio::time::timeout(remaining, signal.changed()).await;
        }
    }
}
