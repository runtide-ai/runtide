// SPDX-License-Identifier: Apache-2.0

//! Attachment actor cleanup attempt handling and backoff.

use super::super::{MAX_CLEANUP_ATTEMPTS, heartbeat_stopped};
use super::*;

const CLEANUP_BACKOFF_BASE_MS: u64 = 500;
const CLEANUP_BACKOFF_MAX_SECS: u64 = 5;

impl AttachmentActor {
    pub(super) fn spawn_cleanup(&mut self) {
        if self.cleanup_in_progress || self.unit_active {
            return;
        }
        self.cleanup_in_progress = true;
        let reason = self.stop_reason.unwrap_or(StopReason::Failure);
        let shared = match self.cleanup_shared.as_ref() {
            Some(shared) => Arc::clone(shared),
            None => {
                let shared = Arc::new(Mutex::new(CleanupShared {
                    hydrated: self.hydrated.take(),
                    sync_error: None,
                    force_stop: reason.force_stop(),
                    sandbox_cleaned: false,
                    stop_confirmed: false,
                    stop_attempted: false,
                    stop_slot: Arc::clone(&self.stop_slot),
                }));
                self.cleanup_shared = Some(Arc::clone(&shared));
                shared
            }
        };
        spawn_cleanup_attempt(
            self.client.clone(),
            self.config.clone(),
            self.work.clone(),
            self.sandbox.clone(),
            shared,
            reason,
            self.control_tx.clone(),
        );
    }

    pub(super) fn on_cleanup_finished(&mut self, result: CleanupResult) {
        self.cleanup_in_progress = false;
        if heartbeat_stopped(&self.stop_slot)
            && let Some(task) = self.lease_task.take()
        {
            task.abort();
        }
        let CleanupResult {
            sandbox_error,
            sync_error,
            stop_error,
        } = result;
        if let Some(error) = sandbox_error.or(stop_error) {
            self.cleanup_attempts = self.cleanup_attempts.saturating_add(1);
            self.metrics.cleanup_failure();
            if self.cleanup_attempts >= MAX_CLEANUP_ATTEMPTS {
                warn!(
                    work_id = %self.work.id,
                    root = %self.root.display(),
                    attempts = self.cleanup_attempts,
                    error = %error,
                    "attachment cleanup failed; retry limit reached, releasing capacity without confirmed provider absence"
                );
            } else {
                warn!(
                    work_id = %self.work.id,
                    attempt = self.cleanup_attempts,
                    max_attempts = MAX_CLEANUP_ATTEMPTS,
                    error = %error,
                    "attachment cleanup failed; retrying with backoff"
                );
                self.manager.mark_cleanup_failed(self.id);
                let control = self.control_tx.clone();
                let backoff = cleanup_backoff(self.cleanup_attempts);
                tokio::spawn(async move {
                    tokio::time::sleep(backoff).await;
                    let _ = control.send(ControlMessage::CleanupRetry).await;
                });
                return;
            }
        }
        if let Some(sync_error) = sync_error {
            let fatal = self
                .stop_reason
                .unwrap_or(StopReason::Stopped)
                .sync_error_is_fatal();
            if fatal {
                if self.error.is_none() {
                    self.error = Some(sync_error);
                }
            } else {
                warn!(work_id = %self.work.id, error = %sync_error, "final memory sync failed after fatal session end");
            }
        }
        let end = self.end.unwrap_or(match self.stop_reason {
            Some(StopReason::Terminated) => SessionEnd::Terminated,
            Some(StopReason::Fatal) => SessionEnd::Fatal,
            _ => SessionEnd::Stopped,
        });
        let done_tx = self.manager.complete_cleaned(self.id);
        let outcome = AttachmentOutcome {
            end,
            error: self.error.take(),
        };
        if let Some(done_tx) = done_tx {
            let _ = done_tx.send(outcome);
        }
        self.state = AttachmentState::Cleaned;
    }
}

fn cleanup_backoff(attempt: u32) -> Duration {
    let exponent = attempt.saturating_sub(1).min(6);
    let millis = CLEANUP_BACKOFF_BASE_MS.saturating_mul(1u64 << exponent);
    Duration::from_millis(millis).min(Duration::from_secs(CLEANUP_BACKOFF_MAX_SECS))
}
