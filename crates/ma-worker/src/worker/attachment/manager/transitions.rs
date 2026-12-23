// SPDX-License-Identifier: Apache-2.0

//! Attachment capacity transition methods.

use super::*;

impl AttachmentManager {
    pub(crate) fn try_mark_executing(&self, id: AttachmentId, initial: bool) -> bool {
        let changed = {
            let mut state = self.lock_state();
            let Some(entry) = state.entries.get_mut(&id) else {
                return false;
            };
            if entry.executing {
                return false;
            }
            if initial {
                if !entry.initial_waiting {
                    return false;
                }
                entry.initial_waiting = false;
            } else {
                if !entry.waiting_permit {
                    return false;
                }
                entry.waiting_permit = false;
            }
            entry.executing = true;
            entry.state = AttachmentState::Executing;
            true
        };
        if !changed {
            return false;
        }
        if initial {
            self.inner.metrics.initial_waiting_removed();
        } else {
            self.inner.metrics.waiting_permit_changed(false);
        }
        self.inner.metrics.executing_added();
        self.inner.bump();
        true
    }

    pub(crate) fn unit_released(&self, id: AttachmentId) {
        let changed = {
            let mut state = self.lock_state();
            let Some(entry) = state.entries.get_mut(&id) else {
                return;
            };
            if !entry.executing {
                return;
            }
            entry.executing = false;
            true
        };
        if changed {
            self.inner.metrics.executing_removed();
            self.inner.bump();
        }
    }

    pub(crate) fn mark_waiting_permit(&self, id: AttachmentId) -> bool {
        let (changed, was_parked) = {
            let mut state = self.lock_state();
            let Some(entry) = state.entries.get_mut(&id) else {
                return false;
            };
            if matches!(
                entry.state,
                AttachmentState::Stopping
                    | AttachmentState::CleanupFailed
                    | AttachmentState::CleanupRetry
                    | AttachmentState::Cleaned
                    | AttachmentState::WaitingPermit
            ) {
                return false;
            }
            let was_parked = entry.state == AttachmentState::Parked;
            let from_executing_idle = entry.state == AttachmentState::Executing && !entry.executing;
            if !(was_parked || from_executing_idle) {
                return false;
            }
            entry.state = AttachmentState::WaitingPermit;
            entry.waiting_permit = true;
            (true, was_parked)
        };
        self.inner.metrics.waiting_permit_changed(true);
        if was_parked {
            self.inner.metrics.park_changed(false);
        }
        self.inner.bump();
        changed
    }

    pub(crate) fn mark_parked(&self, id: AttachmentId) {
        let action = {
            let mut state = self.lock_state();
            let Some(entry) = state.entries.get_mut(&id) else {
                return;
            };
            if matches!(
                entry.state,
                AttachmentState::Stopping
                    | AttachmentState::CleanupFailed
                    | AttachmentState::CleanupRetry
                    | AttachmentState::Cleaned
            ) {
                return;
            }
            let was_parked = entry.state == AttachmentState::Parked;
            let was_waiting = entry.waiting_permit;
            let was_initial = entry.initial_waiting;
            if was_initial {
                return;
            }
            entry.waiting_permit = false;
            entry.state = AttachmentState::Parked;
            (was_parked, was_waiting)
        };
        if action.1 {
            self.inner.metrics.waiting_permit_changed(false);
        }
        if !action.0 {
            self.inner.metrics.park_changed(true);
        }
        self.inner.bump();
    }

    pub(crate) fn begin_stopping(&self, id: AttachmentId) {
        let (initial, waiting, parked, cleanup_failed, was_stopping) = {
            let mut state = self.lock_state();
            let Some(entry) = state.entries.get_mut(&id) else {
                return;
            };
            let was_stopping = matches!(
                entry.state,
                AttachmentState::Stopping
                    | AttachmentState::CleanupFailed
                    | AttachmentState::CleanupRetry
            );
            let initial = std::mem::replace(&mut entry.initial_waiting, false);
            let waiting = std::mem::replace(&mut entry.waiting_permit, false);
            let parked = entry.state == AttachmentState::Parked;
            let cleanup_failed = entry.state == AttachmentState::CleanupFailed;
            entry.state = AttachmentState::Stopping;
            (initial, waiting, parked, cleanup_failed, was_stopping)
        };
        if initial {
            self.inner.metrics.initial_waiting_removed();
        }
        if waiting {
            self.inner.metrics.waiting_permit_changed(false);
        }
        if parked {
            self.inner.metrics.park_changed(false);
        }
        if cleanup_failed {
            self.inner.metrics.cleanup_failed_changed(false);
        }
        if !was_stopping {
            self.inner.metrics.stopping_changed(true);
        }
        self.inner.bump();
    }

    pub(crate) fn mark_cleanup_failed(&self, id: AttachmentId) {
        let changed = {
            let mut state = self.lock_state();
            let Some(entry) = state.entries.get_mut(&id) else {
                return;
            };
            if entry.state == AttachmentState::CleanupFailed {
                false
            } else {
                entry.state = AttachmentState::CleanupFailed;
                true
            }
        };
        if changed {
            self.inner.metrics.cleanup_failed_changed(true);
            self.inner.bump();
        }
    }

    pub(crate) fn mark_cleanup_retry(&self, id: AttachmentId) -> bool {
        let changed = {
            let mut state = self.lock_state();
            let Some(entry) = state.entries.get_mut(&id) else {
                return false;
            };
            if entry.state == AttachmentState::CleanupFailed {
                entry.state = AttachmentState::CleanupRetry;
                true
            } else {
                false
            }
        };
        if changed {
            self.inner.metrics.cleanup_failed_changed(false);
        }
        changed
    }

    pub(crate) fn begin_cleanup_attempt(&self, id: AttachmentId) {
        let mut state = self.lock_state();
        if let Some(entry) = state.entries.get_mut(&id)
            && entry.state == AttachmentState::CleanupRetry
        {
            entry.state = AttachmentState::Stopping;
        }
    }

    pub(crate) fn complete_cleaned(
        &self,
        id: AttachmentId,
    ) -> Option<oneshot::Sender<AttachmentOutcome>> {
        let removed = {
            let mut state = self.lock_state();
            state.entries.remove(&id)
        };
        let entry = removed?;
        if entry.capacity_held {
            self.inner.metrics.attachment_removed();
        }
        if entry.initial_waiting {
            self.inner.metrics.initial_waiting_removed();
        }
        if entry.executing {
            self.inner.metrics.executing_removed();
        }
        if entry.waiting_permit {
            self.inner.metrics.waiting_permit_changed(false);
        }
        if entry.state == AttachmentState::Parked {
            self.inner.metrics.park_changed(false);
        }
        if entry.state == AttachmentState::CleanupFailed {
            self.inner.metrics.cleanup_failed_changed(false);
        }
        self.inner.metrics.stopping_changed(false);
        self.inner.bump();
        entry.done_tx
    }

    pub(crate) fn set_instance_identity(&self, id: AttachmentId, identity: Option<String>) {
        let mut state = self.lock_state();
        if let Some(entry) = state.entries.get_mut(&id) {
            entry.instance_identity = identity;
        }
    }

    pub(crate) fn binding_missing_snapshot(&self, id: AttachmentId) -> bool {
        let state = self.lock_state();
        state
            .entries
            .get(&id)
            .is_some_and(|entry| entry.binding_missing)
    }

    pub(crate) fn set_binding_missing(&self, id: AttachmentId, missing: bool) {
        let mut state = self.lock_state();
        if let Some(entry) = state.entries.get_mut(&id) {
            entry.binding_missing = missing;
        }
    }
}
