// SPDX-License-Identifier: Apache-2.0

//! Incremental cache of session history and model attempts for one harness run.

use std::collections::HashMap;
use std::sync::Arc;

use ma_harness::StoredEvent;
use ma_harness::context::AttemptState;
use ma_store::Store;
use ma_store::StoreError;
use ma_store::harness::{HarnessLease, HarnessModelAttemptRow};
use ma_store::sessions::SessionEventRow;
use time::OffsetDateTime;

use super::support::{attempt_map, attempt_state};

/// Per-run snapshot of a session's canonical events and model attempts.
///
/// Events are append-only: the first refresh loads the full history and records
/// the last seen sequence. Later refreshes fetch only rows after that watermark
/// and append them to the single stored-event list.
///
/// Attempts are kept sorted by `(started_at, id)`. The attempt watermark is the
/// greatest loaded `started_at`; later refreshes query at or after it so rows
/// sharing the newest timestamp are re-fetched and merged by key, replacing an
/// existing row in place. Local mutations (marking stale attempts aborted after
/// commit) update the cached row directly.
///
/// Per-thread replay state is derived incrementally as rows arrive and checked
/// out for one driver step by [`Self::take_attempt_states`]; restoring the map
/// after the step keeps it ready for the next incremental refresh instead of
/// rebuilding every attempt from JSON on every step.
pub(super) struct HarnessHistory {
    stored_events: Vec<StoredEvent>,
    thread_events_cache: Option<ThreadEventsCache>,
    event_watermark: i64,
    events_loaded: bool,
    attempt_rows: Vec<HarnessModelAttemptRow>,
    attempt_watermark: OffsetDateTime,
    attempts_loaded: bool,
    attempt_states: HashMap<String, HashMap<String, AttemptState>>,
    taken_attempt_versions: HashMap<String, u64>,
    attempt_version: u64,
}

/// Incrementally tracked filtered view for one thread.
///
/// `indices` are positions in `HarnessHistory::stored_events` for events that
/// belong to this thread (matching `thread_id` or `None`). Appending an event
/// for another thread leaves both the index list and the shared snapshot
/// untouched; appending a matching event extends the index list and drops the
/// snapshot so the next request rebuilds it in sequence order.
struct ThreadEventsCache {
    thread_id: String,
    indices: Vec<usize>,
    snapshot: Option<Arc<Vec<StoredEvent>>>,
}

impl HarnessHistory {
    pub(super) fn new() -> Self {
        Self {
            stored_events: Vec::new(),
            thread_events_cache: None,
            event_watermark: 0,
            events_loaded: false,
            attempt_rows: Vec::new(),
            attempt_watermark: OffsetDateTime::UNIX_EPOCH,
            attempts_loaded: false,
            attempt_states: HashMap::new(),
            taken_attempt_versions: HashMap::new(),
            attempt_version: 0,
        }
    }

    /// Refreshes events and attempts incrementally.
    pub(super) async fn refresh(
        &mut self,
        store: &Store,
        lease: &HarnessLease,
    ) -> Result<(), StoreError> {
        self.refresh_events(store, lease).await?;
        self.refresh_attempts(store, lease).await
    }

    /// Refreshes canonical events, loading the full history once and then
    /// fetching only rows after the last seen sequence.
    pub(super) async fn refresh_events(
        &mut self,
        store: &Store,
        lease: &HarnessLease,
    ) -> Result<(), StoreError> {
        let fetched = if self.events_loaded {
            store
                .load_session_events_after(
                    &lease.workspace_id,
                    &lease.session_id,
                    self.event_watermark,
                )
                .await?
        } else {
            store
                .load_all_session_events(&lease.workspace_id, &lease.session_id)
                .await?
        };
        self.events_loaded = true;
        self.apply_event_rows(fetched);
        Ok(())
    }

    pub(super) fn apply_event_rows(&mut self, fetched: Vec<SessionEventRow>) {
        if fetched.is_empty() {
            return;
        }
        if let Some(last) = fetched.last() {
            self.event_watermark = last.seq;
        }
        let base = self.stored_events.len();
        if let Some(cache) = self.thread_events_cache.as_mut() {
            let cached_thread = cache.thread_id.as_str();
            let mut changed = false;
            for (offset, row) in fetched.iter().enumerate() {
                if row.thread_id.as_deref().is_none_or(|t| t == cached_thread) {
                    cache.indices.push(base + offset);
                    changed = true;
                }
            }
            if changed {
                cache.snapshot = None;
            }
        }
        self.stored_events
            .extend(fetched.into_iter().map(stored_event));
    }

    /// Refreshes model attempts, loading all attempts once and then fetching
    /// rows starting at or after the last loaded start timestamp.
    pub(super) async fn refresh_attempts(
        &mut self,
        store: &Store,
        lease: &HarnessLease,
    ) -> Result<(), StoreError> {
        let fetched = if self.attempts_loaded {
            store
                .list_harness_attempts_since(
                    &lease.workspace_id,
                    &lease.session_id,
                    self.attempt_watermark,
                )
                .await?
        } else {
            store
                .list_harness_attempts(&lease.workspace_id, &lease.session_id)
                .await?
        };
        self.attempts_loaded = true;
        self.apply_attempt_rows(fetched);
        Ok(())
    }

    pub(super) fn apply_attempt_rows(&mut self, fetched: Vec<HarnessModelAttemptRow>) {
        for row in fetched {
            if row.started_at > self.attempt_watermark {
                self.attempt_watermark = row.started_at;
            }
            self.attempt_version = self.attempt_version.wrapping_add(1);
            let state = attempt_state(&row);
            let thread_id = row.thread_id.clone();
            let start_event_id = row.start_event_id.clone();
            let previous = match self.attempt_rows.binary_search_by(|existing| {
                (existing.started_at, existing.id.as_str()).cmp(&(row.started_at, row.id.as_str()))
            }) {
                Ok(index) => Some(std::mem::replace(&mut self.attempt_rows[index], row)),
                Err(index) => {
                    self.attempt_rows.insert(index, row);
                    None
                }
            };
            if let Some(previous) = &previous
                && let Some(states) = self.attempt_states.get_mut(&previous.thread_id)
                && (previous.thread_id != thread_id || previous.start_event_id != start_event_id)
            {
                states.remove(&previous.start_event_id);
            }
            if let Some(states) = self.attempt_states.get_mut(&thread_id) {
                states.insert(start_event_id, state);
            }
        }
    }

    pub(super) fn events(&self) -> &[StoredEvent] {
        &self.stored_events
    }

    pub(super) fn thread_events_arc(&mut self, thread_id: &str) -> Arc<Vec<StoredEvent>> {
        if let Some(cache) = self.thread_events_cache.as_mut()
            && cache.thread_id == thread_id
        {
            if let Some(snapshot) = &cache.snapshot {
                return Arc::clone(snapshot);
            }
            let snapshot = snapshot_for_indices(&self.stored_events, &cache.indices);
            cache.snapshot = Some(Arc::clone(&snapshot));
            return snapshot;
        }
        let indices: Vec<usize> = self
            .stored_events
            .iter()
            .enumerate()
            .filter(|(_, event)| event.thread_id.as_deref().is_none_or(|t| t == thread_id))
            .map(|(index, _)| index)
            .collect();
        let snapshot = snapshot_for_indices(&self.stored_events, &indices);
        self.thread_events_cache = Some(ThreadEventsCache {
            thread_id: thread_id.to_owned(),
            indices,
            snapshot: Some(Arc::clone(&snapshot)),
        });
        snapshot
    }

    pub(super) fn attempts_for_thread(&self, thread_id: &str) -> Vec<HarnessModelAttemptRow> {
        self.attempt_rows
            .iter()
            .filter(|attempt| attempt.thread_id == thread_id)
            .cloned()
            .collect()
    }

    /// Takes the cached attempt replay states for `thread_id` for one driver step.
    ///
    /// The returned map is built from stored attempt rows only when no cache entry exists;
    /// otherwise it is moved out without cloning and must be returned with
    /// [`Self::restore_attempt_states`] after the step.
    pub(super) fn take_attempt_states(&mut self, thread_id: &str) -> HashMap<String, AttemptState> {
        let states = match self.attempt_states.remove(thread_id) {
            Some(states) => states,
            None => {
                let rows = self.attempts_for_thread(thread_id);
                attempt_map(&rows)
            }
        };
        self.taken_attempt_versions
            .insert(thread_id.to_owned(), self.attempt_version);
        states
    }

    /// Returns states taken by [`Self::take_attempt_states`] to the cache.
    ///
    /// When attempt rows changed while the map was checked out the map is discarded and the
    /// next take rebuilds it from rows, so callers never observe stale replay state.
    pub(super) fn restore_attempt_states(
        &mut self,
        thread_id: &str,
        states: HashMap<String, AttemptState>,
    ) {
        let version = self.taken_attempt_versions.remove(thread_id);
        if version == Some(self.attempt_version) {
            self.attempt_states.insert(thread_id.to_owned(), states);
        }
    }

    /// Whether any cached attempt for `thread_id` is still marked `started`.
    pub(super) fn has_stale_attempts_for_thread(&self, thread_id: &str) -> bool {
        self.attempt_rows
            .iter()
            .any(|attempt| attempt.thread_id == thread_id && attempt.state == "started")
    }

    /// Cached attempts for `thread_id` still marked `started` from a dead owner.
    pub(super) fn stale_attempts_for_thread<'a>(
        &'a self,
        thread_id: &'a str,
    ) -> impl Iterator<Item = &'a HarnessModelAttemptRow> {
        self.attempt_rows
            .iter()
            .filter(move |attempt| attempt.thread_id == thread_id && attempt.state == "started")
    }

    /// Mirrors a successful stale-attempt abort commit for `thread_id` into the cache.
    pub(super) fn mark_stale_attempts_aborted_for_thread(&mut self, thread_id: &str) {
        for attempt in &mut self.attempt_rows {
            if attempt.thread_id == thread_id && attempt.state == "started" {
                attempt.state = "aborted".to_owned();
            }
        }
    }
}

fn snapshot_for_indices(stored_events: &[StoredEvent], indices: &[usize]) -> Arc<Vec<StoredEvent>> {
    Arc::new(
        indices
            .iter()
            .map(|&index| stored_events[index].clone())
            .collect::<Vec<_>>(),
    )
}

pub(super) fn stored_event(row: SessionEventRow) -> StoredEvent {
    StoredEvent {
        seq: row.seq,
        id: row.id,
        thread_id: row.thread_id,
        event_type: row.event_type,
        data: row.data,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use time::OffsetDateTime;

    use super::*;

    fn event_row(seq: i64) -> SessionEventRow {
        SessionEventRow {
            workspace_id: "wrk_test".to_owned(),
            session_id: "ses_test".to_owned(),
            seq,
            id: format!("sevt_{seq}"),
            thread_id: Some("thr_test".to_owned()),
            event_type: "user.message".to_owned(),
            data: json!({"type": "user.message", "id": format!("sevt_{seq}")}),
            primary_visible: true,
            created_at: OffsetDateTime::UNIX_EPOCH,
        }
    }

    fn attempt_at(id: &str, started_at_secs: i64, state: &str) -> HarnessModelAttemptRow {
        HarnessModelAttemptRow {
            id: id.to_owned(),
            workspace_id: "wrk_test".to_owned(),
            session_id: "ses_test".to_owned(),
            thread_id: "thr_test".to_owned(),
            run_id: "run_test".to_owned(),
            start_event_id: format!("sevt_start_{id}"),
            provider_id: "mock".to_owned(),
            wire_model: "mock-model".to_owned(),
            request_manifest: json!({}),
            state: state.to_owned(),
            provider_state: json!({}),
            usage: json!({}),
            error: None,
            started_at: OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(started_at_secs),
            ended_at: None,
        }
    }

    #[test]
    fn event_cache_appends_and_advances_watermark() {
        let mut history = HarnessHistory::new();
        assert!(history.events().is_empty());
        assert!(history.thread_events_arc("thr_test").is_empty());

        history.apply_event_rows(vec![event_row(1), event_row(2)]);
        assert_eq!(history.event_watermark, 2);
        assert_eq!(
            history.events().iter().map(|r| r.seq).collect::<Vec<_>>(),
            vec![1, 2]
        );
        let events = history.thread_events_arc("thr_test");
        assert!(Arc::ptr_eq(&events, &history.thread_events_arc("thr_test")));
        assert_eq!(
            events
                .iter()
                .map(|row| (row.seq, row.id.as_str()))
                .collect::<Vec<_>>(),
            vec![(1, "sevt_1"), (2, "sevt_2")]
        );
        assert_eq!(events[1].thread_id.as_deref(), Some("thr_test"));
        assert_eq!(events[1].event_type, "user.message");
        assert_eq!(events[1].data, event_row(2).data);

        history.apply_event_rows(vec![event_row(3)]);
        assert_eq!(history.event_watermark, 3);
        assert_eq!(
            history
                .events()
                .iter()
                .map(|row| row.seq)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(history.thread_events_arc("thr_test").len(), 3);

        // An empty refresh keeps both the watermark and the cached rows intact.
        history.apply_event_rows(Vec::new());
        assert_eq!(history.event_watermark, 3);
        assert_eq!(history.events().len(), 3);
    }

    #[test]
    fn attempt_cache_merges_sorted_rows_and_tracks_watermark() {
        let mut history = HarnessHistory::new();

        history.apply_attempt_rows(vec![
            attempt_at("matt_a", 10, "completed"),
            attempt_at("matt_b", 20, "started"),
        ]);
        assert_eq!(
            history.attempt_watermark,
            OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(20)
        );
        assert_eq!(
            history
                .attempts_for_thread("thr_test")
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec!["matt_a", "matt_b"]
        );

        history.apply_attempt_rows(vec![
            attempt_at("matt_b", 20, "aborted"),
            attempt_at("matt_c", 20, "completed"),
            attempt_at("matt_d", 30, "started"),
        ]);
        assert_eq!(
            history.attempt_watermark,
            OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(30)
        );
        let rows = history.attempts_for_thread("thr_test");
        assert_eq!(
            rows.iter()
                .map(|row| (row.id.as_str(), row.state.as_str()))
                .collect::<Vec<_>>(),
            vec![
                ("matt_a", "completed"),
                ("matt_b", "aborted"),
                ("matt_c", "completed"),
                ("matt_d", "started"),
            ]
        );

        history.apply_attempt_rows(vec![attempt_at("matt_old", 5, "completed")]);
        assert_eq!(
            history.attempt_watermark,
            OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(30)
        );
        assert_eq!(
            history
                .attempts_for_thread("thr_test")
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec!["matt_old", "matt_a", "matt_b", "matt_c", "matt_d"]
        );
    }

    #[test]
    fn stale_attempts_update_cache_without_refetch() {
        let mut history = HarnessHistory::new();
        history.apply_attempt_rows(vec![
            attempt_at("matt_a", 10, "started"),
            attempt_at("matt_b", 20, "failed"),
            attempt_at("matt_c", 30, "started"),
        ]);
        assert!(history.has_stale_attempts_for_thread("thr_test"));
        assert!(!history.has_stale_attempts_for_thread("thr_other"));
        assert_eq!(
            history
                .stale_attempts_for_thread("thr_test")
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec!["matt_a", "matt_c"]
        );

        history.mark_stale_attempts_aborted_for_thread("thr_test");
        assert!(!history.has_stale_attempts_for_thread("thr_test"));
        assert!(
            history
                .stale_attempts_for_thread("thr_test")
                .next()
                .is_none()
        );
        assert_eq!(
            history
                .attempts_for_thread("thr_test")
                .iter()
                .map(|row| (row.id.as_str(), row.state.as_str()))
                .collect::<Vec<_>>(),
            vec![
                ("matt_a", "aborted"),
                ("matt_b", "failed"),
                ("matt_c", "aborted"),
            ]
        );

        let mut empty = HarnessHistory::new();
        assert!(!empty.has_stale_attempts_for_thread("thr_test"));
        empty.mark_stale_attempts_aborted_for_thread("thr_test");
        assert!(empty.attempts_for_thread("thr_test").is_empty());
    }
}
