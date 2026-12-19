// SPDX-License-Identifier: Apache-2.0

//! Incremental cache of session history and model attempts for one harness run.

use std::sync::Arc;

use ma_harness::StoredEvent;
use ma_store::Store;
use ma_store::StoreError;
use ma_store::harness::{HarnessLease, HarnessModelAttemptRow};
use ma_store::sessions::SessionEventRow;
use time::OffsetDateTime;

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
pub(super) struct HarnessHistory {
    stored_events: Vec<StoredEvent>,
    stored_events_snapshot: Option<Arc<[StoredEvent]>>,
    event_watermark: i64,
    events_loaded: bool,
    attempt_rows: Vec<HarnessModelAttemptRow>,
    attempt_watermark: OffsetDateTime,
    attempts_loaded: bool,
}

impl HarnessHistory {
    pub(super) fn new() -> Self {
        Self {
            stored_events: Vec::new(),
            stored_events_snapshot: None,
            event_watermark: 0,
            events_loaded: false,
            attempt_rows: Vec::new(),
            attempt_watermark: OffsetDateTime::UNIX_EPOCH,
            attempts_loaded: false,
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

    fn apply_event_rows(&mut self, fetched: Vec<SessionEventRow>) {
        if fetched.is_empty() {
            return;
        }
        if let Some(last) = fetched.last() {
            self.event_watermark = last.seq;
        }
        self.stored_events
            .extend(fetched.into_iter().map(stored_event));
        self.stored_events_snapshot = None;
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

    fn apply_attempt_rows(&mut self, fetched: Vec<HarnessModelAttemptRow>) {
        for row in fetched {
            if row.started_at > self.attempt_watermark {
                self.attempt_watermark = row.started_at;
            }
            match self.attempt_rows.binary_search_by(|existing| {
                (existing.started_at, existing.id.as_str()).cmp(&(row.started_at, row.id.as_str()))
            }) {
                Ok(index) => self.attempt_rows[index] = row,
                Err(index) => self.attempt_rows.insert(index, row),
            }
        }
    }

    pub(super) fn events(&self) -> &[StoredEvent] {
        &self.stored_events
    }

    pub(super) fn stored_events_arc(&mut self) -> Arc<[StoredEvent]> {
        if let Some(snapshot) = &self.stored_events_snapshot {
            return Arc::clone(snapshot);
        }
        let snapshot: Arc<[StoredEvent]> = Arc::from(self.stored_events.as_slice());
        self.stored_events_snapshot = Some(Arc::clone(&snapshot));
        snapshot
    }

    pub(super) fn attempts(&self) -> &[HarnessModelAttemptRow] {
        &self.attempt_rows
    }

    /// Whether any cached attempt is still marked `started`.
    pub(super) fn has_stale_attempts(&self) -> bool {
        self.attempt_rows
            .iter()
            .any(|attempt| attempt.state == "started")
    }

    /// Cached attempts still marked `started` from a dead owner.
    pub(super) fn stale_attempts(&self) -> impl Iterator<Item = &HarnessModelAttemptRow> {
        self.attempt_rows
            .iter()
            .filter(|attempt| attempt.state == "started")
    }

    /// Mirrors a successful stale-attempt abort commit into the cache.
    pub(super) fn mark_stale_attempts_aborted(&mut self) {
        for attempt in &mut self.attempt_rows {
            if attempt.state == "started" {
                attempt.state = "aborted".to_owned();
            }
        }
    }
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
        assert!(history.stored_events_arc().is_empty());

        history.apply_event_rows(vec![event_row(1), event_row(2)]);
        assert_eq!(history.event_watermark, 2);
        assert_eq!(
            history
                .events()
                .iter()
                .map(|row| row.seq)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        let events = history.stored_events_arc();
        assert!(Arc::ptr_eq(&events, &history.stored_events_arc()));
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
        assert_eq!(history.stored_events_arc().len(), 3);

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
                .attempts()
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec!["matt_a", "matt_b"]
        );

        // Incremental refresh starts at the watermark: an updated row sharing
        // the newest timestamp replaces its cached entry, while new rows at
        // the same or later timestamps are inserted in sorted order.
        history.apply_attempt_rows(vec![
            attempt_at("matt_b", 20, "aborted"),
            attempt_at("matt_c", 20, "completed"),
            attempt_at("matt_d", 30, "started"),
        ]);
        assert_eq!(
            history.attempt_watermark,
            OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(30)
        );
        let rows = history.attempts();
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

        // Rows older than the watermark never lower it.
        history.apply_attempt_rows(vec![attempt_at("matt_old", 5, "completed")]);
        assert_eq!(
            history.attempt_watermark,
            OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(30)
        );
        assert_eq!(
            history
                .attempts()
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
        assert!(history.has_stale_attempts());
        assert_eq!(
            history
                .stale_attempts()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec!["matt_a", "matt_c"]
        );

        history.mark_stale_attempts_aborted();
        assert!(!history.has_stale_attempts());
        assert!(history.stale_attempts().next().is_none());
        assert_eq!(
            history
                .attempts()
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
        assert!(!empty.has_stale_attempts());
        empty.mark_stale_attempts_aborted();
        assert!(empty.attempts().is_empty());
    }
}
