// SPDX-License-Identifier: Apache-2.0

//! Unit tests for incremental thread-filtered event snapshots in
//! [`super::super::history::HarnessHistory`].

use std::collections::HashMap;
use std::sync::Arc;

use ma_harness::context::AttemptState;
use ma_store::harness::HarnessModelAttemptRow;
use ma_store::sessions::SessionEventRow;
use serde_json::json;
use time::OffsetDateTime;

use super::super::history::HarnessHistory;
use super::super::support::attempt_map;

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

#[test]
fn thread_event_snapshots_are_incremental_and_reused() {
    let mut history = HarnessHistory::new();
    let mut own = event_row(1);
    own.thread_id = Some("thr_a".to_owned());
    let mut other = event_row(2);
    other.thread_id = Some("thr_b".to_owned());
    let mut shared = event_row(3);
    shared.thread_id = None;
    history.apply_event_rows(vec![own, other, shared]);

    let snapshot = history.thread_events_arc("thr_a");
    assert_eq!(
        snapshot.iter().map(|row| row.seq).collect::<Vec<_>>(),
        vec![1, 3]
    );
    assert!(Arc::ptr_eq(&snapshot, &history.thread_events_arc("thr_a")));

    // Appending another thread's event keeps the cached snapshot shared.
    let mut second_other = event_row(4);
    second_other.thread_id = Some("thr_b".to_owned());
    history.apply_event_rows(vec![second_other]);
    let reused = history.thread_events_arc("thr_a");
    assert!(Arc::ptr_eq(&snapshot, &reused));
    assert_eq!(
        reused.iter().map(|row| row.seq).collect::<Vec<_>>(),
        vec![1, 3]
    );

    // Appending a matching event rebuilds in sequence order and replaces the
    // old snapshot.
    let mut matching = event_row(5);
    matching.thread_id = Some("thr_a".to_owned());
    history.apply_event_rows(vec![matching]);
    let updated = history.thread_events_arc("thr_a");
    assert!(!Arc::ptr_eq(&snapshot, &updated));
    assert_eq!(
        updated.iter().map(|row| row.seq).collect::<Vec<_>>(),
        vec![1, 3, 5]
    );
    assert!(Arc::ptr_eq(&updated, &history.thread_events_arc("thr_a")));

    // Switching threads filters independently without disturbing ordering.
    let other_snapshot = history.thread_events_arc("thr_b");
    assert_eq!(
        other_snapshot.iter().map(|row| row.seq).collect::<Vec<_>>(),
        vec![2, 3, 4]
    );
    assert_eq!(
        history
            .thread_events_arc("thr_a")
            .iter()
            .map(|row| row.seq)
            .collect::<Vec<_>>(),
        vec![1, 3, 5]
    );
}

fn attempt_row(
    id: &str,
    start_event_id: &str,
    thread_id: &str,
    started_at_secs: i64,
    text: &str,
) -> HarnessModelAttemptRow {
    HarnessModelAttemptRow {
        id: id.to_owned(),
        workspace_id: "wrk_test".to_owned(),
        session_id: "ses_test".to_owned(),
        thread_id: thread_id.to_owned(),
        run_id: "run_test".to_owned(),
        start_event_id: start_event_id.to_owned(),
        provider_id: "mock".to_owned(),
        wire_model: "mock-model".to_owned(),
        request_manifest: json!({
            "system_sha256": "sys",
            "tool_count": 2,
            "tools_sha256": "tools",
        }),
        state: "completed".to_owned(),
        provider_state: json!({
            "message": {"content": [{"type": "text", "text": text}]}
        }),
        usage: json!({}),
        error: None,
        started_at: OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(started_at_secs),
        ended_at: None,
    }
}

type CanonicalStates = Vec<(
    String,
    String,
    String,
    Option<String>,
    Option<usize>,
    Option<String>,
    Option<String>,
)>;

fn canonical_states(states: &HashMap<String, AttemptState>) -> CanonicalStates {
    let mut entries = states
        .iter()
        .map(|(key, state)| {
            (
                key.clone(),
                state.provider_id.clone(),
                state.wire_model.clone(),
                state.message.as_ref().map(|message| message.text()),
                state
                    .manifest
                    .as_ref()
                    .and_then(|manifest| manifest.tool_count),
                state
                    .manifest
                    .as_ref()
                    .and_then(|manifest| manifest.system_sha256.clone()),
                state
                    .manifest
                    .as_ref()
                    .and_then(|manifest| manifest.tools_sha256.clone()),
            )
        })
        .collect::<Vec<_>>();
    entries.sort();
    entries
}

#[test]
fn attempt_state_cache_tracks_rows_incrementally_and_matches_full_rebuild() {
    let mut history = HarnessHistory::new();
    history.apply_attempt_rows(vec![
        attempt_row("matt_a", "sevt_a", "thr_a", 10, "first"),
        attempt_row("matt_b", "sevt_b", "thr_b", 20, "other"),
    ]);

    let states_a = history.take_attempt_states("thr_a");
    assert_eq!(states_a.len(), 1);
    let state_a = &states_a["sevt_a"];
    assert_eq!(state_a.provider_id, "mock");
    assert_eq!(state_a.wire_model, "mock-model");
    assert_eq!(
        state_a.message.as_ref().map(|message| message.text()),
        Some("first".to_owned())
    );
    assert_eq!(
        state_a
            .manifest
            .as_ref()
            .and_then(|manifest| manifest.tool_count),
        Some(2)
    );
    assert_eq!(
        canonical_states(&states_a),
        canonical_states(&attempt_map(&history.attempts_for_thread("thr_a")))
    );
    history.restore_attempt_states("thr_a", states_a);

    // Updating an existing row refreshes its cached state in place.
    history.apply_attempt_rows(vec![attempt_row(
        "matt_a", "sevt_a", "thr_a", 10, "updated",
    )]);
    let states_a = history.take_attempt_states("thr_a");
    assert_eq!(
        states_a["sevt_a"]
            .message
            .as_ref()
            .map(|message| message.text()),
        Some("updated".to_owned())
    );
    history.restore_attempt_states("thr_a", states_a);

    // Other thread caches remain independent.
    let states_b = history.take_attempt_states("thr_b");
    assert_eq!(states_b.len(), 1);
    assert_eq!(
        states_b["sevt_b"]
            .message
            .as_ref()
            .map(|message| message.text()),
        Some("other".to_owned())
    );
    history.restore_attempt_states("thr_b", states_b);

    // Replacing a row with a new start event id drops the old key.
    history.apply_attempt_rows(vec![attempt_row(
        "matt_a", "sevt_a2", "thr_a", 10, "renamed",
    )]);
    let states_a = history.take_attempt_states("thr_a");
    assert!(!states_a.contains_key("sevt_a"));
    assert_eq!(
        states_a["sevt_a2"]
            .message
            .as_ref()
            .map(|message| message.text()),
        Some("renamed".to_owned())
    );
    history.restore_attempt_states("thr_a", states_a);

    // A fresh history (process restart) derives identical state from reloaded rows.
    let mut restarted = HarnessHistory::new();
    restarted.apply_attempt_rows(history.attempts_for_thread("thr_a"));
    let reloaded = restarted.take_attempt_states("thr_a");
    assert_eq!(
        canonical_states(&reloaded),
        canonical_states(&attempt_map(&history.attempts_for_thread("thr_a")))
    );
}

#[test]
fn attempt_state_cache_moves_rows_between_threads_and_discards_stale_checkouts() {
    let mut history = HarnessHistory::new();
    history.apply_attempt_rows(vec![
        attempt_row("matt_a", "sevt_a", "thr_a", 10, "a"),
        attempt_row("matt_b", "sevt_b", "thr_b", 20, "b"),
    ]);
    let states_a = history.take_attempt_states("thr_a");
    history.restore_attempt_states("thr_a", states_a);
    let states_b = history.take_attempt_states("thr_b");
    history.restore_attempt_states("thr_b", states_b);

    // Replacing a row on another thread removes it from the old thread cache and adds it
    // to the new thread cache without rebuilding either map.
    history.apply_attempt_rows(vec![attempt_row("matt_b", "sevt_b", "thr_a", 20, "moved")]);
    let states_a = history.take_attempt_states("thr_a");
    assert_eq!(states_a.len(), 2);
    assert_eq!(
        states_a["sevt_b"]
            .message
            .as_ref()
            .map(|message| message.text()),
        Some("moved".to_owned())
    );
    history.restore_attempt_states("thr_a", states_a);
    let states_b = history.take_attempt_states("thr_b");
    assert!(states_b.is_empty());
    history.restore_attempt_states("thr_b", states_b);

    // Rows applied while a map is checked out invalidate that checkout on restore.
    let stale = history.take_attempt_states("thr_a");
    history.apply_attempt_rows(vec![
        attempt_row("matt_a", "sevt_a", "thr_a", 10, "after"),
        attempt_row("matt_c", "sevt_c", "thr_a", 30, "new"),
    ]);
    history.restore_attempt_states("thr_a", stale);
    let states = history.take_attempt_states("thr_a");
    assert_eq!(
        canonical_states(&states),
        canonical_states(&attempt_map(&history.attempts_for_thread("thr_a")))
    );
    assert_eq!(
        states["sevt_a"]
            .message
            .as_ref()
            .map(|message| message.text()),
        Some("after".to_owned())
    );
    assert!(states.contains_key("sevt_c"));
}
