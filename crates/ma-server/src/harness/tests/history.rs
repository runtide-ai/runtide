// SPDX-License-Identifier: Apache-2.0

//! Unit tests for incremental thread-filtered event snapshots in
//! [`super::super::history::HarnessHistory`].

use std::sync::Arc;

use ma_store::sessions::SessionEventRow;
use serde_json::json;
use time::OffsetDateTime;

use super::super::history::HarnessHistory;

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
