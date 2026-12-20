// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn canonical_frame_preserves_event_and_sequence_fields() {
    let frame = canonical_frame("agent.message", 7, &serde_json::json!({"id": "sevt_1"}));
    assert_eq!(
        std::str::from_utf8(&frame).expect("utf8"),
        "event: agent.message\nid: 7\ndata: {\"id\":\"sevt_1\"}\n\n"
    );
}

#[tokio::test]
async fn watch_fence_replaces_a_dead_watch() {
    let store = Store::connect_lazy("postgres://runtide:runtide@localhost:5432/runtide")
        .expect("lazy store");
    let fanout = SessionEventFanout::new(store);
    let fence = SessionFence {
        workspace_id: "ws_test".to_owned(),
        session_id: "sesn_test".to_owned(),
        work_id: "work_test".to_owned(),
        token_id: "tok_test".to_owned(),
        claim_generation: 1,
    };
    let old_watch = fanout.watch_fence(&fence).await.expect("first watch");
    assert!(*old_watch.borrow());
    fanout.fences.force_dead_for_test(&fence);
    assert!(!*old_watch.borrow());
    let new_watch = fanout.watch_fence(&fence).await.expect("replacement watch");
    assert!(*new_watch.borrow());
    assert!(!*old_watch.borrow());
}

fn stored_row(event_type: &str, seq: i64, data: serde_json::Value) -> SessionEventRow {
    SessionEventRow {
        workspace_id: "ws_test".to_owned(),
        session_id: "sesn_test".to_owned(),
        seq,
        id: "evt_frame".to_owned(),
        thread_id: Some("sthr_test".to_owned()),
        event_type: event_type.to_owned(),
        data,
        primary_visible: true,
        created_at: time::OffsetDateTime::UNIX_EPOCH,
    }
}

fn frame_data(frame: &SessionEventFrame) -> serde_json::Value {
    let text = std::str::from_utf8(&frame.frame).expect("utf8 frame");
    let data_line = text
        .lines()
        .find(|line| line.starts_with("data: "))
        .expect("data line");
    serde_json::from_str(data_line.trim_start_matches("data: ")).expect("data json")
}

#[test]
fn compacted_frame_strips_internal_checkpoint_fields() {
    let row = stored_row(
        ma_harness::events::THREAD_CONTEXT_COMPACTED_EVENT_TYPE,
        9,
        serde_json::json!({
            "type": "agent.thread_context_compacted",
            "id": "evt_frame",
            "processed_at": "2026-12-19T00:00:00Z",
            "summary": "internal summary",
            "boundary_seq": 8,
            "boundary_event_id": "evt_boundary",
            "tokens_before": 9_000,
            "trigger": "auto"
        }),
    );
    let frame = SessionEventFrame::from_row(&row, Some("sthr_test"));
    assert_eq!(frame.event_type, "agent.thread_context_compacted");
    assert_eq!(frame.event_id.as_deref(), Some("evt_frame"));
    let text = std::str::from_utf8(&frame.frame).expect("utf8 frame");
    assert!(
        text.starts_with("event: agent.thread_context_compacted\nid: 9\ndata: "),
        "unexpected frame prefix: {text}"
    );
    let data = frame_data(&frame);
    let object = data.as_object().expect("data object");
    assert_eq!(object.len(), 3);
    for key in ["type", "id", "processed_at"] {
        assert!(object.contains_key(key), "missing {key}");
    }
    for internal in [
        "summary",
        "boundary_seq",
        "boundary_event_id",
        "tokens_before",
        "trigger",
    ] {
        assert!(
            !object.contains_key(internal),
            "internal field {internal} leaked into SSE frame"
        );
    }
}

#[test]
fn normal_event_frame_keeps_full_payload() {
    let data = serde_json::json!({
        "type": "agent.message",
        "id": "evt_frame",
        "processed_at": "2026-12-19T00:00:01Z",
        "content": [{"type": "text", "text": "hello"}]
    });
    let row = stored_row("agent.message", 10, data.clone());
    let frame = SessionEventFrame::from_row(&row, Some("sthr_test"));
    assert_eq!(frame.event_type, "agent.message");
    assert_eq!(frame.event_id.as_deref(), Some("evt_frame"));
    let text = std::str::from_utf8(&frame.frame).expect("utf8 frame");
    assert!(
        text.starts_with("event: agent.message\nid: 10\ndata: "),
        "unexpected frame prefix: {text}"
    );
    assert_eq!(frame_data(&frame), data);
}

mod render_projection {
    use super::*;

    fn stored_event_row(event_type: &str, data: serde_json::Value) -> SessionEventRow {
        SessionEventRow {
            workspace_id: "ws_test".to_owned(),
            session_id: "sesn_test".to_owned(),
            seq: 42,
            id: "evt_compact".to_owned(),
            thread_id: Some("sthr_test".to_owned()),
            event_type: event_type.to_owned(),
            data,
            primary_visible: true,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
        }
    }

    #[test]
    fn session_event_strips_compaction_checkpoint_internals() {
        let row = stored_event_row(
            ma_harness::events::THREAD_CONTEXT_COMPACTED_EVENT_TYPE,
            serde_json::json!({
                "type": "agent.thread_context_compacted",
                "id": "evt_compact",
                "processed_at": "2026-12-19T00:00:00Z",
                "summary": "internal summary",
                "boundary_seq": 41,
                "boundary_event_id": "evt_boundary",
                "tokens_before": 9_000,
                "trigger": "auto"
            }),
        );
        let projected = crate::render::session_event(&row);
        assert_eq!(
            projected,
            serde_json::json!({
                "type": "agent.thread_context_compacted",
                "id": "evt_compact",
                "processed_at": "2026-12-19T00:00:00Z"
            })
        );
        let object = projected.as_object().expect("projected object");
        assert_eq!(object.len(), 3);
        for key in ["type", "id", "processed_at"] {
            assert!(object.contains_key(key), "missing {key}");
        }
        for internal in [
            "summary",
            "boundary_seq",
            "boundary_event_id",
            "tokens_before",
            "trigger",
        ] {
            assert!(
                !object.contains_key(internal),
                "internal field {internal} leaked"
            );
        }
    }

    #[test]
    fn session_event_passes_normal_events_through_unchanged() {
        let data = serde_json::json!({
            "type": "agent.message",
            "id": "evt_message",
            "processed_at": "2026-12-19T00:00:01Z",
            "content": [{"type": "text", "text": "hello"}]
        });
        let row = stored_event_row("agent.message", data.clone());
        assert_eq!(crate::render::session_event(&row), data);
    }
}
