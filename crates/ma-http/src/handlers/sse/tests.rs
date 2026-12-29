// SPDX-License-Identifier: Apache-2.0

use ma_store::SessionPreview;
use serde_json::json;

use super::preview::MAX_PENDING_PREVIEW_EVENTS;
use super::*;
use crate::session_fanout::canonical_frame;

fn preview(event: &str, data: serde_json::Value) -> SessionPreview {
    SessionPreview {
        session_id: "sess_1".to_owned(),
        thread_id: Some("thr_1".to_owned()),
        event: event.to_owned(),
        data,
    }
}

fn message_start(id: &str) -> SessionPreview {
    preview(
        "event_start",
        json!({"type": "event_start", "event": {"id": id, "type": "agent.message"}}),
    )
}

fn message_delta(id: &str) -> SessionPreview {
    preview(
        "event_delta",
        json!({"type": "event_delta", "event_id": id, "delta": {"type": "content_delta"}}),
    )
}

#[tokio::test]
async fn send_canonical_stops_when_fence_watch_is_dead() {
    let (tx, mut rx) = mpsc::channel(1);
    let (_alive_tx, alive_rx) = tokio::sync::watch::channel(false);
    let mut fence_watch = FenceWatch {
        receiver: Some(alive_rx),
    };
    assert!(
        !fence_watch
            .send_canonical(&tx, Bytes::from_static(b"x"))
            .await
    );
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn send_canonical_aborts_when_fence_revokes_during_backpressure() {
    let (tx, mut rx) = mpsc::channel(1);
    tx.try_send(Ok(Bytes::from_static(b"queued")))
        .expect("queued frame");
    let (alive_tx, alive_rx) = tokio::sync::watch::channel(true);
    let mut fence_watch = FenceWatch {
        receiver: Some(alive_rx),
    };
    let revoke = async {
        tokio::task::yield_now().await;
        alive_tx.send_replace(false);
    };
    let (delivered, ()) = tokio::join!(
        fence_watch.send_canonical(&tx, Bytes::from_static(b"blocked")),
        revoke,
    );
    assert!(!delivered);
    assert_eq!(
        rx.try_recv()
            .expect("queued frame")
            .expect("frame")
            .as_ref(),
        b"queued"
    );
    assert!(rx.try_recv().is_err());
}

#[test]
fn session_deleted_matches_session_and_thread_views_as_terminal() {
    let mut frame = SessionEventFrame {
        seq: 7,
        thread_id: None,
        primary_visible: true,
        event_type: SESSION_DELETED_EVENT_TYPE.to_owned(),
        event_id: Some("sevt_delete".to_owned()),
        frame: Bytes::from_static(b"event: session.deleted\nid: 7\ndata: {}\n\n"),
        primary_frame: None,
    };
    assert!(frame_matches_stream(&frame, true, None));
    assert!(frame_matches_stream(&frame, false, Some("thrd_child")));
    assert!(frame_is_terminal(&frame, true));
    assert!(frame_is_terminal(&frame, false));
    frame.event_type = "agent.message".to_owned();
    frame.thread_id = Some("thrd_child".to_owned());
    assert!(frame_matches_stream(&frame, false, Some("thrd_child")));
    assert!(!frame_matches_stream(&frame, false, Some("thrd_other")));
    assert!(!frame_is_terminal(&frame, false));
}

#[test]
fn fallback_polling_only_runs_without_notifications() {
    assert_eq!(fallback_poll_interval(true), None);
    assert_eq!(fallback_poll_interval(false), Some(FALLBACK_POLL_INTERVAL));
}

#[test]
fn frames_include_expected_event_and_payload_fields() {
    let preview = preview(
        "event_start",
        json!({"type": "event_start", "event": {"id": "evt_1", "type": "agent.message"}}),
    );
    let frame = preview.sse_frame();
    assert_eq!(
        std::str::from_utf8(&frame).expect("utf8"),
        "event: event_start\ndata: {\"type\":\"event_start\",\"event\":{\"id\":\"evt_1\",\"type\":\"agent.message\"}}\n\n"
    );

    let canonical = canonical_frame("agent.message", 7, &json!({"id": "evt_1"}));
    assert_eq!(
        std::str::from_utf8(&canonical).expect("utf8"),
        "event: agent.message\nid: 7\ndata: {\"id\":\"evt_1\"}\n\n"
    );
}

#[test]
fn requested_event_deltas_collects_only_requested_values() {
    let query = vec![
        ("event_deltas[]".to_owned(), "agent.message".to_owned()),
        ("event_deltas[]".to_owned(), "agent.thinking".to_owned()),
        ("replay".to_owned(), "1".to_owned()),
    ];
    let requested = requested_event_deltas(&query);
    assert_eq!(
        requested,
        BTreeSet::from(["agent.message".to_owned(), "agent.thinking".to_owned()])
    );
}

#[test]
fn preview_filter_emits_only_requested_event_types() {
    let mut filter = PreviewFilter::new(BTreeSet::from(["agent.message".to_owned()]));
    let thinking_start = preview(
        "event_start",
        json!({"type": "event_start", "event": {"id": "evt_t", "type": "agent.thinking"}}),
    );
    assert!(!filter.accept(&thinking_start));
    assert!(!filter.accept(&message_delta("evt_t")));

    assert!(filter.accept(&message_start("evt_m")));
    assert!(filter.accept(&message_delta("evt_m")));
    assert!(!filter.accept(&message_delta("evt_unknown")));
    assert!(!filter.accept(&preview("other_frame", json!({"type": "other_frame"}))));
}

#[test]
fn preview_filter_suppresses_frames_after_canonical_event() {
    let mut filter = PreviewFilter::new(BTreeSet::from(["agent.message".to_owned()]));
    assert!(filter.accept(&message_start("evt_m")));
    filter.mark_canonical("evt_m");
    assert!(!filter.accept(&message_delta("evt_m")));
    assert!(!filter.accept(&message_start("evt_m")));
}

#[test]
fn preview_filter_emits_one_start_per_event_id() {
    let mut filter = PreviewFilter::new(BTreeSet::from(["agent.message".to_owned()]));
    assert!(filter.accept(&message_start("evt_m")));
    assert!(!filter.accept(&message_start("evt_m")));
    assert!(filter.accept(&message_delta("evt_m")));
    filter.mark_canonical("evt_m");
    assert!(!filter.accept(&message_delta("evt_m")));
}

#[test]
fn preview_filter_caps_and_clears_pending_ids() {
    let mut filter = PreviewFilter::new(BTreeSet::from(["agent.message".to_owned()]));
    for index in 0..MAX_PENDING_PREVIEW_EVENTS {
        assert!(filter.accept(&message_start(&format!("evt_{index}"))));
    }
    assert!(filter.accept(&message_start("evt_overflow")));
    assert!(!filter.accept(&message_delta("evt_0")));
    assert!(filter.accept(&message_delta("evt_overflow")));
    filter.clear_pending();
    assert!(!filter.accept(&message_delta("evt_overflow")));
    assert!(filter.accept(&message_start("evt_after_clear")));
}

#[test]
fn preview_filter_enforces_agent_thinking_start_only() {
    let official_start = preview(
        "event_start",
        json!({"type": "event_start", "event": {"id": "evt_t", "type": "agent.thinking"}}),
    );
    let official_delta = preview(
        "event_delta",
        json!({
            "type": "event_delta",
            "event_id": "evt_t",
            "delta": {
                "type": "content_delta",
                "index": 0,
                "content": {"type": "thinking", "text": "chunk"}
            }
        }),
    );
    let mut official_only = PreviewFilter::new(BTreeSet::from(["agent.thinking".to_owned()]));
    assert!(official_only.accept(&official_start));
    assert!(
        !official_only.accept(&official_delta),
        "official agent.thinking never carries content deltas"
    );

    let mut filter = PreviewFilter::new(BTreeSet::from([
        "agent.thinking".to_owned(),
        "runtide.thinking".to_owned(),
    ]));
    assert!(filter.accept(&official_start));
    assert!(!filter.accept(&official_delta));

    let extension_start = preview(
        "event_start",
        json!({"type": "event_start", "event": {"id": "evt_rt", "type": "runtide.thinking"}}),
    );
    let extension_delta = preview(
        "event_delta",
        json!({
            "type": "event_delta",
            "event_id": "evt_rt",
            "delta": {
                "type": "content_delta",
                "index": 0,
                "content": {"type": "thinking", "text": "piece"}
            }
        }),
    );
    assert!(filter.accept(&extension_start));
    assert!(filter.accept(&extension_delta));
    filter.mark_canonical("evt_rt");
    assert!(
        !filter.accept(&extension_delta),
        "canonical settle suppresses live extension previews"
    );
}

#[test]
fn preview_filter_rejects_extension_frames_for_official_only_requests() {
    let mut filter = PreviewFilter::new(BTreeSet::from([
        "agent.message".to_owned(),
        "agent.thinking".to_owned(),
    ]));
    let extension_start = preview(
        "event_start",
        json!({"type": "event_start", "event": {"id": "evt_rt", "type": "runtide.thinking"}}),
    );
    assert!(!filter.accept(&extension_start));
    assert!(!filter.accept(&message_delta("evt_rt")));
}

#[test]
fn stream_query_accepts_thinking_extension_and_rejects_unknown_deltas() {
    let query = vec![("event_deltas[]".to_owned(), "runtide.thinking".to_owned())];
    assert!(
        crate::handlers::session_events::stream_after_seq(None, &query)
            .expect("extension delta value accepted")
            .is_none()
    );
    for invalid in ["runtide.unknown", "agent.tool_use", ""] {
        let query = vec![("event_deltas[]".to_owned(), invalid.to_owned())];
        let error = crate::handlers::session_events::stream_after_seq(None, &query)
            .expect_err("unknown delta value rejected");
        assert!(format!("{error:?}").contains("unsupported event_deltas value"));
    }
}

#[tokio::test]
async fn dropped_preview_start_rolls_back_pairing_to_prevent_orphan_deltas() {
    let mut filter = PreviewFilter::new(BTreeSet::from(["agent.message".to_owned()]));
    let (tx, mut rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(1);
    tx.try_send(Ok(Bytes::from_static(b"busy")))
        .expect("fill preview channel");
    let start = SessionPreviewFrame::new(message_start("evt_m"));
    assert_eq!(
        deliver_preview(&mut filter, &tx, &start),
        PreviewDelivery::Accepted
    );
    assert!(
        !filter.accept(&message_delta("evt_m")),
        "a dropped start must not leave delta pairing registered"
    );
    assert!(
        filter.accept(&message_start("evt_m")),
        "rollback must allow a later start for the same event id"
    );
    assert_eq!(
        rx.try_recv().expect("queued frame").expect("frame"),
        Bytes::from_static(b"busy")
    );

    let mut filter = PreviewFilter::new(BTreeSet::from(["agent.message".to_owned()]));
    let start = SessionPreviewFrame::new(message_start("evt_m"));
    assert_eq!(
        deliver_preview(&mut filter, &tx, &start),
        PreviewDelivery::Accepted
    );
    assert_eq!(
        deliver_preview(
            &mut filter,
            &tx,
            &SessionPreviewFrame::new(message_delta("evt_m"))
        ),
        PreviewDelivery::Accepted
    );
    assert!(
        filter.accept(&message_delta("evt_m")),
        "a dropped delta must keep the delivered start registration"
    );
}

#[test]
fn preview_filter_tracks_multiple_requested_types() {
    let mut filter = PreviewFilter::new(BTreeSet::from([
        "agent.message".to_owned(),
        "agent.thinking".to_owned(),
    ]));
    let thinking_start = preview(
        "event_start",
        json!({"type": "event_start", "event": {"id": "evt_t", "type": "agent.thinking"}}),
    );
    assert!(filter.accept(&thinking_start));
    assert!(
        !filter.accept(&message_delta("evt_t")),
        "official agent.thinking deltas are rejected even when requested"
    );
    assert!(filter.accept(&message_start("evt_m")));
    assert!(filter.accept(&message_delta("evt_m")));
}

#[test]
fn previews_are_thread_scoped_for_session_primary_and_child_streams() {
    // Session stream: thread_id None resolves to the primary preview scope.
    assert!(preview_matches_stream(
        Some("sthr_primary"),
        true,
        Some("sthr_primary")
    ));
    assert!(preview_matches_stream(None, true, Some("sthr_primary")));
    assert!(!preview_matches_stream(
        Some("sthr_child"),
        true,
        Some("sthr_primary")
    ));
    // Primary thread stream: same primary scope, never child previews.
    assert!(!preview_matches_stream(
        Some("sthr_child"),
        true,
        Some("sthr_primary")
    ));
    // Child thread stream: only that child's previews.
    assert!(preview_matches_stream(
        Some("sthr_child"),
        false,
        Some("sthr_child")
    ));
    assert!(!preview_matches_stream(
        Some("sthr_primary"),
        false,
        Some("sthr_child")
    ));
    assert!(!preview_matches_stream(None, false, Some("sthr_child")));
}
