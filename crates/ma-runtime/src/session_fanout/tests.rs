// SPDX-License-Identifier: Apache-2.0

use ma_store::sessions::SessionStreamState;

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

fn test_fence() -> SessionFence {
    SessionFence {
        workspace_id: "ws_test".to_owned(),
        session_id: "sesn_test".to_owned(),
        work_id: "work_test".to_owned(),
        token_id: "tok_test".to_owned(),
        claim_generation: 1,
    }
}

#[tokio::test]
async fn installed_shutdown_stops_fence_monitor() {
    let store = Store::connect_lazy("postgres://runtide:runtide@localhost:5432/runtide")
        .expect("lazy store");
    let fanout = SessionEventFanout::new(store);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    fanout.install_shutdown(shutdown_rx);
    let _watch = fanout.watch_fence(&test_fence()).await.expect("watch");
    let monitor = fanout
        .fences
        .take_monitor_handle_for_test()
        .expect("monitor started");
    shutdown_tx.send(true).expect("signal shutdown");
    tokio::time::timeout(Duration::from_secs(2), monitor)
        .await
        .expect("fence monitor exits on shutdown")
        .expect("fence monitor task completes cleanly");
}

#[tokio::test]
async fn session_pump_exits_on_shutdown() {
    let store = Store::connect_lazy("postgres://runtide:runtide@localhost:5432/runtide")
        .expect("lazy store");
    let (tx, _rx) = broadcast::channel(4);
    let channel = Arc::new(SessionChannel::new(
        "ws_test".to_owned(),
        "sesn_test".to_owned(),
        "sthr_test".to_owned(),
        tx,
        0,
    ));
    let registry = Arc::new(ChannelRegistry::default());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let pump = tokio::spawn(run_session_pump(
        store,
        registry,
        channel,
        Some(shutdown_rx),
    ));
    shutdown_tx.send(true).expect("signal shutdown");
    tokio::time::timeout(Duration::from_secs(2), pump)
        .await
        .expect("session pump exits on shutdown")
        .expect("session pump task completes cleanly");
}

#[tokio::test]
async fn fanout_listener_exits_on_shutdown() {
    let store = Store::connect_lazy("postgres://runtide:runtide@localhost:5432/runtide")
        .expect("lazy store");
    let channels = Arc::new(ChannelRegistry::default());
    let (_events_tx, events_rx) = broadcast::channel(4);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let listener = tokio::spawn(run_fanout_listener(
        store,
        channels,
        events_rx,
        Some(shutdown_rx),
    ));
    shutdown_tx.send(true).expect("signal shutdown");
    tokio::time::timeout(Duration::from_secs(2), listener)
        .await
        .expect("fanout listener exits on shutdown")
        .expect("fanout listener task completes cleanly");
}

fn registry_channel(primary_thread_id: &str) -> Arc<SessionChannel> {
    let (tx, _) = broadcast::channel(8);
    Arc::new(SessionChannel::new(
        "ws_test".to_owned(),
        "sesn_test".to_owned(),
        primary_thread_id.to_owned(),
        tx,
        3,
    ))
}

fn insert_channel(registry: &ChannelRegistry, channel: &Arc<SessionChannel>) {
    registry
        .shard(&channel.session_id)
        .lock()
        .expect("registry lock")
        .insert(channel.session_id.clone(), Arc::downgrade(channel));
}

#[test]
fn subscription_exposes_resolved_state_and_broadcasts_frames() {
    let channel = registry_channel("sthr_primary");
    let mut subscription = channel.subscribe(true, 9);
    assert_eq!(subscription.primary_thread_id, "sthr_primary");
    assert_eq!(subscription.max_seq, 9);
    assert!(subscription.terminated);
    assert_eq!(channel.tx.receiver_count(), 1);
    let row = stored_row("agent.message", 1, serde_json::json!({"id": "sevt_1"}));
    let frame = SessionEventFrame::from_row(&row, Some("sthr_primary"));
    channel.tx.send(frame).expect("broadcast frame");
    let received = subscription.receiver.try_recv().expect("frame");
    assert_eq!(received.seq, 1);
}

#[test]
fn registry_subscribe_existing_returns_cached_metadata() {
    let registry = ChannelRegistry::default();
    let channel = registry_channel("sthr_primary");
    insert_channel(&registry, &channel);
    let state = SessionStreamState {
        primary_thread_id: "sthr_primary".to_owned(),
        terminated: true,
        max_seq: 12,
    };
    let subscription = registry
        .subscribe_existing(&channel.session_id, &state)
        .expect("existing subscription");
    assert_eq!(subscription.primary_thread_id, "sthr_primary");
    assert_eq!(subscription.max_seq, 12);
    assert!(subscription.terminated);
    assert_eq!(channel.tx.receiver_count(), 1);
}

#[test]
fn retire_channel_removes_only_current_empty_entry() {
    let registry = ChannelRegistry::default();
    let channel = registry_channel("sthr_primary");
    insert_channel(&registry, &channel);
    assert!(retire_channel(&registry, &channel));
    assert!(registry.get(&channel.session_id).is_none());

    let old = registry_channel("sthr_primary");
    let replacement = registry_channel("sthr_primary");
    insert_channel(&registry, &replacement);
    assert!(retire_channel(&registry, &old));
    assert!(registry.get(&replacement.session_id).is_some());
}

#[test]
fn retire_channel_keeps_channel_with_active_subscriber() {
    let registry = ChannelRegistry::default();
    let channel = registry_channel("sthr_primary");
    let _subscription = channel.subscribe(false, 0);
    insert_channel(&registry, &channel);
    assert!(!retire_channel(&registry, &channel));
    assert!(registry.get(&channel.session_id).is_some());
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

#[tokio::test]
async fn publish_committed_delivers_contiguous_skips_dups_and_wakes_pump_on_gap() {
    let channel = registry_channel("sthr_primary"); // initial published_seq = 3
    let mut sub = channel.subscribe(false, 3);
    // Duplicate (seq <= 3) + contiguous (4, 5) provided out-of-order.
    let rows = vec![
        stored_row("agent.message", 5, serde_json::json!({"id": "e5"})),
        stored_row("agent.message", 3, serde_json::json!({"id": "e3"})),
        stored_row("agent.message", 4, serde_json::json!({"id": "e4"})),
    ];
    channel.publish_committed(&rows);
    assert_eq!(channel.published_seq(), 5);
    assert_eq!(sub.receiver.try_recv().expect("seq 4").seq, 4);
    assert_eq!(sub.receiver.try_recv().expect("seq 5").seq, 5);
    assert!(sub.receiver.try_recv().is_err());

    // Gap (seq 7 while published_seq == 5) must NOT publish 7 and MUST wake the pump.
    let wake_wait = channel.wake.notified();
    tokio::pin!(wake_wait);
    channel.publish_committed(&[stored_row(
        "agent.message",
        7,
        serde_json::json!({"id": "e7"}),
    )]);
    assert_eq!(channel.published_seq(), 5);
    assert!(sub.receiver.try_recv().is_err());
    tokio::time::timeout(Duration::from_millis(200), wake_wait)
        .await
        .expect("gap must wake session pump");

    // Pumped catch-up [5, 6, 7] skips already-published 5 and delivers 6, 7 in order.
    assert!(channel.publish_pumped(&[
        stored_row("agent.message", 5, serde_json::json!({"id": "e5"})),
        stored_row("agent.message", 6, serde_json::json!({"id": "e6"})),
        stored_row("agent.message", 7, serde_json::json!({"id": "e7"})),
    ]));
    assert_eq!(channel.published_seq(), 7);
    assert_eq!(sub.receiver.try_recv().expect("seq 6").seq, 6);
    assert_eq!(sub.receiver.try_recv().expect("seq 7").seq, 7);
}

#[tokio::test]
async fn fanout_listener_skips_wake_when_max_seq_already_published_and_wakes_on_newer() {
    let store = Store::connect_lazy("postgres://runtide:runtide@localhost:5432/runtide")
        .expect("lazy store");
    let channels = Arc::new(ChannelRegistry::default());
    let channel = registry_channel("sthr_primary"); // published_seq = 3
    let _sub = channel.subscribe(false, 3);
    insert_channel(&channels, &channel);
    let (events_tx, events_rx) = broadcast::channel(8);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let listener = tokio::spawn(run_fanout_listener(
        store,
        Arc::clone(&channels),
        events_rx,
        Some(shutdown_rx),
    ));

    // Already-published notice (max_seq = 3) must NOT wake the pump.
    let wake_before = channel.wake.notified();
    tokio::pin!(wake_before);
    events_tx
        .send(SessionEventNotice {
            workspace_id: Some("ws_test".to_owned()),
            session_id: "sesn_test".to_owned(),
            max_seq: Some(3),
        })
        .expect("send stale notice");
    tokio::task::yield_now().await;
    assert!(
        tokio::time::timeout(Duration::from_millis(50), wake_before.as_mut())
            .await
            .is_err(),
        "already-published max_seq must not trigger pump wake"
    );

    // Newer notice (max_seq = 4) MUST wake the pump.
    events_tx
        .send(SessionEventNotice {
            workspace_id: Some("ws_test".to_owned()),
            session_id: "sesn_test".to_owned(),
            max_seq: Some(4),
        })
        .expect("send newer notice");
    tokio::time::timeout(Duration::from_secs(1), wake_before)
        .await
        .expect("newer max_seq must wake session pump");

    shutdown_tx.send(true).expect("shutdown");
    listener.await.expect("listener exit");
}
