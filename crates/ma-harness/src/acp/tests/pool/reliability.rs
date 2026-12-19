// SPDX-License-Identifier: Apache-2.0

//! Regression tests for pooled-process durability: unbounded frame pump, stray stdout
//! tolerance, the consecutive-undecodable-line failure cap, close_pool draining active
//! streams, and idle TTL reaping of bindings plus the idle process.

use super::*;

#[path = "reliability/mock.rs"]
mod mock;
#[path = "reliability/stream_integrity.rs"]
mod stream_integrity;
#[path = "reliability/upstream_errors.rs"]
mod upstream_errors;

/// Historical one-shot frame budget that the notification-flood mocks exceed.
pub(super) const ONE_SHOT_FRAME_BUDGET: usize = 4_096;

/// Serializes the two high-volume flood tests so they do not starve the timing-sensitive
/// permission-routing tests running in the same test binary.
static FLOOD_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn long_lived_process_survives_more_than_one_shot_frame_budget() {
    let _flood_guard = FLOOD_TESTS.lock().await;
    let fx = fixture("frames", "flood");
    let transport = fx.transport();
    let mut stream = transport
        .open(
            open_request("ws_1", "sesn_1", &["flood-turn"], None),
            OPEN_TIMEOUT,
        )
        .await
        .expect("stream survives the notification flood");
    let mut usage_updates = 0usize;
    let mut chunks = Vec::new();
    let reason = loop {
        match next_event(stream.as_mut(), "flood stream").await {
            AcpStepEvent::Update(update) => match *update {
                SessionUpdate::UsageUpdate(_) => usage_updates += 1,
                SessionUpdate::AgentMessageChunk(chunk) => {
                    if let ContentBlock::Text(text) = chunk.content {
                        chunks.push(text.text);
                    }
                }
                _ => {}
            },
            AcpStepEvent::Finished(result) => break result.finish.reason,
        }
    };
    assert_eq!(reason, FinishReason::Stop, "flood ends on end_turn");
    let emitted = fx.events("flood")[0]["frames"]
        .as_u64()
        .expect("flood frame count") as usize;
    assert!(
        emitted > ONE_SHOT_FRAME_BUDGET,
        "mock must exceed the retired frame budget, emitted {emitted}"
    );
    assert_eq!(
        usage_updates, emitted,
        "every notification past the retired budget reached the stream"
    );
    assert_eq!(chunks.len(), 1, "message chunk delivered after the flood");
    assert!(chunks[0].contains("flood-turn"));
    stream.close().await.expect("close flood stream");
    let warm_pid = fx.pid();
    assert!(
        pid_alive(warm_pid),
        "long-lived process stays alive after the flood"
    );
    let warm_session = session_of(&fx.prompts()[0]);
    let texts = open_and_drain(
        &transport,
        open_request(
            "ws_1",
            "sesn_1",
            &["full-history"],
            Some(&["second-turn-after-flood"]),
        ),
    )
    .await;
    assert_eq!(
        fx.calls("session/new").len(),
        1,
        "binding survives the flood, no second session/new"
    );
    assert_eq!(session_of(&fx.prompts()[1]), warm_session);
    assert_eq!(fx.distinct_pids(), 1, "second turn reuses the same PID");
    assert_eq!(fx.pid(), warm_pid);
    assert_eq!(fx.last_text(), "second-turn-after-flood");
    assert!(texts[0].contains("second-turn-after-flood"));
    transport.close_pool().await.expect("close pool");
    assert!(!pid_alive(warm_pid), "flood process reaped on close");
}

#[tokio::test]
async fn stray_non_json_stdout_line_is_skipped_without_killing_process() {
    let fx = fixture("stray", "stray");
    let transport = fx.transport();
    let texts = open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["stray-round"], None),
    )
    .await;
    assert_eq!(
        texts.len(),
        1,
        "message chunk after the stray line is still delivered"
    );
    assert!(texts[0].contains("stray-round"));
    assert_eq!(
        fx.events("stray").len(),
        1,
        "the mock really wrote a non-JSON stdout line"
    );
    let warm_pid = fx.pid();
    assert!(
        pid_alive(warm_pid),
        "one stray line must not fail the pooled process"
    );
    let warm_session = session_of(&fx.prompts()[0]);
    let texts = open_and_drain(
        &transport,
        open_request(
            "ws_1",
            "sesn_1",
            &["full-history"],
            Some(&["second-turn-after-stray"]),
        ),
    )
    .await;
    assert_eq!(
        fx.calls("session/new").len(),
        1,
        "binding survives the stray line"
    );
    assert_eq!(session_of(&fx.prompts()[1]), warm_session);
    assert_eq!(fx.distinct_pids(), 1, "second turn reuses the same PID");
    assert_eq!(fx.pid(), warm_pid);
    assert_eq!(
        fx.events("stray").len(),
        2,
        "the second turn survived its own stray line"
    );
    assert_eq!(fx.last_text(), "second-turn-after-stray");
    assert!(texts[0].contains("second-turn-after-stray"));
    transport.close_pool().await.expect("close pool");
    assert!(!pid_alive(warm_pid), "stray-line process reaped on close");
}

#[tokio::test]
async fn consecutive_undecodable_lines_fail_process_and_next_open_recovers() {
    let fx = fixture("bad_lines", "badlines");
    let transport = fx.transport();
    let mut stream = transport
        .open(
            open_request("ws_1", "sesn_1", &["poison-turn"], None),
            OPEN_TIMEOUT,
        )
        .await
        .expect("stream opens before the poison lines");
    let error: AcpTransportError = tokio::time::timeout(EVENT_TIMEOUT, stream.next_event())
        .await
        .expect("decode-failure deadline")
        .expect_err("the 8th consecutive undecodable line must fail the stream");
    assert!(!error.retryable, "decode-failure cap is terminal");
    assert!(
        error.message.contains("malformed ACP JSON-RPC frame"),
        "unexpected decode error: {error}"
    );
    assert_eq!(
        fx.events("bad_lines").len(),
        1,
        "the mock really wrote the undecodable run"
    );
    drop(stream);
    let poison_pid = fx.pid();
    wait_pid_dead(poison_pid).await;
    let texts = open_and_drain(
        &transport,
        open_request(
            "ws_1",
            "sesn_1",
            &["replay-after-bad-lines"],
            Some(&["ignored"]),
        ),
    )
    .await;
    assert_eq!(
        fx.distinct_pids(),
        2,
        "the decode-failure recovery spawns a fresh process"
    );
    let fresh_pid = fx.pid();
    assert_ne!(fresh_pid, poison_pid, "failed PID is never reused");
    assert!(pid_alive(fresh_pid), "replacement process runs");
    assert_eq!(
        fx.calls("initialize").len(),
        2,
        "fresh process handshakes again"
    );
    assert_eq!(
        fx.calls("session/new").len(),
        2,
        "decode failure cleared the session binding"
    );
    assert_eq!(
        fx.last_text(),
        "replay-after-bad-lines",
        "full replay delivered, incremental dropped"
    );
    assert!(texts[0].contains("replay-after-bad-lines"));
    transport.close_pool().await.expect("close pool");
    assert!(!pid_alive(fresh_pid), "replacement process reaped on close");
}

#[tokio::test]
async fn close_pool_fails_active_stream_and_reaps_process() {
    let fx = fixture("cancel", "closeactive");
    let transport = fx.transport();
    let mut stream = transport
        .open(
            open_request("ws_1", "sesn_1", &["hold:turn-before-close"], None),
            OPEN_TIMEOUT,
        )
        .await
        .expect("held round opens on the pooled process");
    let warm_pid = fx.pid();
    assert!(
        pid_alive(warm_pid),
        "process is live while the round is active"
    );
    transport.close_pool().await.expect("close pool");
    let error: AcpTransportError = tokio::time::timeout(EVENT_TIMEOUT, stream.next_event())
        .await
        .expect("active-stream drain deadline")
        .expect_err("close_pool must fail the active stream");
    assert!(!error.retryable, "shutdown drain is terminal");
    assert!(
        error.message.contains("ACP transport shut down"),
        "unexpected drain error: {error}"
    );
    drop(stream);
    wait_pid_dead(warm_pid).await;
    let texts = open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["replay-after-close"], None),
    )
    .await;
    assert_eq!(
        fx.distinct_pids(),
        2,
        "an open after close_pool spawns a fresh epoch process"
    );
    let fresh_pid = fx.pid();
    assert_ne!(fresh_pid, warm_pid, "new epoch never reuses the killed PID");
    assert!(pid_alive(fresh_pid), "post-shutdown process runs");
    assert_eq!(
        fx.calls("initialize").len(),
        2,
        "post-shutdown process handshakes again"
    );
    assert_eq!(
        fx.calls("session/new").len(),
        2,
        "close_pool cleared the session bindings"
    );
    assert!(texts[0].contains("replay-after-close"));
    transport.close_pool().await.expect("final close");
    assert!(!pid_alive(fresh_pid), "replacement process reaped on close");
}

#[tokio::test]
async fn idle_ttl_reaps_bindings_and_process() {
    let fx = fixture("multiplex", "ttl").with(|config| config.idle_ttl_seconds = 1);
    let transport = fx.transport();
    open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["ttl-round"], None),
    )
    .await;
    let warm_pid = fx.pid();
    assert!(
        pid_alive(warm_pid),
        "process stays warm before the idle TTL expires"
    );
    wait_idle_reap(warm_pid).await;
    let texts = open_and_drain(
        &transport,
        open_request(
            "ws_1",
            "sesn_1",
            &["replay-after-ttl"],
            Some(&["incremental-dropped"]),
        ),
    )
    .await;
    assert_eq!(fx.distinct_pids(), 2, "TTL expiry spawns a fresh process");
    let fresh_pid = fx.pid();
    assert_ne!(fresh_pid, warm_pid, "reaped PID is never reused");
    assert!(pid_alive(fresh_pid), "replacement process runs");
    assert_eq!(
        fx.calls("initialize").len(),
        2,
        "fresh process handshakes again"
    );
    assert_eq!(
        fx.calls("session/new").len(),
        2,
        "reaper cleared the session binding"
    );
    assert_eq!(
        fx.last_text(),
        "replay-after-ttl",
        "full replay delivered, incremental dropped"
    );
    assert!(texts[0].contains("replay-after-ttl"));
    transport.close_pool().await.expect("close pool");
    assert!(!pid_alive(fresh_pid), "replacement process reaped on close");
    assert!(!pid_alive(warm_pid), "reaped process stays dead");
}

/// Waits for the idle reaper to kill and reap `pid`. The fixture TTL is one second and the
/// reaper ticks once per second, so the observable outcome lands within a couple of ticks;
/// the deadline only bounds a regression where nothing is reaped at all.
async fn wait_idle_reap(pid: u32) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while pid_alive(pid) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "idle reaper never retired pooled ACP process {pid}"
        );
        tokio::task::yield_now().await;
    }
}
