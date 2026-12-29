// SPDX-License-Identifier: Apache-2.0

//! Upstream JSON-RPC error responses on the pooled stdio transport. Each setup request has a
//! different recovery contract, so each is pinned separately: an `initialize` error reclaims the
//! process, a `session/new` error keeps the process warm and releases its slot, and a
//! `session/prompt` error fails only that turn while invalidating its session binding.

use super::mock::{error_fixture, open_error};
use super::*;

#[tokio::test]
async fn initialize_error_reaps_process_and_next_open_respawns() {
    let fx = error_fixture("init_error", "initerror");
    let transport = fx.transport();
    let error = open_error(
        &transport,
        open_request("ws_1", "sesn_1", &["first-turn"], None),
    )
    .await;
    assert!(
        error.retryable,
        "a -32603 initialize error is transient and retryable: {error}"
    );
    assert!(error.message.contains("-32603"), "code missing: {error}");
    assert!(
        error.message.contains("agent failed to start"),
        "upstream message missing: {error}"
    );
    assert_eq!(
        fx.calls("session/new").len(),
        0,
        "no session on a failed process"
    );
    let failed_pid = fx.pid();
    wait_pid_dead(failed_pid).await;
    let texts = open_and_drain(
        &transport,
        open_request(
            "ws_1",
            "sesn_1",
            &["replay-after-init-error"],
            Some(&["ignored"]),
        ),
    )
    .await;
    assert_eq!(fx.distinct_pids(), 2, "the failed process is never reused");
    assert_ne!(fx.pid(), failed_pid);
    assert!(pid_alive(fx.pid()), "recovery spawns a live process");
    assert_eq!(
        fx.calls("initialize").len(),
        2,
        "the replacement process handshakes again"
    );
    assert_eq!(fx.calls("session/new").len(), 1);
    assert_eq!(fx.last_text(), "replay-after-init-error");
    assert!(texts[0].contains("replay-after-init-error"));
    transport.close_pool().await.expect("close pool");
}

#[tokio::test]
async fn session_new_error_fails_step_but_keeps_process_ready_and_releases_slot() {
    // `max_sessions_per_process = 1` turns a leaked reservation into an observable hang: the
    // next open would time out on capacity instead of reusing the live process.
    let fx = error_fixture("new_error", "newerror").with(|config| {
        config.max_sessions_per_process = 1;
    });
    let transport = fx.transport();
    let error = open_error(
        &transport,
        open_request("ws_1", "sesn_1", &["first-turn"], None),
    )
    .await;
    assert!(
        error.retryable,
        "a -32603 session/new error is transient and retryable: {error}"
    );
    assert!(error.message.contains("-32603"), "code missing: {error}");
    assert!(
        error.message.contains("session/new failed"),
        "upstream message missing: {error}"
    );
    let warm_pid = fx.pid();
    assert!(
        pid_alive(warm_pid),
        "a session/new error must not kill the pooled process"
    );
    let mut stream = transport
        .open(
            open_request(
                "ws_1",
                "sesn_1",
                &["replay-after-new-error"],
                Some(&["ignored"]),
            ),
            Duration::from_secs(5),
        )
        .await
        .expect("session/new failure releases the reserved slot on the same process");
    let (texts, reason) = drain_stream(stream.as_mut()).await;
    stream.close().await.expect("close stream");
    assert_eq!(reason, FinishReason::Stop);
    assert_eq!(fx.pid(), warm_pid, "same warm process reused");
    assert_eq!(fx.distinct_pids(), 1);
    assert_eq!(
        fx.calls("initialize").len(),
        1,
        "no re-handshake after a session/new error"
    );
    assert_eq!(
        fx.calls("session/new").len(),
        2,
        "the failed setup is retried with a fresh request"
    );
    assert_eq!(fx.last_text(), "replay-after-new-error");
    assert!(texts[0].contains("replay-after-new-error"));
    transport.close_pool().await.expect("close pool");
    assert!(!pid_alive(warm_pid), "warm process reaped on close");
}

#[tokio::test]
async fn prompt_error_is_terminal_and_invalidates_only_that_session_binding() {
    let fx = error_fixture("prompt_error", "prompterror");
    let transport = fx.transport();
    let mut stream = transport
        .open(
            open_request("ws_1", "sesn_1", &["quota-turn"], None),
            OPEN_TIMEOUT,
        )
        .await
        .expect("the prompt error surfaces on the stream");
    let error: AcpTransportError = tokio::time::timeout(EVENT_TIMEOUT, stream.next_event())
        .await
        .expect("prompt error deadline")
        .expect_err("an upstream prompt error must fail the stream");
    assert!(
        !error.retryable,
        "an upstream prompt error must not be retried: {error}"
    );
    assert!(error.message.contains("-32000"), "code missing: {error}");
    assert!(
        error.message.contains("quota exhausted"),
        "upstream message missing: {error}"
    );
    let warm_pid = fx.pid();
    assert!(
        pid_alive(warm_pid),
        "a prompt error must not kill the pooled process"
    );
    drop(stream);
    let texts = open_and_drain(
        &transport,
        open_request(
            "ws_1",
            "sesn_1",
            &["replay-after-prompt-error"],
            Some(&["ignored"]),
        ),
    )
    .await;
    assert_eq!(fx.pids().len(), 1, "recovery reuses the live process");
    assert_eq!(fx.calls("initialize").len(), 1);
    assert_eq!(
        fx.calls("session/new").len(),
        2,
        "the failed turn invalidates the binding"
    );
    let prompts = fx.prompts();
    assert_eq!(prompts.len(), 2);
    assert_eq!(
        prompts[1]["text"].as_str(),
        Some("replay-after-prompt-error")
    );
    assert_ne!(
        session_of(&prompts[0]),
        session_of(&prompts[1]),
        "a failed turn never resumes the same ACP session"
    );
    assert!(texts[0].contains("replay-after-prompt-error"));
    transport.close_pool().await.expect("close pool");
    assert!(!pid_alive(warm_pid), "process reaped on close");
}

#[tokio::test]
async fn one_shot_turn_survives_the_same_notification_flood() {
    let _flood_guard = FLOOD_TESTS.lock().await;
    let fx = error_fixture("frames", "oneshotflood").with(|config| config.ephemeral = true);
    let transport = fx.transport();
    let mut stream = transport
        .open(
            open_request("ws_1", "sesn_1", &["flood-turn"], None),
            OPEN_TIMEOUT,
        )
        .await
        .expect("one-shot stream opens before the flood");
    let mut usage_updates = 0usize;
    let mut chunks = Vec::new();
    let reason = loop {
        match next_event(stream.as_mut(), "one-shot flood stream").await {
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
        "every notification past the retired budget reached the one-shot stream"
    );
    assert_eq!(chunks.len(), 1, "message chunk delivered after the flood");
    assert!(chunks[0].contains("flood-turn"));
    stream.close().await.expect("close flood stream");
    let texts = open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["turn-after-flood"], None),
    )
    .await;
    assert_eq!(
        fx.distinct_pids(),
        2,
        "ephemeral one-shot opens still use a fresh process per turn"
    );
    assert!(texts[0].contains("turn-after-flood"));
}
