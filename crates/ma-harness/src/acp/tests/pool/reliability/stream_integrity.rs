// SPDX-License-Identifier: Apache-2.0

//! Stream-integrity contracts for pooled and one-shot stdio turns: the per-frame size cap,
//! secret redaction in subprocess stderr diagnostics, ownership of reverse requests, and the
//! idempotence of `session/cancel`.

use super::mock::error_fixture;
use super::*;

/// Configured child environment value that must never reach operator-visible failures.
const STDERR_SECRET: &str = "acp-stderr-secret-value";

#[tokio::test]
async fn oversized_output_line_fails_stream_and_next_open_recovers() {
    let fx = error_fixture("huge_line", "hugeline");
    let transport = fx.transport();
    let mut stream = transport
        .open(
            open_request("ws_1", "sesn_1", &["big-tool-output-turn"], None),
            OPEN_TIMEOUT,
        )
        .await
        .expect("stream opens before the oversized line");
    let error: AcpTransportError = tokio::time::timeout(EVENT_TIMEOUT, stream.next_event())
        .await
        .expect("oversized-line deadline")
        .expect_err("a line over the frame limit must fail the stream");
    assert!(!error.retryable, "an over-limit frame is terminal: {error}");
    assert!(
        error.message.contains("exceeds frame limit"),
        "unexpected size error: {error}"
    );
    drop(stream);
    let oversized_pid = fx.pid();
    wait_pid_dead(oversized_pid).await;
    let texts = open_and_drain(
        &transport,
        open_request(
            "ws_1",
            "sesn_1",
            &["replay-after-oversized-line"],
            Some(&["ignored"]),
        ),
    )
    .await;
    assert_eq!(
        fx.distinct_pids(),
        2,
        "the process that overflowed the frame limit is reclaimed"
    );
    assert_ne!(fx.pid(), oversized_pid);
    assert_eq!(
        fx.calls("initialize").len(),
        2,
        "the replacement process handshakes again"
    );
    assert_eq!(
        fx.calls("session/new").len(),
        2,
        "the session binding is cleared with the process"
    );
    assert_eq!(fx.last_text(), "replay-after-oversized-line");
    assert!(texts[0].contains("replay-after-oversized-line"));
    transport.close_pool().await.expect("close pool");
}

#[tokio::test]
async fn configured_environment_values_are_redacted_from_stderr_diagnostics() {
    // The same failure reaches operators through both stdio transports, so both are pinned.
    for ephemeral in [false, true] {
        let fx =
            error_fixture("stderr_secret", &format!("stderrredact-{ephemeral}")).with(|config| {
                config
                    .env
                    .insert("ACP_TEST_SECRET".to_owned(), STDERR_SECRET.to_owned());
                config.ephemeral = ephemeral;
            });
        let transport = fx.transport();
        let mut stream = transport
            .open(
                open_request("ws_1", "sesn_1", &["secret-turn"], None),
                OPEN_TIMEOUT,
            )
            .await
            .expect("stream opens before the child exits");
        let error: AcpTransportError = tokio::time::timeout(EVENT_TIMEOUT, stream.next_event())
            .await
            .expect("child-exit deadline")
            .expect_err("a child that exits without a prompt response must fail the stream");
        assert!(
            !error.retryable,
            "child exit is terminal for ephemeral={ephemeral}: {error}"
        );
        assert!(
            error.message.contains("authentication failed for token"),
            "stderr context must survive for operators (ephemeral={ephemeral}): {error}"
        );
        assert!(
            error.message.contains("[redacted]"),
            "configured value must be redacted (ephemeral={ephemeral}): {error}"
        );
        assert!(
            !error.message.contains(STDERR_SECRET),
            "secret leaked into the failure text (ephemeral={ephemeral}): {error}"
        );
        drop(stream);
    }
}

#[tokio::test]
async fn reverse_permission_for_another_session_is_rejected_not_answered() {
    let fx = error_fixture("wrong_session", "wrongsession");
    let transport = fx.transport();
    let texts = open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["cross-talk-turn"], None),
    )
    .await;
    assert!(
        texts[0].contains("cross-talk-turn"),
        "a misplaced reverse request must not stall the live turn"
    );
    // Run a follow-up turn on the same pooled process so the FIFO stdin pipe delivers and flushes
    // the client's rejection frame before we inspect the child's request log.
    let sync_texts = open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["cross-talk-turn", "sync-turn"], None),
    )
    .await;
    assert!(
        sync_texts[0].contains("sync-turn"),
        "the pooled process stays healthy after rejecting a foreign reverse request"
    );
    let live_session = session_of(&fx.prompts()[0]);
    let foreign = fx.events("foreign_permission")[0]["sessionId"]
        .as_str()
        .expect("foreign session id")
        .to_owned();
    assert_ne!(
        foreign, live_session,
        "the mock really targets another ACP session"
    );
    let answer = fx
        .lines()
        .into_iter()
        .find(|line| line["dir"] == "in" && line["method"].is_null())
        .expect("client answer to the misplaced reverse request");
    assert_eq!(
        answer["frame"]["error"]["code"].as_i64(),
        Some(-32601),
        "an unowned reverse request is answered as unsupported: {answer}"
    );
    assert!(
        answer["frame"]["result"]["outcome"].is_null(),
        "a permission request for another session is never granted: {answer}"
    );
    transport.close_pool().await.expect("close pool");
}

#[tokio::test]
async fn one_shot_turn_fails_when_permission_targets_another_session() {
    let fx = error_fixture("wrong_session", "oneshotwrongsession")
        .with(|config| config.ephemeral = true);
    let transport = fx.transport();
    let mut stream = transport
        .open(
            open_request("ws_1", "sesn_1", &["cross-talk-turn"], None),
            OPEN_TIMEOUT,
        )
        .await
        .expect("stream opens before the misplaced request");
    let error: AcpTransportError = tokio::time::timeout(EVENT_TIMEOUT, stream.next_event())
        .await
        .expect("misplaced request deadline")
        .expect_err("a permission request for another session must fail the one-shot turn");
    assert!(
        !error.retryable,
        "a cross-session permission is terminal: {error}"
    );
    assert!(
        error.message.contains("different session"),
        "unexpected error: {error}"
    );
    drop(stream);
    assert_eq!(
        fx.lines()
            .iter()
            .filter(|line| line["dir"] == "in" && line["method"].is_null())
            .count(),
        0,
        "the foreign permission request is answered with nothing, one-shot fails closed"
    );
}

#[tokio::test]
async fn repeated_cancel_emits_one_wire_frame() {
    let fx = fixture("cancel", "cancelidem");
    let transport = fx.transport();
    open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["round-one"], None),
    )
    .await;
    let mut stream = transport
        .open(
            open_request(
                "ws_1",
                "sesn_1",
                &["full-history"],
                Some(&["hold:second-turn"]),
            ),
            OPEN_TIMEOUT,
        )
        .await
        .expect("cancellable round reuses the warm binding");
    assert_eq!(
        fx.calls("session/new").len(),
        1,
        "the cancellable round reuses the binding"
    );
    stream.cancel().await.expect("first cancel");
    stream.cancel().await.expect("repeated cancel");
    let reason = loop {
        match next_event(stream.as_mut(), "cancelled round").await {
            AcpStepEvent::Finished(result) => break result.finish.reason,
            AcpStepEvent::Update(_) => continue,
        }
    };
    assert!(
        matches!(&reason, FinishReason::Other(raw) if raw == "cancelled"),
        "cancelled finish expected, got {reason:?}"
    );
    stream.close().await.expect("close cancelled stream");
    assert_eq!(
        fx.calls("session/cancel").len(),
        1,
        "cancel is deduplicated on the wire"
    );
    assert_eq!(
        fx.events("cancel").len(),
        1,
        "the mock saw one session/cancel"
    );
    transport.close_pool().await.expect("close pool");
}
