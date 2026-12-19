// SPDX-License-Identifier: Apache-2.0

//! Session-binding reuse is keyed by the requested model as well as the session: a turn that
//! changes the model must drop the binding, re-run `session/new`, and replay full history, while
//! an unchanged model keeps reusing the live ACP session.

use super::*;

#[tokio::test]
async fn model_change_invalidates_the_reused_binding_and_replays_full_history() {
    let fx = fixture("model", "modelchange");
    let transport = fx.transport();
    let mut first = open_request("ws_1", "sesn_1", &["modelled-first-turn"], None);
    first.model = Some("m1".to_owned());
    let texts = open_and_drain(&transport, first).await;
    assert!(texts[0].contains("modelled-first-turn"));
    assert_eq!(fx.calls("session/new").len(), 1);
    let sets = fx.calls("session/set_config_option");
    assert_eq!(sets.len(), 1, "advertised model is applied once");
    assert_eq!(sets[0]["params"]["value"].as_str(), Some("m1"));
    let first_session = session_of(&fx.prompts()[0]);
    let warm_pid = fx.pid();

    // Unchanged model: the binding survives and only the incremental prompt is sent.
    let mut unchanged = open_request(
        "ws_1",
        "sesn_1",
        &["modelled-first-turn"],
        Some(&["same-model-incremental"]),
    );
    unchanged.model = Some("m1".to_owned());
    let texts = open_and_drain(&transport, unchanged).await;
    assert_eq!(
        fx.calls("session/new").len(),
        1,
        "an unchanged model reuses the ACP session"
    );
    assert_eq!(fx.last_text(), "same-model-incremental");
    assert_eq!(session_of(&fx.prompts()[1]), first_session);
    assert!(
        texts[0].contains("same-model-incremental") && !texts[0].contains("modelled-first-turn")
    );

    // Model dropped: the binding is model-bound, so the stale session must not receive the
    // incremental prompt.
    let texts = open_and_drain(
        &transport,
        open_request(
            "ws_1",
            "sesn_1",
            &["replay-after-model-drop"],
            Some(&["stale-incremental"]),
        ),
    )
    .await;
    assert_eq!(
        fx.calls("session/new").len(),
        2,
        "a model change invalidates the binding"
    );
    assert_eq!(
        fx.calls("session/set_config_option").len(),
        1,
        "the agent default is used once the model request is withdrawn"
    );
    let prompts = fx.prompts();
    assert_eq!(
        prompts[2]["text"].as_str(),
        Some("replay-after-model-drop"),
        "incremental prompt is dropped with the binding"
    );
    assert_ne!(
        session_of(&prompts[2]),
        first_session,
        "a fresh ACP session is created for the new model state"
    );
    assert_eq!(fx.distinct_pids(), 1, "the warm process is kept");
    assert_eq!(fx.pid(), warm_pid);
    assert_eq!(
        fx.calls("initialize").len(),
        1,
        "no re-handshake for a model change"
    );
    assert!(texts[0].contains("replay-after-model-drop"));

    // The replacement binding carries the withdrawn model, so a following incremental turn with
    // no model reuses it.
    let texts = open_and_drain(
        &transport,
        open_request(
            "ws_1",
            "sesn_1",
            &["replay-after-model-drop"],
            Some(&["no-model-incremental"]),
        ),
    )
    .await;
    assert_eq!(
        fx.calls("session/new").len(),
        2,
        "matching model-less state reuses the replacement binding"
    );
    assert_eq!(fx.last_text(), "no-model-incremental");
    assert!(texts[0].contains("no-model-incremental"));
    transport.close_pool().await.expect("close pool");
    assert!(!pid_alive(warm_pid), "warm process reaped on close");
}
