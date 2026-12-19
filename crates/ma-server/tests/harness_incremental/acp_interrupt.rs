// SPDX-License-Identifier: Apache-2.0

//! Durable-state assertions for interrupted and failed ACP turns: the run, the
//! session projection, and the caller-visible error must all agree with what the
//! native runtime guarantees, and no driver internals may reach the transcript.

use std::time::Duration;

use serde_json::json;

use super::*;

/// `(state, runnable, lease_owner, wake_reason)` of the session's newest run.
async fn run_row(
    store: &ma_store::Store,
    workspace_id: &str,
    session_id: &str,
) -> (String, bool, Option<String>, Option<String>) {
    sqlx::query_as(
        "SELECT state, runnable, lease_owner, wake_reason FROM harness_runs \
         WHERE workspace_id = $1 AND session_id = $2 ORDER BY created_at DESC LIMIT 1",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_one(store.pool())
    .await
    .expect("harness run row")
}

async fn session_status(router: &Router, key: &str, session_id: &str) -> String {
    let (status, body) = send(
        router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["status"].as_str().unwrap_or_default().to_owned()
}

/// Marker file scoped to this process so parallel tests cannot collide.
fn marker(name: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "runtide-acp-{name}-{}-{}",
        std::process::id(),
        new_id(IdPrefix::Event)
    ))
}

async fn acp_session(
    ctx: &common::TestContext,
    registry: &Arc<HarnessRegistry>,
    harness_id: &str,
    agent_name: &str,
) -> (Router, String) {
    let mut state = ctx.state();
    state.harnesses = Arc::clone(registry);
    let router = ma_server::build_router(state);
    let agent = create_agent(&router, &ctx.admin_key, agent_name, json!([])).await;
    assert_eq!(
        bind_harness(&router, &ctx.admin_key, &agent, harness_id).await,
        StatusCode::OK
    );
    let env = create_environment(&router, &ctx.admin_key).await;
    let session = create_session(&router, &ctx.admin_key, &agent, &env, "run").await;
    (router, session)
}

#[tokio::test]
async fn interrupted_acp_turn_cancels_the_run_and_leaves_the_session_idle() {
    let ctx = common::TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let prompt_marker = marker("prompt");
    let cancel_marker = marker("cancel");
    let registry = stdio_registry(
        "acp-interrupt-state",
        "interrupt",
        AcpPermissionMode::Deny,
        Some(&prompt_marker),
        Some(&cancel_marker),
    );
    let (router, session) =
        acp_session(&ctx, &registry, "acp-interrupt-state", "acp-int-state").await;
    let runtime = acp_runtime(&ctx, registry, &session, Duration::from_secs(5));
    let store = ctx.store.clone();
    let workspace = ctx.workspace_id.clone();
    let session_id = session.clone();
    let (result, ()) = tokio::join!(runtime.run_once(Some(&ctx.workspace_id)), async {
        for _ in 0..1_000_000 {
            if prompt_marker.exists() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(prompt_marker.exists(), "mock prompt marker not written");
        let id = new_id(IdPrefix::Event);
        let interrupt = NewSessionEvent {
            payload: json!({"type": "user.interrupt", "id": id}),
            id,
            event_type: "user.interrupt".to_owned(),
            thread_id: None,
            outcome: None,
        };
        store
            .append_events(&workspace, &session_id, &[interrupt], None, None, "test")
            .await
            .expect("append interrupt");
    });
    assert!(result.expect("interrupted run"));

    let listing = events(&router, &ctx.admin_key, &session).await;
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "user.interrupt"),
        "{listing:?}"
    );
    assert!(
        listing.iter().all(|event| event["type"] != "agent.message"),
        "an interrupted ACP turn may not deliver a message: {listing:?}"
    );
    assert!(
        !listing.iter().any(|event| event["type"] == "session.error"),
        "an interrupt is not an upstream failure: {listing:?}"
    );
    let idle = listing
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("the interrupted turn must close with an idle event");
    assert_eq!(idle["stop_reason"]["type"], "end_turn", "{idle}");
    assert_eq!(
        session_status(&router, &ctx.admin_key, &session).await,
        "idle",
        "the session projection must not stay running"
    );

    // The run is terminal, unclaimed, and never re-executes the ACP prompt.
    let (state, runnable, lease_owner, _) = run_row(&ctx.store, &ctx.workspace_id, &session).await;
    assert_eq!(state, "cancelled", "{state} {runnable} {lease_owner:?}");
    assert!(!runnable, "the cancelled turn must not stay runnable");
    assert!(
        lease_owner.is_none(),
        "the ACP owner must release its lease"
    );
    assert!(
        !runtime
            .run_once(Some(&ctx.workspace_id))
            .await
            .expect("post-cancel pass"),
        "a cancelled ACP turn must not be claimed again"
    );
    assert_eq!(
        ctx.store
            .list_session_tool_calls(&ctx.workspace_id, &session)
            .await
            .expect("tool calls")
            .len(),
        0,
        "an interrupted prompt leaves no tool call behind"
    );

    // `session/cancel` reached the driver for the ACP session it started, and no
    // driver path or marker location leaked into the transcript.
    assert_eq!(
        std::fs::read_to_string(&cancel_marker).expect("cancel marker"),
        "acp_sess_1"
    );
    let rendered = listing.iter().map(Value::to_string).collect::<String>();
    for leak in [
        &*prompt_marker.display().to_string(),
        &*cancel_marker.display().to_string(),
        "Traceback",
        ".py",
        "session/prompt",
    ] {
        assert!(!rendered.contains(leak), "transcript leaked {leak:?}");
    }
    let _ = std::fs::remove_file(&prompt_marker);
    let _ = std::fs::remove_file(&cancel_marker);
}

#[tokio::test]
async fn failed_acp_turn_records_a_typed_error_without_driver_internals() {
    let ctx = common::TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    for (harness_id, mode) in [
        ("acp-malformed-leak", "malformed"),
        ("acp-exit-leak", "exit"),
    ] {
        let registry = stdio_registry(harness_id, mode, AcpPermissionMode::Deny, None, None);
        let (router, session) = acp_session(&ctx, &registry, harness_id, harness_id).await;
        let runtime = acp_runtime(&ctx, registry, &session, Duration::from_millis(2_000));
        assert!(
            runtime
                .run_once(Some(&ctx.workspace_id))
                .await
                .expect("run")
        );

        let listing = events(&router, &ctx.admin_key, &session).await;
        let error = listing
            .iter()
            .find(|event| event["type"] == "session.error")
            .unwrap_or_else(|| panic!("{harness_id}: no session.error in {listing:?}"));
        let kind = error["error"]["type"]
            .as_str()
            .unwrap_or_else(|| panic!("{harness_id}: error.type missing: {error}"));
        assert!(
            kind.ends_with("_error") && kind.len() > "_error".len(),
            "{harness_id}: error.type must be a stable wire type: {error}"
        );
        let message = error["error"]["message"]
            .as_str()
            .unwrap_or_else(|| panic!("{harness_id}: error.message missing: {error}"));
        assert!(
            !message.is_empty(),
            "{harness_id}: the caller must get a description"
        );
        let rendered = listing.iter().map(Value::to_string).collect::<String>();
        for leak in [
            &*std::env::temp_dir().display().to_string(),
            "Traceback",
            ".py",
            "not-json",
            "panicked",
        ] {
            assert!(
                !rendered.contains(leak),
                "{harness_id}: the transcript leaked {leak:?}"
            );
        }
        assert!(
            listing.iter().all(|event| event["type"] != "agent.message"),
            "{harness_id}: a failed driver may not deliver a message: {listing:?}"
        );
        assert_eq!(
            session_status(&router, &ctx.admin_key, &session).await,
            "terminated",
            "{harness_id}: an unrecoverable driver failure terminates the session"
        );
        let (state, runnable, lease_owner, _) =
            run_row(&ctx.store, &ctx.workspace_id, &session).await;
        assert_eq!(
            state, "failed",
            "{harness_id}: {state} {runnable} {lease_owner:?}"
        );
        assert!(
            !runnable && lease_owner.is_none(),
            "{harness_id}: the failed run must be terminal and unclaimed"
        );
    }
}
