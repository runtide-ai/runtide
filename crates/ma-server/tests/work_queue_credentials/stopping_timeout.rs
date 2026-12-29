// SPDX-License-Identifier: Apache-2.0

//! Graceful-stop timeout and archived-Workspace in-flight worker semantics.

use super::*;

fn assert_archived_error(status: StatusCode, body: &Value, expected: StatusCode) {
    assert_eq!(status, expected, "{body}");
    assert_eq!(
        body["error"]["details"]["error_code"],
        json!("workspace_archived"),
        "{body}"
    );
}

#[tokio::test]
async fn stopping_work_times_out_to_stopped() {
    let (router, store, workspace, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, vec![]).await;
    let env_id = create_environment(&router, &admin_key, true).await;
    let (env_key, _) = create_env_key(&router, &admin_key, &env_id).await;
    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "hello"}]}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let (status, claimed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let work_id = claimed["id"].as_str().expect("work id").to_owned();
    let token = parsed_secret_token(&claimed);
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, stopping) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/stop"),
        Auth::Bearer(&env_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopping}");
    assert_eq!(stopping["state"], "stopping");
    sqlx::query(
        "UPDATE environment_work SET stop_requested_at = now() - interval '1 hour' WHERE id = $1",
    )
    .bind(&work_id)
    .execute(store.pool())
    .await
    .expect("backdate stop request");
    // Read endpoints no longer finalize expired stopping work; the background
    // reaper owns the transition.
    store
        .reap_expired_stopping_work(ma_store::work::DEFAULT_EXPIRED_STOPPING_BATCH)
        .await
        .expect("reap expired stopping work");
    let expired_work = store
        .get_environment_work(&workspace, &env_id, &work_id)
        .await
        .expect("expired stopping work");
    assert_eq!(
        expired_work.state, "stopped",
        "reaper must finalize expired stopping work"
    );
    let (status, heartbeat) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/heartbeat"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    // Middleware authorizes the session token against the now-stopped work
    // row, so the request is rejected before the handler runs.
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{heartbeat}");
    assert_eq!(
        heartbeat["error"]["message"]
            .as_str()
            .expect("error message"),
        "session token is no longer active"
    );
    let work = store
        .get_environment_work(&workspace, &env_id, &work_id)
        .await
        .expect("work");
    assert_eq!(work.state, "stopped");
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED);
}

#[tokio::test]
async fn archived_workspace_poll_returns_null_and_inflight_claim_settles() {
    let (router, store, workspace, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, vec![]).await;
    let env_id = create_environment(&router, &admin_key, true).await;
    let (env_key, _) = create_env_key(&router, &admin_key, &env_id).await;
    let initial = json!({
        "agent": agent_id,
        "environment_id": env_id,
        "initial_events": [{
            "type": "user.message",
            "content": [{"type": "text", "text": "hello"}]
        }]
    });
    let (status, session) = create_session(&router, &admin_key, initial.clone()).await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let (status, queued_session) = create_session(&router, &admin_key, initial).await;
    assert_eq!(status, StatusCode::OK, "{queued_session}");
    let queued_session_id = queued_session["id"]
        .as_str()
        .expect("queued session id")
        .to_owned();
    let (status, idle_session) = create_session(
        &router,
        &admin_key,
        json!({"agent": agent_id, "environment_id": env_id}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{idle_session}");
    let idle_session_id = idle_session["id"]
        .as_str()
        .expect("idle session id")
        .to_owned();

    let (status, claimed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "archive-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let work_id = claimed["id"].as_str().expect("work id").to_owned();
    let token = parsed_secret_token(&claimed);

    let (status, archived) = send(
        &router,
        "POST",
        "/v1/runtide/admin/workspaces/archive",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert!(!archived["archived_at"].is_null());

    // Archived poll returns HTTP 200 JSON null immediately, never 204 and never
    // entering the long-poll wait.
    let poll_uri = format!("/v1/environments/{env_id}/work/poll?block_ms=5000");
    let (status, polled) = tokio::time::timeout(
        Duration::from_millis(1500),
        send(
            &router,
            "GET",
            &poll_uri,
            Auth::Bearer(&env_key),
            None,
            &[("anthropic-worker-id", "archived-worker")],
        ),
    )
    .await
    .expect("archived poll must not long-poll");
    assert_eq!(status, StatusCode::OK);
    assert_eq!(polled, Value::Null);
    assert!(
        store
            .poll_environment_work(&workspace, &env_id, Some("store-worker"), 5_000)
            .await
            .expect("direct poll")
            .is_none()
    );
    let (queued_state, queued_claimed_at): (String, Option<time::OffsetDateTime>) = sqlx::query_as(
        "SELECT state, claimed_at FROM environment_work \
             WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2",
    )
    .bind(&workspace)
    .bind(&queued_session_id)
    .fetch_one(store.pool())
    .await
    .expect("queued work state");
    assert_eq!(queued_state, "queued");
    assert!(queued_claimed_at.is_none());

    // Already-claimed work remains controllable: ack, heartbeat, session query,
    // session-token tool results/custom tool results, and stop.
    let (status, acked) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "archive-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{acked}");
    assert_eq!(acked["state"], "starting");
    let (status, heartbeat) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/heartbeat"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{heartbeat}");
    assert_eq!(heartbeat["state"], "active");

    let run_id: String = sqlx::query_scalar(
        "SELECT id FROM harness_runs WHERE workspace_id = $1 AND session_id = $2 LIMIT 1",
    )
    .bind(&workspace)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("harness run");
    let claim_generation: i64 = sqlx::query_scalar(
        "SELECT claim_generation FROM environment_work WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace)
    .bind(&work_id)
    .fetch_one(store.pool())
    .await
    .expect("claim generation");
    let builtin_tool_id = format!("toolu_arch_builtin_{work_id}");
    let custom_tool_id = format!("toolu_arch_custom_{work_id}");
    for (tool_id, family, state) in [
        (&builtin_tool_id, "builtin", "dispatched"),
        (&custom_tool_id, "custom", "waiting_custom_result"),
    ] {
        sqlx::query(
            "INSERT INTO harness_tool_calls \
             (tool_use_id, workspace_id, session_id, thread_id, run_id, family, name, state, work_id, claim_generation) \
             VALUES ($6, $1, $2, (SELECT id FROM session_threads WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL), $3, $4, 'bash', $5, $7, $8)",
        )
        .bind(&workspace)
        .bind(&session_id)
        .bind(&run_id)
        .bind(family)
        .bind(state)
        .bind(tool_id)
        .bind(&work_id)
        .bind(claim_generation)
        .execute(store.pool())
        .await
        .expect("seed open tool call");
    }
    let (status, sent) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::Bearer(&token),
        Some(json!({"events": [
            {"type": "user.tool_result", "tool_use_id": builtin_tool_id, "content": [{"type": "text", "text": "ok"}]},
            {"type": "user.custom_tool_result", "custom_tool_use_id": custom_tool_id, "content": [{"type": "text", "text": "custom-ok"}]}
        ]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{sent}");
    let (status, events) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?limit=100"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{events}");
    let data = events["data"].as_array().expect("events data");
    assert!(data.iter().any(|event| event["type"] == "user.tool_result"));
    assert!(
        data.iter()
            .any(|event| event["type"] == "user.custom_tool_result")
    );
    let (status, fetched) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    let (status, stopping) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/stop"),
        Auth::Bearer(&env_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopping}");
    assert_eq!(stopping["state"], "stopping");
    let (status, stopped) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/stop"),
        Auth::Bearer(&env_key),
        Some(json!({"force": true})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    assert_eq!(stopped["state"], "stopped");

    // New sessions, turns, work, and harness claims are denied/skipped.
    let (status, body) = create_session(
        &router,
        &admin_key,
        json!({"agent": agent_id, "environment_id": env_id}),
    )
    .await;
    assert_archived_error(status, &body, StatusCode::FORBIDDEN);
    let (status, body) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "no"}]}]})),
        &[],
    )
    .await;
    assert_archived_error(status, &body, StatusCode::FORBIDDEN);
    assert!(
        store
            .ensure_harness_work(&workspace, &idle_session_id, &env_id)
            .await
            .expect("ensure harness work")
            .is_none()
    );
    assert!(
        store
            .claim_harness_runs_batch(Some(&workspace), "archive-harness", 30, 10)
            .await
            .expect("claim runs")
            .is_empty()
    );
    let work_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM environment_work \
         WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2",
    )
    .bind(&workspace)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("session work count");
    assert_eq!(work_count, 1, "archive must not create replacement work");
}

#[tokio::test]
async fn archived_workspace_inflight_ack_accepts_session_token_after_key_revocation() {
    let (router, store, workspace, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, vec![]).await;
    let env_id = create_environment(&router, &admin_key, true).await;
    let (env_key, env_key_id) = create_env_key(&router, &admin_key, &env_id).await;
    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "hello"}]
            }]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let (status, claimed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "session-ack-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let work_id = claimed["id"].as_str().expect("work id").to_owned();
    let token = parsed_secret_token(&claimed);

    let (status, archived) = send(
        &router,
        "POST",
        "/v1/runtide/admin/workspaces/archive",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    store
        .revoke_environment_key(&workspace, &env_id, &env_key_id, "test:revoke")
        .await
        .expect("revoke environment key");

    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "session-ack-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, acked) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(&token),
        None,
        &[("anthropic-worker-id", "session-ack-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{acked}");
    assert_eq!(acked["state"], "starting");
    let (status, heartbeat) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/heartbeat"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{heartbeat}");
    assert_eq!(heartbeat["state"], "active");
}

#[tokio::test]
async fn archived_workspace_stopping_reaper_completes_graceful_stop() {
    let (router, store, workspace, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, vec![]).await;
    let env_id = create_environment(&router, &admin_key, true).await;
    let (env_key, _) = create_env_key(&router, &admin_key, &env_id).await;
    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "hello"}]
            }]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let (status, claimed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "reaper-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let work_id = claimed["id"].as_str().expect("work id").to_owned();
    let (status, archived) = send(
        &router,
        "POST",
        "/v1/runtide/admin/workspaces/archive",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "archived in-flight ack must stay allowed"
    );
    let (status, stopping) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/stop"),
        Auth::Bearer(&env_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopping}");
    assert_eq!(stopping["state"], "stopping");
    sqlx::query(
        "UPDATE environment_work SET stop_requested_at = now() - interval '1 hour' WHERE id = $1",
    )
    .bind(&work_id)
    .execute(store.pool())
    .await
    .expect("backdate stop request");
    store
        .reap_expired_stopping_work(ma_store::work::DEFAULT_EXPIRED_STOPPING_BATCH)
        .await
        .expect("reap expired stopping work");
    let work = store
        .get_environment_work(&workspace, &env_id, &work_id)
        .await
        .expect("work");
    assert_eq!(work.state, "stopped");
}
