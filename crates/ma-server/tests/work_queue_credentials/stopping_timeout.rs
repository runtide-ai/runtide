// SPDX-License-Identifier: Apache-2.0

//! Graceful-stop timeout: expired `stopping` work is finalized only by the
//! background reaper, after which worker endpoints observe `stopped`.

use super::*;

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
    let reaped = store
        .reap_expired_stopping_work(ma_store::work::DEFAULT_EXPIRED_STOPPING_BATCH)
        .await
        .expect("reap expired stopping work");
    assert!(reaped >= 1, "reaper finalized {reaped} rows");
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
