// SPDX-License-Identifier: Apache-2.0

//! Work-queue poll secret contract: the opaque secret carries the internal
//! `claim_generation` hint while the public Work JSON top-level fields stay unchanged.

use axum::http::StatusCode;
use base64::Engine;
use serde_json::Value;

use super::common::Auth;
use super::{create_agent, create_env_key, create_environment, create_session, send, setup};

#[tokio::test]
async fn poll_secret_carries_claim_generation_without_changing_public_work_fields() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let env_key = create_env_key(&router, &admin_key, &env_id).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    assert!(!session_id.is_empty());
    let (status, work) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "worker-secret-hint")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{work}");
    let work_id = work["id"].as_str().expect("work id");
    let (generation,): (i64,) = sqlx::query_as(
        "SELECT claim_generation FROM environment_work WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(work_id)
    .fetch_one(store.pool())
    .await
    .expect("work row");
    assert_eq!(generation, 1, "first claim issues generation 1");
    let secret = work["secret"].as_str().expect("secret");
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(secret)
        .expect("base64url secret");
    let parsed: Value = serde_json::from_slice(&decoded).expect("secret json");
    assert!(
        parsed["sessions_token"]
            .as_str()
            .is_some_and(|token| token.starts_with("ma_st_")),
        "{parsed}"
    );
    assert_eq!(
        parsed["claim_generation"].as_i64(),
        Some(generation),
        "secret must carry the issued claim generation"
    );
    assert!(
        work.get("claim_generation").is_none(),
        "public work payload must not expose claim_generation: {work}"
    );
    let mut keys: Vec<&str> = work
        .as_object()
        .expect("work object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        vec![
            "acknowledged_at",
            "created_at",
            "data",
            "environment_id",
            "id",
            "latest_heartbeat_at",
            "metadata",
            "secret",
            "started_at",
            "state",
            "stop_requested_at",
            "stopped_at",
            "type",
        ],
        "public work top-level fields must stay unchanged"
    );
}
