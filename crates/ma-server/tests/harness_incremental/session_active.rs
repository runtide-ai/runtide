// SPDX-License-Identifier: Apache-2.0

//! Session `stats.active_seconds` wire behavior: zero default, live running
//! interval, archive freeze without changing session status.

use axum::http::StatusCode;

use super::common::Auth;
use super::{create_agent, create_environment, create_session, send, setup};

#[tokio::test]
async fn session_stats_active_seconds_reports_live_and_freezes_on_archive() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;

    let (status, initial) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{initial}");
    assert_eq!(initial["status"], "idle");
    let stats = initial["stats"].as_object().expect("stats object");
    assert_eq!(stats.len(), 2);
    assert!(stats.contains_key("duration_seconds"));
    assert!(stats.contains_key("active_seconds"));
    assert_eq!(initial["stats"]["active_seconds"].as_f64(), Some(0.0));
    assert!(initial["stats"]["duration_seconds"].as_f64().is_some());

    store
        .set_session_status(&workspace_id, &session_id, "running", None, "test")
        .await
        .expect("start running");
    sqlx::query(
        "UPDATE sessions \
         SET created_at = now() - interval '12 seconds', \
             active_since = now() - interval '10 seconds' \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .expect("backdate running session");

    let (status, live) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{live}");
    assert_eq!(live["status"], "running");
    let live_active = live["stats"]["active_seconds"]
        .as_f64()
        .expect("live active_seconds");
    let live_duration = live["stats"]["duration_seconds"]
        .as_f64()
        .expect("live duration_seconds");
    assert!(live_active >= 9.9, "{live}");
    assert!(live_duration + 1e-6 >= live_active, "{live}");

    let (status, archived) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/archive"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert_eq!(archived["status"], "terminated");
    assert!(archived["archived_at"].is_string());
    let archived_active = archived["stats"]["active_seconds"]
        .as_f64()
        .expect("archived active_seconds");
    let (stored_active, active_since_is_null): (f64, bool) = sqlx::query_as(
        "SELECT active_seconds, active_since IS NULL \
         FROM sessions WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("stored active stats");
    assert!(stored_active >= 9.9, "{stored_active}");
    assert!(active_since_is_null);
    assert!(
        (archived_active - stored_active).abs() < 1e-6,
        "archive response {archived_active} != stored {stored_active}"
    );

    let (status, fetched) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(
        fetched["stats"]["active_seconds"].as_f64(),
        Some(archived_active),
        "archived session active_seconds must stay frozen: {fetched}"
    );
    assert_eq!(
        fetched["stats"]["duration_seconds"].as_f64(),
        archived["stats"]["duration_seconds"].as_f64(),
        "archived session duration_seconds must stay frozen: {fetched}"
    );
}
