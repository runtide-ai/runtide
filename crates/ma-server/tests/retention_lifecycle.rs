// SPDX-License-Identifier: Apache-2.0

//! HTTP lifecycle tests: outbox creation/processing, explicit deletion
//! tombstones, and retention deletion on a fresh temporary database.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

#[path = "../../../tests/support/mod.rs"]
mod support;

use std::sync::Arc;

use axum::Router;
use axum::http::StatusCode;
use common::{Auth, send};
use ma_api::ids::{IdPrefix, new_id};
use ma_server::build_router;
use ma_server::session_fanout::SessionEventFanout;
use ma_server::state::AppState;
use ma_store::Store;
use ma_store::blob::LocalBlobStore;
use ma_store::kms::LocalKms;
use serde_json::json;
use support::db::{create_temp_database, database_url, drop_temp_database, unique};

async fn create_agent(router: &Router, key: &str) -> String {
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(key),
        Some(json!({"name": "retention-agent", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

async fn create_environment(router: &Router, key: &str) -> String {
    let (status, environment) = send(
        router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(key),
        Some(json!({
            "name": unique("retention-env"),
            "config": {"type": "self_hosted"}
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    environment["id"]
        .as_str()
        .expect("environment id")
        .to_owned()
}

async fn create_session(router: &Router, key: &str, agent_id: &str, env_id: &str) -> String {
    let (status, session) = send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(key),
        Some(json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{
                "id": unique("sevt"),
                "type": "user.message",
                "content": [{"type": "text", "text": "hello"}]
            }]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    session["id"].as_str().expect("session id").to_owned()
}

#[tokio::test]
async fn http_lifecycle_outbox_tombstone_and_retention() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_retention_lifecycle").await;
    let outcome = support::db::guard::<(), String, _>(async {
        let store = support::db::connect_migrated(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        let workspace_id = new_id(IdPrefix::Workspace);
        let (workspace, issued) = store
            .bootstrap_workspace(
                &workspace_id,
                &new_id(IdPrefix::ApiKey),
                &workspace_id,
                true,
            )
            .await
            .map_err(|error| error.to_string())?;
        let blob_dir = common::TempBlobDir::new(&workspace.id);
        let state: AppState = AppState {
            store: store.clone(),
            blob: Arc::new(LocalBlobStore::new(blob_dir.path().to_path_buf())),
            kms: Arc::new(LocalKms::new("retention-lifecycle-test-secret")),
            max_body_bytes: 4 * 1024 * 1024,
            request_body_timeout: std::time::Duration::from_secs(60),
            enrollment_base_url: "http://127.0.0.1:8080".to_owned(),
            session_fanout: Arc::new(SessionEventFanout::new(store.clone())),
            models: ma_server::default_models_client(),
            auth_limiter: Arc::new(ma_server::PreAuthLimiter::default()),
            oidc_issuer: None,
            oauth_runtime: ma_server::mcp_oauth::OAuthRuntimeConfig::default(),
            harnesses: Arc::new(ma_harness::registry::HarnessRegistry::new()),
            runtime_settings_defaults: ma_server::runtime_settings::RuntimeSettings::default(),
            isolation_guard: Arc::new(ma_runtime::isolation::IsolationGuard::default()),
            worker_launch: ma_server::config::WorkerLaunchConfig::default(),
            extensions: ma_server::config::ExtensionsConfig::default(),
        };
        let router = build_router(state);
        let key = issued.key.clone();
        let agent_id = create_agent(&router, &key).await;
        let env_id = create_environment(&router, &key).await;
        let session_id = create_session(&router, &key, &agent_id, &env_id).await;

        let outbox: Vec<(String, i64, String, Option<time::OffsetDateTime>)> = sqlx::query_as(
            "SELECT event_id, event_seq, event_type, processed_at FROM event_outbox \
             WHERE workspace_id = $1 AND session_id = $2 ORDER BY id ASC",
        )
        .bind(&workspace.id)
        .bind(&session_id)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let event: (String, i64) = sqlx::query_as(
            "SELECT id, seq FROM session_events WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(&workspace.id)
        .bind(&session_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if outbox.len() != 1
            || outbox[0].0 != event.0
            || outbox[0].1 != event.1
            || outbox[0].2 != "user.message"
            || outbox[0].3.is_some()
        {
            return Err(format!("unexpected HTTP outbox row: {outbox:?} event={event:?}"));
        }
        let processed = store
            .process_event_outbox_batch("http-outbox", 10)
            .await
            .map_err(|error| error.to_string())?;
        if processed.claimed != 1 || processed.processed != 1 || processed.failed != 0 {
            return Err(format!("unexpected HTTP outbox result: {processed:?}"));
        }

        // Current DELETE behavior is preserved and records a completed tombstone.
        let (status, deleted) = send(
            &router,
            "DELETE",
            &format!("/v1/sessions/{session_id}"),
            Auth::ApiKey(&key),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK || deleted["type"] != "session_deleted" {
            return Err(format!("unexpected DELETE response: {status} {deleted}"));
        }
        let (status, missing) = send(
            &router,
            "GET",
            &format!("/v1/sessions/{session_id}"),
            Auth::ApiKey(&key),
            None,
            &[],
        )
        .await;
        if status != StatusCode::NOT_FOUND {
            return Err(format!("deleted session still readable: {status} {missing}"));
        }
        let tombstone: (String, String) = sqlx::query_as(
            "SELECT resource_type, status FROM deletion_tombstones \
             WHERE workspace_id = $1 AND resource_type = 'session' AND resource_id = $2",
        )
        .bind(&workspace.id)
        .bind(&session_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if tombstone != ("session".to_owned(), "completed".to_owned()) {
            return Err(format!("unexpected HTTP delete tombstone: {tombstone:?}"));
        }

        // Retention deletion removes archived sessions and their history.
        let archived_id = create_session(&router, &key, &agent_id, &env_id).await;
        let (status, archived) = send(
            &router,
            "POST",
            &format!("/v1/sessions/{archived_id}/archive"),
            Auth::ApiKey(&key),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK || archived["archived_at"].is_null() {
            return Err(format!("archive failed: {status} {archived}"));
        }
        sqlx::query(
            "UPDATE sessions SET archived_at = now() - interval '100 days' \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&workspace.id)
        .bind(&archived_id)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let sweep = store
            .sweep_retention(100)
            .await
            .map_err(|error| error.to_string())?;
        if sweep.event_tombstones != 1 || sweep.session_tombstones != 1 {
            return Err(format!("unexpected HTTP retention sweep: {sweep:?}"));
        }
        let processed = store
            .process_deletion_tombstones(100, 5)
            .await
            .map_err(|error| error.to_string())?;
        if processed.completed != 2 {
            return Err(format!(
                "unexpected HTTP tombstone processing: {processed:?}"
            ));
        }
        let (status, gone) = send(
            &router,
            "GET",
            &format!("/v1/sessions/{archived_id}"),
            Auth::ApiKey(&key),
            None,
            &[],
        )
        .await;
        let events: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM session_events WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(&workspace.id)
        .bind(&archived_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if status != StatusCode::NOT_FOUND || events != 0 {
            return Err(format!(
                "retention did not remove archived session: status={status} body={gone} events={events}"
            ));
        }
        let audit_rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT action, outcome FROM audit_log \
             WHERE workspace_id = $1 AND action LIKE 'session.%retention_delete' \
             ORDER BY id ASC",
        )
        .bind(&workspace.id)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if audit_rows.len() != 2
            || audit_rows
                .iter()
                .any(|(_, outcome)| outcome.as_str() != "success")
        {
            return Err(format!("unexpected retention audit rows: {audit_rows:?}"));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("HTTP outbox/tombstone/retention lifecycle");
}
