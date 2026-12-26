// SPDX-License-Identifier: Apache-2.0

//! Dreams, tunnels, user profiles, and legacy completion HTTP integration
//! tests against Postgres. `MA_DATABASE_URL` is required; CI sets it.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]
mod common;
#[path = "extended_resources/complete_proxy.rs"]
mod complete_proxy;
#[path = "extended_resources/complete_upstream_errors.rs"]
mod complete_upstream_errors;
#[path = "extended_resources/dream_executor.rs"]
mod dream_executor;
#[path = "extended_resources/dream_executor_fencing.rs"]
mod dream_executor_fencing;
#[path = "extended_resources/dream_executor_support.rs"]
mod dream_executor_support;
#[path = "extended_resources/equal_created_at_cursor.rs"]
mod equal_created_at_cursor;
#[path = "extended_resources/launcher_api.rs"]
mod launcher_api;
#[path = "extended_resources/launcher_api_flows.rs"]
mod launcher_api_flows;
#[path = "extended_resources/launcher_api_metrics.rs"]
mod launcher_api_metrics;
#[path = "extended_resources/launcher_contract.rs"]
mod launcher_contract;
#[path = "extended_resources/secret_issuance_idempotency.rs"]
mod secret_issuance_idempotency;
#[path = "extended_resources/session_effective_tools.rs"]
mod session_effective_tools;
#[path = "../../../tests/support/mod.rs"]
mod support;
#[path = "extended_resources/tunnels.rs"]
mod tunnels;
#[path = "extended_resources/user_profile_enrollment.rs"]
mod user_profile_enrollment;
#[path = "extended_resources/worker_launch.rs"]
mod worker_launch;
#[path = "extended_resources/worker_launch_admin.rs"]
mod worker_launch_admin;
#[path = "extended_resources/worker_launch_admission.rs"]
mod worker_launch_admission;
#[path = "extended_resources/worker_launch_support.rs"]
mod worker_launch_support;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::State as AxumState;
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use common::{Auth, SetupOptions, TestContext, TestServer};
use ma_provider::{ModelsClient, ProviderConfig};
use serde_json::{Value, json};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

const TUNNEL_BETA: &str = "mcp-tunnels-2026-06-22";

async fn setup() -> TestServer {
    TestServer::connect(SetupOptions::new(true, 1024 * 1024)).await
}

async fn send(
    server: &TestServer,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    common::send(
        &server.router,
        method,
        uri,
        Auth::ApiKey(&server.admin_key),
        body,
        &[],
    )
    .await
}

async fn send_headers(
    server: &TestServer,
    method: &str,
    uri: &str,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    common::send(
        &server.router,
        method,
        uri,
        Auth::ApiKey(&server.admin_key),
        body,
        headers,
    )
    .await
}

async fn send_tunnel(
    server: &TestServer,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    send_headers(
        server,
        method,
        uri,
        body,
        &[("anthropic-beta", TUNNEL_BETA)],
    )
    .await
}

async fn seed_memory_store(server: &TestServer, name: &str) -> String {
    let (status, store) = send(
        server,
        "POST",
        "/v1/memory_stores",
        Some(json!({"name": name})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{store}");
    store["id"].as_str().expect("memory store id").to_owned()
}

async fn seed_session(server: &TestServer) -> String {
    let (status, agent) = send(
        server,
        "POST",
        "/v1/agents",
        Some(json!({"name": "dream-agent", "model": {"id": "claude-sonnet-4-6"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = agent["id"].as_str().expect("agent id");
    let (status, environment) = send(
        server,
        "POST",
        "/v1/environments",
        Some(json!({"name": "dream-env", "config": {"type": "self_hosted"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    let environment_id = environment["id"].as_str().expect("environment id");
    let (status, session) = send(
        server,
        "POST",
        "/v1/sessions",
        Some(json!({"agent": agent_id, "environment_id": environment_id})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    session["id"].as_str().expect("session id").to_owned()
}

#[tokio::test]
async fn dreams_create_validate_cancel_archive_and_isolate() {
    let server = setup().await;
    let memory_store_id = seed_memory_store(&server, "dream-source").await;
    let session_id = seed_session(&server).await;

    let body = json!({
        "inputs": [
            {"type": "memory_store", "memory_store_id": memory_store_id},
            {"type": "sessions", "session_ids": [session_id]}
        ],
        "model": "claude-opus-4-7",
        "instructions": "consolidate notes"
    });
    let (status, created) = send(&server, "POST", "/v1/dreams?beta=true", Some(body.clone())).await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["type"], "dream");
    let dream_id = created["id"].as_str().expect("dream id").to_owned();
    assert!(dream_id.starts_with("drm_"));
    assert_eq!(created["status"], "pending");
    assert_eq!(created["inputs"], body["inputs"]);
    assert_eq!(created["outputs"], json!([]));
    assert!(created["ended_at"].is_null());
    assert!(created["archived_at"].is_null());
    assert!(created["error"].is_null());
    assert_eq!(
        created["model"],
        json!({"id": "claude-opus-4-7", "speed": "standard"})
    );
    assert_eq!(created["instructions"], "consolidate notes");
    assert!(created["session_id"].is_null());
    assert_eq!(
        created["usage"],
        json!({
            "input_tokens": 0,
            "output_tokens": 0,
            "cache_read_input_tokens": 0,
            "cache_creation_input_tokens": 0
        })
    );

    let (status, second) = send(
        &server,
        "POST",
        "/v1/dreams?beta=true",
        Some(json!({
            "inputs": [{"type": "memory_store", "memory_store_id": memory_store_id}],
            "model": {"id": "claude-sonnet-4-6", "speed": "fast"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["model"]["speed"], "fast");
    assert!(second["instructions"].is_null());
    let second_id = second["id"].as_str().expect("second id").to_owned();

    // Create validation: unknown fields, invalid inputs, missing references.
    let (status, invalid) = send(
        &server,
        "POST",
        "/v1/dreams",
        Some(json!({"inputs": [], "model": "m", "extra": true})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
    let (status, invalid) = send(
        &server,
        "POST",
        "/v1/dreams",
        Some(json!({"inputs": [{"type": "memory_store"}], "model": "m"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
    let (status, invalid) = send(
        &server,
        "POST",
        "/v1/dreams",
        Some(json!({"inputs": [], "model": "m", "instructions": ""})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
    let (status, missing) = send(
        &server,
        "POST",
        "/v1/dreams",
        Some(json!({
            "inputs": [{"type": "memory_store", "memory_store_id": "memstore_missing"}],
            "model": "m"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing}");
    let (status, missing) = send(
        &server,
        "POST",
        "/v1/dreams",
        Some(json!({
            "inputs": [{"type": "sessions", "session_ids": ["sesn_missing"]}],
            "model": "m"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing}");

    // Archived memory stores cannot feed a dream.
    let archived_store = seed_memory_store(&server, "archived-dream-source").await;
    let (status, _) = send(
        &server,
        "POST",
        &format!("/v1/memory_stores/{archived_store}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, archived_input) = send(
        &server,
        "POST",
        "/v1/dreams",
        Some(json!({
            "inputs": [{"type": "memory_store", "memory_store_id": archived_store}],
            "model": "m"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{archived_input}");

    // List filters and pagination.
    let (status, listed) = send(&server, "GET", "/v1/dreams?beta=true", None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 2);
    let (status, page_one) = send(&server, "GET", "/v1/dreams?limit=1", None).await;
    assert_eq!(status, StatusCode::OK, "{page_one}");
    assert_eq!(page_one["data"].as_array().expect("page").len(), 1);
    let next_page = page_one["next_page"]
        .as_str()
        .expect("next page")
        .to_owned();
    let (status, page_two) = send(
        &server,
        "GET",
        &format!("/v1/dreams?limit=1&page={next_page}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page_two}");
    assert_eq!(page_two["data"].as_array().expect("page two").len(), 1);
    assert!(page_two["next_page"].is_null());
    let (status, pending) = send(&server, "GET", "/v1/dreams?statuses%5B%5D=pending", None).await;
    assert_eq!(status, StatusCode::OK, "{pending}");
    assert_eq!(pending["data"].as_array().expect("pending").len(), 2);
    let (status, canceled) = send(&server, "GET", "/v1/dreams?statuses%5B%5D=canceled", None).await;
    assert_eq!(status, StatusCode::OK, "{canceled}");
    assert_eq!(canceled["data"], json!([]));
    let (status, empty_filter) = send(&server, "GET", "/v1/dreams?statuses%5B%5D=", None).await;
    assert_eq!(status, StatusCode::OK, "{empty_filter}");
    assert_eq!(empty_filter["data"].as_array().expect("data").len(), 2);
    let (status, future) = send(
        &server,
        "GET",
        "/v1/dreams?created_at%5Bgt%5D=2999-01-01T00:00:00Z",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{future}");
    assert_eq!(future["data"], json!([]));
    let (status, before) = send(
        &server,
        "GET",
        "/v1/dreams?created_at%5Blt%5D=2999-01-01T00:00:00Z",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{before}");
    assert_eq!(before["data"].as_array().expect("data").len(), 2);
    for uri in [
        "/v1/dreams?statuses%5B%5D=bogus",
        "/v1/dreams?created_at%5Bgt%5D=not-a-time",
        "/v1/dreams?limit=0",
        "/v1/dreams?page=not-a-cursor",
        "/v1/dreams?unknown=1",
    ] {
        let (status, body) = send(&server, "GET", uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
    }

    // Fetch, cancel, and archive state machine.
    let (status, fetched) = send(
        &server,
        "GET",
        &format!("/v1/dreams/{dream_id}?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched["id"], dream_id);

    let (status, cancel_pending) = send(
        &server,
        "POST",
        &format!("/v1/dreams/{second_id}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{cancel_pending}");

    let (status, canceled) = send(
        &server,
        "POST",
        &format!("/v1/dreams/{dream_id}/cancel?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{canceled}");
    assert_eq!(canceled["status"], "canceled");
    let ended_at = canceled["ended_at"].as_str().expect("ended_at").to_owned();
    let (status, again) = send(
        &server,
        "POST",
        &format!("/v1/dreams/{dream_id}/cancel"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again["status"], "canceled");
    assert_eq!(again["ended_at"], ended_at);

    let (status, archived) = send(
        &server,
        "POST",
        &format!("/v1/dreams/{dream_id}/archive?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    let archived_at = archived["archived_at"]
        .as_str()
        .expect("archived_at")
        .to_owned();
    let (status, archived_again) = send(
        &server,
        "POST",
        &format!("/v1/dreams/{dream_id}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_again}");
    assert_eq!(archived_again["archived_at"], archived_at);

    let (status, fetched_archived) =
        send(&server, "GET", &format!("/v1/dreams/{dream_id}"), None).await;
    assert_eq!(status, StatusCode::OK, "{fetched_archived}");
    assert_eq!(fetched_archived["archived_at"], archived_at);

    let (status, without) = send(&server, "GET", "/v1/dreams", None).await;
    assert_eq!(status, StatusCode::OK, "{without}");
    assert_eq!(without["data"].as_array().expect("data").len(), 1);
    let (status, with) = send(&server, "GET", "/v1/dreams?include_archived=true", None).await;
    assert_eq!(status, StatusCode::OK, "{with}");
    assert_eq!(with["data"].as_array().expect("data").len(), 2);
    // A canceled/failed/completed dream can still be canceled idempotently.
    let (status, archived_cancel) = send(
        &server,
        "POST",
        &format!("/v1/dreams/{dream_id}/cancel"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_cancel}");
    assert_eq!(archived_cancel["status"], "canceled");

    // Terminal statuses cannot be archived if still pending/running and cannot be canceled once finished.
    let workspace_id = server.workspace_id.clone();
    server
        .store
        .with_workspace_context(workspace_id.as_str(), async {
            sqlx::query("UPDATE dreams SET status = 'completed', ended_at = now() WHERE id = $1")
                .bind(&second_id)
                .execute(server.store.pool())
                .await
                .expect("mark dream completed");
        })
        .await;
    let (status, completed_cancel) = send(
        &server,
        "POST",
        &format!("/v1/dreams/{second_id}/cancel"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{completed_cancel}");
    let (status, completed_archive) = send(
        &server,
        "POST",
        &format!("/v1/dreams/{second_id}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{completed_archive}");
    assert!(completed_archive["archived_at"].is_string());

    // Cross-workspace isolation.
    let other = setup().await;
    let (status, body) = send(&other, "GET", &format!("/v1/dreams/{dream_id}"), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = send(
        &other,
        "POST",
        &format!("/v1/dreams/{dream_id}/cancel"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = send(&other, "GET", "/v1/dreams", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"], json!([]));
}

#[tokio::test]
async fn user_profiles_crud_metadata_enrollment_and_isolate() {
    let server = setup().await;
    let (status, created) = send(
        &server,
        "POST",
        "/v1/user_profiles?beta=true",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["type"], "user_profile");
    let profile_id = created["id"].as_str().expect("profile id").to_owned();
    assert!(profile_id.starts_with("uprof_"));
    assert!(created["external_id"].is_null());
    assert!(created["name"].is_null());
    assert_eq!(created["relationship"], "external");
    assert_eq!(created["trust_grants"], json!({}));
    assert_eq!(created["metadata"], json!({}));
    assert!(created["created_at"].is_string());
    assert!(created["updated_at"].is_string());

    let (status, resold_missing) = send(
        &server,
        "POST",
        "/v1/user_profiles",
        Some(json!({"relationship": "resold"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{resold_missing}");
    let (status, resold) = send(
        &server,
        "POST",
        "/v1/user_profiles",
        Some(json!({"relationship": "resold", "name": "Example Co"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{resold}");
    assert_eq!(resold["relationship"], "resold");
    assert_eq!(resold["name"], "Example Co");

    let (status, with_metadata) = send(
        &server,
        "POST",
        "/v1/user_profiles",
        Some(json!({"external_id": "user_1", "metadata": {"team": "ops"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{with_metadata}");
    let metadata_profile_id = with_metadata["id"]
        .as_str()
        .expect("metadata profile id")
        .to_owned();
    assert_eq!(with_metadata["external_id"], "user_1");
    assert_eq!(with_metadata["metadata"], json!({"team": "ops"}));

    for body in [
        json!({"unexpected": true}),
        json!({"name": ""}),
        json!({"metadata": {"team": 1}}),
        json!({"metadata": {"k".repeat(65): "v"}}),
        json!({"metadata": {"k": ""}}),
        json!({"metadata": (0..17).map(|i| (format!("k{i}"), Value::String("v".into()))).collect::<serde_json::Map<_, _>>()}),
        json!({"relationship": "other"}),
        json!({"relationship": null}),
    ] {
        let (status, invalid) = send(&server, "POST", "/v1/user_profiles", Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
    }

    let (status, fetched) = send(
        &server,
        "GET",
        &format!("/v1/user_profiles/{profile_id}?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched["id"], profile_id);

    // Metadata merge (empty value deletes) and nullable field clears.
    let (status, updated) = send(
        &server,
        "POST",
        &format!("/v1/user_profiles/{metadata_profile_id}"),
        Some(json!({
            "external_id": null,
            "name": "Renamed",
            "metadata": {"team": "", "owner": "ops"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert!(updated["external_id"].is_null());
    assert_eq!(updated["name"], "Renamed");
    assert_eq!(updated["metadata"], json!({"owner": "ops"}));

    let (status, resold_missing_name) = send(
        &server,
        "POST",
        &format!("/v1/user_profiles/{profile_id}"),
        Some(json!({"relationship": "resold"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{resold_missing_name}");
    let (status, resold_ok) = send(
        &server,
        "POST",
        &format!("/v1/user_profiles/{metadata_profile_id}"),
        Some(json!({"relationship": "resold"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{resold_ok}");
    assert_eq!(resold_ok["relationship"], "resold");
    let (status, clear_name) = send(
        &server,
        "POST",
        &format!("/v1/user_profiles/{metadata_profile_id}"),
        Some(json!({"name": null})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{clear_name}");
    let (status, reset_relationship) = send(
        &server,
        "POST",
        &format!("/v1/user_profiles/{metadata_profile_id}"),
        Some(json!({"relationship": null, "name": null})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reset_relationship}");
    assert_eq!(reset_relationship["relationship"], "external");
    assert!(reset_relationship["name"].is_null());

    for body in [
        json!({"unexpected": true}),
        json!({"name": ""}),
        json!({"external_id": "x".repeat(256)}),
        json!({"metadata": null}),
        json!({"metadata": {"k": "x".repeat(513)}}),
        json!({"metadata": (0..17).map(|i| (format!("k{i}"), Value::String("v".into()))).collect::<serde_json::Map<_, _>>()}),
    ] {
        let (status, invalid) = send(
            &server,
            "POST",
            &format!("/v1/user_profiles/{metadata_profile_id}"),
            Some(body),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
    }

    // List order and pagination.
    let (status, desc) = send(&server, "GET", "/v1/user_profiles?beta=true", None).await;
    assert_eq!(status, StatusCode::OK, "{desc}");
    assert_eq!(desc["data"].as_array().expect("desc").len(), 3);
    assert!(desc["next_page"].is_null());
    let (status, asc) = send(&server, "GET", "/v1/user_profiles?order=asc", None).await;
    assert_eq!(status, StatusCode::OK, "{asc}");
    let asc_ids: Vec<&str> = asc["data"]
        .as_array()
        .expect("asc")
        .iter()
        .map(|profile| profile["id"].as_str().expect("id"))
        .collect();
    let desc_ids: Vec<&str> = desc["data"]
        .as_array()
        .expect("desc")
        .iter()
        .map(|profile| profile["id"].as_str().expect("id"))
        .collect();
    let mut reversed = asc_ids.clone();
    reversed.reverse();
    assert_eq!(desc_ids, reversed);
    let (status, page) = send(&server, "GET", "/v1/user_profiles?limit=1", None).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["data"].as_array().expect("page").len(), 1);
    let next_page = page["next_page"].as_str().expect("next").to_owned();
    let (status, page_two) = send(
        &server,
        "GET",
        &format!("/v1/user_profiles?limit=1&page={next_page}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page_two}");
    assert_eq!(page_two["data"].as_array().expect("page two").len(), 1);
    for uri in [
        "/v1/user_profiles?order=bogus",
        "/v1/user_profiles?limit=0",
        "/v1/user_profiles?page=not-a-cursor",
        "/v1/user_profiles?unknown=1",
    ] {
        let (status, body) = send(&server, "GET", uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
    }

    // Enrollment URL is built under the configured base URL with a future expiry.
    let response = common::raw_send(
        &server.router,
        "POST",
        &format!("/v1/user_profiles/{profile_id}/enrollment_url?beta=true"),
        Auth::ApiKey(&server.admin_key),
        None,
        &[],
    )
    .await;
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .expect("body");
    let enrollment: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(status, StatusCode::OK, "{enrollment}");
    assert_eq!(enrollment["type"], "enrollment_url");
    let url = enrollment["url"].as_str().expect("url");
    assert!(
        url.starts_with("http://127.0.0.1:8080/user-profiles/enrollment/"),
        "{url}"
    );
    let token = url.rsplit('/').next().expect("token segment");
    assert!(!token.is_empty());
    let expires_at = OffsetDateTime::parse(
        enrollment["expires_at"].as_str().expect("expires_at"),
        &Rfc3339,
    )
    .expect("rfc3339 expiry");
    assert!(expires_at > OffsetDateTime::now_utc());
    assert_eq!(
        headers
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    let enrollment_count: i64 = server
        .store
        .with_workspace_context(server.workspace_id.as_str(), async {
            sqlx::query_scalar(
                "SELECT count(*) FROM user_profile_enrollment_urls \
                 WHERE workspace_id = $1 AND user_profile_id = $2",
            )
            .bind(&server.workspace_id)
            .bind(&profile_id)
            .fetch_one(server.store.pool())
            .await
        })
        .await
        .expect("enrollment count");
    assert_eq!(enrollment_count, 1);
    let (status, missing_enrollment) = send(
        &server,
        "POST",
        "/v1/user_profiles/uprof_missing/enrollment_url",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing_enrollment}");

    // Cross-workspace isolation.
    let other = setup().await;
    let (status, body) = send(
        &other,
        "GET",
        &format!("/v1/user_profiles/{profile_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = send(
        &other,
        "POST",
        &format!("/v1/user_profiles/{profile_id}"),
        Some(json!({"name": "hijack"})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = send(
        &other,
        "POST",
        &format!("/v1/user_profiles/{profile_id}/enrollment_url"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = send(&other, "GET", "/v1/user_profiles", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"], json!([]));
}
