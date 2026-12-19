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
#[path = "extended_resources/equal_created_at_cursor.rs"]
mod equal_created_at_cursor;
#[path = "extended_resources/secret_issuance_idempotency.rs"]
mod secret_issuance_idempotency;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::State as AxumState;
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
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

fn der_length(length: usize) -> Vec<u8> {
    if length < 0x80 {
        return vec![u8::try_from(length).expect("short length")];
    }
    let bytes = length.to_be_bytes();
    let first = bytes
        .iter()
        .position(|byte| *byte != 0)
        .unwrap_or(bytes.len() - 1);
    let significant = &bytes[first..];
    let mut out = vec![0x80 | u8::try_from(significant.len()).expect("length bytes")];
    out.extend_from_slice(significant);
    out
}

fn der_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend(der_length(content.len()));
    out.extend_from_slice(content);
    out
}

fn der_sequence(parts: &[Vec<u8>]) -> Vec<u8> {
    let mut content = Vec::new();
    for part in parts {
        content.extend_from_slice(part);
    }
    der_tlv(0x30, &content)
}

fn der_set(parts: &[Vec<u8>]) -> Vec<u8> {
    let mut content = Vec::new();
    for part in parts {
        content.extend_from_slice(part);
    }
    der_tlv(0x31, &content)
}

fn test_certificate_pem() -> String {
    let sha256_rsa = der_sequence(&[
        der_tlv(
            0x06,
            &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0b],
        ),
        der_tlv(0x05, &[]),
    ]);
    let name = der_sequence(&[der_set(&[der_sequence(&[
        der_tlv(0x06, &[0x55, 0x04, 0x03]),
        der_tlv(0x0c, b"Runtide Test CA"),
    ])])]);
    let tbs = der_sequence(&[
        der_tlv(0xa0, &der_tlv(0x02, &[0x02])),
        der_tlv(0x02, &[0x01]),
        sha256_rsa.clone(),
        name.clone(),
        der_sequence(&[
            der_tlv(0x17, b"260101000000Z"),
            der_tlv(0x17, b"270101000000Z"),
        ]),
        name,
        der_sequence(&[
            der_sequence(&[
                der_tlv(
                    0x06,
                    &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01],
                ),
                der_tlv(0x05, &[]),
            ]),
            der_tlv(0x03, &[0x00, 0x01, 0x02]),
        ]),
    ]);
    let der = der_sequence(&[tbs, sha256_rsa, der_tlv(0x03, &[0x00, 0x03, 0x04])]);
    let encoded = STANDARD.encode(der);
    let mut out = String::from("-----BEGIN CERTIFICATE-----\n");
    for chunk in encoded.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(chunk).expect("ascii"));
        out.push('\n');
    }
    out.push_str("-----END CERTIFICATE-----\n");
    out
}

#[tokio::test]
async fn tunnels_tokens_certificates_archive_and_isolate() {
    let server = setup().await;
    let pem = test_certificate_pem();

    // Tunnel routes require the mcp-tunnels beta header.
    let (status, missing_beta) =
        send(&server, "POST", "/v1/tunnels?beta=true", Some(json!({}))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{missing_beta}");

    let (status, created) = send_tunnel(
        &server,
        "POST",
        "/v1/tunnels?beta=true",
        Some(json!({"display_name": "Internal MCP"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["type"], "tunnel");
    let tunnel_id = created["id"].as_str().expect("tunnel id").to_owned();
    assert!(tunnel_id.starts_with("tnl_"));
    let domain = created["domain"].as_str().expect("domain").to_owned();
    assert!(!domain.is_empty());
    assert_eq!(created["display_name"], "Internal MCP");
    assert!(created["archived_at"].is_null());

    let (status, second) = send_tunnel(&server, "POST", "/v1/tunnels", Some(json!({}))).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert!(second["display_name"].is_null());
    assert_ne!(second["domain"], created["domain"]);
    let second_id = second["id"].as_str().expect("second id").to_owned();

    let (status, bad_name) = send_tunnel(
        &server,
        "POST",
        "/v1/tunnels",
        Some(json!({"display_name": "x".repeat(256)})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_name}");
    let (status, unknown) = send_tunnel(
        &server,
        "POST",
        "/v1/tunnels",
        Some(json!({"display_name": "ok", "extra": 1})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{unknown}");

    let (status, fetched) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched["id"], tunnel_id);

    let (status, listed) = send_tunnel(&server, "GET", "/v1/tunnels?beta=true", None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 2);
    assert!(listed["next_page"].is_null());
    let (status, page) = send_tunnel(&server, "GET", "/v1/tunnels?limit=1", None).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["data"].as_array().expect("page").len(), 1);
    let next_page = page["next_page"].as_str().expect("next").to_owned();
    let (status, page_two) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels?limit=1&page={next_page}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page_two}");
    assert_eq!(page_two["data"].as_array().expect("page two").len(), 1);
    for uri in [
        "/v1/tunnels?limit=0",
        "/v1/tunnels?limit=1001",
        "/v1/tunnels?include_archived=maybe",
        "/v1/tunnels?unknown=1",
    ] {
        let (status, body) = send_tunnel(&server, "GET", uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
    }

    // Token reveal is stable until rotation and never stored plaintext.
    let (status, revealed) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/reveal_token?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{revealed}");
    assert_eq!(revealed["type"], "tunnel_token");
    let token_id = revealed["id"].as_str().expect("token id").to_owned();
    let token = revealed["tunnel_token"].as_str().expect("token").to_owned();
    assert!(!token.is_empty());
    let (status, revealed_again) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/reveal_token"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{revealed_again}");
    assert_eq!(revealed_again["id"], token_id);
    assert_eq!(revealed_again["tunnel_token"], token);

    let workspace_id = server.workspace_id.clone();
    let token_id_for_db = tunnel_id.clone();
    let token_for_db = token.clone();
    server
        .store
        .with_workspace_context(workspace_id.as_str(), async {
            let (nonce, ciphertext): (Vec<u8>, Vec<u8>) = sqlx::query_as(
                "SELECT token_nonce, token_ciphertext FROM tunnels \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(&workspace_id)
            .bind(&token_id_for_db)
            .fetch_one(server.store.pool())
            .await
            .expect("load tunnel token ciphertext");
            assert_eq!(nonce.len(), 12);
            assert!(
                !ciphertext
                    .windows(token_for_db.len())
                    .any(|window| window == token_for_db.as_bytes()),
                "tunnel token must not be stored in plaintext"
            );
        })
        .await;

    let (status, rotated) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/rotate_token?beta=true"),
        Some(json!({"reason": "scheduled rotation"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rotated}");
    let rotated_id = rotated["id"].as_str().expect("rotated id").to_owned();
    let rotated_token = rotated["tunnel_token"]
        .as_str()
        .expect("rotated token")
        .to_owned();
    assert_ne!(rotated_id, token_id);
    assert_ne!(rotated_token, token);
    let (status, revealed_new) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/reveal_token"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{revealed_new}");
    assert_eq!(revealed_new["id"], rotated_id);
    assert_eq!(revealed_new["tunnel_token"], rotated_token);
    let (status, bad_reason) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/rotate_token"),
        Some(json!({"reason": "x".repeat(1025)})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_reason}");
    let (status, unknown_reason) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/rotate_token"),
        Some(json!({"reason": "ok", "extra": 1})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{unknown_reason}");
    let audit_reason: Option<String> = server
        .store
        .with_workspace_context(workspace_id.as_str(), async {
            sqlx::query_scalar(
                "SELECT details->>'reason' FROM audit_log \
                 WHERE workspace_id = $1 AND action = 'tunnel.rotate_token' \
                 ORDER BY id DESC LIMIT 1",
            )
            .bind(&workspace_id)
            .fetch_one(server.store.pool())
            .await
        })
        .await
        .expect("audit reason");
    assert_eq!(audit_reason.as_deref(), Some("scheduled rotation"));

    // Certificate registration, validation, cap, listing, and archive.
    let (status, cert_one) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/certificates?beta=true"),
        Some(json!({"ca_certificate_pem": pem})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cert_one}");
    assert_eq!(cert_one["type"], "tunnel_certificate");
    let cert_one_id = cert_one["id"].as_str().expect("cert one").to_owned();
    assert!(cert_one_id.starts_with("tcrt_"));
    assert_eq!(cert_one["tunnel_id"], tunnel_id);
    assert_eq!(cert_one["fingerprint"].as_str().expect("fp").len(), 64);
    assert!(cert_one["expires_at"].is_string());
    assert!(cert_one["archived_at"].is_null());
    let (status, cert_two) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/certificates"),
        Some(json!({"ca_certificate_pem": pem})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cert_two}");
    let (status, cert_three) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/certificates"),
        Some(json!({"ca_certificate_pem": pem})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{cert_three}");

    for bad_pem in [
        "not a certificate".to_owned(),
        format!("{pem}\n{pem}"),
        format!("{pem}-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"),
    ] {
        let (status, bad) = send_tunnel(
            &server,
            "POST",
            &format!("/v1/tunnels/{tunnel_id}/certificates"),
            Some(json!({"ca_certificate_pem": bad_pem})),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
    }
    let (status, unknown_cert) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/certificates"),
        Some(json!({"ca_certificate_pem": pem, "extra": true})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{unknown_cert}");

    let (status, certificates) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}/certificates?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{certificates}");
    assert_eq!(certificates["data"].as_array().expect("data").len(), 2);
    let (status, cert_page) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}/certificates?limit=1"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cert_page}");
    let cert_next = cert_page["next_page"]
        .as_str()
        .expect("cert next")
        .to_owned();
    let (status, cert_page_two) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}/certificates?limit=1&page={cert_next}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cert_page_two}");
    assert_eq!(cert_page_two["data"].as_array().expect("data").len(), 1);

    let (status, fetched_cert) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}/certificates/{cert_one_id}?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched_cert}");
    assert_eq!(fetched_cert["id"], cert_one_id);
    let (status, wrong_tunnel) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{second_id}/certificates/{cert_one_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{wrong_tunnel}");

    let (status, archived_cert) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/certificates/{cert_one_id}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_cert}");
    let archived_cert_at = archived_cert["archived_at"]
        .as_str()
        .expect("cert archived_at")
        .to_owned();
    let (status, archived_cert_again) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/certificates/{cert_one_id}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_cert_again}");
    assert_eq!(archived_cert_again["archived_at"], archived_cert_at);
    let (status, active_certificates) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}/certificates"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{active_certificates}");
    assert_eq!(
        active_certificates["data"].as_array().expect("data").len(),
        1
    );
    let (status, all_certificates) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}/certificates?include_archived=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{all_certificates}");
    assert_eq!(all_certificates["data"].as_array().expect("data").len(), 2);
    let (status, cert_replacement) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/certificates"),
        Some(json!({"ca_certificate_pem": pem})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cert_replacement}");

    // Archive archives all certificates, invalidates the token, and is idempotent.
    let (status, archived) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/archive?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    let archived_at = archived["archived_at"]
        .as_str()
        .expect("archived_at")
        .to_owned();
    let (status, archived_again) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_again}");
    assert_eq!(archived_again["archived_at"], archived_at);
    let (status, active_after_archive) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}/certificates"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{active_after_archive}");
    assert_eq!(active_after_archive["data"], json!([]));
    let (status, all_after_archive) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}/certificates?include_archived=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{all_after_archive}");
    assert_eq!(all_after_archive["data"].as_array().expect("data").len(), 3);
    assert!(
        all_after_archive["data"]
            .as_array()
            .expect("data")
            .iter()
            .all(|certificate| certificate["archived_at"].is_string())
    );
    let (status, reveal_archived) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/reveal_token"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{reveal_archived}");
    let (status, rotate_archived) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/rotate_token"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{rotate_archived}");
    let (status, cert_archived_tunnel) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/certificates"),
        Some(json!({"ca_certificate_pem": pem})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{cert_archived_tunnel}");
    let (status, without_archived) = send_tunnel(&server, "GET", "/v1/tunnels", None).await;
    assert_eq!(status, StatusCode::OK, "{without_archived}");
    assert_eq!(without_archived["data"].as_array().expect("data").len(), 1);
    let (status, with_archived) =
        send_tunnel(&server, "GET", "/v1/tunnels?include_archived=true", None).await;
    assert_eq!(status, StatusCode::OK, "{with_archived}");
    assert_eq!(with_archived["data"].as_array().expect("data").len(), 2);
    let (status, third) = send_tunnel(&server, "POST", "/v1/tunnels", Some(json!({}))).await;
    assert_eq!(status, StatusCode::OK, "{third}");
    assert_ne!(third["domain"], archived["domain"]);

    // Cross-workspace isolation.
    let other = setup().await;
    let (status, body) =
        send_tunnel(&other, "GET", &format!("/v1/tunnels/{second_id}"), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = send_tunnel(
        &other,
        "POST",
        &format!("/v1/tunnels/{second_id}/reveal_token"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = send_tunnel(
        &other,
        "POST",
        &format!("/v1/tunnels/{second_id}/certificates"),
        Some(json!({"ca_certificate_pem": pem})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = send_tunnel(&other, "GET", "/v1/tunnels", None).await;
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
