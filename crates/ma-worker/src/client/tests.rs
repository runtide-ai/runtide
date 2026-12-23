// SPDX-License-Identifier: Apache-2.0

//! Wire-contract tests for the environment-worker HTTP client.
//!
//! Every test here is hermetic: the client talks to the in-process [`mock_server::MockServer`].
//! The poll and heartbeat payloads are redacted fixtures under `tests/fixtures/work` whose shapes
//! follow the pinned official Anthropic TypeScript SDK work contract (see `spec/pins.md`), so the
//! fields this parser does not read are still present on the wire and cannot silently narrow what
//! a server may send. The mock itself only claims dependency isolation, not upstream fidelity.

pub(crate) mod mock_server;

use std::path::PathBuf;

use base64::Engine as _;
use ma_api::{MANAGED_AGENTS_BETA, SUPPORTED_ANTHROPIC_VERSION};
use secrecy::ExposeSecret;
use serde_json::{Value, json};

use super::{
    GitCredential, WorkHeartbeat, WorkItem, WorkerClient, WorkerError, encode_path_segment,
    parse_latest_event_seq,
};
use mock_server::{MockServer, Reply, Route, route};

fn fixture(name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/work")
        .join(name);
    let raw = std::fs::read_to_string(&path).unwrap_or_else(|error| {
        panic!("read fixture {}: {error}", path.display());
    });
    serde_json::from_str(&raw).unwrap_or_else(|error| {
        panic!("parse fixture {}: {error}", path.display());
    })
}

fn cases(doc: &Value) -> &[Value] {
    doc["cases"].as_array().expect("cases array").as_slice()
}

fn name_of(case: &Value) -> &str {
    case["name"].as_str().expect("case name")
}

fn str_field<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key]
        .as_str()
        .unwrap_or_else(|| panic!("missing string field {key}"))
}

fn error_shape(error: &WorkerError) -> (&'static str, String) {
    match error {
        WorkerError::InvalidResponse(message) => ("invalid_response", message.clone()),
        WorkerError::InvalidSecret(message) => ("invalid_secret", message.clone()),
        other => panic!("unexpected error variant: {other}"),
    }
}

fn session_routes() -> Vec<Route> {
    vec![route(
        "GET",
        "/v1/sessions/session_1",
        vec![Reply::json(200, json!({"id": "session_1"}))],
    )]
}

async fn client_for(server: &MockServer) -> WorkerClient {
    WorkerClient::new(&server.base_url).expect("client")
}

async fn session_error(server: &MockServer) -> WorkerError {
    client_for(server)
        .await
        .get_session("session_1", "st_claim_token")
        .await
        .expect_err("configured error status must fail the call")
}

#[test]
fn debug_redacts_session_token_and_git_password() {
    let work = WorkItem {
        id: "work_1".to_owned(),
        session_id: "sesn_1".to_owned(),
        session_token: "st_super_secret_token".into(),
        claim_generation: None,
    };
    let debug = format!("{work:?}");
    assert!(
        !debug.contains("st_super_secret_token"),
        "session token leaked: {debug}"
    );
    assert!(debug.contains("session_token: \"<redacted>\""), "{debug}");
    let credential = GitCredential {
        username: "x-access-token".to_owned(),
        password: "ghp_super_secret_password".into(),
    };
    let debug = format!("{credential:?}");
    assert!(
        !debug.contains("ghp_super_secret_password"),
        "git password leaked: {debug}"
    );
    assert!(debug.contains("password: \"<redacted>\""), "{debug}");
}

#[test]
fn latest_event_seq_handles_empty_single_and_paged_sessions() {
    assert_eq!(
        parse_latest_event_seq(&json!({"data": []})).expect("empty"),
        0
    );
    assert_eq!(
        parse_latest_event_seq(&json!({"data": [{"type": "session.status_idle"}]}))
            .expect("single"),
        1
    );
    let cursor = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("42");
    assert_eq!(
        parse_latest_event_seq(
            &json!({"data": [{"type": "session.status_idle"}], "next_page": cursor})
        )
        .expect("paged"),
        42
    );
    assert_eq!(
        parse_latest_event_seq(&json!({"data": [{"type": "a"}], "next_page": null}))
            .expect("null cursor"),
        1
    );
    assert!(parse_latest_event_seq(&json!({"data": [{"type": "a"}, {"type": "b"}]})).is_err());
}

#[tokio::test]
async fn ack_work_sends_worker_id_fence_header() {
    let server = MockServer::start(vec![route(
        "POST",
        "/v1/environments/env_1/work/work_1/ack",
        vec![Reply::json(200, json!({}))],
    )])
    .await;
    let client = client_for(&server).await;
    client
        .ack_work("env_1", "ma_env_key", "worker-42", "work_1")
        .await
        .expect("ack");
    let request = server
        .await_request("POST", "/v1/environments/env_1/work/work_1/ack")
        .await;
    assert_eq!(
        request.header("anthropic-worker-id"),
        Some("worker-42"),
        "ack must be fenced to the claiming worker id"
    );
    assert_eq!(request.header("authorization"), Some("Bearer ma_env_key"));
}

#[tokio::test]
async fn requests_carry_protocol_headers_and_claim_bound_bearer() {
    let server = MockServer::start(vec![
        route(
            "GET",
            "/v1/environments/env_1/work/poll",
            vec![Reply::json(200, Value::Null)],
        ),
        route(
            "GET",
            "/v1/sessions/session_1",
            vec![Reply::json(200, json!({"id": "session_1"}))],
        ),
    ])
    .await;
    let client = client_for(&server).await;
    client
        .poll_work("env_1", "ma_env_key", "worker-9", 0, 5000)
        .await
        .expect("empty queue poll");
    let poll = server
        .await_request("GET", "/v1/environments/env_1/work/poll")
        .await;
    assert_eq!(poll.header("anthropic-beta"), Some(MANAGED_AGENTS_BETA));
    assert_eq!(
        poll.header("anthropic-version"),
        Some(SUPPORTED_ANTHROPIC_VERSION)
    );
    assert_eq!(poll.header("anthropic-worker-id"), Some("worker-9"));
    assert_eq!(poll.header("authorization"), Some("Bearer ma_env_key"));
    assert!(
        !poll.query.contains("block_ms"),
        "block_ms=0 must not be sent: {}",
        poll.query
    );
    assert!(
        poll.query.contains("reclaim_older_than_ms=5000"),
        "{}",
        poll.query
    );

    client
        .poll_work("env_1", "ma_env_key", "worker-9", 100, 5000)
        .await
        .expect("long poll");
    let long_poll = server.matching("GET", "/v1/environments/env_1/work/poll")[1].clone();
    assert!(
        long_poll.query.contains("block_ms=100"),
        "{}",
        long_poll.query
    );

    client
        .get_session("session_1", "st_claim_token")
        .await
        .expect("session");
    let session = server.await_request("GET", "/v1/sessions/session_1").await;
    assert_eq!(
        session.header("authorization"),
        Some("Bearer st_claim_token")
    );
    assert_eq!(session.header("anthropic-beta"), Some(MANAGED_AGENTS_BETA));
    assert_eq!(
        session.header("anthropic-worker-id"),
        None,
        "session calls are claim-bound, not worker-bound"
    );
}

#[tokio::test]
async fn resource_ids_cannot_escape_their_path_segment() {
    assert_eq!(encode_path_segment("work_1"), "work_1");
    assert_eq!(encode_path_segment("a b/c?d"), "a%20b%2Fc%3Fd");
    let server = MockServer::start(session_routes()).await;
    let client = client_for(&server).await;
    // The mock has no route for the encoded id, so the traversal attempt stays inert: the
    // server sees one opaque segment instead of extra path components.
    let error = client
        .get_session("../../v1/admin", "st_claim_token")
        .await
        .expect_err("unrouted id is not found");
    assert_eq!(error.status(), Some(404));
    let request = server
        .await_request_that("encoded session lookup", |request| {
            request.method == "GET" && request.path.starts_with("/v1/sessions/")
        })
        .await;
    assert_eq!(
        request.path, "/v1/sessions/..%2F..%2Fv1%2Fadmin",
        "session id must be confined to one path segment"
    );
}

#[tokio::test]
async fn poll_decodes_pinned_upstream_work_payloads() {
    for case in cases(&fixture("poll_decode.json")) {
        let name = name_of(case);
        let server = MockServer::start(vec![route(
            "GET",
            "/v1/environments/env_1/work/poll",
            vec![Reply::json(200, case["response"].clone())],
        )])
        .await;
        let client = client_for(&server).await;
        let polled = client
            .poll_work("env_1", "ma_env_key", "worker-1", 0, 5000)
            .await;
        let expected = &case["expected"];
        if expected["no_work"] == Value::Bool(true) {
            assert!(polled.expect(name).is_none(), "{name}: expected no work");
            continue;
        }
        if let Some(kind) = expected["error"].as_str() {
            let (actual_kind, message) = error_shape(&polled.expect_err(name));
            assert_eq!(actual_kind, kind, "{name}: {message}");
            if let Some(contains) = expected["message_contains"].as_str() {
                assert!(message.contains(contains), "{name}: {message}");
            }
            continue;
        }
        let work = polled.expect(name).expect(name);
        assert_eq!(work.id, str_field(expected, "work_id"), "{name}");
        assert_eq!(work.session_id, str_field(expected, "session_id"), "{name}");
        assert_eq!(
            work.session_token.expose_secret(),
            str_field(expected, "session_token"),
            "{name}"
        );
        assert_eq!(
            work.claim_generation, None,
            "{name}: fixtures without the internal hint decode to None"
        );
    }
}

#[tokio::test]
async fn poll_decodes_optional_claim_generation_hint() {
    let cases: [(&str, Value, Option<i64>); 5] = [
        (
            "positive hint",
            json!({"sessions_token": "st_x", "claim_generation": 2}),
            Some(2),
        ),
        ("missing hint", json!({"sessions_token": "st_x"}), None),
        (
            "non-numeric hint",
            json!({"sessions_token": "st_x", "claim_generation": "2"}),
            None,
        ),
        (
            "zero hint",
            json!({"sessions_token": "st_x", "claim_generation": 0}),
            None,
        ),
        (
            "negative hint",
            json!({"sessions_token": "st_x", "claim_generation": -3}),
            None,
        ),
    ];
    for (name, payload, expected) in cases {
        let secret = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(payload.to_string());
        let server = MockServer::start(vec![route(
            "GET",
            "/v1/environments/env_1/work/poll",
            vec![Reply::json(
                200,
                json!({
                    "id": "work_1",
                    "data": {"type": "session", "id": "session_1"},
                    "secret": secret,
                }),
            )],
        )])
        .await;
        let client = client_for(&server).await;
        let work = client
            .poll_work("env_1", "ma_env_key", "worker-1", 0, 5000)
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"))
            .unwrap_or_else(|| panic!("{name}: work"));
        assert_eq!(work.claim_generation, expected, "{name}");
    }
}

#[tokio::test]
async fn heartbeat_decodes_pinned_upstream_responses() {
    let doc = fixture("heartbeat_decode.json");
    let requested_ttl = doc["requested_ttl_seconds"]
        .as_i64()
        .expect("requested ttl") as i32;
    for case in cases(&doc) {
        let name = name_of(case);
        let server = MockServer::start(vec![route(
            "POST",
            "/v1/environments/env_1/work/work_1/heartbeat",
            vec![Reply::json(200, case["response"].clone())],
        )])
        .await;
        let client = client_for(&server).await;
        let heartbeat = client
            .heartbeat_work("env_1", "work_1", "st_claim_token", requested_ttl)
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        let expected = &case["expected"];
        let expected_ttl = match expected["ttl_seconds"].as_str() {
            Some("requested") => requested_ttl,
            _ => expected["ttl_seconds"].as_i64().expect("ttl seconds") as i32,
        };
        assert_eq!(
            heartbeat,
            WorkHeartbeat {
                state: str_field(expected, "state").to_owned(),
                ttl_seconds: expected_ttl,
                lease_extended: expected["lease_extended"]
                    .as_bool()
                    .expect("lease_extended"),
            },
            "{name}"
        );
        let request = server
            .await_request("POST", "/v1/environments/env_1/work/work_1/heartbeat")
            .await;
        assert_eq!(
            request.header("authorization"),
            Some("Bearer st_claim_token")
        );
        assert!(
            request.query.contains("desired_ttl_seconds=45"),
            "{name}: {}",
            request.query
        );
    }
}

#[tokio::test]
async fn heartbeat_without_state_is_rejected_as_invalid_response() {
    let server = MockServer::start(vec![route(
        "POST",
        "/v1/environments/env_1/work/work_1/heartbeat",
        vec![Reply::json(
            200,
            json!({"type": "work_heartbeat", "ttl_seconds": 30}),
        )],
    )])
    .await;
    let client = client_for(&server).await;
    let error = client
        .heartbeat_work("env_1", "work_1", "st_claim_token", 30)
        .await
        .expect_err("state is required");
    let (kind, message) = error_shape(&error);
    assert_eq!(kind, "invalid_response");
    assert_eq!(message, "heartbeat state is missing");
}

#[tokio::test]
async fn error_envelope_decodes_status_kind_and_message() {
    let server = MockServer::start(vec![route(
        "GET",
        "/v1/sessions/session_1",
        vec![Reply::envelope(429, "rate_limit_error", "slow down")],
    )])
    .await;
    let error = session_error(&server).await;
    match &error {
        WorkerError::Api {
            status,
            kind,
            message,
        } => {
            assert_eq!(*status, 429);
            assert_eq!(kind, "rate_limit_error");
            assert_eq!(message, "slow down");
        }
        other => panic!("expected an api error, got {other}"),
    }
    let displayed = error.to_string();
    assert_eq!(
        displayed,
        "server returned HTTP 429 (rate_limit_error): slow down"
    );
    assert!(
        !displayed.contains("st_claim_token"),
        "claim token leaked into the error: {displayed}"
    );
}

#[tokio::test]
async fn non_json_error_body_is_kept_verbatim_with_a_generic_kind() {
    let server = MockServer::start(vec![route(
        "GET",
        "/v1/sessions/session_1",
        vec![Reply::Body(
            502,
            b"<html>bad gateway at the edge proxy</html>".to_vec(),
        )],
    )])
    .await;
    let error = session_error(&server).await;
    match &error {
        WorkerError::Api {
            status,
            kind,
            message,
        } => {
            assert_eq!(*status, 502);
            assert_eq!(kind, "api_error", "unknown bodies get the canonical kind");
            assert_eq!(message, "<html>bad gateway at the edge proxy</html>");
        }
        other => panic!("expected an api error, got {other}"),
    }
}

#[tokio::test]
async fn empty_error_body_falls_back_to_the_canonical_reason() {
    let server = MockServer::start(vec![route(
        "GET",
        "/v1/sessions/session_1",
        vec![Reply::Body(500, Vec::new())],
    )])
    .await;
    let error = session_error(&server).await;
    match &error {
        WorkerError::Api {
            status,
            kind,
            message,
        } => {
            assert_eq!(*status, 500);
            assert_eq!(kind, "api_error");
            assert_eq!(message, "Internal Server Error");
        }
        other => panic!("expected an api error, got {other}"),
    }
}

#[tokio::test]
async fn envelope_without_message_keeps_the_raw_body_as_the_message() {
    let server = MockServer::start(vec![route(
        "GET",
        "/v1/sessions/session_1",
        vec![Reply::json(
            400,
            json!({"type": "error", "error": {"type": "invalid_request_error"}}),
        )],
    )])
    .await;
    let error = session_error(&server).await;
    match &error {
        WorkerError::Api {
            status,
            kind,
            message,
        } => {
            assert_eq!(*status, 400);
            assert_eq!(kind, "invalid_request_error");
            assert!(
                message.contains("invalid_request_error"),
                "message should carry the raw envelope: {message}"
            );
        }
        other => panic!("expected an api error, got {other}"),
    }
}

/// `(status, session-fatal, permanently rejects a tool result)`.
///
/// A wrong classification either retries a claim that can never succeed or drops work that a
/// retry would have recovered, so the whole matrix is asserted from the decoded error.
const STATUS_MATRIX: [(u16, bool, bool); 12] = [
    (400, false, true),
    (401, true, true),
    (403, true, true),
    (404, true, true),
    (409, false, true),
    (412, true, true),
    (413, false, true),
    (422, false, true),
    (429, false, false),
    (500, false, false),
    (502, false, false),
    (503, false, false),
];

#[tokio::test]
async fn http_status_classification_decides_work_fate() {
    for (status, is_fatal, is_permanent) in STATUS_MATRIX {
        let server = MockServer::start(vec![route(
            "GET",
            "/v1/sessions/session_1",
            vec![Reply::envelope(status, "server_error", "observed")],
        )])
        .await;
        let error = session_error(&server).await;
        assert_eq!(
            error.is_session_fatal(),
            is_fatal,
            "status {status} session-fatal classification"
        );
        assert_eq!(
            error.is_permanent_tool_result_rejection(),
            is_permanent,
            "status {status} tool-result rejection classification"
        );
        assert_eq!(error.status(), Some(status));
    }
}

#[tokio::test]
async fn transport_failures_are_not_classified_as_api_errors() {
    // Nothing is listening on this port: a refused connection must stay retryable, never a
    // session-fatal or permanently-rejected error.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    drop(listener);
    let client = WorkerClient::new(&format!("http://{addr}")).expect("client");
    let error = client
        .get_session("session_1", "st_claim_token")
        .await
        .expect_err("connection refused");
    assert!(matches!(error, WorkerError::Transport(_)), "{error}");
    assert!(!error.is_session_fatal());
    assert!(!error.is_permanent_tool_result_rejection());
    assert_eq!(error.status(), None);

    // A server that accepts the connection and closes it without answering is the other
    // transport failure mode a worker sees mid-claim, and it must classify the same way.
    let server = MockServer::start(vec![route(
        "GET",
        "/v1/sessions/session_1",
        vec![Reply::Disconnect],
    )])
    .await;
    let error = session_error(&server).await;
    assert!(matches!(error, WorkerError::Transport(_)), "{error}");
    assert!(!error.is_session_fatal());
    assert!(!error.is_permanent_tool_result_rejection());
    assert_eq!(error.status(), None);
}

#[tokio::test]
async fn oversized_error_body_is_not_buffered() {
    let oversized = vec![b'x'; 2 * 1024 * 1024];
    let server = MockServer::start(vec![route(
        "GET",
        "/v1/sessions/session_1",
        vec![Reply::Body(500, oversized)],
    )])
    .await;
    let error = session_error(&server).await;
    // The error reader caps its buffer, so an oversized body never reaches the message: the
    // status is still classified and the body falls back to the canonical reason.
    match &error {
        WorkerError::Api {
            status,
            kind,
            message,
        } => {
            assert_eq!(*status, 500);
            assert_eq!(kind, "api_error");
            assert_eq!(message, "Internal Server Error");
        }
        other => panic!("expected an api error, got {other}"),
    }
}
