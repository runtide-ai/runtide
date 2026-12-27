// SPDX-License-Identifier: Apache-2.0

//! Error semantics for this crate's wire surface: the envelope every rejection
//! is served in, the machine-readable heartbeat precondition code, and the
//! guarantee that validation messages never leak secrets or internals.

use ma_api::error::{ErrorDetails, ErrorEnvelope, ErrorKind};
use ma_api::resources::{
    CreateTunnelRequest, parse_deployment_agent, parse_tunnel_certificate_pem,
    validate_content_sha256, validate_credential_auth, validate_environment_config,
    validate_memory_path, validate_memory_path_prefix, validate_model, validate_multiagent_create,
    validate_skills, validate_tools,
};
use ma_api::sessions::{SendEventsRequest, SessionResourceParams, parse_send_events};
use ma_api::work::{MAX_WORK_METADATA_KEY, WorkUpdateRequest};
use ma_api::{ApiError, ListResponse};
use serde_json::{Value, json};

/// Every rejection this crate can produce, with a label naming the route
/// family it belongs to.
fn rejections() -> Vec<(&'static str, ApiError)> {
    let resource = |value: Value| {
        serde_json::from_value::<SessionResourceParams>(value)
            .expect("deserialize resource")
            .validate()
            .expect_err("resource must be rejected")
    };
    vec![
        // Session and event routes.
        (
            "POST /sessions/{id}/events",
            parse_send_events(&SendEventsRequest {
                events: vec![json!({"type": "user.message"})],
            })
            .expect_err("content is required"),
        ),
        (
            "POST /sessions/{id}/events",
            parse_send_events(&SendEventsRequest {
                events: vec![json!({"type": "session.status_idle"})],
            })
            .expect_err("lifecycle events are server-owned"),
        ),
        ("POST /sessions", resource(json!({"type": "file"}))),
        (
            "POST /sessions",
            resource(json!({
                "type": "github_repository",
                "url": "http://github.com/example/repo",
                "authorization_token": "ghp_placeholdersecretvalue",
            })),
        ),
        // Memory routes.
        (
            "POST /memory_stores/{id}/memories",
            validate_memory_path("guide.md").expect_err("absolute paths only"),
        ),
        (
            "POST /memory_stores/{id}/memories",
            validate_memory_path("/docs//guide.md").expect_err("empty segments"),
        ),
        (
            "GET /memories?path_prefix=",
            validate_memory_path_prefix("docs/").expect_err("anchored prefix"),
        ),
        (
            "PATCH /memories",
            validate_content_sha256("nothex").expect_err("digest shape"),
        ),
        // Agent and environment routes.
        (
            "POST /agents",
            validate_model(&json!(42)).expect_err("model shape"),
        ),
        (
            "POST /agents",
            validate_tools(&[json!({"type": "shovel"})]).expect_err("tool kind"),
        ),
        (
            "POST /agents",
            validate_tools(&[
                json!({"type": "custom", "name": "bash", "description": "x", "input_schema": {"type": "object"}}),
            ])
            .expect_err("reserved tool collision"),
        ),
        (
            "POST /agents",
            validate_skills(&[json!({"type": "custom"})]).expect_err("skill id"),
        ),
        (
            "POST /agents",
            validate_multiagent_create(Some(&json!({"type": "swarm"})))
                .expect_err("multiagent kind"),
        ),
        (
            "POST /environments",
            validate_environment_config(Some(&json!({"type": "kubernetes"})))
                .expect_err("environment kind"),
        ),
        // Credential and vault routes.
        (
            "POST /vaults/{id}/credentials",
            validate_credential_auth(&json!({"type": "bearer"}), true)
                .expect_err("credential auth kind"),
        ),
        (
            "PATCH /vaults/{id}/credentials/{id}",
            validate_credential_auth(&json!({"type": "static_bearer"}), false)
                .expect_err("an update must change something"),
        ),
        // Deployment routes.
        (
            "POST /deployments",
            parse_deployment_agent(&json!("")).expect_err("agent reference"),
        ),
        // Tunnel routes.
        (
            "POST /tunnels/{id}/certificates",
            parse_tunnel_certificate_pem("not a certificate").expect_err("pem shape"),
        ),
        // Work routes.
        (
            "PATCH /work/{id}",
            WorkUpdateRequest { metadata: None }
                .validate()
                .expect_err("metadata is required"),
        ),
        (
            "PATCH /work/{id}",
            WorkUpdateRequest {
                metadata: Some(serde_json::Map::from_iter([(
                    "k".repeat(MAX_WORK_METADATA_KEY + 1),
                    Value::String("v".to_owned()),
                )])),
            }
            .validate()
            .expect_err("key length"),
        ),
        // A request body with an unsupported field on an unrelated route.
        (
            "POST /tunnels",
            serde_json::from_value::<CreateTunnelRequest>(json!({"display_name": ""}))
                .expect("deserialize tunnel request")
                .validate()
                .expect_err("an empty display name is rejected"),
        ),
        // Non-400 variants for the shape checks below.
        (
            "POST /work/{id}/heartbeat",
            ApiError::HeartbeatPreconditionFailed("claim generation moved on".to_owned()),
        ),
        (
            "POST /sessions/{id}/events",
            ApiError::PreconditionFailed("session token expired".to_owned()),
        ),
        ("GET /agents/{id}", ApiError::NotFound("agent".to_owned())),
        (
            "GET /memory_stores",
            ApiError::MemoryPreconditionFailed("content changed".to_owned()),
        ),
        (
            "PATCH /memories",
            ApiError::MemoryPathConflict("path exists".to_owned()),
        ),
        ("GET /agents", ApiError::Conflict("name taken".to_owned())),
        (
            "GET /agents",
            ApiError::MethodNotAllowed("DELETE".to_owned()),
        ),
        (
            "POST /sessions",
            ApiError::Authentication("missing key".to_owned()),
        ),
        (
            "GET /sessions",
            ApiError::Permission("not a member".to_owned()),
        ),
        (
            "POST /sessions",
            ApiError::RequestTooLarge("body too large".to_owned()),
        ),
        ("GET /agents", ApiError::RateLimit("slow down".to_owned())),
        ("GET /agents", ApiError::Api("internal failure".to_owned())),
        (
            "GET /readyz",
            ApiError::Unavailable("database down".to_owned()),
        ),
        ("POST /messages", ApiError::Overloaded("busy".to_owned())),
    ]
}

#[test]
fn heartbeat_rejections_carry_a_machine_readable_code() {
    let error = ApiError::HeartbeatPreconditionFailed("claim generation moved on".to_owned());
    assert_eq!(error.status_code(), 412);
    assert_eq!(
        serde_json::to_value(error.envelope()).expect("serialize envelope"),
        json!({
            "type": "error",
            "error": {
                "type": "conflict_error",
                "message": "claim generation moved on",
                "details": {"error_code": "heartbeat_precondition_failed"}
            }
        })
    );
    // SDKs read `error.details.error_code` as a typed field.
    let envelope: ErrorEnvelope = serde_json::from_value(json!({
        "type": "error",
        "error": {
            "type": "conflict_error",
            "message": "claim generation moved on",
            "details": {"error_code": "heartbeat_precondition_failed"}
        }
    }))
    .expect("deserialize envelope");
    assert_eq!(envelope.error.kind, ErrorKind::Conflict);
    assert_eq!(
        envelope.error.details,
        Some(ErrorDetails {
            error_code: "heartbeat_precondition_failed".to_owned(),
        })
    );
}

#[test]
fn only_heartbeat_precondition_failures_add_details() {
    // Both 412 kinds share `conflict_error`; the details block is what tells a
    // stale heartbeat apart from any other precondition failure.
    let heartbeat = ApiError::HeartbeatPreconditionFailed("stale".to_owned());
    let other = ApiError::PreconditionFailed("stale token".to_owned());
    assert_eq!(heartbeat.status_code(), other.status_code());
    assert_eq!(heartbeat.kind(), other.kind());
    assert!(heartbeat.envelope().error.details.is_some());
    assert!(
        other.envelope().error.details.is_none(),
        "a plain precondition failure must not advertise the heartbeat code",
    );
    assert_eq!(
        serde_json::to_value(other.envelope()).expect("serialize envelope"),
        json!({
            "type": "error",
            "error": {
                "type": "conflict_error",
                "message": "stale token"
            }
        })
    );
}

#[test]
fn every_rejection_uses_the_two_field_anthropic_envelope() {
    for (route, error) in rejections() {
        let envelope = serde_json::to_value(error.envelope())
            .unwrap_or_else(|error| panic!("{route}: serialize envelope: {error}"));
        let mut keys = envelope
            .as_object()
            .unwrap_or_else(|| panic!("{route}: envelope is an object"))
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        keys.sort();
        assert_eq!(keys, ["error", "type"], "{route}: envelope fields");
        assert_eq!(envelope["type"], "error", "{route}: envelope type");
        let body = envelope["error"]
            .as_object()
            .expect("{route}: error body is an object");
        let mut actual = body.keys().cloned().collect::<Vec<_>>();
        actual.sort();
        let mut expected = vec!["message", "type"];
        if matches!(error, ApiError::HeartbeatPreconditionFailed(_)) {
            expected.push("details");
        }
        expected.sort();
        assert_eq!(actual, expected, "{route}: error body fields");
        assert_eq!(
            body["type"],
            serde_json::to_value(error.kind()).expect("serialize kind"),
            "{route}: error.type must match the classifier",
        );
        assert_eq!(body["message"], error.message(), "{route}: error.message");
        assert!(
            !error.message().is_empty(),
            "{route}: every rejection needs a caller-readable message",
        );
    }
}

#[test]
fn invalid_resource_errors_are_400_invalid_request_error() {
    let invalid = rejections()
        .into_iter()
        .filter(|(_, error)| matches!(error, ApiError::InvalidRequest(_)));
    assert!(
        invalid.clone().count() >= 15,
        "the matrix must keep covering every resource family",
    );
    for (route, error) in invalid {
        assert_eq!(error.status_code(), 400, "{route}: status");
        assert_eq!(error.kind(), ErrorKind::InvalidRequest, "{route}: kind");
        let envelope = serde_json::to_value(error.envelope()).expect("serialize envelope");
        assert_eq!(
            envelope,
            json!({
                "type": "error",
                "error": {
                    "type": "invalid_request_error",
                    "message": error.message(),
                }
            }),
            "{route}: validation rejections never carry details",
        );
    }
}

#[test]
fn rejection_messages_never_leak_secrets_or_internals() {
    // Deliberately secret-bearing inputs: a value that appears in a request
    // body must never come back in an error message or envelope.
    let secret = "ghp_placeholdersecretvalue";
    let mut messages: Vec<String> = rejections()
        .into_iter()
        .map(|(_, error)| error.message().to_owned())
        .collect();
    messages.push(
        serde_json::from_value::<SessionResourceParams>(json!({
            "type": "github_repository",
            "url": "https://github.com/example/repo",
            "authorization_token": "",
        }))
        .expect("deserialize resource")
        .validate()
        .expect_err("empty token")
        .message()
        .to_owned(),
    );
    for message in &messages {
        for forbidden in [
            secret,
            "PRIVATE KEY",
            "Bearer ",
            "password",
            "ma_key_",
            "ma_env_",
            "ma_st_",
            "sk-ant-",
            "127.0.0.1",
            "localhost",
            ":5432",
            "postgres",
            "sqlx",
            "SELECT ",
            "INSERT ",
            "UPDATE ",
            "crates/",
            ".rs:",
            "/v1/",
            "/internal/",
            "/admin/",
            "://",
            "panic",
            "backtrace",
        ] {
            assert!(
                !message.contains(forbidden),
                "rejection message leaks {forbidden:?}: {message}",
            );
        }
    }
    // Debug output is what lands in logs and panic reports, so the write-only
    // token must be redacted there too.
    let resource = serde_json::from_value::<SessionResourceParams>(json!({
        "type": "github_repository",
        "url": "https://github.com/example/repo",
        "authorization_token": secret,
    }))
    .expect("deserialize resource");
    let debug = format!("{resource:?}");
    assert!(debug.contains("<redacted>"), "{debug}");
    assert!(!debug.contains(secret), "{debug}");
}

#[test]
fn list_envelopes_stay_the_shared_cursor_shape() {
    // Guards against an error-shaped body creeping into a list route: the
    // shared envelope is still `data` plus an optional cursor.
    let page = ListResponse::new(vec!["agent_1".to_owned()], Some("cursor_2".to_owned()));
    assert_eq!(
        serde_json::to_value(&page).expect("serialize page"),
        json!({"data": ["agent_1"], "next_page": "cursor_2"})
    );
}
