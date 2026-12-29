// SPDX-License-Identifier: Apache-2.0

use super::*;
use axum::http::HeaderMap;
use axum::http::HeaderValue;
use base64::Engine;
use jsonwebtoken::Algorithm;
use ma_api::{AGENT_MEMORY_BETA, DREAMING_BETA, MANAGED_AGENTS_BETA, MCP_TUNNELS_BETA};
use ma_domain::AuthContext;
use ma_domain::identity::Role;
use time::OffsetDateTime;

use crate::config::OidcConfig;

use super::auth::validate_headers as validate_api_headers;
use super::auth::{
    extract_api_key, is_secret_issuance_path, parse_idempotency_key, well_formed_credential,
    worker_git_credential_resource,
};
use ma_runtime::oidc::{rsa_modulus_supported, validate_claims};

mod api_path;
mod authz;
mod human_auth;
mod principal_key;
mod rbac;
mod route_contract;

/// Mirrors the pipeline entry point: route helpers see one shared `ApiPath`.
fn validate_headers(headers: &HeaderMap, path: &str) -> Result<(), ApiError> {
    validate_api_headers(headers, &ApiPath::new(path))
}

fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
    let mut map = HeaderMap::new();
    for (name, value) in pairs {
        map.insert(*name, HeaderValue::from_str(value).expect("header"));
    }
    map
}

#[test]
fn managed_headers_require_beta_and_supported_version() {
    assert!(validate_headers(&headers(&[]), "/v1/agents").is_err());
    assert!(
        validate_headers(
            &headers(&[("anthropic-beta", MANAGED_AGENTS_BETA)]),
            "/v1/agents"
        )
        .is_ok()
    );
    assert!(
        validate_headers(
            &headers(&[("anthropic-beta", "other, managed-agents-2026-04-01")]),
            "/v1/agents"
        )
        .is_ok()
    );
    assert!(
        validate_headers(
            &headers(&[
                ("anthropic-beta", MANAGED_AGENTS_BETA),
                ("anthropic-version", "2023-06-01"),
            ]),
            "/v1/agents"
        )
        .is_ok()
    );
    assert!(
        validate_headers(
            &headers(&[
                ("anthropic-beta", MANAGED_AGENTS_BETA),
                ("anthropic-version", "1999-01-01"),
            ]),
            "/v1/agents"
        )
        .is_err()
    );
    assert!(validate_headers(&headers(&[]), "/v1/runtide/admin/api_keys").is_ok());
    assert!(validate_headers(&headers(&[]), "/runtide/admin/api_keys").is_ok());

    // Official SDK files/skills beta resources omit anthropic-beta by default.
    assert!(validate_headers(&headers(&[]), "/v1/files").is_ok());
    assert!(validate_headers(&headers(&[]), "/v1/files/file_1/content").is_ok());
    assert!(validate_headers(&headers(&[]), "/v1/skills").is_ok());
    assert!(validate_headers(&headers(&[]), "/v1/skills/skill_1/versions").is_ok());

    // Official SDK memory resources send the agent-memory beta header.
    assert!(
        validate_headers(
            &headers(&[("anthropic-beta", AGENT_MEMORY_BETA)]),
            "/v1/memory_stores"
        )
        .is_ok()
    );
    assert!(
        validate_headers(
            &headers(&[("anthropic-beta", AGENT_MEMORY_BETA)]),
            "/v1/memory_stores/store_1/memories"
        )
        .is_ok()
    );
    assert!(validate_headers(&headers(&[]), "/v1/memory_stores").is_err());
    assert!(
        validate_headers(
            &headers(&[("anthropic-beta", AGENT_MEMORY_BETA)]),
            "/v1/agents"
        )
        .is_err()
    );
}

#[test]
fn api_key_extraction_supports_header_and_bearer() {
    assert_eq!(
        extract_api_key(&headers(&[("x-api-key", "ma_key_abc")])).as_deref(),
        Some("ma_key_abc")
    );
    assert_eq!(
        extract_api_key(&headers(&[("authorization", "Bearer ma_key_def")])).as_deref(),
        Some("ma_key_def")
    );
    assert_eq!(extract_api_key(&headers(&[])), None);
}

#[test]
fn idempotency_keys_are_bounded_printable_ascii() {
    let key = "a".repeat(255);
    let parsed = parse_idempotency_key(&headers(&[("idempotency-key", &key)])).expect("parse");
    assert_eq!(parsed.as_deref(), Some(key.as_str()));

    let too_long = "a".repeat(256);
    let err = parse_idempotency_key(&headers(&[("idempotency-key", &too_long)]))
        .expect_err("overlong key");
    assert!(matches!(err, ApiError::InvalidRequest(_)));

    let spaced = parse_idempotency_key(&headers(&[("idempotency-key", "bad key")]))
        .expect_err("space not allowed");
    assert!(matches!(spaced, ApiError::InvalidRequest(_)));

    assert_eq!(
        parse_idempotency_key(&headers(&[("idempotency-key", "  key-1  ")])).expect("trimmed"),
        Some("key-1".to_owned())
    );
    assert_eq!(
        parse_idempotency_key(&headers(&[("idempotency-key", "   ")])).expect("empty"),
        None
    );
}

#[test]
fn idempotent_replay_requires_route_authorization() {
    use ma_domain::{Binding, Principal, Scope, WorkspaceId};

    let context = |scopes: Vec<Scope>, principal: Principal| AuthContext {
        workspace_id: WorkspaceId::new("ws_test"),
        principal,
        scopes,
        binding: Binding::Workspace,
    };
    let read_only = context(
        vec![Scope::WorkspaceRead],
        Principal::ApiKey {
            id: "key_1".to_owned(),
            principal_id: Some("prin_1".to_owned()),
            role: Role::Viewer,
        },
    );
    let writer = context(
        vec![Scope::WorkspaceRead, Scope::WorkspaceWrite],
        Principal::ApiKey {
            id: "key_2".to_owned(),
            principal_id: Some("prin_2".to_owned()),
            role: Role::Developer,
        },
    );
    let admin = context(
        vec![Scope::WorkspaceAdmin],
        Principal::ApiKey {
            id: "key_3".to_owned(),
            principal_id: Some("prin_3".to_owned()),
            role: Role::Admin,
        },
    );
    let workspaces_admin_path = ApiPath::new("/v1/runtide/admin/workspaces");
    let audit_log_path = ApiPath::new("/v1/runtide/admin/audit_log");
    assert!(authorize_idempotent_write(&read_only, &ApiPath::new("/v1/agents")).is_err());
    assert!(authorize_idempotent_write(&writer, &ApiPath::new("/v1/agents")).is_ok());
    assert!(authorize_idempotent_write(&writer, &workspaces_admin_path).is_err());
    assert!(authorize_idempotent_write(&admin, &workspaces_admin_path).is_ok());
    assert!(authorize_idempotent_write(&admin, &ApiPath::new("/v1/agents")).is_err());
    assert!(authorize_rbac(&read_only, "GET", &ApiPath::new("/v1/agents")).is_ok());
    assert!(authorize_rbac(&read_only, "POST", &ApiPath::new("/v1/agents")).is_err());
    assert!(authorize_rbac(&writer, "POST", &ApiPath::new("/v1/agents")).is_ok());
    assert!(authorize_rbac(&writer, "GET", &audit_log_path).is_err());
    assert!(authorize_rbac(&admin, "GET", &audit_log_path).is_ok());
}

#[test]
fn worker_git_credential_route_is_secret_and_skips_client_headers() {
    let api = ApiPath::new("/v1/runtide/session-resources/sesrsc_1/git-credential");
    assert_eq!(worker_git_credential_resource(&api), Some("sesrsc_1"));
    assert!(validate_headers(&headers(&[]), api.path()).is_ok());
    assert!(is_secret_issuance_path(&api, "POST"));
    assert!(!is_secret_issuance_path(&api, "GET"));
    assert_eq!(
        worker_git_credential_resource(&ApiPath::new("/v1/runtide/admin/api_keys")),
        None
    );
}

#[test]
fn cursor_round_trips_and_rejects_garbage() {
    let cursor = encode_page_cursor("agent_abc");
    assert_eq!(
        decode_cursor(Some(&cursor)).expect("decode").as_deref(),
        Some("agent_abc")
    );
    assert!(decode_cursor(Some("!!!")).is_err());
    assert_eq!(decode_cursor(None).expect("none"), None);
}

#[test]
fn oidc_claims_validate_issuer_audience_expiry_nbf_and_normalization() {
    let config = OidcConfig {
        issuer: "https://issuer.test".to_owned(),
        audience: "runtide".to_owned(),
        jwks_uri: "https://issuer.test/jwks".to_owned(),
        workspace_claim: "workspace_id".to_owned(),
        roles_claim: "roles".to_owned(),
        subject_claim: "sub".to_owned(),
    };
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let valid = serde_json::json!({
        "iss": "https://issuer.test",
        "aud": ["other", "runtide"],
        "sub": "subject-1",
        "workspace_id": "ws_1",
        "roles": ["developer", "admin", "unknown"],
        "name": "Test User",
        "exp": now + 60,
        "nbf": now - 1,
    });
    let claims = validate_claims(&config, &valid).expect("valid claims");
    assert_eq!(claims.issuer, "https://issuer.test");
    assert_eq!(claims.subject, "subject-1");
    assert_eq!(claims.workspace_id.as_deref(), Some("ws_1"));
    assert_eq!(claims.display_name.as_deref(), Some("Test User"));

    let normalized = serde_json::json!({
        "iss": "  https://issuer.test///  ",
        "aud": "runtide",
        "sub": " subject-2 ",
        "workspace_id": "ws_2",
        "exp": now + 60,
    });
    let claims = validate_claims(&config, &normalized).expect("normalized claims");
    assert_eq!(claims.issuer, "https://issuer.test");
    assert_eq!(claims.subject, " subject-2 ");
    assert_eq!(claims.workspace_id.as_deref(), Some("ws_2"));

    for (case, payload) in [
        (
            "wrong issuer",
            serde_json::json!({"iss": "https://other", "aud": "runtide", "sub": "s", "exp": now + 60}),
        ),
        (
            "wrong audience",
            serde_json::json!({"iss": "https://issuer.test", "aud": "other", "sub": "s", "exp": now + 60}),
        ),
        (
            "expired",
            serde_json::json!({"iss": "https://issuer.test", "aud": "runtide", "sub": "s", "exp": now - 1}),
        ),
        (
            "future nbf",
            serde_json::json!({"iss": "https://issuer.test", "aud": "runtide", "sub": "s", "exp": now + 60, "nbf": now + 60}),
        ),
        (
            "missing subject",
            serde_json::json!({"iss": "https://issuer.test", "aud": "runtide", "exp": now + 60}),
        ),
        (
            "missing exp",
            serde_json::json!({"iss": "https://issuer.test", "aud": "runtide", "sub": "s"}),
        ),
        (
            "bad workspace claim",
            serde_json::json!({"iss": "https://issuer.test", "aud": "runtide", "sub": "s", "workspace_id": 42, "exp": now + 60}),
        ),
    ] {
        assert!(
            validate_claims(&config, &payload).is_err(),
            "{case} should be rejected"
        );
    }
}

fn test_oidc_config() -> OidcConfig {
    OidcConfig {
        issuer: "https://issuer.test".to_owned(),
        audience: "runtide".to_owned(),
        jwks_uri: "https://issuer.test/jwks".to_owned(),
        workspace_claim: "workspace_id".to_owned(),
        roles_claim: "roles".to_owned(),
        subject_claim: "sub".to_owned(),
    }
}

#[test]
fn oidc_verifier_normalizes_issuer_at_construction_and_classifies_invalid_config() {
    let verifier = OidcVerifier::new(OidcConfig {
        issuer: "  https://issuer.test///  ".to_owned(),
        audience: "runtide".to_owned(),
        jwks_uri: "https://issuer.test/jwks".to_owned(),
        workspace_claim: "workspace_id".to_owned(),
        roles_claim: "roles".to_owned(),
        subject_claim: "sub".to_owned(),
    })
    .expect("verifier");
    assert_eq!(verifier.config().issuer, "https://issuer.test");
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let payload = serde_json::json!({
        "iss": " https://issuer.test// ",
        "aud": "runtide",
        "sub": "subject-1",
        "exp": now + 60,
    });
    let claims = validate_claims(verifier.config(), &payload).expect("normalized claims");
    assert_eq!(claims.issuer, "https://issuer.test");

    let error = OidcVerifier::new(OidcConfig {
        issuer: "https://issuer.test\u{1f}".to_owned(),
        audience: "runtide".to_owned(),
        jwks_uri: "https://issuer.test/jwks".to_owned(),
        workspace_claim: "workspace_id".to_owned(),
        roles_claim: "roles".to_owned(),
        subject_claim: "sub".to_owned(),
    })
    .expect_err("invalid configured issuer");
    assert!(matches!(error, OidcError::Config(_)), "{error:?}");
}

#[test]
fn oidc_jsonwebtoken_validation_only_enforces_jws_integrity() {
    let verifier = OidcVerifier::new(test_oidc_config()).expect("verifier");
    let validation = verifier.validation();
    assert_eq!(validation.algorithms, vec![Algorithm::RS256]);
    assert_eq!(validation.leeway, 0);
    assert!(!validation.validate_exp);
    assert!(!validation.validate_nbf);
    assert!(!validation.validate_aud);
    assert!(validation.iss.is_none());
    assert!(validation.aud.is_none());
    assert!(validation.sub.is_none());
    assert!(validation.required_spec_claims.is_empty());
}

#[test]
fn oidc_claims_validate_rejects_malformed_standard_claims() {
    let config = test_oidc_config();
    let now = OffsetDateTime::now_utc().unix_timestamp();
    for (case, payload) in [
        (
            "non-string iss",
            serde_json::json!({"iss": 5, "aud": "runtide", "sub": "s", "exp": now + 60}),
        ),
        (
            "non-string audience",
            serde_json::json!({"iss": "https://issuer.test", "aud": 5, "sub": "s", "exp": now + 60}),
        ),
        (
            "non-numeric exp",
            serde_json::json!({"iss": "https://issuer.test", "aud": "runtide", "sub": "s", "exp": "later"}),
        ),
        (
            "non-numeric nbf",
            serde_json::json!({"iss": "https://issuer.test", "aud": "runtide", "sub": "s", "exp": now + 60, "nbf": "now"}),
        ),
        (
            "exp at now",
            serde_json::json!({"iss": "https://issuer.test", "aud": "runtide", "sub": "s", "exp": now}),
        ),
    ] {
        assert!(
            validate_claims(&config, &payload).is_err(),
            "{case} should be rejected"
        );
    }
    // `nbf` equal to now is still valid: only future `nbf` is rejected.
    let nbf_now = serde_json::json!({
        "iss": "https://issuer.test",
        "aud": "runtide",
        "sub": "s",
        "exp": now + 60,
        "nbf": now,
    });
    assert!(validate_claims(&config, &nbf_now).is_ok());
}

#[test]
fn rsa_modulus_window_matches_prior_ring_limits() {
    // 2048..=8192-bit moduli (256..=1024 bytes) mirror the accepted range
    // of the previous `ring` `RSA_PKCS1_2048_8192_SHA256` verification.
    assert!(!rsa_modulus_supported(&[0u8; 255]));
    assert!(rsa_modulus_supported(&[0u8; 256]));
    assert!(rsa_modulus_supported(&[0u8; 512]));
    assert!(rsa_modulus_supported(&[0u8; 1024]));
    assert!(!rsa_modulus_supported(&[0u8; 1025]));
}

#[tokio::test]
async fn oidc_verifier_rejects_bad_alg_and_shape_before_fetching_jwks() {
    // The JWKS URI is unreachable on purpose: a malformed token or an
    // algorithm the verifier refuses must be rejected by the header gate
    // alone, so the result is always `Token` and never a `Jwks` fetch
    // error. This also proves no JWKS request is made for these tokens.
    let verifier = OidcVerifier::new(OidcConfig {
        issuer: "https://issuer.test".to_owned(),
        audience: "runtide".to_owned(),
        jwks_uri: "http://127.0.0.1:1/jwks".to_owned(),
        workspace_claim: "workspace_id".to_owned(),
        roles_claim: "roles".to_owned(),
        subject_claim: "sub".to_owned(),
    })
    .expect("verifier");
    let encode =
        |value: &str| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.as_bytes());
    let payload = encode(
        r#"{"iss":"https://issuer.test","aud":"runtide","sub":"subject-1","exp":9999999999}"#,
    );

    for token in ["", "not-a-jwt", "a.b", "a.b.c.d"] {
        let error = verifier.verify(token).await.expect_err("malformed JWT");
        assert!(
            matches!(error, OidcError::Token(_)),
            "{token} rejected differently"
        );
    }

    let malformed_cases = [
        (
            "alg none",
            format!("{}.{}.", encode(r#"{"alg":"none","typ":"JWT"}"#), payload),
        ),
        (
            "missing alg",
            format!("{}.{}.", encode(r#"{"typ":"JWT"}"#), payload),
        ),
        (
            "disallowed alg",
            format!("{}.{}.", encode(r#"{"alg":"HS256","typ":"JWT"}"#), payload),
        ),
        (
            "missing signature part",
            format!("{}.{}", encode(r#"{"alg":"RS256","typ":"JWT"}"#), payload),
        ),
    ];
    for (case, token) in malformed_cases {
        let error = verifier.verify(&token).await.expect_err("rejected token");
        assert!(
            matches!(error, OidcError::Token(_)),
            "{case} rejected differently"
        );
    }
}

#[test]
fn oidc_verifier_debug_prints_only_public_configuration() {
    let verifier = OidcVerifier::new(OidcConfig {
        issuer: "https://issuer.test".to_owned(),
        audience: "runtide".to_owned(),
        jwks_uri: "https://issuer.test/jwks".to_owned(),
        workspace_claim: "workspace_id".to_owned(),
        roles_claim: "roles".to_owned(),
        subject_claim: "sub".to_owned(),
    })
    .expect("verifier");
    let debug = format!("{verifier:?}");
    assert!(debug.contains("OidcVerifier"), "{debug}");
    assert!(debug.contains("issuer"), "{debug}");
    assert!(debug.contains("https://issuer.test/jwks"), "{debug}");
    assert!(!debug.contains("client"), "{debug}");
}

#[test]
fn route_specific_beta_headers_for_p7_resources() {
    // Tunnels require the mcp-tunnels beta value even when managed-agents is present.
    assert!(validate_headers(&headers(&[]), "/v1/tunnels").is_err());
    assert!(
        validate_headers(
            &headers(&[("anthropic-beta", MANAGED_AGENTS_BETA)]),
            "/v1/tunnels"
        )
        .is_err()
    );
    assert!(
        validate_headers(
            &headers(&[("anthropic-beta", MCP_TUNNELS_BETA)]),
            "/v1/tunnels"
        )
        .is_ok()
    );
    assert!(
        validate_headers(
            &headers(&[("anthropic-beta", MCP_TUNNELS_BETA)]),
            "/v1/tunnels/tnl_1/certificates/tcrt_1/archive"
        )
        .is_ok()
    );
    let mut repeated = HeaderMap::new();
    repeated.append(
        "anthropic-beta",
        HeaderValue::from_static(MANAGED_AGENTS_BETA),
    );
    repeated.append("anthropic-beta", HeaderValue::from_static(MCP_TUNNELS_BETA));
    assert!(validate_headers(&repeated, "/v1/tunnels").is_ok());

    // Dreams accept either the dreaming or managed-agents beta value.
    assert!(validate_headers(&headers(&[]), "/v1/dreams").is_err());
    assert!(
        validate_headers(
            &headers(&[("anthropic-beta", DREAMING_BETA)]),
            "/v1/dreams/drm_1/cancel"
        )
        .is_ok()
    );
    assert!(
        validate_headers(
            &headers(&[("anthropic-beta", MANAGED_AGENTS_BETA)]),
            "/v1/dreams"
        )
        .is_ok()
    );
    assert!(validate_headers(&headers(&[("anthropic-beta", "other")]), "/v1/dreams").is_err());

    // Official SDK user-profiles and legacy complete requests omit anthropic-beta.
    assert!(validate_headers(&headers(&[]), "/v1/user_profiles").is_ok());
    assert!(validate_headers(&headers(&[]), "/v1/user_profiles/uprof_1/enrollment_url").is_ok());
    assert!(
        validate_headers(
            &headers(&[("anthropic-beta", MANAGED_AGENTS_BETA)]),
            "/v1/user_profiles"
        )
        .is_ok()
    );
    assert!(validate_headers(&headers(&[]), "/v1/complete").is_ok());
    assert!(
        validate_headers(
            &headers(&[("anthropic-version", "1999-01-01")]),
            "/v1/complete"
        )
        .is_err()
    );
}

#[test]
fn tunnel_tokens_and_enrollment_urls_are_secret_issuance_paths() {
    for path in [
        "/v1/tunnels/tnl_1/reveal_token",
        "/v1/tunnels/tnl_1/rotate_token",
        "/v1/user_profiles/uprof_1/enrollment_url",
        "/v1/runtide/admin/api_keys",
        "/v1/runtide/admin/environments/env_1/keys",
        "/v1/runtide/admin/principals/prin_1/api_keys",
    ] {
        let api = ApiPath::new(path);
        assert!(is_secret_issuance_path(&api, "POST"), "{path}");
        assert!(!is_secret_issuance_path(&api, "GET"), "{path}");
    }
    assert!(!is_secret_issuance_path(
        &ApiPath::new("/v1/tunnels"),
        "POST"
    ));
    assert!(
        !is_secret_issuance_path(&ApiPath::new("/v1/tunnels/tnl_1/archive"), "POST"),
        "archive is not a credential issuance route"
    );
}

#[test]
fn credential_shapes_are_checked_before_database_lookup() {
    let valid_key = format!("ma_key_{}", "a".repeat(43));
    let valid_env = format!("ma_env_{}", "b".repeat(43));
    let valid_session = format!("ma_st_{}", "c".repeat(43));
    assert!(well_formed_credential(&valid_key));
    assert!(well_formed_credential(&valid_env));
    assert!(well_formed_credential(&valid_session));
    assert!(well_formed_credential("a.b.c"));
    assert!(!well_formed_credential("opaque-token"));
    assert!(!well_formed_credential("a.b"));
    assert!(!well_formed_credential("a.b.c.d"));
    for malformed in [
        "ma_key_".to_owned(),
        "ma_key_short".to_owned(),
        "ma_key_wrong".to_owned(),
        format!("ma_key_{}", "a".repeat(42)),
        format!("ma_key_{}", "a".repeat(44)),
        format!("ma_key_{}!", "a".repeat(42)),
        format!("ma_env_{}", "x".repeat(42)),
        format!("ma_st_{}", "x".repeat(42)),
    ] {
        assert!(
            !well_formed_credential(&malformed),
            "{malformed} must be rejected"
        );
    }
}

#[test]
fn preauth_limiter_bounds_rate_and_concurrency() {
    let limiter = PreAuthLimiter::new(2, 1);
    let now = Instant::now();
    assert!(limiter.check_at("client-a", now).is_ok());
    assert!(limiter.check_at("client-a", now).is_ok());
    let retry = limiter
        .check_at("client-a", now)
        .expect_err("exhausted client");
    assert!(retry >= 1, "retry delay must be positive");
    assert!(limiter.check_at("client-b", now).is_ok());
    assert!(
        limiter
            .check_at("client-a", now + std::time::Duration::from_secs(30))
            .is_ok(),
        "token bucket refills over time"
    );

    let permit = limiter.try_accept().expect("first auth slot");
    assert!(
        limiter.try_accept().is_none(),
        "concurrency budget is bounded"
    );
    drop(permit);
    assert!(limiter.try_accept().is_some());
}

#[tokio::test]
async fn preauth_limiter_ignores_forwarded_for_and_keys_on_peer_ip() {
    use std::net::SocketAddr;

    use axum::Router;
    use axum::extract::ConnectInfo;
    use axum::http::StatusCode;
    use axum::routing::get;
    use tower::ServiceExt;

    let store = ma_store::Store::connect_lazy("postgres://runtide:runtide@127.0.0.1:1/runtide")
        .expect("lazy store");
    let mut state = crate::test_state(store);
    state.auth_limiter = Arc::new(PreAuthLimiter::new(1, 1));
    let router = Router::new()
        .route("/", get(|| async { StatusCode::OK }))
        .layer(axum::middleware::from_fn_with_state(state, preauth_limit));

    let request = |peer: &str, forwarded_for: &str| {
        let peer: SocketAddr = peer.parse().expect("peer address");
        let mut request = axum::http::Request::builder()
            .uri("/")
            .header("x-forwarded-for", forwarded_for)
            .body(Body::empty())
            .expect("request");
        request.extensions_mut().insert(ConnectInfo(peer));
        request
    };

    let first = router
        .clone()
        .oneshot(request("203.0.113.7:4000", "198.51.100.1"))
        .await
        .expect("response");
    assert_eq!(first.status(), StatusCode::OK);

    let second = router
        .clone()
        .oneshot(request("203.0.113.7:4001", "198.51.100.2"))
        .await
        .expect("response");
    assert_eq!(
        second.status(),
        StatusCode::TOO_MANY_REQUESTS,
        "same TCP peer IP shares one bucket regardless of X-Forwarded-For"
    );

    let other_peer = router
        .oneshot(request("203.0.113.8:4000", "198.51.100.1"))
        .await
        .expect("response");
    assert_eq!(
        other_peer.status(),
        StatusCode::OK,
        "a different TCP peer IP gets its own bucket even with the same X-Forwarded-For"
    );
}

#[tokio::test]
async fn oidc_verifier_does_not_follow_jwks_redirects() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::Router;
    use axum::http::StatusCode;

    let target_hits = Arc::new(AtomicUsize::new(0));
    let hits = target_hits.clone();
    let target_app = Router::new().route(
        "/sink",
        axum::routing::get(move || {
            let hits = hits.clone();
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                StatusCode::OK
            }
        }),
    );
    let target_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind target");
    let target_addr = target_listener.local_addr().expect("target addr");
    let target_task = tokio::spawn(async move {
        let _ = axum::serve(target_listener, target_app).await;
    });

    let location = format!("http://{target_addr}/sink");
    let source_app = Router::new().route(
        "/jwks",
        axum::routing::get(move || {
            let location = location.clone();
            async move { axum::response::Redirect::temporary(&location) }
        }),
    );
    let source_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind source");
    let source_addr = source_listener.local_addr().expect("source addr");
    let source_task = tokio::spawn(async move {
        let _ = axum::serve(source_listener, source_app).await;
    });

    let config = OidcConfig {
        issuer: "https://issuer.test".to_owned(),
        audience: "runtide".to_owned(),
        jwks_uri: format!("http://{source_addr}/jwks"),
        workspace_claim: "workspace_id".to_owned(),
        roles_claim: "roles".to_owned(),
        subject_claim: "sub".to_owned(),
    };
    let verifier = OidcVerifier::new(config).expect("verifier");
    let encode =
        |value: &str| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.as_bytes());
    let token = format!(
        "{}.{}.c2ln",
        encode(r#"{"alg":"RS256","typ":"JWT"}"#),
        encode(r#"{"iss":"https://issuer.test","aud":"runtide","sub":"s","exp":9999999999}"#)
    );
    let error = verifier
        .verify(&token)
        .await
        .expect_err("redirected JWKS fetch must fail");
    assert!(matches!(error, OidcError::Unavailable(_)), "{error:?}");
    assert_eq!(
        target_hits.load(Ordering::SeqCst),
        0,
        "redirect target must not be contacted"
    );
    source_task.abort();
    target_task.abort();
}

#[test]
fn preauth_limiter_evicts_without_clearing_throttled_clients() {
    let limiter = PreAuthLimiter::new(2, 1);
    let now = Instant::now();
    // Exhaust the attacker's bucket so it has 0 remaining tokens.
    assert!(limiter.check_at("attacker", now).is_ok());
    assert!(limiter.check_at("attacker", now).is_ok());
    assert!(limiter.check_at("attacker", now).is_err());

    // Flood beyond MAX_TRACKED_CLIENTS (4096) with distinct single-hit spoofed peers.
    for index in 0..5_000 {
        let peer = format!("spoof-{index}");
        assert!(limiter.check_at(&peer, now).is_ok());
    }

    // Bounded eviction must NOT have cleared the depleted attacker bucket.
    assert!(
        limiter.check_at("attacker", now).is_err(),
        "spoofed peer flood must not clear an actively throttled client bucket"
    );

    // After a full refill interval, idle buckets are swept cleanly without
    // losing boundedness.
    let later = now + std::time::Duration::from_secs(65);
    assert!(limiter.check_at("attacker", later).is_ok());
}
