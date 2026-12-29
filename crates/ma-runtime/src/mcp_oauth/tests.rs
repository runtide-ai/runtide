// SPDX-License-Identifier: Apache-2.0

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use ma_harness::mcp;
use ma_store::Store;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use time::OffsetDateTime;
use url::Url;

use super::parse::{
    ParsedExchange, build_refresh_request, form_encode, json_seconds, non_empty_string,
    parse_rfc3339, parse_token_body, scrub_text, token_or_expiry_advanced,
};
use super::refresh::{HeartbeatAction, heartbeat_action};
use super::{
    DEFAULT_OAUTH_TIMEOUT, McpOAuthService, OAuthCredentialState, OAuthRefreshConfig,
    OAuthRuntimeConfig, OAuthTiming, TokenEndpointAuth,
};

#[test]
fn scrub_redacts_raw_encoded_base64_and_json_forms() {
    let secret = "s3cr3t/+ value";
    let raw = secret.to_owned();
    let form = form_encode(secret);
    let percent = form.replace('+', "%20");
    let base64 = BASE64.encode(secret.as_bytes());
    let json_escaped = "s3cr3t/\\/+ value";
    assert!(json_escaped.contains("value"));
    let body = format!(
        "{{\"a\":\"{json_escaped}\",\"b\":\"{raw}\",\"c\":\"{form}\",\"d\":\"{percent}\",\"e\":\"{base64}\"}}"
    );
    let scrubbed = scrub_text(&body, &[secret.to_owned()]);
    assert!(!scrubbed.contains(secret), "{scrubbed}");
    assert!(!scrubbed.contains(&form), "{scrubbed}");
    assert!(!scrubbed.contains(&percent), "{scrubbed}");
    assert!(!scrubbed.contains(&base64), "{scrubbed}");
    assert!(scrubbed.contains("[redacted]"), "{scrubbed}");
}

#[test]
fn token_or_expiry_advanced_detects_winner() {
    let state = OAuthCredentialState {
        access_token: Some("new".to_owned()),
        expires_at: None,
        refresh: None,
    };
    assert!(token_or_expiry_advanced(&state, Some("old"), None));
    assert!(!token_or_expiry_advanced(&state, Some("new"), None));
    let later = OffsetDateTime::now_utc() + time::Duration::seconds(60);
    let earlier = OffsetDateTime::now_utc();
    let state = OAuthCredentialState {
        access_token: Some("same".to_owned()),
        expires_at: Some(later),
        refresh: None,
    };
    assert!(token_or_expiry_advanced(
        &state,
        Some("same"),
        Some(earlier)
    ));
    assert!(token_or_expiry_advanced(&state, Some("same"), None));
}

#[test]
fn parses_token_response_and_slack_fallback() {
    let ParsedExchange::Issued(rotated) = parse_token_body(
        r#"{"access_token":"a","refresh_token":"r","expires_in":120}"#,
        false,
    ) else {
        panic!("expected issued token");
    };
    assert_eq!(rotated.access_token, "a");
    assert_eq!(rotated.refresh_token.as_deref(), Some("r"));
    assert!(rotated.expires_at.is_some());

    let ParsedExchange::Issued(rotated) = parse_token_body(
        r#"{"ok":true,"authed_user":{"access_token":"ua","refresh_token":"ur"}}"#,
        false,
    ) else {
        panic!("expected slack issued token");
    };
    assert_eq!(rotated.access_token, "ua");
    assert_eq!(rotated.refresh_token.as_deref(), Some("ur"));

    assert!(matches!(
        parse_token_body(r#"{"ok":false,"error":"invalid_refresh_token"}"#, false),
        ParsedExchange::Failed
    ));
    assert!(matches!(
        parse_token_body(r#"{"ok":false,"error":"internal_error"}"#, false),
        ParsedExchange::ConnectError
    ));
    assert!(matches!(
        parse_token_body(r#"{"token_type":"Bearer"}"#, false),
        ParsedExchange::ConnectError
    ));
}

#[test]
fn classifies_standard_oauth_error_member_independently_of_status_shape() {
    for body in [
        r#"{"error":"invalid_grant","error_description":"refresh token revoked"}"#,
        r#"{"ok":true,"error":"invalid_client"}"#,
        r#"{"error":"unauthorized_client"}"#,
        r#"{"error":"unsupported_grant_type"}"#,
        r#"{"error":"invalid_scope"}"#,
        r#"{"error":"invalid_refresh_token"}"#,
        r#"{"error":"invalid_grant","access_token":"ignored"}"#,
    ] {
        assert!(
            matches!(parse_token_body(body, false), ParsedExchange::Failed),
            "{body} should be terminal"
        );
    }
    for body in [
        r#"{"error":"temporarily_unavailable"}"#,
        r#"{"error":"invalid_request"}"#,
        r#"{"ok":false,"error":"internal_error"}"#,
    ] {
        assert!(
            matches!(parse_token_body(body, false), ParsedExchange::ConnectError),
            "{body} should remain transient"
        );
    }
}

#[test]
fn heartbeat_tolerates_transient_errors_until_lease_margin_is_exhausted() {
    let ttl = Duration::from_secs(30);
    let interval = Duration::from_secs(10);
    let transient: Result<bool, ma_store::StoreError> =
        Err(ma_store::StoreError::Config("transient".to_owned()));
    assert_eq!(
        heartbeat_action(&Ok(true), Duration::from_secs(25), ttl, interval),
        HeartbeatAction::Continue
    );
    assert_eq!(
        heartbeat_action(&Ok(false), Duration::ZERO, ttl, interval),
        HeartbeatAction::Stop
    );
    assert_eq!(
        heartbeat_action(&transient, Duration::ZERO, ttl, interval),
        HeartbeatAction::Continue
    );
    assert_eq!(
        heartbeat_action(&transient, Duration::from_secs(19), ttl, interval),
        HeartbeatAction::Continue
    );
    assert_eq!(
        heartbeat_action(&transient, Duration::from_secs(20), ttl, interval),
        HeartbeatAction::Stop
    );
}

#[test]
fn public_refresh_config_projection_never_contains_secrets() {
    let secret = json!({
        "access_token": "access-secret",
        "refresh": {
            "refresh_token": "refresh-secret",
            "token_endpoint": "https://auth.example.com/token",
            "client_id": "client",
            "scope": "read",
            "resource": "https://mcp.example.com",
            "token_endpoint_auth": {
                "type": "client_secret_basic",
                "client_secret": "client-secret"
            }
        }
    });
    let state = OAuthCredentialState::parse(&json!({}), &secret);
    assert!(state.has_refresh_token());
    let debug = format!("{state:?}");
    assert!(!debug.contains("access-secret"), "{debug}");
    assert!(!debug.contains("refresh-secret"), "{debug}");
    assert!(!debug.contains("client-secret"), "{debug}");
    let scrub = state.scrub_secrets().join(" ");
    assert!(scrub.contains("access-secret"));
    assert!(scrub.contains("refresh-secret"));
    assert!(scrub.contains("client-secret"));
}

#[test]
fn rejects_credentials_and_fragments_in_urls() {
    let error = mcp::validate_outbound_url(
        "https://user:pass@example.com/token",
        "OAuth token endpoint",
        true,
        &[],
    )
    .expect_err("embedded credentials rejected");
    assert!(error.message.contains("embedded credentials"));
    let error = mcp::validate_outbound_url(
        "https://example.com/token#frag",
        "OAuth token endpoint",
        true,
        &[],
    )
    .expect_err("fragment rejected");
    assert!(error.message.contains("fragment"));
    let error = mcp::validate_outbound_url(
        "http://example.com/token",
        "OAuth token endpoint",
        true,
        &[],
    )
    .expect_err("http rejected in production");
    assert!(error.message.contains("https"));
}

#[test]
fn blocks_private_and_special_ip_ranges_in_production() {
    for url in [
        "https://127.0.0.1/token",
        "https://10.0.0.5/token",
        "https://172.16.0.5/token",
        "https://192.168.1.10/token",
        "https://169.254.169.254/latest/meta-data",
        "https://100.64.0.5/token",
        "https://[::1]/token",
        "https://[fc00::1]/token",
        "https://[fe80::1]/token",
        "https://[::ffff:127.0.0.1]/token",
        "https://[64:ff9b::7f00:1]/token",
        "https://[2002:7f00:1::]/token",
        "https://localhost/token",
    ] {
        assert!(
            mcp::validate_outbound_url(url, "OAuth token endpoint", true, &[]).is_err(),
            "{url} should be blocked"
        );
    }
    let parsed = Url::parse("https://127.0.0.1/token").expect("url");
    assert!(
        mcp::validate_outbound_url(
            parsed.as_str(),
            "OAuth token endpoint",
            true,
            &["127.0.0.1".to_owned()]
        )
        .is_ok(),
        "allowlisted host is permitted"
    );
    // Development permits loopback fixtures.
    assert!(
        mcp::validate_outbound_url(
            "http://127.0.0.1:8080/token",
            "OAuth token endpoint",
            false,
            &[]
        )
        .is_ok()
    );
    assert!(!mcp::is_public_ip("169.254.169.254".parse().expect("ip")));
    assert!(!mcp::is_public_ip("64:ff9b::7f00:1".parse().expect("ip")));
    assert!(!mcp::is_public_ip("2002:7f00:1::".parse().expect("ip")));
    assert!(mcp::is_public_ip("93.184.216.34".parse().expect("ip")));
}

#[test]
fn builds_refresh_requests_and_redacts_client_auth_headers() {
    let base = |auth| OAuthRefreshConfig {
        refresh_token: "refresh-old".to_owned(),
        token_endpoint: "https://auth.example.com/token".to_owned(),
        client_id: "client-id".to_owned(),
        scope: Some("read write".to_owned()),
        resource: Some("https://mcp.example.com".to_owned()),
        auth,
    };
    let state_for = |refresh: OAuthRefreshConfig| OAuthCredentialState {
        access_token: Some("access-old".to_owned()),
        expires_at: None,
        refresh: Some(refresh),
    };
    let none_refresh = base(TokenEndpointAuth::None);
    let state = state_for(none_refresh.clone());
    let (form, headers, scrub) = build_refresh_request(&none_refresh, &state);
    assert!(form.contains("grant_type=refresh_token"));
    assert!(form.contains("refresh_token=refresh-old"));
    assert!(form.contains("scope=read+write"));
    assert!(form.contains("resource=https%3A%2F%2Fmcp.example.com"));
    assert!(headers.iter().all(|(name, _)| *name != "authorization"));
    assert!(scrub.contains(&"refresh-old".to_owned()));
    assert_eq!(format!("{:?}", TokenEndpointAuth::None), "None");

    let post_refresh = base(TokenEndpointAuth::ClientSecretPost(
        "post-secret".to_owned(),
    ));
    let state = state_for(post_refresh.clone());
    let (form, headers, scrub) = build_refresh_request(&post_refresh, &state);
    assert!(form.contains("client_secret=post-secret"));
    assert!(headers.iter().all(|(name, _)| *name != "authorization"));
    assert!(scrub.contains(&"post-secret".to_owned()));
    assert_eq!(
        format!(
            "{:?}",
            TokenEndpointAuth::ClientSecretPost("post-secret".to_owned())
        ),
        "ClientSecretPost(<redacted>)"
    );

    let basic_refresh = base(TokenEndpointAuth::ClientSecretBasic(
        "basic-secret".to_owned(),
    ));
    let state = state_for(basic_refresh.clone());
    let (form, headers, scrub) = build_refresh_request(&basic_refresh, &state);
    assert!(!form.contains("basic-secret"));
    let (_, authorization) = headers
        .iter()
        .find(|(name, _)| *name == "authorization")
        .expect("basic authorization header");
    assert!(authorization.starts_with("Basic "));
    assert!(scrub.contains(authorization));
    assert_eq!(
        format!(
            "{:?}",
            TokenEndpointAuth::ClientSecretBasic("basic-secret".to_owned())
        ),
        "ClientSecretBasic(<redacted>)"
    );
}

#[test]
fn parses_refresh_configurations_and_rejects_incomplete_shapes() {
    for bad in [
        json!(null),
        json!({}),
        json!({"refresh_token": "", "token_endpoint": "https://a", "client_id": "c", "token_endpoint_auth": {"type": "none"}}),
        json!({"refresh_token": "r", "token_endpoint": "", "client_id": "c", "token_endpoint_auth": {"type": "none"}}),
        json!({"refresh_token": "r", "token_endpoint": "https://a", "client_id": "", "token_endpoint_auth": {"type": "none"}}),
        json!({"refresh_token": "r", "token_endpoint": "https://a", "client_id": "c"}),
        json!({"refresh_token": "r", "token_endpoint": "https://a", "client_id": "c", "token_endpoint_auth": {"type": "private_key"}}),
        json!({"refresh_token": "r", "token_endpoint": "https://a", "client_id": "c", "token_endpoint_auth": {"type": "client_secret_basic"}}),
    ] {
        assert!(OAuthRefreshConfig::parse(&bad).is_none(), "{bad}");
    }
    let none = OAuthRefreshConfig::parse(&json!({
        "refresh_token": "refresh-secret-value",
        "token_endpoint": "https://a",
        "client_id": "c",
        "token_endpoint_auth": {"type": "none"}
    }))
    .expect("none auth");
    assert_eq!(none.refresh_token, "refresh-secret-value");
    let post = OAuthRefreshConfig::parse(&json!({
        "refresh_token": "refresh-secret-value",
        "token_endpoint": "https://a",
        "client_id": "c",
        "token_endpoint_auth": {"type": "client_secret_post", "client_secret": "client-secret-value"}
    }))
    .expect("post auth");
    assert!(matches!(post.auth, TokenEndpointAuth::ClientSecretPost(_)));
    let debug = format!("{post:?}");
    assert!(!debug.contains("refresh-secret-value"), "{debug}");
    assert!(!debug.contains("client-secret-value"), "{debug}");
    assert!(debug.contains("<redacted>"));

    let state = OAuthCredentialState::parse(
        &json!({"expires_at": "2030-01-01T00:00:00Z"}),
        &json!({"access_token": "a", "expires_at": "bad"}),
    );
    assert_eq!(state.access_token.as_deref(), Some("a"));
    assert!(state.expires_at.is_some());
    assert!(!state.has_refresh_token());
    let debug = format!("{state:?}");
    assert!(!debug.contains("\"a\""), "{debug}");
    let empty = OAuthCredentialState::parse(&json!({}), &json!({}));
    assert!(empty.access_token.is_none());
    assert!(empty.expires_at.is_none());
}

#[test]
fn parses_token_payloads_and_expiry_bounds() {
    assert!(matches!(
        parse_token_body(r#"{"access_token":"a"}"#, true),
        ParsedExchange::ConnectError
    ));
    assert!(matches!(
        parse_token_body("not json", false),
        ParsedExchange::ConnectError
    ));
    assert!(matches!(
        parse_token_body("[]", false),
        ParsedExchange::ConnectError
    ));
    assert!(matches!(
        parse_token_body(r#"{"access_token":""}"#, false),
        ParsedExchange::ConnectError
    ));
    assert!(matches!(
        parse_token_body(r#"{"ok":false}"#, false),
        ParsedExchange::ConnectError
    ));
    let ParsedExchange::Issued(rotated) = parse_token_body(
        r#"{"access_token":"top","authed_user":{"access_token":"nested"}}"#,
        false,
    ) else {
        panic!("expected top-level token");
    };
    assert_eq!(rotated.access_token, "top");
    let ParsedExchange::Issued(rotated) =
        parse_token_body(r#"{"access_token":"a","expires_in":-5}"#, false)
    else {
        panic!("expected issued token");
    };
    assert!(rotated.expires_at.is_none());
    let ParsedExchange::Issued(rotated) =
        parse_token_body(r#"{"access_token":"a","expires_in":"3600"}"#, false)
    else {
        panic!("expected issued token");
    };
    assert!(rotated.expires_at.is_none());
    let ParsedExchange::Issued(rotated) =
        parse_token_body(r#"{"access_token":"a","expires_in":999999999999}"#, false)
    else {
        panic!("expected issued token");
    };
    let expiry = rotated.expires_at.expect("clamped expiry");
    assert!(expiry > OffsetDateTime::now_utc() + time::Duration::days(3000));
    assert_eq!(json_seconds(&json!(12)), Some(12));
    assert_eq!(json_seconds(&json!(-1)), None);
    assert_eq!(json_seconds(&json!("12")), None);
    assert_eq!(json_seconds(&json!(u64::MAX)), None);
    assert!(parse_rfc3339("2030-01-01T00:00:00Z").is_some());
    assert_eq!(parse_rfc3339("bad"), None);
    assert_eq!(form_encode("a b+c/d"), "a+b%2Bc%2Fd");
    assert_eq!(non_empty_string(Some(&json!(""))), None);
    assert_eq!(non_empty_string(Some(&json!("x"))), Some("x".to_owned()));
}

#[tokio::test]
async fn timing_and_service_debug_redact_and_cap_values() {
    let timing = OAuthTiming {
        lease_ttl: Duration::from_millis(100),
        heartbeat_interval: Duration::from_millis(50),
        wait_timeout: Duration::from_millis(75),
        wait_initial: Duration::from_millis(10),
        wait_max: Duration::from_millis(25),
    };
    assert_eq!(timing.lease_ttl, Duration::from_millis(100));
    assert_eq!(timing.heartbeat_interval, Duration::from_millis(50));
    assert_eq!(timing.wait_timeout, Duration::from_millis(75));
    assert_eq!(timing.wait_initial, Duration::from_millis(10));
    assert_eq!(timing.wait_max, Duration::from_millis(25));
    let defaults = OAuthTiming::default();
    assert!(defaults.lease_ttl > defaults.heartbeat_interval);
    let store = Store::connect_lazy("postgres://user:pass@localhost/runtide").expect("lazy store");
    let service = McpOAuthService::new(
        store,
        Arc::new(ma_store::kms::LocalKms::new("oauth-test-key")),
        true,
        vec!["auth.example.com".to_owned()],
        Duration::from_secs(30),
    )
    .with_timing(defaults);
    let debug = format!("{service:?}");
    assert!(debug.contains("production: true"), "{debug}");
    assert!(!debug.contains("oauth-test-key"), "{debug}");
    let config = OAuthRuntimeConfig::new(true, Vec::new(), Duration::from_secs(60));
    assert!(config.timeout <= DEFAULT_OAUTH_TIMEOUT);
}
