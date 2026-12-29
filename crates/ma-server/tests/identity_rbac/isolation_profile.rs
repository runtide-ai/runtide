// SPDX-License-Identifier: Apache-2.0

//! Isolation profile marker heartbeat guard, readiness, metrics, context
//! capabilities, and protected/exempt request surfaces.

#[path = "isolation_profile/authorization.rs"]
mod authorization;

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use ma_runtime::isolation::{IsolationGuard, IsolationObservation};
use ma_server::config::OidcConfig;
use ma_server::{OidcVerifier, build_router, build_router_with_oidc};
use serde_json::{Value, json};
use time::OffsetDateTime;
use tower::ServiceExt;

use crate::common::{Auth, SetupOptions, TestContext, raw_send, send};
use crate::support::db::unique;

const WORKSPACE_SHARED: IsolationProfile = IsolationProfile::WorkspaceShared;
const OWNER_SCOPED: IsolationProfile = IsolationProfile::OwnerScoped;
const STRICT: IsolationProfile = IsolationProfile::OwnerScopedStrict;

fn error_code(body: &Value) -> Option<&str> {
    body["error"]["details"]["error_code"].as_str()
}

fn set_guard(state: &mut ma_server::AppState, guard: Arc<IsolationGuard>) {
    state.isolation_guard = guard;
}

fn guarded_router(context: &TestContext, guard: Arc<IsolationGuard>) -> Router {
    let mut state = context.state();
    set_guard(&mut state, guard);
    build_router(state)
}

fn stale_guard(local: IsolationProfile, marker: IsolationProfile) -> Arc<IsolationGuard> {
    let base = Instant::now();
    let guard = Arc::new(IsolationGuard::matched(local, base));
    guard.observe(
        IsolationObservation::Stale { db_marker: marker },
        base + Duration::from_secs(1),
    );
    guard
}

fn unavailable_guard(local: IsolationProfile) -> Arc<IsolationGuard> {
    let base = Instant::now();
    let guard = Arc::new(IsolationGuard::matched(local, base));
    guard.observe(
        IsolationObservation::ReadFailed,
        base + Duration::from_secs(1),
    );
    guard.observe(
        IsolationObservation::ReadFailed,
        base + Duration::from_secs(2),
    );
    guard
}

fn oidc_token(issuer: &str, audience: &str, subject: &str) -> String {
    let now = OffsetDateTime::now_utc().unix_timestamp();
    crate::sign_oidc_token(
        &json!({
            "iss": issuer,
            "aud": audience,
            "sub": subject,
            "name": "Isolation User",
            "email": format!("{subject}@example.test"),
            "exp": now + 300,
            "nbf": now - 10,
        }),
        Some("isolation-profile-key"),
    )
}

async fn body_text(response: axum::response::Response) -> String {
    let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .expect("body");
    String::from_utf8_lossy(&bytes).into_owned()
}

async fn assert_coded_503(router: &Router, uri: &str, key: &str, code: &str) {
    let (status, body) = send(router, "GET", uri, Auth::ApiKey(key), None, &[]).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["type"], "error", "{body}");
    assert_eq!(body["error"]["type"], "api_error", "{body}");
    assert_eq!(error_code(&body), Some(code), "{body}");
}

#[tokio::test]
async fn stale_guard_fails_protected_requests_and_probes_closed() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let issuer = format!("https://issuer-{}.isolation.test", unique("iso"));
    let audience = "runtide-isolation";
    let (jwks_uri, _hits, jwks_task) = crate::start_jwks_server("isolation-profile-key").await;
    let verifier = OidcVerifier::new(OidcConfig {
        issuer: issuer.clone(),
        audience: audience.to_owned(),
        jwks_uri,
        workspace_claim: "workspace_id".to_owned(),
        roles_claim: "roles".to_owned(),
        subject_claim: "sub".to_owned(),
    })
    .expect("oidc verifier");
    let mut state = context.state();
    set_guard(&mut state, stale_guard(WORKSPACE_SHARED, OWNER_SCOPED));
    let router = build_router_with_oidc(state, Arc::new(verifier));
    let admin_key = &context.admin_key;

    // Authentication failures keep their original errors instead of being
    // masked by the isolation guard.
    let unauthenticated = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/v1/agents")
                .header("anthropic-beta", ma_api::MANAGED_AGENTS_BETA)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(unauthenticated.into_body(), 4096)
            .await
            .expect("body"),
    )
    .expect("json");
    assert_eq!(body["error"]["type"], "authentication_error", "{body}");

    // Workspace API keys are protected on business, admin, and context routes.
    for uri in [
        "/v1/agents",
        "/v1/runtide/admin/api_keys",
        "/v1/runtide/context",
        "/v1/sessions/sesn_any/events",
        "/v1/sessions/sesn_any/events/stream",
    ] {
        assert_coded_503(&router, uri, admin_key, "isolation_profile_stale").await;
    }

    // Human OIDC context and user-level identity lane requests are protected.
    let token = oidc_token(&issuer, audience, "isolation-alice");
    for uri in ["/v1/runtide/context", "/v1/runtide/workspaces"] {
        let (status, body) = send(&router, "GET", uri, Auth::Bearer(&token), None, &[]).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{uri}: {body}");
        assert_eq!(error_code(&body), Some("isolation_profile_stale"), "{uri}");
    }

    // Operational probes and public enrollment stay reachable.
    let (status, body) = send(
        &router,
        "GET",
        "/healthz",
        Auth::ApiKey("ignored"),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({"status": "ok"}));
    let (status, body) = send(
        &router,
        "GET",
        "/readyz",
        Auth::ApiKey("ignored"),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(error_code(&body), Some("isolation_profile_stale"), "{body}");
    let (status, body) = send(
        &router,
        "GET",
        "/user-profiles/enrollment/not-a-token",
        Auth::ApiKey("ignored"),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_ne!(error_code(&body), Some("isolation_profile_stale"));

    let metrics = raw_send(
        &router,
        "GET",
        "/metrics",
        Auth::ApiKey("ignored"),
        None,
        &[],
    )
    .await;
    assert_eq!(metrics.status(), StatusCode::OK);
    let text = body_text(metrics).await;
    assert!(
        text.contains("runtide_isolation_profile{profile=\"workspace_shared\"} 1"),
        "{text}"
    );
    assert!(
        text.contains("runtide_isolation_profile_matches_db_marker 0\n"),
        "{text}"
    );
    jwks_task.abort();
    let _ = jwks_task.await;
}

#[tokio::test]
async fn stale_guard_exempts_env_key_and_session_token_worker_routes() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let admin_key = context.admin_key.clone();
    let fresh_router = build_router(context.state());

    let (status, environment) = send(
        &fresh_router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "name": unique("isolation-env"),
            "config": {"type": "self_hosted"},
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    let env_id = environment["id"].as_str().expect("env id").to_owned();
    let (status, env_key) = send(
        &fresh_router,
        "POST",
        &format!("/v1/runtide/admin/environments/{env_id}/keys"),
        Auth::ApiKey(&admin_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{env_key}");
    let env_key = env_key["key"].as_str().expect("env key").to_owned();
    let (status, agent) = send(
        &fresh_router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&admin_key),
        Some(json!({"name": "isolation-agent", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = agent["id"].as_str().expect("agent id").to_owned();
    let (status, session) = send(
        &fresh_router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "run"}],
            }],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();

    let guard = stale_guard(OWNER_SCOPED, STRICT);
    let router = guarded_router(&context, Arc::clone(&guard));
    assert_coded_503(&router, "/v1/agents", &admin_key, "isolation_profile_stale").await;

    // Environment-key work poll is exempt from the extra guard.
    let (status, claimed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "isolation-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    assert!(!claimed["secret"].is_null(), "{claimed}");
    let work_id = claimed["id"].as_str().expect("work id").to_owned();
    let session_token = crate::parse_secret_token(&claimed);
    let (status, acked) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{acked}");
    let (status, heartbeat) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/heartbeat"),
        Auth::Bearer(&session_token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{heartbeat}");
    assert_eq!(heartbeat["state"], "active", "{heartbeat}");

    // Session-token allowlisted routes are exempt as well.
    let (status, session_body) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::Bearer(&session_token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session_body}");
    assert_eq!(session_body["id"], session_id.as_str(), "{session_body}");

    // The exemption also holds while the guard is unavailable.
    guard.observe(
        IsolationObservation::MarkerWeaker {
            db_marker: WORKSPACE_SHARED,
        },
        Instant::now(),
    );
    assert_coded_503(
        &router,
        "/v1/agents",
        &admin_key,
        "isolation_profile_unavailable",
    )
    .await;
    let (status, session_body) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::Bearer(&session_token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session_body}");
}

#[tokio::test]
async fn unavailable_guard_returns_coded_503_and_recovers_after_match() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let admin_key = context.admin_key.clone();
    let guard = unavailable_guard(OWNER_SCOPED);
    let router = guarded_router(&context, Arc::clone(&guard));

    assert_coded_503(
        &router,
        "/v1/agents",
        &admin_key,
        "isolation_profile_unavailable",
    )
    .await;
    let (status, body) = send(
        &router,
        "GET",
        "/readyz",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(
        error_code(&body),
        Some("isolation_profile_unavailable"),
        "{body}"
    );
    let metrics = raw_send(
        &router,
        "GET",
        "/metrics",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert!(
        body_text(metrics)
            .await
            .contains("runtide_isolation_profile_matches_db_marker 0\n")
    );

    guard.observe(IsolationObservation::Matched, Instant::now());
    let metrics = raw_send(
        &router,
        "GET",
        "/metrics",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert!(
        body_text(metrics)
            .await
            .contains("runtide_isolation_profile_matches_db_marker 1\n")
    );
    let (status, body) = send(
        &router,
        "GET",
        "/v1/agents",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = send(
        &router,
        "GET",
        "/readyz",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({"status": "ready", "isolation_profile": "owner_scoped"})
    );
}

#[tokio::test]
async fn context_capabilities_and_readyz_report_the_effective_profile() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let admin_key = context.admin_key.clone();
    for profile in [WORKSPACE_SHARED, OWNER_SCOPED, STRICT] {
        let guard = Arc::new(IsolationGuard::matched(profile, Instant::now()));
        let router = guarded_router(&context, guard);
        let (status, body) = send(
            &router,
            "GET",
            "/v1/runtide/context",
            Auth::ApiKey(&admin_key),
            None,
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{profile}: {body}");
        let capabilities = &body["capabilities"];
        assert_eq!(
            capabilities["isolation_profile"],
            profile.as_str(),
            "{profile}: {body}"
        );
        assert_eq!(
            capabilities["isolation_read_path_enforced"], true,
            "{profile}: {body}"
        );
        assert_eq!(
            capabilities["sees_others_resources"],
            profile == WORKSPACE_SHARED,
            "{profile}: {body}"
        );
        assert_eq!(
            capabilities["sharing"]["workspace_members_grants"],
            profile != IsolationProfile::OwnerScopedStrict,
            "{profile}: {body}"
        );
        assert!(
            capabilities["manage_members"].is_boolean(),
            "{profile}: {body}"
        );
        assert!(
            capabilities["manage_workspace"].is_boolean(),
            "{profile}: {body}"
        );

        let (status, ready) = send(
            &router,
            "GET",
            "/readyz",
            Auth::ApiKey(&admin_key),
            None,
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{profile}: {ready}");
        assert_eq!(
            ready,
            json!({"status": "ready", "isolation_profile": profile.as_str()})
        );
    }
}
