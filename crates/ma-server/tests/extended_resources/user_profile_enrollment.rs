// SPDX-License-Identifier: Apache-2.0

//! Public user-profile enrollment consumption HTTP tests.

use axum::body::Body;
use axum::http::{HeaderMap, Request};
use tower::ServiceExt;

use super::*;

async fn public_request(
    router: &Router,
    method: &str,
    uri: &str,
) -> (StatusCode, HeaderMap, Value) {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .expect("body");
    let body = serde_json::from_slice(&bytes).expect("json");
    (status, headers, body)
}

fn assert_no_store(headers: &HeaderMap) {
    assert_eq!(
        headers
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    assert_eq!(
        headers.get("pragma").and_then(|value| value.to_str().ok()),
        Some("no-cache")
    );
}

fn assert_not_found(status: StatusCode, headers: &HeaderMap, body: &Value) {
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_no_store(headers);
    common::assert_error(
        status,
        StatusCode::NOT_FOUND,
        body,
        "not_found_error",
        "resource not found",
    );
}

async fn create_profile(server: &TestServer, body: Value) -> (String, Value) {
    let (status, profile) =
        srv_send(server, "POST", "/v1/user_profiles?beta=true", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{profile}");
    let profile_id = profile["id"].as_str().expect("profile id").to_owned();
    (profile_id, profile)
}

async fn issue_enrollment(server: &TestServer, profile_id: &str) -> (String, String) {
    let (status, enrollment) = srv_send(
        server,
        "POST",
        &format!("/v1/user_profiles/{profile_id}/enrollment_url?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{enrollment}");
    let url = enrollment["url"].as_str().expect("url").to_owned();
    let token = url.rsplit('/').next().expect("token").to_owned();
    let expires_at = enrollment["expires_at"]
        .as_str()
        .expect("expires_at")
        .to_owned();
    (token, expires_at)
}

async fn completion_audit_rows(
    server: &TestServer,
) -> Vec<(
    String,
    String,
    String,
    String,
    String,
    Option<Value>,
    Option<String>,
)> {
    server
        .store
        .with_workspace_context(server.workspace_id.as_str(), async {
            sqlx::query_as(
                "SELECT actor, action, resource_type, resource_id, outcome, details, request_id \
                 FROM audit_log WHERE workspace_id = $1 \
                   AND action = 'user_profile.enrollment.complete' \
                 ORDER BY id ASC",
            )
            .bind(&server.workspace_id)
            .fetch_all(server.store.pool())
            .await
        })
        .await
        .expect("audit rows")
}

#[tokio::test]
async fn enrollment_get_is_read_only_and_complete_consumes_once() {
    let server = setup().await;
    let (profile_id, _) = create_profile(
        &server,
        json!({"external_id": "ext_enroll", "name": "Enroll User", "metadata": {"team": "ops"}}),
    )
    .await;

    // Stored trust grants are neither exposed by the public projection nor
    // changed by consumption.
    server
        .store
        .with_workspace_context(server.workspace_id.as_str(), async {
            sqlx::query(
                "UPDATE user_profiles SET trust_grants = $3 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(&server.workspace_id)
            .bind(&profile_id)
            .bind(json!({"cyber": {"status": "active"}}))
            .execute(server.store.pool())
            .await
        })
        .await
        .expect("seed trust grants");
    let (status, profile_before) = srv_send(
        &server,
        "GET",
        &format!("/v1/user_profiles/{profile_id}?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{profile_before}");
    assert_eq!(
        profile_before["trust_grants"],
        json!({"cyber": {"status": "active"}})
    );

    let (token, expires_at) = issue_enrollment(&server, &profile_id).await;
    let enrollment_uri = format!("/user-profiles/enrollment/{token}");
    let complete_uri = format!("{enrollment_uri}/complete");

    for _ in 0..2 {
        let (status, headers, body) = public_request(&server.router, "GET", &enrollment_uri).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_no_store(&headers);
        assert_eq!(body["type"], "user_profile_enrollment");
        assert_eq!(body["status"], "pending");
        assert_eq!(body["expires_at"], expires_at);
        assert_eq!(body["user_profile"]["id"], profile_id);
        assert_eq!(body["user_profile"]["external_id"], "ext_enroll");
        assert_eq!(body["user_profile"]["name"], "Enroll User");
        assert_eq!(body["user_profile"]["relationship"], "external");
        assert_eq!(body["user_profile"]["metadata"], json!({"team": "ops"}));
        assert_eq!(body["user_profile"]["trust_grants"], json!({}));
        assert!(body.get("workspace_id").is_none());
        assert!(body["user_profile"].get("workspace_id").is_none());
        assert!(body.get("token_hash").is_none());
        assert!(body["user_profile"].get("token_hash").is_none());
        assert!(!body.to_string().contains(&token));
        for value in headers.values() {
            assert!(!value.to_str().unwrap_or("").contains(&token));
        }
    }
    assert!(
        completion_audit_rows(&server).await.is_empty(),
        "GET must not write completion audit rows"
    );

    let (status, headers, completed) = public_request(&server.router, "POST", &complete_uri).await;
    assert_eq!(status, StatusCode::OK, "{completed}");
    assert_no_store(&headers);
    let response_request_id = headers
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .expect("public response request id")
        .to_owned();
    assert_eq!(completed["type"], "user_profile_enrollment");
    assert_eq!(completed["status"], "completed");
    assert_eq!(completed["user_profile_id"], profile_id);
    assert!(completed["completed_at"].is_string(), "{completed}");
    assert!(completed.get("workspace_id").is_none());
    assert!(!completed.to_string().contains(&token));

    let (status, profile_after) = srv_send(
        &server,
        "GET",
        &format!("/v1/user_profiles/{profile_id}?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{profile_after}");
    assert_eq!(profile_after, profile_before);

    let audit = completion_audit_rows(&server).await;
    assert_eq!(audit.len(), 1, "{audit:?}");
    let (actor, action, resource_type, resource_id, outcome, details, request_id) = &audit[0];
    assert_eq!(actor, "public_enrollment");
    assert_eq!(action, "user_profile.enrollment.complete");
    assert_eq!(resource_type, "user_profile");
    assert_eq!(resource_id, &profile_id);
    assert_eq!(outcome, "success");
    assert!(details.is_none());
    assert!(!format!("{audit:?}").contains(&token));
    assert_eq!(
        request_id.as_deref(),
        Some(response_request_id.as_str()),
        "completion audit must carry the public response request id"
    );

    let (status, headers, body) = public_request(&server.router, "GET", &enrollment_uri).await;
    assert_not_found(status, &headers, &body);
    let (status, headers, body) = public_request(&server.router, "POST", &complete_uri).await;
    assert_not_found(status, &headers, &body);
    assert_eq!(
        completion_audit_rows(&server).await.len(),
        1,
        "repeated completion must not append audit rows"
    );
}

#[tokio::test]
async fn enrollment_invalid_expired_unknown_and_archived_tokens_are_uniform_404() {
    let server = setup().await;
    let unknown = "A".repeat(43);
    for (method, uri) in [
        ("GET", format!("/user-profiles/enrollment/{unknown}")),
        (
            "POST",
            format!("/user-profiles/enrollment/{unknown}/complete"),
        ),
        ("GET", "/user-profiles/enrollment/short".to_owned()),
        (
            "POST",
            "/user-profiles/enrollment/short/complete".to_owned(),
        ),
    ] {
        let (status, headers, body) = public_request(&server.router, method, &uri).await;
        assert_not_found(status, &headers, &body);
    }

    let (expired_profile, _) = create_profile(&server, json!({"name": "Expired"})).await;
    let (expired_token, _) = issue_enrollment(&server, &expired_profile).await;
    server
        .store
        .with_workspace_context(server.workspace_id.as_str(), async {
            sqlx::query(
                "UPDATE user_profile_enrollment_urls \
                 SET expires_at = now() - interval '1 second' \
                 WHERE workspace_id = $1 AND user_profile_id = $2",
            )
            .bind(&server.workspace_id)
            .bind(&expired_profile)
            .execute(server.store.pool())
            .await
        })
        .await
        .expect("expire enrollment");
    for (method, uri) in [
        ("GET", format!("/user-profiles/enrollment/{expired_token}")),
        (
            "POST",
            format!("/user-profiles/enrollment/{expired_token}/complete"),
        ),
    ] {
        let (status, headers, body) = public_request(&server.router, method, &uri).await;
        assert_not_found(status, &headers, &body);
    }

    let (archived_profile, _) = create_profile(&server, json!({"name": "Archived"})).await;
    let (archived_token, _) = issue_enrollment(&server, &archived_profile).await;
    server
        .store
        .with_workspace_context(server.workspace_id.as_str(), async {
            sqlx::query("UPDATE workspaces SET archived_at = now() WHERE id = $1")
                .bind(&server.workspace_id)
                .execute(server.store.pool())
                .await
        })
        .await
        .expect("archive workspace");
    for (method, uri) in [
        ("GET", format!("/user-profiles/enrollment/{archived_token}")),
        (
            "POST",
            format!("/user-profiles/enrollment/{archived_token}/complete"),
        ),
    ] {
        let (status, headers, body) = public_request(&server.router, method, &uri).await;
        assert_not_found(status, &headers, &body);
    }
    assert!(
        completion_audit_rows(&server).await.is_empty(),
        "rejected completion attempts must not write audit rows"
    );
}

#[tokio::test]
async fn enrollment_completion_is_atomic_under_concurrency() {
    let server = setup().await;
    let (profile_id, _) = create_profile(&server, json!({"name": "Concurrent"})).await;
    let (token, _) = issue_enrollment(&server, &profile_id).await;
    let complete_uri = format!("/user-profiles/enrollment/{token}/complete");

    let first = public_request(&server.router, "POST", &complete_uri);
    let second = public_request(&server.router, "POST", &complete_uri);
    let ((status_a, headers_a, body_a), (status_b, headers_b, body_b)) =
        tokio::join!(first, second);
    let mut statuses = [status_a, status_b];
    statuses.sort();
    assert_eq!(
        statuses,
        [StatusCode::OK, StatusCode::NOT_FOUND],
        "{body_a} / {body_b}"
    );
    let success_body = if status_a == StatusCode::OK {
        assert_no_store(&headers_a);
        &body_a
    } else {
        assert_no_store(&headers_b);
        &body_b
    };
    assert_eq!(success_body["status"], "completed");
    assert_eq!(success_body["user_profile_id"], profile_id);
    let failure_body = if status_a == StatusCode::NOT_FOUND {
        assert_not_found(status_a, &headers_a, &body_a);
        &body_a
    } else {
        assert_not_found(status_b, &headers_b, &body_b);
        &body_b
    };
    assert_eq!(failure_body["error"]["type"], "not_found_error");
    assert_eq!(completion_audit_rows(&server).await.len(), 1);

    let (status, headers, body) = public_request(
        &server.router,
        "GET",
        &format!("/user-profiles/enrollment/{token}"),
    )
    .await;
    assert_not_found(status, &headers, &body);
}

#[tokio::test]
async fn api_pipeline_echoes_client_request_id_but_persists_server_minted_id() {
    let server = setup().await;
    let client_id = "production-us-west-2 rollout-42";
    let request = Request::builder()
        .method("POST")
        .uri("/v1/user_profiles?beta=true")
        .header("x-api-key", &server.admin_key)
        .header("anthropic-beta", ma_api::MANAGED_AGENTS_BETA)
        .header("content-type", "application/json")
        .header("x-request-id", client_id)
        .body(Body::from(
            json!({"external_id": "ext_req_id", "name": "Request Id User"}).to_string(),
        ))
        .expect("request");
    let response = server
        .router
        .clone()
        .oneshot(request)
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("x-request-id")
            .and_then(|value| value.to_str().ok()),
        Some(client_id),
        "the response must echo the supplied client request id"
    );
    let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .expect("body");
    let body: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(body["type"], "user_profile");

    let persisted: Option<String> = server
        .store
        .with_workspace_context(server.workspace_id.as_str(), async {
            sqlx::query_scalar(
                "SELECT request_id FROM audit_log \
                 WHERE workspace_id = $1 AND action = 'user_profile.create' \
                 ORDER BY id DESC LIMIT 1",
            )
            .bind(&server.workspace_id)
            .fetch_optional(server.store.pool())
            .await
        })
        .await
        .expect("audit query")
        .flatten();
    let persisted = persisted.expect("audit request id");
    assert!(persisted.starts_with("req_"), "{persisted}");
    assert_eq!(persisted.len(), "req_".len() + 32, "{persisted}");
    assert_ne!(persisted, client_id);
}
