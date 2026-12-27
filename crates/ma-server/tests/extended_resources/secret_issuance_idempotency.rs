// SPDX-License-Identifier: Apache-2.0

//! Secret-issuance routes must refuse an `Idempotency-Key` instead of recording
//! the issued secret, and they must still issue normally without one.

use super::*;

const ISSUANCE_MESSAGE: &str = "Idempotency-Key is not supported on credential issuance routes";

async fn idempotency_rows(server: &TestServer, workspace_id: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(
        "SELECT count(*)::bigint FROM idempotency_keys WHERE workspace_id = $1",
    )
    .bind(workspace_id)
    .fetch_one(server.store.pool())
    .await
    .expect("count idempotency rows")
}

async fn rejected(server: &TestServer, uri: &str, key: &str) {
    let (status, body) = srv_send_with_headers(
        server,
        "POST",
        uri,
        None,
        &[("idempotency-key", key), ("anthropic-beta", TUNNEL_BETA)],
    )
    .await;
    common::assert_error(
        status,
        StatusCode::BAD_REQUEST,
        &body,
        "invalid_request_error",
        ISSUANCE_MESSAGE,
    );
}

#[tokio::test]
async fn credential_issuance_routes_reject_idempotency_keys_without_recording_them() {
    let server = setup().await;
    let workspace_id = server.workspace_id.clone();
    let (status, tunnel) = send_tunnel(&server, "POST", "/v1/tunnels", Some(json!({}))).await;
    assert_eq!(status, StatusCode::OK, "{tunnel}");
    let tunnel_id = tunnel["id"].as_str().expect("tunnel id").to_owned();

    let (status, profile) = srv_send(&server, "POST", "/v1/user_profiles", Some(json!({}))).await;
    assert_eq!(status, StatusCode::OK, "{profile}");
    let profile_id = profile["id"].as_str().expect("profile id").to_owned();

    let (status, environment) = srv_send(
        &server,
        "POST",
        "/v1/environments",
        Some(json!({"name": "issuance-env", "config": {"type": "self_hosted"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    let environment_id = environment["id"]
        .as_str()
        .expect("environment id")
        .to_owned();

    let issuance_routes = [
        format!("/v1/tunnels/{tunnel_id}/reveal_token?beta=true"),
        format!("/v1/tunnels/{tunnel_id}/rotate_token?beta=true"),
        format!("/v1/user_profiles/{profile_id}/enrollment_url?beta=true"),
        format!("/v1/runtide/admin/environments/{environment_id}/keys"),
    ];
    for (index, uri) in issuance_routes.iter().enumerate() {
        rejected(&server, uri, &format!("issuance-key-{index}")).await;
    }
    assert_eq!(
        idempotency_rows(&server, &workspace_id).await,
        0,
        "a refused issuance must leave no idempotency record"
    );

    // The same routes still issue secrets when no key header is attached, and
    // the refusal above did not consume or alter the underlying credential.
    let (status, revealed) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/reveal_token?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{revealed}");
    let first_token = revealed["tunnel_token"].as_str().expect("token").to_owned();
    assert!(!first_token.is_empty());

    let (status, rotated) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/rotate_token?beta=true"),
        Some(json!({"reason": "contract probe"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rotated}");
    let second_token = rotated["tunnel_token"].as_str().expect("token").to_owned();
    assert_ne!(
        first_token, second_token,
        "rotation must replace the secret"
    );

    let (status, enrollment) = srv_send(
        &server,
        "POST",
        &format!("/v1/user_profiles/{profile_id}/enrollment_url?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{enrollment}");
    assert_eq!(enrollment["type"], "enrollment_url", "{enrollment}");
    assert!(
        enrollment["url"]
            .as_str()
            .expect("url")
            .starts_with("http://127.0.0.1:8080/user-profiles/enrollment/"),
        "{enrollment}"
    );

    let (status, issued_key) = srv_send(
        &server,
        "POST",
        &format!("/v1/runtide/admin/environments/{environment_id}/keys"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued_key}");
    assert!(issued_key["key"].is_string(), "{issued_key}");
    assert_eq!(
        idempotency_rows(&server, &workspace_id).await,
        0,
        "successful issuance must not be recorded under a rejected key"
    );
}

#[tokio::test]
async fn only_issuance_routes_reject_the_idempotency_key() {
    let server = setup().await;
    let workspace_id = server.workspace_id.clone();

    // An ordinary POST on the same resources keeps idempotency semantics.
    let (status, first) = srv_send_with_headers(
        &server,
        "POST",
        "/v1/tunnels",
        Some(json!({})),
        &[
            ("idempotency-key", "tunnel-create-key"),
            ("anthropic-beta", TUNNEL_BETA),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let (status, replay) = srv_send_with_headers(
        &server,
        "POST",
        "/v1/tunnels",
        Some(json!({})),
        &[
            ("idempotency-key", "tunnel-create-key"),
            ("anthropic-beta", TUNNEL_BETA),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay["id"], first["id"], "{first} / {replay}");
    assert_eq!(idempotency_rows(&server, &workspace_id).await, 1);

    // Non-issuance sub-resources of a tunnel keep the header too.
    let tunnel_id = first["id"].as_str().expect("tunnel id").to_owned();
    let (status, archived) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert!(archived["archived_at"].is_string(), "{archived}");

    // A GET on an issuance path is a read, so the header is simply unused.
    let (status, listed) = srv_send_with_headers(
        &server,
        "GET",
        "/v1/tunnels?beta=true&include_archived=true",
        None,
        &[
            ("idempotency-key", "tunnel-read-key"),
            ("anthropic-beta", TUNNEL_BETA),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(
        listed["data"].as_array().expect("data").len(),
        1,
        "{listed}"
    );
    assert_eq!(
        idempotency_rows(&server, &workspace_id).await,
        1,
        "reads must not record an idempotency key"
    );
}

#[tokio::test]
async fn enrollment_url_rejects_missing_or_invalid_base_url_without_persisting() {
    let context = TestContext::connect(SetupOptions::new(true, 1024 * 1024)).await;
    let router = ma_server::build_router(context.state());
    let (status, created) = common::send(
        &router,
        "POST",
        "/v1/user_profiles?beta=true",
        Auth::ApiKey(&context.admin_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let profile_id = created["id"].as_str().expect("profile id").to_owned();

    for base_url in [
        "",
        "   ",
        "not a url",
        "ftp://api.example.test",
        "https://user:secret@api.example.test",
        "https://api.example.test?x=1",
        "https://api.example.test#fragment",
    ] {
        let mut state = context.state();
        state.enrollment_base_url = base_url.to_owned();
        let router = ma_server::build_router(state);
        let (status, body) = common::send(
            &router,
            "POST",
            &format!("/v1/user_profiles/{profile_id}/enrollment_url?beta=true"),
            Auth::ApiKey(&context.admin_key),
            None,
            &[],
        )
        .await;
        common::assert_error(
            status,
            StatusCode::INTERNAL_SERVER_ERROR,
            &body,
            "api_error",
            "enrollment base URL is not configured or invalid",
        );
        let enrollment_count: i64 = context
            .store
            .with_workspace_context(context.workspace_id.as_str(), async {
                sqlx::query_scalar(
                    "SELECT count(*)::bigint FROM user_profile_enrollment_urls \
                     WHERE workspace_id = $1 AND user_profile_id = $2",
                )
                .bind(&context.workspace_id)
                .bind(&profile_id)
                .fetch_one(context.store.pool())
                .await
            })
            .await
            .expect("enrollment count");
        assert_eq!(
            enrollment_count, 0,
            "base URL {base_url:?} must not persist an enrollment row"
        );
    }

    let mut state = context.state();
    state.enrollment_base_url = "https://enroll.example.test/".to_owned();
    let router = ma_server::build_router(state);
    let (status, enrollment) = common::send(
        &router,
        "POST",
        &format!("/v1/user_profiles/{profile_id}/enrollment_url?beta=true"),
        Auth::ApiKey(&context.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{enrollment}");
    assert!(
        enrollment["url"]
            .as_str()
            .expect("url")
            .starts_with("https://enroll.example.test/user-profiles/enrollment/"),
        "{enrollment}"
    );
    let enrollment_count: i64 = context
        .store
        .with_workspace_context(context.workspace_id.as_str(), async {
            sqlx::query_scalar(
                "SELECT count(*)::bigint FROM user_profile_enrollment_urls \
                 WHERE workspace_id = $1 AND user_profile_id = $2",
            )
            .bind(&context.workspace_id)
            .bind(&profile_id)
            .fetch_one(context.store.pool())
            .await
        })
        .await
        .expect("enrollment count");
    assert_eq!(enrollment_count, 1);
}
