// SPDX-License-Identifier: Apache-2.0

//! MCP OAuth refresh failure and concurrency coverage, split out of the OAuth
//! module so each file stays under the test-length cap.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use super::*;

use ma_server::mcp_oauth::{McpOAuthService, OAuthTiming, RefreshOutcome};
use ma_store::{Store, StoreConfig};

#[tokio::test]
async fn mcp_oauth_definitive_refresh_failure_is_authentication_error() {
    let (mcp_addr, mcp_state, mcp_task) = MockMcp::start(Some("fresh-access"), false).await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuth::start(
        vec![MockOAuthReply::text(
            400,
            "{\"error\":\"invalid_grant\",\"detail\":\"initial-refresh client-secret\"}",
        )],
        false,
    )
    .await;
    let server = setup().await;
    let mcp_url = format!("http://{mcp_addr}/mcp");
    let agent_id = create_agent(
        &server,
        "p5-oauth-4xx",
        &mcp_url,
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let expired = offset_timestamp(-300);
    let (vault_id, credential_id) = create_oauth_vault_credential(
        &server,
        OAuthCredentialSpec {
            mcp_server_url: &mcp_url,
            access_token: "stale-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("initial-refresh"),
            expires_at: Some(&expired),
            auth_type: "client_secret_basic",
        },
    )
    .await;
    let session_id = create_session(&server, &agent_id, &env_id, vec![vault_id]).await;
    let route = MockRoute::new(vec![]);
    let runtime = make_runtime(&server.store, &route, "p5-oauth-4xx", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &session_id).await;
    let error = listing
        .iter()
        .find(|event| event["type"] == "session.error")
        .expect("session error");
    assert_eq!(error["error"]["type"], "mcp_authentication_failed_error");
    assert_eq!(oauth_state.request_count(), 1);
    let auth_header = oauth_state.requests()[0]
        .header("authorization")
        .unwrap_or_default();
    assert!(auth_header.starts_with("Basic "), "{auth_header}");
    assert_eq!(mcp_state.total_requests.load(Ordering::SeqCst), 0);
    let serialized = serde_json::to_string(&listing).expect("events json");
    for secret in ["stale-access", "initial-refresh", "client-secret"] {
        assert!(!serialized.contains(secret), "leaked {secret}");
    }
    let _ = credential_id;
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn mcp_oauth_200_invalid_grant_is_authentication_error() {
    let (mcp_addr, mcp_state, mcp_task) = MockMcp::start(Some("fresh-access"), false).await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuth::start(
        vec![MockOAuthReply::text(
            200,
            "{\"error\":\"invalid_grant\",\"error_description\":\"refresh token revoked\"}",
        )],
        false,
    )
    .await;
    let server = setup().await;
    let mcp_url = format!("http://{mcp_addr}/mcp");
    let agent_id = create_agent(
        &server,
        "p5-oauth-200-invalid-grant",
        &mcp_url,
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let expired = offset_timestamp(-300);
    let (vault_id, _) = create_oauth_vault_credential(
        &server,
        OAuthCredentialSpec {
            mcp_server_url: &mcp_url,
            access_token: "stale-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("initial-refresh"),
            expires_at: Some(&expired),
            auth_type: "none",
        },
    )
    .await;
    let session_id = create_session(&server, &agent_id, &env_id, vec![vault_id]).await;
    let route = MockRoute::new(vec![]);
    let runtime = make_runtime(&server.store, &route, "p5-oauth-200-invalid-grant", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &session_id).await;
    let error = listing
        .iter()
        .find(|event| event["type"] == "session.error")
        .expect("session error");
    assert_eq!(error["error"]["type"], "mcp_authentication_failed_error");
    assert_eq!(error["error"]["retry_status"]["type"], "terminal");
    assert_eq!(oauth_state.request_count(), 1);
    assert_eq!(mcp_state.total_requests.load(Ordering::SeqCst), 0);
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn mcp_oauth_transient_refresh_failure_is_connection_error() {
    let (mcp_addr, mcp_state, mcp_task) = MockMcp::start(Some("fresh-access"), false).await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuth::start(
        vec![MockOAuthReply::text(
            503,
            "{\"error\":\"temporarily_unavailable\"}",
        )],
        false,
    )
    .await;
    let server = setup().await;
    let mcp_url = format!("http://{mcp_addr}/mcp");
    let agent_id = create_agent(
        &server,
        "p5-oauth-5xx",
        &mcp_url,
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let expired = offset_timestamp(-300);
    let (vault_id, _) = create_oauth_vault_credential(
        &server,
        OAuthCredentialSpec {
            mcp_server_url: &mcp_url,
            access_token: "stale-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("initial-refresh"),
            expires_at: Some(&expired),
            auth_type: "none",
        },
    )
    .await;
    let session_id = create_session(&server, &agent_id, &env_id, vec![vault_id]).await;
    let route = MockRoute::new(vec![MockReply::Text("degraded".to_owned())]);
    let runtime = make_runtime(&server.store, &route, "p5-oauth-5xx", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &session_id).await;
    let error = listing
        .iter()
        .find(|event| event["type"] == "session.error")
        .expect("session error");
    assert_eq!(error["error"]["type"], "mcp_connection_failed_error");
    assert_eq!(error["error"]["mcp_server_name"], "docs");
    assert_eq!(error["error"]["retry_status"]["type"], "retrying");
    assert!(
        !listing
            .iter()
            .any(|event| event["type"] == "session.status_terminated"),
        "transient refresh failure must not terminate the session: {listing:?}"
    );
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "agent.message"
                && event["content"][0]["text"] == "degraded")
    );
    assert_eq!(oauth_state.request_count(), 1);
    assert_eq!(mcp_state.total_requests.load(Ordering::SeqCst), 0);
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn mcp_oauth_without_refresh_returns_authentication_error_without_token_call() {
    let (mcp_addr, mcp_state, mcp_task) = MockMcp::start(Some("expected-access"), false).await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuth::start(vec![], false).await;
    let server = setup().await;
    let mcp_url = format!("http://{mcp_addr}/mcp");
    let agent_id = create_agent(
        &server,
        "p5-oauth-no-refresh",
        &mcp_url,
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let (vault_id, _) = create_oauth_vault_credential(
        &server,
        OAuthCredentialSpec {
            mcp_server_url: &mcp_url,
            access_token: "wrong-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: None,
            expires_at: None,
            auth_type: "none",
        },
    )
    .await;
    let session_id = create_session(&server, &agent_id, &env_id, vec![vault_id]).await;
    let route = MockRoute::new(vec![]);
    let runtime = make_runtime(&server.store, &route, "p5-oauth-no-refresh", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &session_id).await;
    let error = listing
        .iter()
        .find(|event| event["type"] == "session.error")
        .expect("session error");
    assert_eq!(error["error"]["type"], "mcp_authentication_failed_error");
    assert_eq!(oauth_state.request_count(), 0);
    assert!(mcp_state.auth_failures.load(Ordering::SeqCst) >= 1);
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn mcp_tool_call_403_does_not_refresh_or_retry() {
    let (mcp_addr, mcp_state, mcp_task) =
        MockMcp::start_with_call_status(Some("allowed-access"), 403).await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuth::start(vec![], false).await;
    let server = setup().await;
    let mcp_url = format!("http://{mcp_addr}/mcp");
    let agent_id = create_agent(
        &server,
        "p5-oauth-403",
        &mcp_url,
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let (vault_id, _) = create_oauth_vault_credential(
        &server,
        OAuthCredentialSpec {
            mcp_server_url: &mcp_url,
            access_token: "allowed-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("initial-refresh"),
            expires_at: None,
            auth_type: "none",
        },
    )
    .await;
    let session_id = create_session(&server, &agent_id, &env_id, vec![vault_id]).await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input: json!({"text": "forbidden"}),
        },
        MockReply::Text("handled".to_owned()),
    ]);
    let runtime = make_runtime(&server.store, &route, "p5-oauth-403", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_result")
        .expect("mcp result");
    assert_eq!(result["is_error"], true, "{result}");
    assert!(
        result["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("mcp_authentication_failed_error")),
        "{result}"
    );
    assert_eq!(oauth_state.request_count(), 0);
    assert_eq!(mcp_state.call_calls.load(Ordering::SeqCst), 1);
    assert_eq!(mcp_state.auth_failures.load(Ordering::SeqCst), 0);
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn mcp_oauth_concurrent_refreshes_hit_token_endpoint_once() {
    let (mcp_addr, mcp_state, mcp_task) = MockMcp::start(Some("fresh-access"), false).await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuth::start(
        vec![
            MockOAuthReply::json(
                200,
                json!({
                    "access_token": "fresh-access",
                    "refresh_token": "rotated-refresh",
                    "expires_in": 3600
                }),
            ),
            MockOAuthReply::json(
                200,
                json!({
                    "access_token": "fresh-access",
                    "refresh_token": "second-refresh",
                    "expires_in": 3600
                }),
            ),
        ],
        true,
    )
    .await;
    let server = setup().await;
    let mcp_url = format!("http://{mcp_addr}/mcp");
    let agent_id = create_agent(
        &server,
        "p5-oauth-single",
        &mcp_url,
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let expired = offset_timestamp(-300);
    let (vault_id, credential_id) = create_oauth_vault_credential(
        &server,
        OAuthCredentialSpec {
            mcp_server_url: &mcp_url,
            access_token: "stale-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("initial-refresh"),
            expires_at: Some(&expired),
            auth_type: "none",
        },
    )
    .await;
    let first_session = create_session(&server, &agent_id, &env_id, vec![vault_id.clone()]).await;
    let second_session = create_session(&server, &agent_id, &env_id, vec![vault_id.clone()]).await;
    let route_one = MockRoute::new(vec![MockReply::Text("one".to_owned())]);
    let route_two = MockRoute::new(vec![MockReply::Text("two".to_owned())]);
    let runtime_one = make_runtime(&server.store, &route_one, "p5-oauth-single-1", 30);
    let runtime_two = make_runtime(&server.store, &route_two, "p5-oauth-single-2", 30);
    let workspace_one = server.workspace_id.clone();
    let workspace_two = server.workspace_id.clone();
    let barrier = Arc::new(tokio::sync::Barrier::new(3));
    let first_barrier = Arc::clone(&barrier);
    let first = tokio::spawn(async move {
        first_barrier.wait().await;
        runtime_one.run_once(Some(&workspace_one)).await
    });
    let second_barrier = Arc::clone(&barrier);
    let second = tokio::spawn(async move {
        second_barrier.wait().await;
        runtime_two.run_once(Some(&workspace_two)).await
    });
    barrier.wait().await;
    wait_for_oauth_requests(&oauth_state, 1).await;
    assert_eq!(
        oauth_state.request_count(),
        1,
        "waiter must not dispatch the consumed refresh token"
    );
    oauth_state.release();
    let first_result = tokio::time::timeout(Duration::from_secs(10), first)
        .await
        .expect("first run")
        .expect("join")
        .expect("run");
    let second_result = tokio::time::timeout(Duration::from_secs(10), second)
        .await
        .expect("second run")
        .expect("join")
        .expect("run");
    assert!(first_result || second_result);
    assert_eq!(oauth_state.request_count(), 1);
    let (_, secret) = stored_oauth(&server, &vault_id, &credential_id).await;
    assert_eq!(secret["access_token"], "fresh-access");
    assert_eq!(secret["refresh"]["refresh_token"], "rotated-refresh");
    for session_id in [first_session, second_session] {
        let listing = events(&server, &session_id).await;
        assert!(
            listing.iter().any(|event| event["type"] == "agent.message"),
            "{listing:?}"
        );
        assert!(
            !listing.iter().any(|event| event["type"] == "session.error"),
            "{listing:?}"
        );
    }
    assert!(mcp_state.auth_failures.load(Ordering::SeqCst) == 0);
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn mcp_oauth_rotation_uses_rotated_refresh_token_on_next_refresh() {
    let (mcp_addr, _, mcp_task) = MockMcp::start(Some("fresh-access"), false).await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuth::start(
        vec![
            MockOAuthReply::json(
                200,
                json!({
                    "access_token": "fresh-access",
                    "refresh_token": "rotated-refresh",
                    "expires_in": 0
                }),
            ),
            MockOAuthReply::json(
                200,
                json!({
                    "access_token": "fresh-access",
                    "refresh_token": "second-refresh",
                    "expires_in": 3600
                }),
            ),
        ],
        false,
    )
    .await;
    let server = setup().await;
    let mcp_url = format!("http://{mcp_addr}/mcp");
    let agent_id = create_agent(
        &server,
        "p5-oauth-chain",
        &mcp_url,
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let (vault_id, credential_id) = create_oauth_vault_credential(
        &server,
        OAuthCredentialSpec {
            mcp_server_url: &mcp_url,
            access_token: "stale-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("initial-refresh"),
            expires_at: Some(&offset_timestamp(-300)),
            auth_type: "none",
        },
    )
    .await;
    for (index, expected_text) in ["first", "second"].iter().enumerate() {
        let session_id = create_session(&server, &agent_id, &env_id, vec![vault_id.clone()]).await;
        let route = MockRoute::new(vec![MockReply::Text((*expected_text).to_owned())]);
        let runtime = make_runtime(
            &server.store,
            &route,
            &format!("p5-oauth-chain-{index}"),
            30,
        );
        assert!(
            runtime
                .run_once(Some(&server.workspace_id))
                .await
                .expect("run")
        );
        let listing = events(&server, &session_id).await;
        assert!(
            listing.iter().any(|event| event["type"] == "agent.message"
                && event["content"][0]["text"] == *expected_text),
            "{listing:?}"
        );
    }
    assert_eq!(oauth_state.request_count(), 2);
    let requests = oauth_state.requests();
    assert_eq!(
        requests[0].form().get("refresh_token").map(String::as_str),
        Some("initial-refresh")
    );
    assert_eq!(
        requests[1].form().get("refresh_token").map(String::as_str),
        Some("rotated-refresh")
    );
    let (_, secret) = stored_oauth(&server, &vault_id, &credential_id).await;
    assert_eq!(secret["refresh"]["refresh_token"], "second-refresh");
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

async fn oauth_lease_renewal_waiting(store: &Store) -> bool {
    sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM pg_stat_activity \
         WHERE datname = current_database() \
           AND query ILIKE '%oauth_refresh_lease_expires_at%' \
           AND wait_event_type = 'Lock'",
    )
    .fetch_one(store.pool())
    .await
    .unwrap_or(0)
        > 0
}

#[tokio::test]
async fn mcp_oauth_refresh_heartbeat_survives_transient_store_errors() {
    let (oauth_addr, oauth_state, oauth_task) = MockOAuth::start(
        vec![MockOAuthReply::json(
            200,
            json!({
                "access_token": "fresh-access",
                "refresh_token": "rotated-refresh",
                "expires_in": 3600
            }),
        )],
        true,
    )
    .await;
    let server = setup().await;
    let token_endpoint = format!("http://{oauth_addr}/token");
    let (vault_id, credential_id) = create_oauth_vault_credential(
        &server,
        OAuthCredentialSpec {
            mcp_server_url: "http://127.0.0.1:9/mcp",
            access_token: "stale-access",
            token_endpoint: &token_endpoint,
            refresh_token: Some("initial-refresh"),
            expires_at: Some(&offset_timestamp(-300)),
            auth_type: "none",
        },
    )
    .await;
    let database_url = std::env::var("MA_DATABASE_URL").expect("MA_DATABASE_URL");
    let mut config = StoreConfig::new(database_url);
    config.statement_timeout = Duration::from_millis(100);
    let transient_store = Store::connect_with_config(config)
        .await
        .expect("connect store with short statement timeout");
    let service = McpOAuthService::new(
        transient_store,
        Arc::new(LocalKms::new(KMS_KEY)),
        false,
        Vec::new(),
        Duration::from_secs(5),
    )
    .with_timing(OAuthTiming {
        lease_ttl: Duration::from_secs(2),
        heartbeat_interval: Duration::from_millis(50),
        wait_timeout: Duration::from_secs(3),
        wait_initial: Duration::from_millis(10),
        wait_max: Duration::from_millis(50),
    });

    let workspace_id = server.workspace_id.clone();
    let task_workspace = workspace_id.clone();
    let task_vault = vault_id.clone();
    let task_credential = credential_id.clone();
    let stale_expires_at = time::OffsetDateTime::now_utc() - time::Duration::seconds(300);
    let refresh_task = tokio::spawn(async move {
        ma_store::rls::with_workspace_context(
            task_workspace.clone(),
            service.refresh_credential(
                &task_workspace,
                &task_vault,
                &task_credential,
                Some("stale-access"),
                Some(stale_expires_at),
                "test",
            ),
        )
        .await
    });
    wait_for_oauth_requests(&oauth_state, 1).await;

    let read_store = server.store.clone();
    let read_workspace = workspace_id.clone();
    let read_credential = credential_id.clone();
    let read_expiry = || {
        let read_store = read_store.clone();
        let read_workspace = read_workspace.clone();
        let read_credential = read_credential.clone();
        async move {
            ma_store::rls::with_workspace_context(read_workspace.clone(), async {
                sqlx::query_scalar::<_, Option<time::OffsetDateTime>>(
                    "SELECT oauth_refresh_lease_expires_at FROM credentials \
                     WHERE workspace_id = $1 AND id = $2",
                )
                .bind(&read_workspace)
                .bind(&read_credential)
                .fetch_one(read_store.pool())
                .await
            })
            .await
            .ok()
            .flatten()
        }
    };
    let initial = support::wait::wait_for_value(Duration::from_secs(5), read_expiry)
        .await
        .expect("lease expiry was never set");

    // Block the credential row so the heartbeat's renewal UPDATE times out
    // with a transient store error instead of extending the lease.
    let mut lock_tx = server
        .store
        .pool()
        .begin()
        .await
        .expect("begin credential lock");
    sqlx::query("SELECT set_config('app.workspace_id', $1, true)")
        .bind(&workspace_id)
        .execute(&mut *lock_tx)
        .await
        .expect("set lock workspace context");
    sqlx::query("SELECT id FROM credentials WHERE workspace_id = $1 AND id = $2 FOR UPDATE")
        .bind(&workspace_id)
        .bind(&credential_id)
        .execute(&mut *lock_tx)
        .await
        .expect("lock credential row");

    let waiting_store = server.store.clone();
    let waiting = || {
        let waiting_store = waiting_store.clone();
        async move { oauth_lease_renewal_waiting(&waiting_store).await }
    };
    let not_waiting = move || {
        let waiting = waiting;
        async move { !waiting().await }
    };
    assert!(
        support::wait::wait_until(Duration::from_secs(5), waiting).await,
        "heartbeat renewal should block on the locked credential row"
    );
    assert!(
        support::wait::wait_until(Duration::from_secs(5), not_waiting).await,
        "first renewal should fail with the transient statement timeout"
    );
    assert!(
        support::wait::wait_until(Duration::from_secs(5), waiting).await,
        "heartbeat must retry after a transient store error"
    );
    lock_tx.rollback().await.expect("release credential lock");

    let lease_advanced = move || {
        let read_expiry = read_expiry;
        async move {
            match read_expiry().await {
                Some(latest) => latest > initial,
                None => false,
            }
        }
    };
    let extended = support::wait::wait_until(Duration::from_secs(5), lease_advanced).await;
    assert!(
        extended,
        "heartbeat must extend the lease after recovering from a transient error"
    );

    oauth_state.release();
    let outcome = tokio::time::timeout(Duration::from_secs(10), refresh_task)
        .await
        .expect("refresh task timed out")
        .expect("refresh join")
        .expect("refresh failed");
    assert!(
        matches!(outcome, RefreshOutcome::Succeeded { .. }),
        "unexpected refresh outcome: {outcome:?}"
    );
    oauth_task.abort();
    server.stop().await;
}
