// SPDX-License-Identifier: Apache-2.0

//! MCP OAuth refresh coverage: proactive and reactive access-token refresh,
//! definitive versus transient refresh failures, 403 handling, single-flight
//! refreshes, and rotated refresh tokens.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use super::*;

#[derive(Debug, Clone)]
struct MockOAuthReply {
    status: u16,
    body: String,
    location: Option<String>,
}

impl MockOAuthReply {
    fn json(status: u16, body: Value) -> Self {
        Self {
            status,
            body: body.to_string(),
            location: None,
        }
    }

    fn text(status: u16, body: impl Into<String>) -> Self {
        Self {
            status,
            body: body.into(),
            location: None,
        }
    }
}

#[derive(Debug, Clone)]
struct MockOAuthRequest {
    head: String,
    body: String,
}

impl MockOAuthRequest {
    fn form(&self) -> HashMap<String, String> {
        url::form_urlencoded::parse(self.body.as_bytes())
            .into_owned()
            .collect()
    }

    fn header(&self, name: &str) -> Option<String> {
        self.head.lines().find_map(|line| {
            let (found, value) = line.split_once(':')?;
            found
                .trim()
                .eq_ignore_ascii_case(name)
                .then(|| value.trim().to_owned())
        })
    }
}

#[derive(Debug)]
struct MockOAuth {
    replies: Mutex<VecDeque<MockOAuthReply>>,
    requests: Mutex<Vec<MockOAuthRequest>>,
    hold: bool,
    release: watch::Sender<bool>,
}

impl MockOAuth {
    async fn start(
        replies: Vec<MockOAuthReply>,
        hold: bool,
    ) -> (SocketAddr, Arc<Self>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind oauth");
        let addr = listener.local_addr().expect("oauth addr");
        let (release, _) = watch::channel(false);
        let state = Arc::new(Self {
            replies: Mutex::new(replies.into()),
            requests: Mutex::new(Vec::new()),
            hold,
            release,
        });
        let accept_state = Arc::clone(&state);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let state = Arc::clone(&accept_state);
                tokio::spawn(async move {
                    handle_oauth_connection(stream, state).await;
                });
            }
        });
        (addr, state, task)
    }

    fn release(&self) {
        let _ = self.release.send(true);
    }

    async fn await_release(&self) {
        let mut receiver = self.release.subscribe();
        let _ = receiver.wait_for(|released| *released).await;
    }

    fn request_count(&self) -> usize {
        self.requests.lock().expect("oauth requests").len()
    }

    fn requests(&self) -> Vec<MockOAuthRequest> {
        self.requests.lock().expect("oauth requests").clone()
    }
}

async fn handle_oauth_connection(mut stream: TcpStream, state: Arc<MockOAuth>) {
    let mut buffer = Vec::new();
    let mut header_end = None;
    let mut chunk = [0u8; 4096];
    while header_end.is_none() {
        let Ok(read) = stream.read(&mut chunk).await else {
            return;
        };
        if read == 0 {
            return;
        }
        buffer.extend_from_slice(&chunk[..read]);
        header_end = buffer.windows(4).position(|window| window == b"\r\n\r\n");
    }
    let Some(header_end) = header_end else {
        return;
    };
    let head = String::from_utf8_lossy(&buffer[..header_end]).to_string();
    let content_length = head
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    let body_start = header_end + 4;
    while buffer.len() < body_start + content_length {
        let Ok(read) = stream.read(&mut chunk).await else {
            return;
        };
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    let body = String::from_utf8_lossy(
        &buffer[body_start..(body_start + content_length).min(buffer.len())],
    )
    .into_owned();
    state
        .requests
        .lock()
        .expect("oauth requests")
        .push(MockOAuthRequest {
            head: head.clone(),
            body,
        });
    if state.hold {
        state.await_release().await;
    }
    let reply = state
        .replies
        .lock()
        .expect("oauth replies")
        .pop_front()
        .unwrap_or_else(|| MockOAuthReply::text(500, "no reply"));
    let mut response = format!(
        "HTTP/1.1 {} Mock\r\nContent-Type: application/json\r\n",
        reply.status
    );
    if let Some(location) = &reply.location {
        response.push_str(&format!("Location: {location}\r\n"));
    }
    response.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\n\r\n{}",
        reply.body.len(),
        reply.body
    ));
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
}

struct OAuthCredentialSpec<'a> {
    mcp_server_url: &'a str,
    access_token: &'a str,
    token_endpoint: &'a str,
    refresh_token: Option<&'a str>,
    expires_at: Option<&'a str>,
    auth_type: &'a str,
}

async fn create_oauth_vault_credential(
    server: &TestServer,
    spec: OAuthCredentialSpec<'_>,
) -> (String, String) {
    let (status, vault) = key_send(
        &server.router,
        "POST",
        "/v1/vaults",
        &server.admin_key,
        Some(json!({"display_name": format!("oauth-vault-{}", new_id(IdPrefix::Vault))})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{vault}");
    let vault_id = vault["id"].as_str().expect("vault id").to_owned();
    let mut auth_config = json!({"type": spec.auth_type});
    if spec.auth_type != "none" {
        auth_config["client_secret"] = json!("client-secret");
    }
    let mut auth = json!({
        "type": "mcp_oauth",
        "access_token": spec.access_token,
        "mcp_server_url": spec.mcp_server_url,
        "refresh": {
            "refresh_token": spec.refresh_token.unwrap_or("placeholder-refresh"),
            "token_endpoint": spec.token_endpoint,
            "client_id": "client-id",
            "token_endpoint_auth": auth_config
        }
    });
    if let Some(expires_at) = spec.expires_at {
        auth["expires_at"] = json!(expires_at);
    }
    let (status, credential) = key_send(
        &server.router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        &server.admin_key,
        Some(json!({"display_name": "oauth-credential", "auth": auth})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");
    let credential_id = credential["id"].as_str().expect("credential id").to_owned();
    if spec.refresh_token.is_none() {
        let (status, updated) = key_send(
            &server.router,
            "POST",
            &format!("/v1/vaults/{vault_id}/credentials/{credential_id}"),
            &server.admin_key,
            Some(json!({"auth": {"type": "mcp_oauth", "refresh": null}})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{updated}");
    }
    (vault_id, credential_id)
}

async fn stored_oauth(server: &TestServer, vault_id: &str, credential_id: &str) -> (Value, Value) {
    let row = server
        .store
        .load_active_credential(&server.workspace_id, vault_id, credential_id)
        .await
        .expect("load credential")
        .expect("active credential");
    let secret = server
        .store
        .decrypt_credential_secret(&server.workspace_id, &row, &LocalKms::new(KMS_KEY))
        .await
        .expect("decrypt credential");
    (row.auth_public, secret)
}

fn offset_timestamp(offset_seconds: i64) -> String {
    (time::OffsetDateTime::now_utc() + time::Duration::seconds(offset_seconds))
        .format(&time::format_description::well_known::Rfc3339)
        .expect("timestamp")
}

async fn wait_for_oauth_requests(state: &MockOAuth, expected: usize) {
    let observed = support::wait::wait_until(Duration::from_secs(8), || async {
        state.request_count() >= expected
    })
    .await;
    assert!(observed, "timed out waiting for token endpoint request");
}

#[tokio::test]
async fn mcp_oauth_proactively_refreshes_expired_token_before_connecting() {
    let (mcp_addr, mcp_state, mcp_task) = MockMcp::start(Some("fresh-access"), false).await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuth::start(
        vec![MockOAuthReply::json(
            200,
            json!({
                "access_token": "fresh-access",
                "refresh_token": "rotated-refresh",
                "expires_in": 3600
            }),
        )],
        false,
    )
    .await;
    let server = setup().await;
    let mcp_url = format!("http://{mcp_addr}/mcp");
    let agent_id = create_agent(
        &server,
        "p5-oauth-proactive",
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
            auth_type: "client_secret_post",
        },
    )
    .await;
    let session_id = create_session(&server, &agent_id, &env_id, vec![vault_id.clone()]).await;
    let route = MockRoute::new(vec![MockReply::Text("refreshed".to_owned())]);
    let runtime = make_runtime(&server.store, &route, "p5-oauth-proactive", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &session_id).await;
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "agent.message"
                && event["content"][0]["text"] == "refreshed"),
        "{listing:?}"
    );
    assert!(
        !listing.iter().any(|event| event["type"] == "session.error"),
        "{listing:?}"
    );
    assert_eq!(oauth_state.request_count(), 1);
    assert_eq!(
        mcp_state.auth_failures.load(Ordering::SeqCst),
        0,
        "proactive refresh must happen before any rejected MCP request"
    );
    let request = &oauth_state.requests()[0];
    let form = request.form();
    assert_eq!(
        form.get("grant_type").map(String::as_str),
        Some("refresh_token")
    );
    assert_eq!(
        form.get("refresh_token").map(String::as_str),
        Some("initial-refresh")
    );
    assert_eq!(form.get("client_id").map(String::as_str), Some("client-id"));
    assert_eq!(
        form.get("client_secret").map(String::as_str),
        Some("client-secret")
    );
    let (public, secret) = stored_oauth(&server, &vault_id, &credential_id).await;
    assert_eq!(secret["access_token"], "fresh-access");
    assert_eq!(secret["refresh"]["refresh_token"], "rotated-refresh");
    assert_eq!(
        secret["refresh"]["token_endpoint"].as_str(),
        Some(format!("http://{oauth_addr}/token").as_str())
    );
    assert!(public["expires_at"].is_string());
    let serialized = serde_json::to_string(&listing).expect("events json");
    for secret in [
        "stale-access",
        "fresh-access",
        "initial-refresh",
        "rotated-refresh",
        "client-secret",
    ] {
        assert!(
            !serialized.contains(secret),
            "leaked {secret}: {serialized}"
        );
    }
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn mcp_oauth_reactive_refresh_retries_initialize_once() {
    let (mcp_addr, mcp_state, mcp_task) = MockMcp::start(Some("fresh-access"), false).await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuth::start(
        vec![MockOAuthReply::json(
            200,
            json!({
                "access_token": "fresh-access",
                "refresh_token": "rotated-refresh",
                "expires_in": 3600
            }),
        )],
        false,
    )
    .await;
    let server = setup().await;
    let mcp_url = format!("http://{mcp_addr}/mcp");
    let agent_id = create_agent(
        &server,
        "p5-oauth-reactive",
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
            expires_at: None,
            auth_type: "none",
        },
    )
    .await;
    let session_id = create_session(&server, &agent_id, &env_id, vec![vault_id.clone()]).await;
    let route = MockRoute::new(vec![MockReply::Text("reactive ok".to_owned())]);
    let runtime = make_runtime(&server.store, &route, "p5-oauth-reactive", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &session_id).await;
    assert!(
        listing.iter().any(|event| event["type"] == "agent.message"
            && event["content"][0]["text"] == "reactive ok"),
        "{listing:?}"
    );
    assert_eq!(oauth_state.request_count(), 1);
    assert!(mcp_state.auth_failures.load(Ordering::SeqCst) >= 1);
    let (_, secret) = stored_oauth(&server, &vault_id, &credential_id).await;
    assert_eq!(secret["access_token"], "fresh-access");
    assert_eq!(secret["refresh"]["refresh_token"], "rotated-refresh");
    let serialized = serde_json::to_string(&listing).expect("events json");
    assert!(!serialized.contains("fresh-access"));
    assert!(!serialized.contains("rotated-refresh"));
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn discovery_cache_reuses_catalog_across_turns_for_same_credential() {
    let (mcp_addr, mcp_state, mcp_task) = MockMcp::start(Some("cache-token"), false).await;
    let server = setup().await;
    let mcp_url = format!("http://{mcp_addr}/mcp");
    let agent_id = create_agent(
        &server,
        "p5-cache-hit",
        &mcp_url,
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let vault_id =
        create_vault_with_credential(&server, "cache-vault", "cache-token", &mcp_url).await;
    let session_id = create_session(&server, &agent_id, &env_id, vec![vault_id]).await;
    let route = MockRoute::new(vec![
        MockReply::Text("first turn".to_owned()),
        MockReply::Text("second turn".to_owned()),
    ]);
    let runtime = make_runtime(&server.store, &route, "p5-cache-hit", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    assert_eq!(mcp_state.list_calls.load(Ordering::SeqCst), 1);

    send_event(
        &server,
        &session_id,
        json!({"type": "user.message", "content": [{"type": "text", "text": "again"}]}),
    )
    .await;
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("second run")
    );
    let listing = events(&server, &session_id).await;
    assert!(
        listing.iter().any(|event| event["type"] == "agent.message"
            && event["content"][0]["text"] == "second turn"),
        "{listing:?}"
    );
    assert_eq!(
        mcp_state.list_calls.load(Ordering::SeqCst),
        1,
        "second turn with the same credential must reuse the discovery cache"
    );
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn discovery_cache_invalidates_after_authentication_failure() {
    let (mcp_addr, mcp_state, mcp_task) =
        MockMcp::start_with_call_status(Some("cache-token"), 401).await;
    let server = setup().await;
    let mcp_url = format!("http://{mcp_addr}/mcp");
    let agent_id = create_agent(
        &server,
        "p5-cache-auth-invalidate",
        &mcp_url,
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let vault_id =
        create_vault_with_credential(&server, "cache-auth-vault", "cache-token", &mcp_url).await;
    let session_id = create_session(&server, &agent_id, &env_id, vec![vault_id]).await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input: json!({"text": "unauthorized"}),
        },
        MockReply::Text("first turn handled".to_owned()),
        MockReply::Text("second turn handled".to_owned()),
    ]);
    let runtime = make_runtime(&server.store, &route, "p5-cache-auth-invalidate", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    assert_eq!(
        mcp_state.list_calls.load(Ordering::SeqCst),
        2,
        "authentication failure must invalidate the cache before the next step rediscovery"
    );
    let first_listing = events(&server, &session_id).await;
    assert!(
        first_listing
            .iter()
            .any(|event| event["type"] == "agent.mcp_tool_result" && event["is_error"] == true),
        "{first_listing:?}"
    );

    send_event(
        &server,
        &session_id,
        json!({"type": "user.message", "content": [{"type": "text", "text": "again"}]}),
    )
    .await;
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("second run")
    );
    let second_listing = events(&server, &session_id).await;
    assert!(
        second_listing
            .iter()
            .any(|event| event["type"] == "agent.message"
                && event["content"][0]["text"] == "second turn handled"),
        "{second_listing:?}"
    );
    assert_eq!(
        mcp_state.list_calls.load(Ordering::SeqCst),
        2,
        "the rediscovered catalog must be cached for the next turn"
    );
    mcp_task.abort();
    server.stop().await;
}

#[path = "oauth_rotation.rs"]
mod rotation;
