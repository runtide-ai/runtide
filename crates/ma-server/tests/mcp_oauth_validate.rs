// SPDX-License-Identifier: Apache-2.0

//! Live `mcp_oauth_validate` integration tests against mock MCP and OAuth
//! servers.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

#[path = "../../../tests/support/mod.rs"]
mod support;

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode};
use common::{Auth, KMS_KEY, ServedTestServer as TestServer, SetupOptions};
use ma_api::ids::{IdPrefix, new_id};
use ma_server::mcp_oauth::{McpOAuthService, RefreshOutcome};
use ma_store::kms::LocalKms;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

async fn setup() -> TestServer {
    TestServer::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await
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

async fn validate(
    server: &TestServer,
    vault_id: &str,
    credential_id: &str,
) -> (StatusCode, HeaderMap, Value) {
    let response = common::raw_send(
        &server.router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{credential_id}/mcp_oauth_validate"),
        Auth::ApiKey(&server.admin_key),
        None,
        &[],
    )
    .await;
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("validate body");
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, headers, value)
}

struct OAuthSpec<'a> {
    mcp_server_url: &'a str,
    access_token: &'a str,
    token_endpoint: &'a str,
    refresh_token: Option<&'a str>,
    auth_type: &'a str,
    client_secret: Option<&'a str>,
    expires_at: Option<&'a str>,
}

async fn create_oauth_credential(server: &TestServer, spec: OAuthSpec<'_>) -> (String, String) {
    let (status, vault) = send(
        server,
        "POST",
        "/v1/vaults",
        Some(json!({"display_name": format!("vault-{}", new_id(IdPrefix::Vault))})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{vault}");
    let vault_id = vault["id"].as_str().expect("vault id").to_owned();
    let mut token_endpoint_auth = json!({"type": spec.auth_type});
    if let Some(secret) = spec.client_secret {
        token_endpoint_auth["client_secret"] = json!(secret);
    }
    let mut auth = json!({
        "type": "mcp_oauth",
        "access_token": spec.access_token,
        "mcp_server_url": spec.mcp_server_url,
        "refresh": {
            "refresh_token": spec.refresh_token.unwrap_or("placeholder-refresh"),
            "token_endpoint": spec.token_endpoint,
            "client_id": "client-id",
            "scope": "read",
            "resource": "https://mcp.example.com",
            "token_endpoint_auth": token_endpoint_auth
        }
    });
    if let Some(expires_at) = spec.expires_at {
        auth["expires_at"] = json!(expires_at);
    }
    let (status, credential) = send(
        server,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        Some(json!({"display_name": "oauth", "auth": auth})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");
    let credential_id = credential["id"].as_str().expect("credential id").to_owned();
    if spec.refresh_token.is_none() {
        let (status, updated) = send(
            server,
            "POST",
            &format!("/v1/vaults/{vault_id}/credentials/{credential_id}"),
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

#[derive(Debug, Clone)]
struct ProbeRequest {
    head: String,
}

impl ProbeRequest {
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

#[derive(Debug, Clone)]
enum MockMcpMode {
    RequireBearer {
        token: String,
        reject_status: u16,
        reject_body: String,
    },
    Fixed {
        status: u16,
        body: String,
        location: Option<String>,
    },
}

#[derive(Debug)]
struct MockMcpProbe {
    mode: MockMcpMode,
    requests: Mutex<Vec<ProbeRequest>>,
    attempts: AtomicUsize,
}

impl MockMcpProbe {
    async fn start(mode: MockMcpMode) -> (SocketAddr, Arc<Self>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mcp");
        let addr = listener.local_addr().expect("mcp addr");
        let state = Arc::new(Self {
            mode,
            requests: Mutex::new(Vec::new()),
            attempts: AtomicUsize::new(0),
        });
        let accept_state = Arc::clone(&state);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let state = Arc::clone(&accept_state);
                tokio::spawn(async move {
                    handle_mcp_probe_connection(stream, state).await;
                });
            }
        });
        (addr, state, task)
    }

    fn attempt_count(&self) -> usize {
        self.attempts.load(Ordering::SeqCst)
    }

    fn requests(&self) -> Vec<ProbeRequest> {
        self.requests.lock().expect("probe requests").clone()
    }
}

async fn read_http_request(stream: &mut TcpStream) -> Option<(String, String)> {
    let mut buffer = Vec::new();
    let mut header_end = None;
    let mut chunk = [0u8; 4096];
    while header_end.is_none() {
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
        header_end = buffer.windows(4).position(|window| window == b"\r\n\r\n");
    }
    let header_end = header_end?;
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
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    let body = String::from_utf8_lossy(
        &buffer[body_start..(body_start + content_length).min(buffer.len())],
    )
    .into_owned();
    Some((head, body))
}

async fn write_http_response(
    stream: &mut TcpStream,
    status: u16,
    body: &str,
    location: Option<&str>,
) {
    let mut response = format!("HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\n");
    if let Some(location) = location {
        response.push_str(&format!("Location: {location}\r\n"));
    }
    response.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    ));
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
}

async fn handle_mcp_probe_connection(mut stream: TcpStream, state: Arc<MockMcpProbe>) {
    let Some((head, _body)) = read_http_request(&mut stream).await else {
        return;
    };
    state.attempts.fetch_add(1, Ordering::SeqCst);
    state
        .requests
        .lock()
        .expect("probe requests")
        .push(ProbeRequest { head: head.clone() });
    match &state.mode {
        MockMcpMode::RequireBearer {
            token,
            reject_status,
            reject_body,
        } => {
            let expected = format!("authorization: bearer {}", token.to_ascii_lowercase());
            let authorized = head
                .to_ascii_lowercase()
                .lines()
                .any(|line| line.trim() == expected);
            if authorized {
                let body = json!({
                    "jsonrpc": "2.0",
                    "id": "credential-validation",
                    "result": {
                        "protocolVersion": "2025-06-18",
                        "capabilities": {},
                        "serverInfo": {"name": "mock", "version": "1"}
                    }
                })
                .to_string();
                write_http_response(&mut stream, 200, &body, None).await;
            } else {
                write_http_response(&mut stream, *reject_status, reject_body, None).await;
            }
        }
        MockMcpMode::Fixed {
            status,
            body,
            location,
        } => {
            write_http_response(&mut stream, *status, body, location.as_deref()).await;
        }
    }
}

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

    fn redirect(status: u16, location: &str) -> Self {
        Self {
            status,
            body: String::new(),
            location: Some(location.to_owned()),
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
struct MockOAuthServer {
    replies: Mutex<VecDeque<MockOAuthReply>>,
    requests: Mutex<Vec<MockOAuthRequest>>,
    hold: bool,
    release: watch::Sender<bool>,
}

impl MockOAuthServer {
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
                    handle_oauth_request(stream, state).await;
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

async fn handle_oauth_request(mut stream: TcpStream, state: Arc<MockOAuthServer>) {
    let Some((head, body)) = read_http_request(&mut stream).await else {
        return;
    };
    state
        .requests
        .lock()
        .expect("oauth requests")
        .push(MockOAuthRequest { head, body });
    if state.hold {
        state.await_release().await;
    }
    let reply = state
        .replies
        .lock()
        .expect("oauth replies")
        .pop_front()
        .unwrap_or_else(|| MockOAuthReply::text(500, "no reply"));
    write_http_response(
        &mut stream,
        reply.status,
        &reply.body,
        reply.location.as_deref(),
    )
    .await;
}

async fn wait_for_oauth_requests(state: &MockOAuthServer, expected: usize) {
    let observed = support::wait::wait_until(Duration::from_secs(8), || async {
        state.request_count() >= expected
    })
    .await;
    assert!(observed, "timed out waiting for token endpoint request");
}

async fn unused_loopback_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    drop(listener);
    addr
}

#[tokio::test]
async fn validate_valid_probe_does_not_call_token_endpoint() {
    let (mcp_addr, mcp_state, mcp_task) = MockMcpProbe::start(MockMcpMode::RequireBearer {
        token: "valid-access".to_owned(),
        reject_status: 401,
        reject_body: String::new(),
    })
    .await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuthServer::start(vec![], false).await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "valid-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("refresh-secret"),
            auth_type: "client_secret_post",
            client_secret: Some("client-secret"),
            expires_at: None,
        },
    )
    .await;
    let (status, headers, validation) = validate(&server, &vault_id, &credential_id).await;
    assert_eq!(status, StatusCode::OK, "{validation}");
    assert_eq!(
        headers
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    assert_eq!(validation["type"], "vault_credential_validation");
    assert_eq!(validation["status"], "valid");
    assert_eq!(validation["has_refresh_token"], true);
    assert!(validation["mcp_probe"].is_null(), "{validation}");
    assert!(validation["refresh"].is_null(), "{validation}");
    assert!(validation["validated_at"].is_string());
    assert_eq!(oauth_state.request_count(), 0);
    assert_eq!(mcp_state.attempt_count(), 1);
    let request = &mcp_state.requests()[0];
    assert_eq!(
        request.header("authorization").as_deref(),
        Some("Bearer valid-access")
    );
    let serialized = validation.to_string();
    for secret in ["valid-access", "refresh-secret", "client-secret"] {
        assert!(!serialized.contains(secret), "validate leaked {secret}");
    }
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn validate_refreshes_on_401_persists_and_redacts() {
    let (mcp_addr, mcp_state, mcp_task) = MockMcpProbe::start(MockMcpMode::RequireBearer {
        token: "rotated-access".to_owned(),
        reject_status: 401,
        reject_body: "{\"error\":\"expired stale-access\"}".to_owned(),
    })
    .await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuthServer::start(
        vec![MockOAuthReply::json(
            200,
            json!({
                "access_token": "rotated-access",
                "refresh_token": "rotated-refresh",
                "expires_in": 3600
            }),
        )],
        false,
    )
    .await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "stale-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("initial-refresh"),
            auth_type: "client_secret_basic",
            client_secret: Some("client-secret"),
            expires_at: None,
        },
    )
    .await;
    let (status, _, validation) = validate(&server, &vault_id, &credential_id).await;
    assert_eq!(status, StatusCode::OK, "{validation}");
    assert_eq!(validation["status"], "valid", "{validation}");
    assert!(validation["mcp_probe"].is_null(), "{validation}");
    assert_eq!(validation["refresh"]["status"], "succeeded");
    assert!(validation["refresh"]["http_response"].is_null());
    assert_eq!(oauth_state.request_count(), 1);
    let request = &oauth_state.requests()[0];
    let auth_header = request.header("authorization").unwrap_or_default();
    assert!(auth_header.starts_with("Basic "), "{auth_header}");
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
    assert_eq!(form.get("scope").map(String::as_str), Some("read"));
    assert_eq!(form.get("client_secret"), None);
    let (public, secret) = stored_oauth(&server, &vault_id, &credential_id).await;
    assert_eq!(secret["access_token"], "rotated-access");
    assert_eq!(secret["refresh"]["refresh_token"], "rotated-refresh");
    assert!(public["expires_at"].is_string());
    assert_eq!(mcp_state.attempt_count(), 2);
    assert!(
        mcp_state.requests()[1].header("authorization").as_deref() == Some("Bearer rotated-access")
    );
    let serialized = validation.to_string();
    for secret in [
        "stale-access",
        "rotated-access",
        "initial-refresh",
        "rotated-refresh",
        "client-secret",
    ] {
        assert!(!serialized.contains(secret), "validate leaked {secret}");
    }
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn validate_401_without_refresh_is_invalid_no_refresh_token() {
    let (mcp_addr, _, mcp_task) = MockMcpProbe::start(MockMcpMode::RequireBearer {
        token: "expected".to_owned(),
        reject_status: 401,
        reject_body: "unauthorized stale-access".to_owned(),
    })
    .await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuthServer::start(vec![], false).await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "stale-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: None,
            auth_type: "none",
            client_secret: None,
            expires_at: None,
        },
    )
    .await;
    let (status, _, validation) = validate(&server, &vault_id, &credential_id).await;
    assert_eq!(status, StatusCode::OK, "{validation}");
    assert_eq!(validation["status"], "invalid", "{validation}");
    assert_eq!(validation["has_refresh_token"], false);
    assert_eq!(validation["refresh"]["status"], "no_refresh_token");
    assert!(validation["refresh"]["http_response"].is_null());
    assert_eq!(validation["mcp_probe"]["method"], "initialize");
    assert_eq!(validation["mcp_probe"]["http_response"]["status_code"], 401);
    assert!(
        validation["mcp_probe"]["http_response"]["body"]
            .as_str()
            .is_some_and(|body| !body.contains("stale-access") && body.contains("[redacted]")),
        "{validation}"
    );
    assert_eq!(oauth_state.request_count(), 0);
    let serialized = validation.to_string();
    assert!(!serialized.contains("stale-access"), "{serialized}");
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn validate_refresh_400_is_invalid_with_scrubbed_capture() {
    let (mcp_addr, _, mcp_task) = MockMcpProbe::start(MockMcpMode::RequireBearer {
        token: "expected".to_owned(),
        reject_status: 401,
        reject_body: "unauthorized".to_owned(),
    })
    .await;
    let echo_body = "{\"error\":\"invalid_grant\",\"echo\":\"stale-access initial-refresh client-secret client-id:client-secret\"}";
    let (oauth_addr, oauth_state, oauth_task) =
        MockOAuthServer::start(vec![MockOAuthReply::text(400, echo_body)], false).await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "stale-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("initial-refresh"),
            auth_type: "client_secret_post",
            client_secret: Some("client-secret"),
            expires_at: None,
        },
    )
    .await;
    let (status, _, validation) = validate(&server, &vault_id, &credential_id).await;
    assert_eq!(status, StatusCode::OK, "{validation}");
    assert_eq!(validation["status"], "invalid", "{validation}");
    assert_eq!(validation["refresh"]["status"], "failed");
    assert_eq!(validation["refresh"]["http_response"]["status_code"], 400);
    let captured = validation["refresh"]["http_response"]["body"]
        .as_str()
        .expect("captured body");
    assert!(captured.contains("[redacted]"), "{captured}");
    assert!(!captured.contains("stale-access"), "{captured}");
    assert!(!captured.contains("initial-refresh"), "{captured}");
    assert!(!captured.contains("client-secret"), "{captured}");
    assert_eq!(oauth_state.request_count(), 1);
    let (_, secret) = stored_oauth(&server, &vault_id, &credential_id).await;
    assert_eq!(secret["access_token"], "stale-access");
    assert_eq!(secret["refresh"]["refresh_token"], "initial-refresh");
    let serialized = validation.to_string();
    for secret in ["stale-access", "initial-refresh", "client-secret"] {
        assert!(!serialized.contains(secret), "validate leaked {secret}");
    }
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn validate_refresh_5xx_and_transport_are_unknown_connect_error() {
    let (mcp_addr, _, mcp_task) = MockMcpProbe::start(MockMcpMode::RequireBearer {
        token: "expected".to_owned(),
        reject_status: 401,
        reject_body: "unauthorized".to_owned(),
    })
    .await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuthServer::start(
        vec![MockOAuthReply::text(
            503,
            "{\"error\":\"temporarily_unavailable\"}",
        )],
        false,
    )
    .await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "stale-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("initial-refresh"),
            auth_type: "none",
            client_secret: None,
            expires_at: None,
        },
    )
    .await;
    let (status, _, validation) = validate(&server, &vault_id, &credential_id).await;
    assert_eq!(status, StatusCode::OK, "{validation}");
    assert_eq!(validation["status"], "unknown", "{validation}");
    assert_eq!(validation["refresh"]["status"], "connect_error");
    assert_eq!(validation["refresh"]["http_response"]["status_code"], 503);
    assert_eq!(oauth_state.request_count(), 1);

    let dead = unused_loopback_addr().await;
    let (vault_two, credential_two) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "stale-access",
            token_endpoint: &format!("http://{dead}/token"),
            refresh_token: Some("initial-refresh"),
            auth_type: "none",
            client_secret: None,
            expires_at: None,
        },
    )
    .await;
    let (status, _, validation) = validate(&server, &vault_two, &credential_two).await;
    assert_eq!(status, StatusCode::OK, "{validation}");
    assert_eq!(validation["status"], "unknown", "{validation}");
    assert_eq!(validation["refresh"]["status"], "connect_error");
    assert!(validation["refresh"]["http_response"].is_null());
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn validate_probe_transport_failure_is_unknown_null_probe() {
    let dead = unused_loopback_addr().await;
    let (oauth_addr, _, oauth_task) = MockOAuthServer::start(vec![], false).await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{dead}/mcp"),
            access_token: "access-secret",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("refresh-secret"),
            auth_type: "none",
            client_secret: None,
            expires_at: None,
        },
    )
    .await;
    let (status, _, validation) = validate(&server, &vault_id, &credential_id).await;
    assert_eq!(status, StatusCode::OK, "{validation}");
    assert_eq!(validation["status"], "unknown", "{validation}");
    assert_eq!(validation["mcp_probe"]["method"], "initialize");
    assert!(validation["mcp_probe"]["http_response"].is_null());
    assert!(validation["refresh"].is_null());
    oauth_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn validate_probe_5xx_429_and_redirect_are_unknown_with_capture() {
    for probe_status in [503u16, 429u16] {
        let (mcp_addr, _, mcp_task) = MockMcpProbe::start(MockMcpMode::Fixed {
            status: probe_status,
            body: format!("{{\"error\":\"status {probe_status}\",\"token\":\"access-secret\"}}"),
            location: None,
        })
        .await;
        let (oauth_addr, oauth_state, oauth_task) = MockOAuthServer::start(vec![], false).await;
        let server = setup().await;
        let (vault_id, credential_id) = create_oauth_credential(
            &server,
            OAuthSpec {
                mcp_server_url: &format!("http://{mcp_addr}/mcp"),
                access_token: "access-secret",
                token_endpoint: &format!("http://{oauth_addr}/token"),
                refresh_token: Some("refresh-secret"),
                auth_type: "none",
                client_secret: None,
                expires_at: None,
            },
        )
        .await;
        let (status, _, validation) = validate(&server, &vault_id, &credential_id).await;
        assert_eq!(status, StatusCode::OK, "{validation}");
        assert_eq!(validation["status"], "unknown", "{validation}");
        assert_eq!(
            validation["mcp_probe"]["http_response"]["status_code"],
            json!(probe_status)
        );
        assert!(validation["refresh"].is_null());
        assert_eq!(oauth_state.request_count(), 0);
        let body = validation["mcp_probe"]["http_response"]["body"]
            .as_str()
            .expect("body");
        assert!(body.contains("[redacted]"), "{body}");
        assert!(!validation.to_string().contains("access-secret"));
        oauth_task.abort();
        mcp_task.abort();
        server.stop().await;
    }

    let (redirect_addr, redirect_state, redirect_task) = MockMcpProbe::start(MockMcpMode::Fixed {
        status: 302,
        body: String::new(),
        location: Some("http://127.0.0.1:9/internal".to_owned()),
    })
    .await;
    let (oauth_addr, _, oauth_task) = MockOAuthServer::start(vec![], false).await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{redirect_addr}/mcp"),
            access_token: "access-secret",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("refresh-secret"),
            auth_type: "none",
            client_secret: None,
            expires_at: None,
        },
    )
    .await;
    let (status, _, validation) = validate(&server, &vault_id, &credential_id).await;
    assert_eq!(status, StatusCode::OK, "{validation}");
    assert_eq!(validation["status"], "unknown", "{validation}");
    assert_eq!(validation["mcp_probe"]["http_response"]["status_code"], 302);
    assert_eq!(redirect_state.attempt_count(), 1);
    oauth_task.abort();
    redirect_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn validate_truncates_captured_bodies_at_2048_chars() {
    let long_body = format!("{}TAIL-MARKER", "x".repeat(4096));
    let (mcp_addr, _, mcp_task) = MockMcpProbe::start(MockMcpMode::Fixed {
        status: 503,
        body: long_body,
        location: None,
    })
    .await;
    let (oauth_addr, _, oauth_task) = MockOAuthServer::start(vec![], false).await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "access-secret",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("refresh-secret"),
            auth_type: "none",
            client_secret: None,
            expires_at: None,
        },
    )
    .await;
    let (status, _, validation) = validate(&server, &vault_id, &credential_id).await;
    assert_eq!(status, StatusCode::OK, "{validation}");
    let capture = &validation["mcp_probe"]["http_response"];
    assert_eq!(capture["body_truncated"], true);
    let body = capture["body"].as_str().expect("body");
    assert_eq!(body.chars().count(), 2048);
    assert!(!body.contains("TAIL-MARKER"));
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn validate_wrong_type_archived_and_unknown_errors() {
    let server = setup().await;
    let (status, vault) = send(
        &server,
        "POST",
        "/v1/vaults",
        Some(json!({"display_name": "vault"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{vault}");
    let vault_id = vault["id"].as_str().expect("vault id").to_owned();
    let (status, credential) = send(
        &server,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        Some(json!({
            "auth": {
                "type": "static_bearer",
                "token": "token",
                "mcp_server_url": "https://mcp.example.com/mcp"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");
    let credential_id = credential["id"].as_str().expect("credential id").to_owned();
    let (status, _, error) = validate(&server, &vault_id, &credential_id).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    let (status, _, error) = validate(&server, &vault_id, "vcrd_unknown").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{error}");
    let (status, archived) = send(
        &server,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{credential_id}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    let (status, _, error) = validate(&server, &vault_id, &credential_id).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{error}");

    let (oauth_addr, _, oauth_task) = MockOAuthServer::start(vec![], false).await;
    let (mcp_addr, _, mcp_task) = MockMcpProbe::start(MockMcpMode::Fixed {
        status: 200,
        body: "{}".to_owned(),
        location: None,
    })
    .await;
    let (oauth_vault, oauth_credential) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "access-secret",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("refresh-secret"),
            auth_type: "none",
            client_secret: None,
            expires_at: None,
        },
    )
    .await;
    let (status, _) = send(
        &server,
        "POST",
        &format!("/v1/vaults/{oauth_vault}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, error) = validate(&server, &oauth_vault, &oauth_credential).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{error}");
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn validate_concurrent_requests_refresh_once() {
    let (mcp_addr, _, mcp_task) = MockMcpProbe::start(MockMcpMode::RequireBearer {
        token: "new-access".to_owned(),
        reject_status: 401,
        reject_body: "unauthorized".to_owned(),
    })
    .await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuthServer::start(
        vec![MockOAuthReply::json(
            200,
            json!({
                "access_token": "new-access",
                "refresh_token": "new-refresh",
                "expires_in": 3600
            }),
        )],
        true,
    )
    .await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "old-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("old-refresh"),
            auth_type: "none",
            client_secret: None,
            expires_at: None,
        },
    )
    .await;
    let router_one = server.router.clone();
    let router_two = server.router.clone();
    let key_one = server.admin_key.clone();
    let key_two = server.admin_key.clone();
    let uri = format!("/v1/vaults/{vault_id}/credentials/{credential_id}/mcp_oauth_validate");
    let uri_two = uri.clone();
    let barrier = Arc::new(tokio::sync::Barrier::new(3));
    let first_barrier = Arc::clone(&barrier);
    let first = tokio::spawn(async move {
        first_barrier.wait().await;
        common::send(&router_one, "POST", &uri, Auth::ApiKey(&key_one), None, &[]).await
    });
    let second_barrier = Arc::clone(&barrier);
    let second = tokio::spawn(async move {
        second_barrier.wait().await;
        common::send(
            &router_two,
            "POST",
            &uri_two,
            Auth::ApiKey(&key_two),
            None,
            &[],
        )
        .await
    });
    barrier.wait().await;
    wait_for_oauth_requests(&oauth_state, 1).await;
    assert_eq!(oauth_state.request_count(), 1);
    oauth_state.release();
    let (status_one, body_one) = tokio::time::timeout(Duration::from_secs(10), first)
        .await
        .expect("first validate")
        .expect("join");
    let (status_two, body_two) = tokio::time::timeout(Duration::from_secs(10), second)
        .await
        .expect("second validate")
        .expect("join");
    assert_eq!(status_one, StatusCode::OK, "{body_one}");
    assert_eq!(status_two, StatusCode::OK, "{body_two}");
    assert_eq!(body_one["status"], "valid", "{body_one}");
    assert_eq!(body_two["status"], "valid", "{body_two}");
    assert_eq!(oauth_state.request_count(), 1);
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn validate_rotation_race_conflicts_and_superseded_update_does_not_replay() {
    let (mcp_addr, _, mcp_task) = MockMcpProbe::start(MockMcpMode::RequireBearer {
        token: "server-new-access".to_owned(),
        reject_status: 401,
        reject_body: "unauthorized".to_owned(),
    })
    .await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuthServer::start(
        vec![MockOAuthReply::json(
            200,
            json!({
                "access_token": "server-new-access",
                "refresh_token": "server-new-refresh",
                "expires_in": 3600
            }),
        )],
        true,
    )
    .await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "old-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("old-refresh"),
            auth_type: "none",
            client_secret: None,
            expires_at: None,
        },
    )
    .await;
    let router = server.router.clone();
    let key = server.admin_key.clone();
    let uri = format!("/v1/vaults/{vault_id}/credentials/{credential_id}/mcp_oauth_validate");
    let task = tokio::spawn(async move {
        common::raw_send(&router, "POST", &uri, Auth::ApiKey(&key), None, &[]).await
    });
    wait_for_oauth_requests(&oauth_state, 1).await;
    let (status, conflict) = send(
        &server,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{credential_id}"),
        Some(json!({"auth": {"type": "mcp_oauth", "access_token": "manual-access"}})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    let (status, superseded) = send(
        &server,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{credential_id}"),
        Some(json!({
            "auth": {
                "type": "mcp_oauth",
                "refresh": {"refresh_token": "user-replacement-refresh"}
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{superseded}");
    oauth_state.release();
    let response = tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("validate task")
        .expect("join");
    assert_eq!(
        response.status(),
        StatusCode::CONFLICT,
        "superseded rotation must return conflict"
    );
    let (_, secret) = stored_oauth(&server, &vault_id, &credential_id).await;
    assert_eq!(
        secret["refresh"]["refresh_token"], "user-replacement-refresh",
        "in-flight rotation must not overwrite user refresh token"
    );
    assert_eq!(secret["access_token"], "old-access");
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn production_egress_blocks_loopback_before_network() {
    let (mcp_addr, mcp_state, mcp_task) = MockMcpProbe::start(MockMcpMode::Fixed {
        status: 200,
        body: "{}".to_owned(),
        location: None,
    })
    .await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuthServer::start(vec![], false).await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "access-secret",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("refresh-secret"),
            auth_type: "none",
            client_secret: None,
            expires_at: None,
        },
    )
    .await;
    let service = McpOAuthService::new(
        server.store.clone(),
        Arc::new(LocalKms::new(KMS_KEY)),
        true,
        Vec::new(),
        Duration::from_secs(2),
    );
    let probe = service
        .probe_mcp_initialize(
            &format!("http://{mcp_addr}/mcp"),
            Some("access-secret"),
            &["access-secret".to_owned()],
        )
        .await;
    assert!(probe.is_none(), "production loopback probe must be blocked");
    let outcome = service
        .refresh_credential(
            &server.workspace_id,
            &vault_id,
            &credential_id,
            Some("access-secret"),
            None,
            "test",
        )
        .await
        .expect("refresh outcome");
    assert!(
        matches!(
            outcome,
            RefreshOutcome::ConnectError {
                http_response: None
            }
        ),
        "production loopback token endpoint must be blocked: {outcome:?}"
    );
    assert_eq!(mcp_state.attempt_count(), 0);
    assert_eq!(oauth_state.request_count(), 0);
    let (_, secret) = stored_oauth(&server, &vault_id, &credential_id).await;
    assert_eq!(secret["access_token"], "access-secret");
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn validate_refresh_redirect_is_not_followed() {
    let (mcp_addr, _, mcp_task) = MockMcpProbe::start(MockMcpMode::RequireBearer {
        token: "expected".to_owned(),
        reject_status: 401,
        reject_body: "unauthorized".to_owned(),
    })
    .await;
    let (sink_addr, sink_state, sink_task) = MockMcpProbe::start(MockMcpMode::Fixed {
        status: 200,
        body: "{\"access_token\":\"leaked\"}".to_owned(),
        location: None,
    })
    .await;
    let (oauth_addr, _, oauth_task) = MockOAuthServer::start(
        vec![MockOAuthReply::redirect(
            302,
            &format!("http://{sink_addr}/token"),
        )],
        false,
    )
    .await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "old-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("old-refresh"),
            auth_type: "none",
            client_secret: None,
            expires_at: None,
        },
    )
    .await;
    let (status, _, validation) = validate(&server, &vault_id, &credential_id).await;
    assert_eq!(status, StatusCode::OK, "{validation}");
    assert_eq!(validation["status"], "unknown", "{validation}");
    assert_eq!(validation["refresh"]["status"], "connect_error");
    assert_eq!(validation["refresh"]["http_response"]["status_code"], 302);
    assert_eq!(sink_state.attempt_count(), 0);
    oauth_task.abort();
    sink_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn validate_refresh_redirect_on_mcp_probe_is_not_followed() {
    let (sink_addr, sink_state, sink_task) = MockMcpProbe::start(MockMcpMode::Fixed {
        status: 200,
        body: "{}".to_owned(),
        location: None,
    })
    .await;
    let (mcp_addr, _, mcp_task) = MockMcpProbe::start(MockMcpMode::Fixed {
        status: 302,
        body: String::new(),
        location: Some(format!("http://{sink_addr}/mcp")),
    })
    .await;
    let (oauth_addr, _, oauth_task) = MockOAuthServer::start(vec![], false).await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "access-secret",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("refresh-secret"),
            auth_type: "none",
            client_secret: None,
            expires_at: None,
        },
    )
    .await;
    let (status, _, validation) = validate(&server, &vault_id, &credential_id).await;
    assert_eq!(status, StatusCode::OK, "{validation}");
    assert_eq!(validation["status"], "unknown", "{validation}");
    assert_eq!(sink_state.attempt_count(), 0);
    assert!(!validation.to_string().contains("access-secret"));
    oauth_task.abort();
    sink_task.abort();
    mcp_task.abort();
    server.stop().await;
}

async fn start_hanging_server() -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });
    (addr, task)
}

#[tokio::test]
async fn oauth_service_times_out_probe_and_token_endpoint() {
    let (hang_addr, hang_task) = start_hanging_server().await;
    let (mcp_addr, _, mcp_task) = MockMcpProbe::start(MockMcpMode::RequireBearer {
        token: "old-access".to_owned(),
        reject_status: 401,
        reject_body: "unauthorized".to_owned(),
    })
    .await;
    let server = setup().await;
    let service = McpOAuthService::new(
        server.store.clone(),
        Arc::new(LocalKms::new(KMS_KEY)),
        false,
        Vec::new(),
        Duration::from_millis(150),
    );
    let started = std::time::Instant::now();
    let probe = service
        .probe_mcp_initialize(
            &format!("http://{hang_addr}/mcp"),
            Some("access-secret"),
            &["access-secret".to_owned()],
        )
        .await;
    assert!(probe.is_none(), "hanging probe must time out");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "probe timeout took too long"
    );

    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "old-access",
            token_endpoint: &format!("http://{hang_addr}/token"),
            refresh_token: Some("refresh-secret"),
            auth_type: "none",
            client_secret: None,
            expires_at: None,
        },
    )
    .await;
    let started = std::time::Instant::now();
    let outcome = service
        .refresh_credential(
            &server.workspace_id,
            &vault_id,
            &credential_id,
            Some("old-access"),
            None,
            "test",
        )
        .await
        .expect("refresh outcome");
    assert!(
        matches!(
            outcome,
            RefreshOutcome::ConnectError {
                http_response: None
            }
        ),
        "hanging token endpoint must time out: {outcome:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "refresh timeout took too long"
    );
    let (_, secret) = stored_oauth(&server, &vault_id, &credential_id).await;
    assert_eq!(secret["access_token"], "old-access");
    assert_eq!(secret["refresh"]["refresh_token"], "refresh-secret");
    let lease_owner: Option<String> = sqlx::query_scalar(
        "SELECT oauth_refresh_lease_owner FROM credentials WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&server.workspace_id)
    .bind(&credential_id)
    .fetch_one(server.store.pool())
    .await
    .expect("lease row");
    assert!(
        lease_owner.is_none(),
        "lease must be released after timeout"
    );
    hang_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn refresh_heartbeat_extends_lease_under_workspace_rls_context() {
    let base_url = support::db::database_url();
    let base_admin = ma_store::Store::connect(&base_url)
        .await
        .expect("base admin connect");
    let capability: (bool, bool, bool) = sqlx::query_as(
        "SELECT rolsuper, rolcreaterole, rolbypassrls FROM pg_roles WHERE rolname = current_user",
    )
    .fetch_one(base_admin.pool())
    .await
    .expect("role capability");
    if !(capability.0 || (capability.1 && capability.2)) {
        return;
    }
    let (db_name, fresh_url) =
        support::db::create_temp_database(&base_admin, "runtide_hb_rls").await;
    let role_name = format!("runtide_app_{}", uuid::Uuid::now_v7().simple());
    let role_password = format!("pw_{}", uuid::Uuid::now_v7().simple());
    let outcome: Result<(), String> = async {
        let temp_admin = ma_store::Store::connect(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        temp_admin.migrate().await.map_err(|error| error.to_string())?;
        sqlx::query(&format!(
            "CREATE ROLE \"{role_name}\" LOGIN PASSWORD '{role_password}' \
             NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS"
        ))
        .execute(temp_admin.pool())
        .await
        .map_err(|error| format!("create app role: {error}"))?;
        for statement in [
            format!("GRANT USAGE ON SCHEMA public TO \"{role_name}\""),
            format!(
                "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO \"{role_name}\""
            ),
            format!("GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO \"{role_name}\""),
            format!("GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO \"{role_name}\""),
        ] {
            sqlx::query(&statement)
                .execute(temp_admin.pool())
                .await
                .map_err(|error| format!("grant app role: {error}"))?;
        }
        temp_admin.pool().close().await;
        let mut app_url = url::Url::parse(&fresh_url).map_err(|error| error.to_string())?;
        app_url
            .set_username(&role_name)
            .map_err(|_| "set role username".to_owned())?;
        app_url
            .set_password(Some(&role_password))
            .map_err(|_| "set role password".to_owned())?;
        let app_store = ma_store::Store::connect(app_url.as_str())
            .await
            .map_err(|error| format!("connect app role: {error}"))?;
        let workspace_id = support::db::unique("ws_oauth_hb");
        let key_id = new_id(IdPrefix::ApiKey);
        app_store
            .bootstrap_workspace(&workspace_id, &key_id, &workspace_id, true)
            .await
            .map_err(|error| format!("bootstrap workspace: {error}"))?;

        let (oauth_addr, oauth_state, oauth_task) = MockOAuthServer::start(
            vec![MockOAuthReply::json(
                200,
                json!({
                    "access_token": "new-access",
                    "refresh_token": "new-refresh",
                    "expires_in": 3600
                }),
            )],
            true,
        )
        .await;
        let token_endpoint = format!("http://{oauth_addr}/token");
        let kms = Arc::new(LocalKms::new(KMS_KEY));
        let vault_id = support::db::unique("vlt_oauth_hb");
        let credential_id = support::db::unique("crd_oauth_hb");
        ma_store::rls::with_workspace_context(workspace_id.clone(), async {
            app_store
                .create_vault(&vault_id, &workspace_id, "oauth-hb", &json!({}), "test")
                .await?;
            app_store
                .create_credential(
                    &credential_id,
                    &workspace_id,
                    &vault_id,
                    Some("oauth-hb"),
                    &json!({}),
                    "mcp_oauth",
                    &json!({
                        "type": "mcp_oauth",
                        "mcp_server_url": "http://127.0.0.1:1/mcp",
                        "refresh": {
                            "token_endpoint": token_endpoint,
                            "client_id": "client-id",
                            "token_endpoint_auth": {"type": "none"}
                        }
                    }),
                    &json!({
                        "access_token": "old-access",
                        "refresh": {
                            "refresh_token": "old-refresh",
                            "token_endpoint": token_endpoint,
                            "client_id": "client-id",
                            "token_endpoint_auth": {"type": "none"}
                        }
                    }),
                    kms.as_ref(),
                    "test",
                )
                .await?;
            Ok::<(), ma_store::StoreError>(())
        })
        .await
        .map_err(|error| format!("seed credential: {error}"))?;

        let service = McpOAuthService::new(
            app_store.clone(),
            kms.clone(),
            false,
            Vec::new(),
            Duration::from_secs(2),
        )
        .with_timing(ma_server::mcp_oauth::OAuthTiming {
            lease_ttl: Duration::from_millis(400),
            heartbeat_interval: Duration::from_millis(50),
            wait_timeout: Duration::from_secs(2),
            wait_initial: Duration::from_millis(10),
            wait_max: Duration::from_millis(50),
        });
        let task_service = service.clone();
        let task_workspace = workspace_id.clone();
        let task_vault = vault_id.clone();
        let task_credential = credential_id.clone();
        let refresh_task = tokio::spawn(async move {
            let workspace = task_workspace.clone();
            ma_store::rls::with_workspace_context(
                task_workspace,
                task_service.refresh_credential(
                    &workspace,
                    &task_vault,
                    &task_credential,
                    Some("old-access"),
                    None,
                    "test",
                ),
            )
            .await
        });
        wait_for_oauth_requests(&oauth_state, 1).await;

        let read_expiry = || {
            let app_store = app_store.clone();
            let workspace_id = workspace_id.clone();
            let credential_id = credential_id.clone();
            async move {
                ma_store::rls::with_workspace_context(workspace_id.clone(), async {
                    sqlx::query_scalar::<_, Option<time::OffsetDateTime>>(
                        "SELECT oauth_refresh_lease_expires_at FROM credentials \
                         WHERE workspace_id = $1 AND id = $2",
                    )
                    .bind(&workspace_id)
                    .bind(&credential_id)
                    .fetch_one(app_store.pool())
                    .await
                })
                .await
                .ok()
                .flatten()
            }
        };
        let initial = support::wait::wait_for_value(Duration::from_secs(5), read_expiry)
            .await
            .ok_or_else(|| "lease expiry was never set".to_owned())?;
        let extended = support::wait::wait_until(Duration::from_secs(5), || async move {
            match read_expiry().await {
                Some(latest) => latest > initial,
                None => false,
            }
        })
        .await;
        if !extended {
            return Err("refresh heartbeat must extend lease under workspace RLS".to_owned());
        }
        oauth_state.release();
        let outcome = tokio::time::timeout(Duration::from_secs(10), refresh_task)
            .await
            .map_err(|_| "refresh task timed out".to_owned())?
            .map_err(|error| format!("refresh join: {error}"))?
            .map_err(|error| format!("refresh failed: {error}"))?;
        if !matches!(outcome, RefreshOutcome::Succeeded { .. }) {
            return Err(format!("unexpected refresh outcome: {outcome:?}"));
        }
        oauth_task.abort();
        Ok(())
    }
    .await;
    support::db::drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("refresh heartbeat RLS context");
}

#[tokio::test]
async fn validate_refresh_invalid_200_is_redacted_connect_error() {
    let (mcp_addr, _, mcp_task) = MockMcpProbe::start(MockMcpMode::RequireBearer {
        token: "expected".to_owned(),
        reject_status: 401,
        reject_body: "unauthorized".to_owned(),
    })
    .await;
    let (oauth_addr, oauth_state, oauth_task) = MockOAuthServer::start(
        vec![MockOAuthReply::json(
            200,
            json!({
                "token_type": "Bearer",
                "access_token": "",
                "debug": "old-access old-refresh client-secret"
            }),
        )],
        false,
    )
    .await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "old-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("old-refresh"),
            auth_type: "client_secret_post",
            client_secret: Some("client-secret"),
            expires_at: None,
        },
    )
    .await;
    let (status, _, validation) = validate(&server, &vault_id, &credential_id).await;
    assert_eq!(status, StatusCode::OK, "{validation}");
    assert_eq!(validation["status"], "unknown", "{validation}");
    assert_eq!(validation["refresh"]["status"], "connect_error");
    let capture = &validation["refresh"]["http_response"];
    assert_eq!(capture["status_code"], 200);
    assert_eq!(capture["body"], "[redacted]");
    assert_eq!(capture["body_truncated"], false);
    assert_eq!(oauth_state.request_count(), 1);
    let (_, secret) = stored_oauth(&server, &vault_id, &credential_id).await;
    assert_eq!(secret["access_token"], "old-access");
    assert_eq!(secret["refresh"]["refresh_token"], "old-refresh");
    let serialized = validation.to_string();
    for secret in ["old-access", "old-refresh", "client-secret"] {
        assert!(!serialized.contains(secret), "validate leaked {secret}");
    }
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}
#[tokio::test]
async fn validate_refresh_success_but_second_probe_rejected_is_invalid() {
    let (mcp_addr, _, mcp_task) = MockMcpProbe::start(MockMcpMode::RequireBearer {
        token: "different-token".to_owned(),
        reject_status: 403,
        reject_body: "forbidden rotated-access".to_owned(),
    })
    .await;
    let (oauth_addr, _oauth_state, oauth_task) = MockOAuthServer::start(
        vec![MockOAuthReply::json(
            200,
            json!({
                "access_token": "rotated-access",
                "refresh_token": "rotated-refresh",
                "expires_in": 3600
            }),
        )],
        false,
    )
    .await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "stale-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("initial-refresh"),
            expires_at: None,
            auth_type: "none",
            client_secret: None,
        },
    )
    .await;
    let (status, _, validation) = validate(&server, &vault_id, &credential_id).await;
    assert_eq!(status, StatusCode::OK, "{validation}");
    assert_eq!(validation["status"], "invalid", "{validation}");
    assert_eq!(validation["refresh"]["status"], "succeeded", "{validation}");
    assert_eq!(validation["mcp_probe"]["http_response"]["status_code"], 403);
    let serialized = validation.to_string();
    for secret in [
        "stale-access",
        "rotated-access",
        "initial-refresh",
        "rotated-refresh",
    ] {
        assert!(!serialized.contains(secret), "validate leaked {secret}");
    }
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn validate_probe_403_without_refresh_is_invalid_and_unknown_type_rejected() {
    let (mcp_addr, _, mcp_task) = MockMcpProbe::start(MockMcpMode::Fixed {
        status: 403,
        body: "forbidden".to_owned(),
        location: None,
    })
    .await;
    let (oauth_addr, _, oauth_task) = MockOAuthServer::start(vec![], false).await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: &format!("http://{mcp_addr}/mcp"),
            access_token: "access-secret",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: None,
            expires_at: None,
            auth_type: "none",
            client_secret: None,
        },
    )
    .await;
    let (status, _, validation) = validate(&server, &vault_id, &credential_id).await;
    assert_eq!(status, StatusCode::OK, "{validation}");
    assert_eq!(validation["status"], "invalid", "{validation}");
    assert_eq!(validation["refresh"]["status"], "no_refresh_token");
    assert!(validation["mcp_probe"].is_object());

    let (status, credential) = send(
        &server,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        Some(json!({
            "display_name": "static",
            "auth": {
                "type": "static_bearer",
                "mcp_server_url": "http://example.com/mcp",
                "token": "static-secret"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");
    let static_id = credential["id"].as_str().expect("credential id");
    let (status, body) = send(
        &server,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{static_id}/mcp_oauth_validate"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    oauth_task.abort();
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn refresh_cancellation_aborts_heartbeat_and_releases_lease() {
    let (oauth_addr, oauth_state, oauth_task) = MockOAuthServer::start(
        vec![
            MockOAuthReply::json(200, json!({ "access_token": "never-committed" })),
            MockOAuthReply::json(200, json!({ "access_token": "recovered-access" })),
        ],
        true,
    )
    .await;
    let server = setup().await;
    let (vault_id, credential_id) = create_oauth_credential(
        &server,
        OAuthSpec {
            mcp_server_url: "http://127.0.0.1:9/mcp",
            access_token: "stale-access",
            token_endpoint: &format!("http://{oauth_addr}/token"),
            refresh_token: Some("refresh-secret"),
            expires_at: Some("2020-01-01T00:00:00Z"),
            auth_type: "none",
            client_secret: None,
        },
    )
    .await;
    let service = McpOAuthService::new(
        server.store.clone(),
        Arc::new(LocalKms::new(KMS_KEY)),
        false,
        Vec::new(),
        Duration::from_secs(5),
    )
    .with_timing(ma_server::mcp_oauth::OAuthTiming {
        lease_ttl: Duration::from_millis(250),
        heartbeat_interval: Duration::from_millis(40),
        wait_timeout: Duration::from_secs(2),
        wait_initial: Duration::from_millis(10),
        wait_max: Duration::from_millis(40),
    });

    let first_service = service.clone();
    let ws = server.workspace_id.clone();
    let v_id = vault_id.clone();
    let c_id = credential_id.clone();
    let stale_expires_at = time::macros::datetime!(2020-01-01 00:00:00 UTC);
    let first_task = tokio::spawn(async move {
        first_service
            .refresh_credential(
                &ws,
                &v_id,
                &c_id,
                Some("stale-access"),
                Some(stale_expires_at),
                "test",
            )
            .await
    });
    wait_for_oauth_requests(&oauth_state, 1).await;

    // Cancel the in-flight refresh (mirrors `run_with_lease` dropping on interrupt).
    first_task.abort();
    let _ = first_task.await;

    // Without RefreshLeaseGuard, the spawned heartbeat would renew the lease
    // forever and block all subsequent refreshes. Verify the lease clears and
    // a new caller succeeds promptly.
    oauth_state.release();
    let outcome = tokio::time::timeout(
        Duration::from_secs(3),
        service.refresh_credential(
            &server.workspace_id,
            &vault_id,
            &credential_id,
            Some("stale-access"),
            Some(stale_expires_at),
            "test",
        ),
    )
    .await
    .expect("subsequent refresh must not hang behind leaked heartbeat")
    .expect("subsequent refresh ok");
    match outcome {
        RefreshOutcome::Succeeded { access_token, .. } => {
            assert_eq!(access_token, "recovered-access");
        }
        other => panic!("expected Succeeded after cancelled refresh, got {other:?}"),
    }

    oauth_task.abort();
    server.stop().await;
}
