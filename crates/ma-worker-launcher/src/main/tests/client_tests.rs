// SPDX-License-Identifier: Apache-2.0
//! Internal launcher API client tests against a scripted local HTTP server.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use ma_domain::LauncherReportEvent;
use ma_worker_launcher::client::{
    ClaimRequest, ClientError, CredentialRequest, LauncherApi, LauncherClient, ReportRequest,
    SnapshotQuery,
};
use ma_worker_launcher::credential::LauncherCredential;
use secrecy::{ExposeSecret, SecretString};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

const TOKEN: &str = "ma_lau_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: String,
}

impl RecordedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

#[derive(Debug, Clone)]
struct MockResponse {
    status: u16,
    reason: String,
    headers: Vec<(String, String)>,
    body: String,
}

impl MockResponse {
    fn ok(body: &str) -> Self {
        Self {
            status: 200,
            reason: "OK".to_owned(),
            headers: vec![
                ("Content-Type".to_owned(), "application/json".to_owned()),
                ("Cache-Control".to_owned(), "no-store".to_owned()),
            ],
            body: body.to_owned(),
        }
    }
}

#[derive(Debug)]
struct ServerState {
    responses: VecDeque<MockResponse>,
    requests: Vec<RecordedRequest>,
}

struct MockServer {
    addr: std::net::SocketAddr,
    state: Arc<Mutex<ServerState>>,
    shutdown: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl MockServer {
    async fn start(responses: Vec<MockResponse>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock");
        let addr = listener.local_addr().expect("addr");
        let state = Arc::new(Mutex::new(ServerState {
            responses: responses.into(),
            requests: Vec::new(),
        }));
        let (shutdown, rx) = watch::channel(false);
        let server_state = Arc::clone(&state);
        let task = tokio::spawn(async move {
            let mut rx = rx;
            loop {
                tokio::select! {
                    _ = rx.changed() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break; };
                        let _ = handle_stream(stream, Arc::clone(&server_state)).await;
                    }
                }
            }
        });
        Self {
            addr,
            state,
            shutdown,
            task,
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        self.state.lock().expect("server state").requests.clone()
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        let _ = self.shutdown.send(true);
        self.task.abort();
    }
}

async fn read_http_request(stream: &mut TcpStream) -> std::io::Result<Option<RecordedRequest>> {
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 1024];
    let header_end = loop {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Ok(None);
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(index) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break index;
        }
    };
    let header_text = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
    let mut lines = header_text.lines();
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_owned();
    let target = parts.next().unwrap_or_default().to_owned();
    let mut headers = Vec::new();
    let mut content_length = 0_usize;
    for line in lines {
        if let Some((key, value)) = line.split_once(':') {
            let key = key.trim().to_owned();
            let value = value.trim().to_owned();
            if key.eq_ignore_ascii_case("content-length") {
                content_length = value.parse().unwrap_or(0);
            }
            headers.push((key, value));
        }
    }
    let mut body_bytes = buffer[(header_end + 4)..].to_vec();
    while body_bytes.len() < content_length {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        body_bytes.extend_from_slice(&chunk[..read]);
    }
    body_bytes.truncate(content_length);
    Ok(Some(RecordedRequest {
        method,
        target,
        headers,
        body: String::from_utf8_lossy(&body_bytes).into_owned(),
    }))
}

async fn handle_stream(
    mut stream: TcpStream,
    state: Arc<Mutex<ServerState>>,
) -> std::io::Result<()> {
    let Some(request) = read_http_request(&mut stream).await? else {
        return Ok(());
    };
    let response = {
        let mut state = state.lock().expect("server state");
        state.requests.push(request);
        state.responses.pop_front().unwrap_or_else(|| MockResponse {
            status: 500,
            reason: "Internal Server Error".to_owned(),
            headers: vec![
                ("Content-Type".to_owned(), "application/json".to_owned()),
                ("Cache-Control".to_owned(), "no-store".to_owned()),
            ],
            body: "{\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"no mock response\"}}".to_owned(),
        })
    };
    let mut payload = format!(
        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        response.status,
        response.reason,
        response.body.len()
    );
    for (key, value) in &response.headers {
        payload.push_str(&format!("{key}: {value}\r\n"));
    }
    payload.push_str("\r\n");
    payload.push_str(&response.body);
    stream.write_all(payload.as_bytes()).await?;
    stream.shutdown().await
}

fn make_client(server: &MockServer) -> LauncherClient {
    let credential = LauncherCredential::from_plaintext(TOKEN).expect("credential");
    LauncherClient::new(&server.base_url(), credential).expect("client")
}

fn error_response(status: u16, reason: &str, kind: &str, code: Option<&str>) -> MockResponse {
    let details = code.map_or_else(String::new, |code| {
        format!(",\"details\":{{\"error_code\":\"{code}\"}}")
    });
    MockResponse {
        status,
        reason: reason.to_owned(),
        headers: vec![
            ("Content-Type".to_owned(), "application/json".to_owned()),
            ("Cache-Control".to_owned(), "no-store".to_owned()),
        ],
        body: format!(
            "{{\"type\":\"error\",\"error\":{{\"type\":\"{kind}\",\"message\":\"failure {kind}\"{details}}}}}"
        ),
    }
}

#[tokio::test]
async fn claims_request_uses_bearer_no_beta_headers_and_decodes_all_fields() {
    let body = r#"{
        "launches": [{
            "launch_request_id": "launch_abcdef123456",
            "workspace_id": "ws_test",
            "environment_id": "env_test",
            "revision": 3,
            "profile": "docker-python",
            "state": "provisioning",
            "cleanup_only": false,
            "worker_id": "ma-worker-launcher-abcdef123456",
            "provider_ref": null,
            "lease_token": "ltr_secret_lease",
            "lease_owner": "launcher-a",
            "lease_generation": 4,
            "lease_ttl_seconds": 60,
            "lease_expires_at": "2026-12-26T10:04:40Z",
            "next_attempt_at": "2026-12-26T10:05:00Z",
            "attempt_count": 1,
            "consecutive_failures": 1,
            "last_error_code": "process_exit",
            "last_error_message": "worker exited with status 1",
            "credential_active": false,
            "labels": {"runtide-launch-request-id": "launch_abcdef123456"}
        }],
        "queue_depth": 7,
        "global_active": 12,
        "global_cap": 32
    }"#;
    let server = MockServer::start(vec![MockResponse::ok(body)]).await;
    let client = make_client(&server);
    let batch = client
        .claims(ClaimRequest {
            limit: 4,
            lease_owner: "launcher-a".to_owned(),
        })
        .await
        .expect("claims");
    assert_eq!(batch.queue_depth, 7);
    assert_eq!(batch.global_active, 12);
    assert_eq!(batch.global_cap, 32);
    assert_eq!(batch.launches.len(), 1);
    let launch = &batch.launches[0];
    assert_eq!(launch.launch_request_id, "launch_abcdef123456");
    assert_eq!(launch.profile, "docker-python");
    assert_eq!(launch.state, ma_domain::WorkerLaunchState::Provisioning);
    assert_eq!(launch.lease_token.expose_secret(), "ltr_secret_lease");
    assert_eq!(launch.lease_generation, 4);
    assert_eq!(launch.lease_ttl_seconds, 60);
    assert_eq!(launch.attempt_count, 1);
    assert_eq!(launch.consecutive_failures, 1);
    assert_eq!(launch.last_error_code.as_deref(), Some("process_exit"));
    assert_eq!(
        launch.last_error_message.as_deref(),
        Some("worker exited with status 1")
    );
    assert!(launch.lease_expires_at.is_some());
    assert!(launch.next_attempt_at.is_some());
    assert!(!launch.credential_active);
    let debug = format!("{launch:?}");
    assert!(!debug.contains("ltr_secret_lease"), "{debug}");
    assert!(!format!("{batch:?}").contains("ltr_secret_lease"));

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.method, "POST");
    assert_eq!(request.target, "/internal/launcher/claims");
    let expected_auth = format!("Bearer {TOKEN}");
    assert_eq!(
        request.header("authorization"),
        Some(expected_auth.as_str())
    );
    assert_eq!(request.header("content-type"), Some("application/json"));
    assert_eq!(request.header("anthropic-beta"), None);
    assert_eq!(request.header("anthropic-version"), None);
    let body_json: serde_json::Value = serde_json::from_str(&request.body).expect("body json");
    assert_eq!(body_json["limit"], 4);
    assert_eq!(body_json["lease_owner"], "launcher-a");
}

#[tokio::test]
async fn report_and_credential_requests_map_fields_and_no_store() {
    let report_body = r#"{
        "state": "provisioning",
        "attempt_count": 2,
        "consecutive_failures": 1,
        "next_attempt_at": "2026-12-26T10:05:00Z",
        "lease_ttl_seconds": 30,
        "lease_expires_at": "2026-12-26T10:04:30Z",
        "lease_generation": 5,
        "cleanup_required": false,
        "last_error_code": "process_exit",
        "last_error_message": "exited"
    }"#;
    let credential_body = r#"{
        "launch_request_id": "launch_abcdef123456",
        "credential_id": "envkey_test",
        "environment_key": "ma_env_plaintext_secret",
        "environment_id": "env_test",
        "revoked_credential_id": "envkey_old",
        "issued_at": "2026-12-26T10:01:02Z"
    }"#;
    let server = MockServer::start(vec![
        MockResponse::ok(report_body),
        MockResponse::ok(credential_body),
    ])
    .await;
    let client = make_client(&server);
    let response = client
        .report(
            "launch_abcdef123456",
            ReportRequest {
                lease_token: SecretString::from("ltr_lease_token".to_owned()),
                event: LauncherReportEvent::WorkerFailed,
                worker_id: Some("worker-1".to_owned()),
                provider_ref: Some("ref-1".to_owned()),
                error_code: Some("process_exit".to_owned()),
                error_message: Some("exited".to_owned()),
            },
        )
        .await
        .expect("report");
    assert_eq!(response.state, ma_domain::WorkerLaunchState::Provisioning);
    assert_eq!(response.attempt_count, 2);
    assert_eq!(response.lease_ttl_seconds, 30);
    assert_eq!(response.lease_generation, 5);
    assert!(response.next_attempt_at.is_some());
    assert_eq!(response.last_error_code.as_deref(), Some("process_exit"));

    let issued = client
        .issue_credential(
            "launch_abcdef123456",
            CredentialRequest {
                lease_token: SecretString::from("ltr_lease_token".to_owned()),
                worker_id: Some("worker-1".to_owned()),
                rotate: true,
            },
        )
        .await
        .expect("credential");
    assert_eq!(
        issued.environment_key.expose_secret(),
        "ma_env_plaintext_secret"
    );
    assert_eq!(issued.revoked_credential_id.as_deref(), Some("envkey_old"));
    let debug = format!("{issued:?}");
    assert!(!debug.contains("ma_env_plaintext_secret"), "{debug}");
    assert!(!debug.contains("ltr_lease_token"), "{debug}");

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[0].target,
        "/internal/launcher/launches/launch_abcdef123456/reports"
    );
    assert_eq!(requests[0].method, "POST");
    let report_json: serde_json::Value =
        serde_json::from_str(&requests[0].body).expect("report json");
    assert_eq!(report_json["lease_token"], "ltr_lease_token");
    assert_eq!(report_json["event"], "worker_failed");
    assert_eq!(report_json["worker_id"], "worker-1");
    assert_eq!(report_json["provider_ref"], "ref-1");
    assert_eq!(report_json["error_code"], "process_exit");
    assert_eq!(
        requests[1].target,
        "/internal/launcher/launches/launch_abcdef123456/credentials"
    );
    let credential_json: serde_json::Value =
        serde_json::from_str(&requests[1].body).expect("credential json");
    assert_eq!(credential_json["lease_token"], "ltr_lease_token");
    assert_eq!(credential_json["rotate"], true);
    assert_eq!(credential_json["worker_id"], "worker-1");
}

#[tokio::test]
async fn snapshot_request_encodes_query_and_decodes_rows() {
    let body = r#"{
        "launches": [{
            "launch_request_id": "launch_abcdef123456",
            "workspace_id": "ws_test",
            "environment_id": "env_test",
            "revision": 3,
            "profile": "docker-python",
            "state": "online",
            "is_current": true,
            "desired_state": "running",
            "effective_desired_state": "running",
            "state_gate": "active",
            "cleanup_required": false,
            "blocked_by_launch_id": null,
            "worker_id": "worker-1",
            "provider_ref": "ref-1",
            "labels": {"runtide-environment-id": "env_test"},
            "next_attempt_at": null,
            "lease_expires_at": null,
            "credential_active": true,
            "presence_last_seen_at": "2026-12-26T10:02:55Z",
            "requested_at": "2026-12-26T09:57:40Z",
            "updated_at": "2026-12-26T10:05:10Z"
        }],
        "next_cursor": "opaque+token/1",
        "server_time": "2026-12-26T10:06:00Z"
    }"#;
    let server = MockServer::start(vec![MockResponse::ok(body)]).await;
    let client = make_client(&server);
    let snapshot = client
        .snapshot(SnapshotQuery {
            limit: 33,
            cursor: Some("opaque+token/1".to_owned()),
        })
        .await
        .expect("snapshot");
    assert_eq!(snapshot.next_cursor.as_deref(), Some("opaque+token/1"));
    assert_eq!(snapshot.launches.len(), 1);
    let row = &snapshot.launches[0];
    assert_eq!(row.state, ma_domain::WorkerLaunchState::Online);
    assert_eq!(row.desired_state, ma_domain::WorkerDesiredState::Running);
    assert!(row.presence_last_seen_at.is_some());
    assert_eq!(row.labels.len(), 1);
    let request = &server.requests()[0];
    assert_eq!(request.method, "GET");
    assert!(
        request.target.starts_with("/internal/launcher/snapshot?"),
        "{}",
        request.target
    );
    assert!(request.target.contains("limit=33"), "{}", request.target);
    assert!(
        request.target.contains("cursor=opaque%2Btoken%2F1"),
        "{}",
        request.target
    );
    assert_eq!(request.header("anthropic-beta"), None);
}

#[tokio::test]
async fn maps_server_error_codes_without_leaking_tokens() {
    let cases = [
        (
            401,
            "Unauthorized",
            "authentication_error",
            Some("launcher_unauthorized"),
        ),
        (409, "Conflict", "conflict_error", Some("launch_disabled")),
        (
            404,
            "Not Found",
            "not_found_error",
            Some("launch_not_found"),
        ),
        (409, "Conflict", "conflict_error", Some("launch_lease_lost")),
        (
            409,
            "Conflict",
            "conflict_error",
            Some("launch_not_claimable"),
        ),
        (
            409,
            "Conflict",
            "conflict_error",
            Some("launch_state_conflict"),
        ),
        (
            400,
            "Bad Request",
            "invalid_request_error",
            Some("launch_event_invalid"),
        ),
    ];
    for (status, reason, kind, code) in cases {
        let server = MockServer::start(vec![error_response(status, reason, kind, code)]).await;
        let client = make_client(&server);
        let error = client
            .claims(ClaimRequest {
                limit: 4,
                lease_owner: "launcher-a".to_owned(),
            })
            .await
            .expect_err("api error");
        match &error {
            ClientError::Api {
                status: actual,
                kind: actual_kind,
                code: actual_code,
                ..
            } => {
                assert_eq!(*actual, status);
                assert_eq!(actual_kind, kind);
                assert_eq!(actual_code.as_deref(), code);
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(error.error_code(), code);
        assert_eq!(error.status(), Some(status));
        assert_eq!(error.is_lease_lost(), code == Some("launch_lease_lost"));
        assert_eq!(
            error.is_not_claimable(),
            code == Some("launch_not_claimable")
        );
        assert_eq!(
            error.is_unauthorized(),
            code == Some("launcher_unauthorized")
        );
        let rendered = format!("{error} {error:?}");
        assert!(!rendered.contains(TOKEN), "{rendered}");
    }
}

#[tokio::test]
async fn rejects_missing_no_store_malformed_json_and_invalid_launch_ids() {
    let mut missing_no_store = MockResponse::ok("{}");
    missing_no_store
        .headers
        .retain(|(key, _)| !key.eq_ignore_ascii_case("cache-control"));
    let server = MockServer::start(vec![missing_no_store]).await;
    let client = make_client(&server);
    let error = client
        .snapshot(SnapshotQuery {
            limit: 10,
            cursor: None,
        })
        .await
        .expect_err("missing no-store");
    assert!(matches!(error, ClientError::InvalidResponse(_)), "{error}");
    assert!(format!("{error}").contains("no-store"), "{error}");

    let server = MockServer::start(vec![MockResponse::ok("not json")]).await;
    let client = make_client(&server);
    let error = client
        .snapshot(SnapshotQuery {
            limit: 10,
            cursor: None,
        })
        .await
        .expect_err("invalid json");
    assert!(matches!(error, ClientError::InvalidResponse(_)), "{error}");

    let server = MockServer::start(vec![]).await;
    let client = make_client(&server);
    for bad in ["../escape", "bad id", ""] {
        let error = client
            .report(
                bad,
                ReportRequest {
                    lease_token: SecretString::from("ltr_secret".to_owned()),
                    event: LauncherReportEvent::Progress,
                    worker_id: None,
                    provider_ref: None,
                    error_code: None,
                    error_message: None,
                },
            )
            .await
            .expect_err("invalid launch id");
        assert!(matches!(error, ClientError::InvalidRequest(_)), "{error}");
        assert!(!format!("{error}").contains("ltr_secret"), "{error}");
    }
    assert!(server.requests().is_empty());

    let mut missing_envelope = MockResponse::ok("{}");
    missing_envelope.status = 500;
    missing_envelope.reason = "Internal Server Error".to_owned();
    let server = MockServer::start(vec![missing_envelope]).await;
    let client = make_client(&server);
    let error = client
        .claims(ClaimRequest {
            limit: 1,
            lease_owner: "x".to_owned(),
        })
        .await
        .expect_err("unrecognized envelope");
    assert_eq!(error.error_code(), None);
    assert_eq!(error.status(), Some(500));
}
