// SPDX-License-Identifier: Apache-2.0

//! Shared integration-test harness: Postgres setup, workspace bootstrap, and HTTP helpers.

#![allow(
    dead_code,
    unreachable_pub,
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, BodyDataStream};
use axum::http::{HeaderMap, Method, Request, StatusCode};
use ma_api::MANAGED_AGENTS_BETA;
use ma_api::ids::{IdPrefix, new_id};
use ma_server::session_fanout::SessionEventFanout;
use ma_server::{AppState, build_router};
use ma_store::Store;
use ma_store::blob::LocalBlobStore;
use ma_store::kms::LocalKms;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use tower::ServiceExt;

pub const KMS_KEY: &str = "integration-test-master-key";

/// Interpreter location used when `PATH` carries no `python3`.
const FALLBACK_PYTHON: &str = "/usr/bin/python3";

/// Absolute path of the `python3` interpreter that runs test stdio mocks: the first `python3`
/// executable on `PATH`, otherwise [`FALLBACK_PYTHON`].
///
/// # Panics
/// When neither location holds an interpreter, leaving nothing to exercise stdio-backed tests.
pub fn python3() -> String {
    std::env::var_os("PATH")
        .iter()
        .flat_map(|entries| std::env::split_paths(entries))
        .map(|dir| dir.join("python3"))
        .chain(std::iter::once(PathBuf::from(FALLBACK_PYTHON)))
        .find(|candidate| candidate.is_absolute() && candidate.is_file())
        .unwrap_or_else(|| {
            panic!(
                "no python3 interpreter found on PATH or at {FALLBACK_PYTHON}; \
                 the ACP stdio mocks need a python 3 runtime"
            )
        })
        .display()
        .to_string()
}

/// Returns the per-workspace blob directory path under the system temp directory.
fn temp_blob_path(workspace_id: &str) -> PathBuf {
    std::env::temp_dir().join(format!("runtide-test-{workspace_id}"))
}

/// Per-test blob root that removes itself on drop so failed tests do not leak directories.
pub struct TempBlobDir {
    path: PathBuf,
}

impl TempBlobDir {
    /// Creates the per-workspace directory path under the system temp directory.
    pub fn new(workspace_id: &str) -> Self {
        Self {
            path: temp_blob_path(workspace_id),
        }
    }

    /// The directory path passed to `LocalBlobStore`.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempBlobDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Creates a human member (global user, identity mapping, active workspace
/// principal, role, and membership) for OIDC workspace-selected route tests.
pub async fn create_human_member(
    store: &Store,
    workspace_id: &str,
    issuer: &str,
    subject: &str,
    display_name: &str,
    role: &str,
) -> String {
    let resolved = store
        .resolve_oidc_identity(issuer, subject, display_name)
        .await
        .expect("resolve oidc identity");
    let issuer = ma_store::identity_global::normalize_oidc_issuer(issuer).expect("issuer");
    let subject = ma_store::identity_global::normalize_oidc_subject(subject).expect("subject");
    let principal_id = new_id(IdPrefix::Principal);
    sqlx::query(
        "INSERT INTO principals \
         (id, organization_id, workspace_id, kind, display_name, \
          identity_provider, external_subject) \
         VALUES ($1, 'org_default', $2, 'user', $3, $4, $5)",
    )
    .bind(&principal_id)
    .bind(workspace_id)
    .bind(display_name)
    .bind(&issuer)
    .bind(&subject)
    .execute(store.pool())
    .await
    .expect("insert human principal");
    sqlx::query(
        "INSERT INTO principal_roles (principal_id, workspace_id, role) \
         VALUES ($1, $2, $3)",
    )
    .bind(&principal_id)
    .bind(workspace_id)
    .bind(role)
    .execute(store.pool())
    .await
    .expect("grant human role");
    sqlx::query(
        "INSERT INTO workspace_memberships (workspace_id, user_id, principal_id) \
         VALUES ($1, $2, $3)",
    )
    .bind(workspace_id)
    .bind(&resolved.user_id)
    .bind(&principal_id)
    .execute(store.pool())
    .await
    .expect("insert human membership");
    principal_id
}

/// Returns whether a global user row exists for `user_id`.
pub async fn global_user_exists(store: &Store, user_id: &str) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM users WHERE id = $1)")
        .bind(user_id)
        .fetch_one(store.pool())
        .await
        .expect("global user lookup")
}

/// Counts mapped human principals for a verified OIDC identity.
pub async fn count_human_principals(store: &Store, issuer: &str, subject: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM principals \
         WHERE identity_provider = $1 AND external_subject = $2",
    )
    .bind(issuer)
    .bind(subject)
    .fetch_one(store.pool())
    .await
    .expect("human principal count")
}

/// Connects to `MA_DATABASE_URL` and applies migrations.
pub async fn connect_store() -> Store {
    let database_url = std::env::var("MA_DATABASE_URL")
        .expect("MA_DATABASE_URL must be set for database integration tests; set it (see .env.example) or run `make test` for unit/contract-only mode");
    let store = Store::connect(&database_url).await.expect("connect");
    store.migrate().await.expect("migrate");
    store
}

/// Options controlling a per-test workspace/bootstrap and app state.
#[derive(Clone, Copy)]
pub struct SetupOptions {
    /// Whether the bootstrapped workspace is a workspace admin (bearer admin key).
    pub workspace_admin: bool,
    pub max_body_bytes: usize,
}

impl SetupOptions {
    pub fn new(workspace_admin: bool, max_body_bytes: usize) -> Self {
        Self {
            workspace_admin,
            max_body_bytes,
        }
    }
}

impl Default for SetupOptions {
    fn default() -> Self {
        Self::new(false, 4 * 1024 * 1024)
    }
}

/// A freshly bootstrapped isolated test workspace plus its app state inputs.
pub struct TestContext {
    pub store: Store,
    pub workspace_id: String,
    pub admin_key: String,
    pub blob_dir: TempBlobDir,
    max_body_bytes: usize,
}

impl TestContext {
    pub async fn connect(options: SetupOptions) -> Self {
        let store = connect_store().await;
        Self::bootstrap(store, options).await
    }

    pub async fn connect_at(database_url: &str, options: SetupOptions) -> Self {
        let store = Store::connect(database_url).await.expect("connect");
        store.migrate().await.expect("migrate");
        Self::bootstrap(store, options).await
    }

    async fn bootstrap(store: Store, options: SetupOptions) -> Self {
        let workspace_id = new_id(IdPrefix::Workspace);
        let (workspace, issued) = store
            .bootstrap_workspace(
                &workspace_id,
                &new_id(IdPrefix::ApiKey),
                &workspace_id,
                options.workspace_admin,
            )
            .await
            .expect("bootstrap");
        let blob_dir = TempBlobDir::new(&workspace.id);
        Self {
            store,
            workspace_id: workspace.id,
            admin_key: issued.key,
            blob_dir,
            max_body_bytes: options.max_body_bytes,
        }
    }

    pub fn state(&self) -> AppState {
        self.state_with_runtime_settings(|_| {})
    }

    pub fn state_with_runtime_settings(
        &self,
        configure: impl FnOnce(&mut ma_server::runtime_settings::RuntimeSettings),
    ) -> AppState {
        let mut runtime_settings_defaults = ma_server::runtime_settings::RuntimeSettings::default();
        configure(&mut runtime_settings_defaults);
        AppState {
            store: self.store.clone(),
            blob: Arc::new(LocalBlobStore::new(self.blob_dir.path().to_path_buf())),
            kms: Arc::new(LocalKms::new(KMS_KEY)),
            max_body_bytes: self.max_body_bytes,
            request_body_timeout: std::time::Duration::from_secs(60),
            enrollment_base_url: "http://127.0.0.1:8080".to_owned(),
            session_fanout: Arc::new(SessionEventFanout::new(self.store.clone())),
            models: ma_server::default_models_client(),
            auth_limiter: Arc::new(ma_server::PreAuthLimiter::default()),
            oidc_issuer: None,
            oauth_runtime: ma_server::mcp_oauth::OAuthRuntimeConfig::default(),
            harnesses: Arc::new(ma_harness::registry::HarnessRegistry::new()),
            runtime_settings_defaults,
            isolation_guard: Arc::new(ma_runtime::isolation::IsolationGuard::default()),
            worker_launch: ma_server::config::WorkerLaunchConfig::default(),
            // Existing integration suites exercise tunnel endpoints as an opt-in extension;
            // default-off behavior is covered by the dedicated tunnels permission test.
            extensions: ma_server::config::ExtensionsConfig {
                tunnels_enabled: true,
            },
        }
    }

    pub fn state_with_worker_launch(
        &self,
        configure: impl FnOnce(&mut ma_server::config::WorkerLaunchConfig),
    ) -> AppState {
        let mut state = self.state();
        configure(&mut state.worker_launch);
        state
    }
}

/// A bootstrapped workspace with a ready-to-use router.
pub struct TestServer {
    pub router: Router,
    pub store: Store,
    pub workspace_id: String,
    pub admin_key: String,
    pub blob_dir: TempBlobDir,
}

impl TestServer {
    pub async fn connect(options: SetupOptions) -> Self {
        let context = TestContext::connect(options).await;
        let router = build_router(context.state());
        Self {
            router,
            store: context.store,
            workspace_id: context.workspace_id,
            admin_key: context.admin_key,
            blob_dir: context.blob_dir,
        }
    }
}

/// A bootstrapped workspace served over a real local TCP listener.
pub struct ServedTestServer {
    pub router: Router,
    pub store: Store,
    pub workspace_id: String,
    pub admin_key: String,
    pub base_url: String,
    pub task: JoinHandle<()>,
    pub blob_dir: TempBlobDir,
}

impl ServedTestServer {
    pub async fn connect(options: SetupOptions) -> Self {
        let server = TestServer::connect(options).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let serving = server.router.clone();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, serving).await;
        });
        Self {
            router: server.router,
            store: server.store,
            workspace_id: server.workspace_id,
            admin_key: server.admin_key,
            base_url: format!("http://{addr}"),
            task,
            blob_dir: server.blob_dir,
        }
    }

    pub async fn stop(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}

/// The request surface shared by [`TestServer`] and [`ServedTestServer`], so the
/// `srv_*` helpers accept either flavor of a booted workspace.
pub trait Served {
    fn router(&self) -> &Router;
    fn admin_key(&self) -> &str;
}

impl Served for TestServer {
    fn router(&self) -> &Router {
        &self.router
    }
    fn admin_key(&self) -> &str {
        &self.admin_key
    }
}

impl Served for ServedTestServer {
    fn router(&self) -> &Router {
        &self.router
    }
    fn admin_key(&self) -> &str {
        &self.admin_key
    }
}

#[derive(Clone, Copy)]
pub enum Auth<'a> {
    ApiKey(&'a str),
    Bearer(&'a str),
}

pub async fn raw_send(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
    extra_headers: &[(&str, &str)],
) -> axum::response::Response {
    let mut builder = Request::builder()
        .method(Method::from_bytes(method.as_bytes()).expect("method"))
        .uri(uri)
        .header("anthropic-beta", MANAGED_AGENTS_BETA)
        .header("anthropic-version", "2023-06-01");
    match auth {
        Auth::ApiKey(key) => builder = builder.header("x-api-key", key),
        Auth::Bearer(token) => {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
    }
    for (name, value) in extra_headers {
        builder = builder.header(*name, *value);
    }
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    router
        .clone()
        .oneshot(builder.body(body).expect("request"))
        .await
        .expect("response")
}

pub async fn send_with_headers(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, HeaderMap, Value) {
    let response = raw_send(router, method, uri, auth, body, headers).await;
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), 10 * 1024 * 1024)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, headers, value)
}

pub async fn send(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    let (status, _, value) = send_with_headers(router, method, uri, auth, body, headers).await;
    (status, value)
}

/// Sends with an explicit `auth` and no extra headers.
pub async fn auth_send(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    send(router, method, uri, auth, body, &[]).await
}

/// Sends with an explicit `auth` and no extra headers, returning the raw
/// response for status-line, header, or stream assertions.
pub async fn auth_raw_send(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
) -> axum::response::Response {
    raw_send(router, method, uri, auth, body, &[]).await
}

/// Sends as `Auth::ApiKey(key)` with no extra headers.
pub async fn key_send(
    router: &Router,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    send(router, method, uri, Auth::ApiKey(key), body, &[]).await
}

/// Sends as `Auth::ApiKey(key)` with extra headers.
pub async fn key_send_with_headers(
    router: &Router,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    send(router, method, uri, Auth::ApiKey(key), body, headers).await
}

/// Sends as `Auth::ApiKey(key)` with extra headers, returning the raw response
/// for status-line, header, or stream assertions.
pub async fn key_raw_send(
    router: &Router,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<Value>,
    extra_headers: &[(&str, &str)],
) -> axum::response::Response {
    raw_send(router, method, uri, Auth::ApiKey(key), body, extra_headers).await
}

/// Sends as the workspace admin key through a booted workspace's router.
pub async fn srv_send(
    server: &impl Served,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    srv_key_send(server, method, uri, server.admin_key(), body).await
}

/// Sends as the workspace admin key through a booted workspace's router with
/// extra headers.
pub async fn srv_send_with_headers(
    server: &impl Served,
    method: &str,
    uri: &str,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    send(
        server.router(),
        method,
        uri,
        Auth::ApiKey(server.admin_key()),
        body,
        headers,
    )
    .await
}

/// Sends `key` through a booted workspace's router.
pub async fn srv_key_send(
    server: &impl Served,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    send(server.router(), method, uri, Auth::ApiKey(key), body, &[]).await
}

/// Markers that must never appear in a response body: backend endpoints,
/// credentials, blob storage layout, and panic/backtrace detail.
pub const LEAK_MARKERS: &[&str] = &[
    "postgres://",
    "runtide-test-",
    "stack backtrace",
    "panicked at",
    "blob_key",
    "token_ciphertext",
    "x-api-key",
    "authorization: ",
];

/// Asserts that `body` leaks no caller secret and no internal detail.
pub fn assert_no_secret_leak(body: &Value, secrets: &[&str]) {
    let rendered = body.to_string();
    for secret in secrets {
        assert!(
            !secret.is_empty() && !rendered.contains(secret),
            "response leaked the secret {secret:?}: {rendered}"
        );
    }
    for marker in LEAK_MARKERS {
        assert!(
            !rendered.contains(marker),
            "response leaked internal detail {marker:?}: {rendered}"
        );
    }
}

/// Asserts the full error contract for one failed request: the HTTP status, the
/// envelope discriminator, `error.type`, `error.message`, that the envelope
/// carries no extra fields beyond the documented `type`/`message`/`details`, and
/// that no secret or internal detail reached the caller.
pub fn assert_error(
    status: StatusCode,
    expected_status: StatusCode,
    body: &Value,
    kind: &str,
    message_contains: &str,
) {
    assert_eq!(status, expected_status, "unexpected status for {body}");
    assert_eq!(body["type"], "error", "envelope type: {body}");
    let envelope_keys: Vec<&str> = body
        .as_object()
        .map(|object| object.keys().map(String::as_str).collect())
        .unwrap_or_default();
    assert!(
        envelope_keys == ["error", "type"] || envelope_keys == ["type", "error"],
        "envelope must carry exactly `type` and `error`: {body}"
    );
    let error = &body["error"];
    assert_eq!(error["type"], kind, "error.type: {body}");
    let message = error["message"]
        .as_str()
        .unwrap_or_else(|| panic!("error.message must be a string: {body}"));
    assert!(
        !message.is_empty() && message.contains(message_contains),
        "error.message {message:?} must contain {message_contains:?}"
    );
    let error_keys: Vec<&str> = error
        .as_object()
        .map(|object| object.keys().map(String::as_str).collect())
        .unwrap_or_default();
    for key in &error_keys {
        assert!(
            matches!(*key, "type" | "message" | "details"),
            "unexpected error field {key:?}: {body}"
        );
    }
    assert_no_secret_leak(body, &[]);
}

/// Per-frame read deadline for [`SseReader`].
pub const SSE_FRAME_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
/// Window used to prove that no further event frame arrives.
pub const SSE_ABSENCE_WINDOW: std::time::Duration = std::time::Duration::from_millis(400);

/// One decoded SSE frame carrying `data:` JSON.
#[derive(Debug)]
pub struct SseFrame {
    /// Raw frame text, so framing (event/id ordering) can be asserted too.
    pub raw: String,
    /// `event:` field, when present.
    pub event: Option<String>,
    /// `id:` field, when present.
    pub id: Option<String>,
    /// Parsed `data:` payload.
    pub data: Value,
}

/// Shared bounded-deadline SSE reader. Comment frames (`: keepalive`) and
/// empty-data frames are skipped, matching how clients treat them.
pub struct SseReader {
    stream: BodyDataStream,
    buffer: String,
    pending: Vec<u8>,
    frame_timeout: std::time::Duration,
}

impl SseReader {
    pub fn new(response: axum::response::Response, frame_timeout: std::time::Duration) -> Self {
        Self {
            stream: response.into_body().into_data_stream(),
            buffer: String::new(),
            pending: Vec::new(),
            frame_timeout,
        }
    }

    /// Raw bytes received so far, including comment frames.
    pub fn raw_so_far(&self) -> &str {
        &self.buffer
    }

    async fn fill(&mut self) -> bool {
        match self.stream.next().await {
            Some(Ok(chunk)) => {
                self.pending.extend_from_slice(&chunk);
                match std::str::from_utf8(&self.pending) {
                    Ok(text) => {
                        self.buffer.push_str(text);
                        self.pending.clear();
                    }
                    Err(error) => {
                        let valid = error.valid_up_to();
                        self.buffer.push_str(
                            std::str::from_utf8(&self.pending[..valid]).expect("valid utf8 prefix"),
                        );
                        assert!(error.error_len().is_none(), "sse chunk is not valid utf8");
                        self.pending.drain(..valid);
                    }
                }
                true
            }
            Some(Err(error)) => panic!("sse chunk failed: {error}"),
            None => false,
        }
    }

    fn take_frame(&mut self) -> Option<SseFrame> {
        let position = self.buffer.find("\n\n")?;
        let raw = self.buffer[..position].to_owned();
        self.buffer.drain(..position + 2);
        let mut event = None;
        let mut id = None;
        let mut data = String::new();
        for line in raw.lines() {
            if let Some(value) = line.strip_prefix("event: ") {
                event = Some(value.to_owned());
            } else if let Some(value) = line.strip_prefix("id: ") {
                id = Some(value.to_owned());
            } else if let Some(value) = line.strip_prefix("data: ") {
                data.push_str(value);
            }
        }
        if data.is_empty() {
            return Some(SseFrame {
                raw,
                event,
                id,
                data: Value::Null,
            });
        }
        Some(SseFrame {
            raw,
            event,
            id,
            data: serde_json::from_str(&data).expect("sse json"),
        })
    }

    async fn next_data_frame(&mut self) -> Option<SseFrame> {
        loop {
            while let Some(frame) = self.take_frame() {
                if !frame.data.is_null() {
                    return Some(frame);
                }
            }
            if !self.fill().await {
                return None;
            }
        }
    }

    /// Reads the next event frame, failing the test on deadline or close.
    pub async fn next_frame(&mut self) -> SseFrame {
        let deadline = tokio::time::Instant::now() + self.frame_timeout;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(remaining, self.next_data_frame()).await {
            Ok(Some(frame)) => frame,
            Ok(None) => panic!("sse stream closed before the next frame"),
            Err(_) => panic!(
                "timed out after {:?} waiting for an SSE frame",
                self.frame_timeout
            ),
        }
    }

    /// Fails when the SSE body does not close within `window`.
    pub async fn assert_closed(&mut self, window: std::time::Duration, context: &str) {
        match tokio::time::timeout(window, self.next_data_frame()).await {
            Ok(None) => {}
            Ok(Some(frame)) => panic!("{context}: unexpected SSE frame before close {frame:?}"),
            Err(_) => panic!("{context}: SSE stream did not close within {window:?}"),
        }
    }

    /// Fails when any event frame arrives within `window`.
    pub async fn assert_no_frame(&mut self, window: std::time::Duration, context: &str) {
        match tokio::time::timeout(window, self.next_data_frame()).await {
            Ok(Some(frame)) => panic!("{context}: unexpected SSE frame {frame:?}"),
            Ok(None) => panic!("{context}: SSE stream closed unexpectedly"),
            Err(_) => {}
        }
    }

    /// Reads frames until one satisfies `is_final`, returning everything read.
    pub async fn read_until(
        &mut self,
        window: std::time::Duration,
        is_final: impl Fn(&SseFrame) -> bool,
    ) -> Vec<SseFrame> {
        let deadline = tokio::time::Instant::now() + window;
        let mut frames = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let frame = match tokio::time::timeout(remaining, self.next_data_frame()).await {
                Ok(Some(frame)) => frame,
                Ok(None) => return frames,
                Err(_) => panic!("timed out after {window:?} waiting for the final SSE frame"),
            };
            let final_frame = is_final(&frame);
            frames.push(frame);
            if final_frame {
                return frames;
            }
        }
    }
}
