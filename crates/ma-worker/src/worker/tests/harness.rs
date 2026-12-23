// SPDX-License-Identifier: Apache-2.0

//! Shared fixtures for the worker protocol suites.
//!
//! Everything here drives the real worker attachment runtime against [`MockServer`], so
//! assertions observe the same request/response sequence a control plane would see.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use serde_json::{Value, json};

pub(super) use crate::client::tests::mock_server::{
    MockServer, Reply, Route, WAIT_TIMEOUT, frame, route,
};
use crate::client::{WorkItem, WorkerClient, WorkerError};
use crate::config::{DeploymentProfile, WorkerConfig};
use crate::sandbox::{Sandbox, SandboxError, SandboxFactory, SessionClaim};
pub(super) use crate::worker::Worker;

use super::super::attachment::{AttachmentManager, SessionEnd};

/// Session under claim in these fixtures.
pub(super) const SESSION_ID: &str = "session_1";
/// Work item under claim in these fixtures.
pub(super) const WORK_ID: &str = "work_1";
/// Claim-bound session token used as the bearer on session-scoped calls.
pub(super) const SESSION_TOKEN: &str = "st_claim_token";
/// Environment service key used on work-scoped calls.
pub(super) const ENVIRONMENT_KEY: &str = "ma_env_key";

pub(super) fn dev_worker(configure: impl FnOnce(&mut WorkerConfig)) -> Worker {
    let mut config = WorkerConfig::new("http://127.0.0.1:1", "env_1", ENVIRONMENT_KEY);
    config.deployment_profile = DeploymentProfile::Development;
    config.work_root = temp_work_root("worker-suite");
    configure(&mut config);
    Worker::new(config).expect("development worker")
}

/// Builds a worker whose own run loop targets `base_url`, i.e. the control plane under test.
pub(super) fn dev_worker_at(base_url: &str, configure: impl FnOnce(&mut WorkerConfig)) -> Worker {
    let base_url = base_url.to_owned();
    dev_worker(move |config| {
        config.base_url = base_url;
        configure(config);
    })
}

pub(super) fn temp_work_root(label: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "ma-worker-{label}-{}",
        uuid::Uuid::now_v7().simple()
    ))
}

pub(super) fn work_item() -> WorkItem {
    WorkItem {
        id: WORK_ID.to_owned(),
        session_id: SESSION_ID.to_owned(),
        session_token: SESSION_TOKEN.into(),
        claim_generation: None,
    }
}

/// Work item whose poll secret advertised a reclaimed claim generation.
pub(super) fn work_item_with_claim_generation(generation: i64) -> WorkItem {
    let mut work = work_item();
    work.claim_generation = Some(generation);
    work
}

/// Base64url work `secret` wrapper as the control plane issues it.
pub(super) fn work_secret(token: &str) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(serde_json::to_vec(&json!({"sessions_token": token})).expect("secret json"))
}

/// Poll payload for one claimed session work item.
pub(super) fn work_payload(work_id: &str, session_id: &str, token: &str) -> Value {
    json!({
        "type": "work",
        "id": work_id,
        "data": {"type": "session", "id": session_id},
        "secret": work_secret(token),
    })
}

/// Default claim ack, heartbeat, and stop routes.
pub(super) fn claim_lifecycle_routes() -> Vec<Route> {
    vec![
        route(
            "POST",
            "*/ack",
            vec![Reply::json(200, json!({"state": "starting"}))],
        ),
        route(
            "POST",
            "*/heartbeat",
            vec![Reply::json(
                200,
                json!({"state": "active", "ttl_seconds": 30, "lease_extended": true}),
            )],
        ),
        route(
            "POST",
            "*/stop",
            vec![Reply::json(200, json!({"state": "stopping"}))],
        ),
    ]
}

/// `GET /v1/sessions/{id}` plus the tip-sequence probe, which yields an empty session history.
pub(super) fn session_routes(session: Value) -> Vec<Route> {
    let mut routes = vec![
        route(
            "GET",
            "/v1/sessions/session_1",
            vec![Reply::json(200, session)],
        ),
        route(
            "GET",
            "/v1/sessions/session_1/events",
            vec![Reply::json(200, json!({"data": []}))],
        ),
    ];
    routes.extend(claim_lifecycle_routes());
    routes
}

/// Tip-sequence probe for a session that already holds `tip_seq` events.
pub(super) fn session_with_history(tip_seq: i64) -> Vec<Route> {
    let cursor = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(tip_seq.to_string());
    let mut routes = vec![
        route(
            "GET",
            "/v1/sessions/session_1",
            vec![Reply::json(200, json!({"id": SESSION_ID, "resources": []}))],
        ),
        route(
            "GET",
            "/v1/sessions/session_1/events",
            vec![Reply::json(
                200,
                json!({"data": [{"type": "session.status_running"}], "next_page": cursor}),
            )],
        ),
    ];
    routes.extend(claim_lifecycle_routes());
    routes
}

/// Route accepting posted `user.tool_result` events.
pub(super) fn tool_result_route() -> Route {
    route(
        "POST",
        "/v1/sessions/session_1/events",
        vec![Reply::json(200, json!({"data": []}))],
    )
}

/// Route for the resumable session event stream.
pub(super) fn stream_route(replies: Vec<Reply>) -> Route {
    route("GET", "*/events/stream", replies)
}

pub(super) fn empty_session() -> Value {
    json!({"id": SESSION_ID, "resources": []})
}

/// Full route set for a session that streams `stream_replies` and posts tool results.
pub(super) fn session_fixture(stream_replies: Vec<Reply>) -> Vec<Route> {
    let mut routes = session_routes(empty_session());
    routes.extend([tool_result_route(), stream_route(stream_replies)]);
    routes
}

/// Sandbox factory that always hands the attachment the supplied sandbox.
pub(super) struct FixedSandboxFactory {
    sandbox: Arc<dyn Sandbox>,
}

impl FixedSandboxFactory {
    pub(super) fn new(sandbox: Arc<dyn Sandbox>) -> Self {
        Self { sandbox }
    }
}

#[async_trait::async_trait]
impl SandboxFactory for FixedSandboxFactory {
    async fn create(&self, _root: PathBuf) -> Result<Arc<dyn Sandbox>, SandboxError> {
        Ok(Arc::clone(&self.sandbox))
    }

    async fn create_for_claim(
        &self,
        _root: PathBuf,
        _claim: &SessionClaim,
    ) -> Result<Arc<dyn Sandbox>, SandboxError> {
        Ok(Arc::clone(&self.sandbox))
    }
}

/// Drives one attachment through the real manager/actor runtime and returns its outcome.
pub(super) async fn drive_with_factory(
    worker: &Worker,
    server: &MockServer,
    work: WorkItem,
    factory: Arc<dyn SandboxFactory>,
) -> Result<SessionEnd, WorkerError> {
    drive_with_factory_config(worker, server, work, factory, false).await
}

async fn drive_with_factory_config(
    worker: &Worker,
    server: &MockServer,
    work: WorkItem,
    factory: Arc<dyn SandboxFactory>,
    preserve_workdir: bool,
) -> Result<SessionEnd, WorkerError> {
    let mut config = worker.config.clone();
    if preserve_workdir {
        config.keep_workdirs = true;
    }
    let client = WorkerClient::new(&server.base_url).expect("client");
    let manager = AttachmentManager::new(
        config,
        client,
        factory,
        Arc::clone(&worker.claim_generations),
        worker.metrics(),
        worker.max_attachments,
    );
    let reservation = manager.try_begin_poll().expect("poll capacity");
    let (_id, done) = manager.accept_claim(reservation, work).expect("claim");
    let outcome = tokio::time::timeout(WAIT_TIMEOUT, done)
        .await
        .expect("attachment did not clean up before timeout")
        .expect("attachment outcome channel");
    manager.shutdown(Duration::from_millis(500)).await;
    match outcome.error {
        Some(error) => Err(error),
        None => Ok(outcome.end),
    }
}

/// Drives one claimed session with the supplied sandbox to completion.
pub(super) async fn drive_claimed_session(
    worker: &Worker,
    server: &MockServer,
    sandbox: Arc<dyn Sandbox>,
) -> Result<SessionEnd, WorkerError> {
    let work = work_item();
    drive_claimed_session_with_work(worker, server, sandbox, &work).await
}

/// Drives one claimed session carrying `work` (including its optional claim-generation hint).
pub(super) async fn drive_claimed_session_with_work(
    worker: &Worker,
    server: &MockServer,
    sandbox: Arc<dyn Sandbox>,
    work: &WorkItem,
) -> Result<SessionEnd, WorkerError> {
    drive_with_factory_config(
        worker,
        server,
        work.clone(),
        Arc::new(FixedSandboxFactory::new(sandbox)),
        true,
    )
    .await
}

/// Names a session outcome for assertions.
pub(super) fn outcome(end: &SessionEnd) -> &'static str {
    match end {
        SessionEnd::Stopped => "stopped",
        SessionEnd::Terminated => "terminated",
        SessionEnd::Fatal => "fatal",
    }
}

pub(super) fn status_running(seq: i64) -> Vec<u8> {
    frame(
        seq,
        "session.status_running",
        &json!({"type": "session.status_running"}),
    )
}

pub(super) fn terminated(seq: i64) -> Vec<u8> {
    frame(
        seq,
        "session.status_terminated",
        &json!({"type": "session.status_terminated"}),
    )
}

/// An `agent.tool_use` frame the worker is allowed to execute immediately.
pub(super) fn tool_use(seq: i64, tool_use_id: &str, command: &str) -> Vec<u8> {
    frame(
        seq,
        "agent.tool_use",
        &json!({
            "type": "agent.tool_use",
            "id": tool_use_id,
            "name": "bash",
            "input": {"command": command},
            "evaluated_permission": "allow",
        }),
    )
}

/// A `user.tool_result` frame that settles an earlier tool call.
pub(super) fn tool_result_frame(seq: i64, tool_use_id: &str) -> Vec<u8> {
    frame(
        seq,
        "user.tool_result",
        &json!({"type": "user.tool_result", "tool_use_id": tool_use_id}),
    )
}

/// Stream-level `error` frame, as emitted when a stream is cut server-side.
pub(super) fn error_frame() -> Vec<u8> {
    frame(
        99,
        "error",
        &json!({"type": "error", "error": {"type": "overloaded_error", "message": "Overloaded"}}),
    )
}

/// Returns the `last-event-id` cursors the worker sent when opening the stream.
pub(super) fn stream_cursors(server: &MockServer) -> Vec<String> {
    server
        .matching("GET", "*/events/stream")
        .iter()
        .map(|request| {
            request
                .header("last-event-id")
                .unwrap_or("<missing>")
                .to_owned()
        })
        .collect()
}
