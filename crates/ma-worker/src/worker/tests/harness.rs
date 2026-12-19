// SPDX-License-Identifier: Apache-2.0

//! Shared fixtures for the worker protocol suites.
//!
//! Everything here drives the real worker against [`MockServer`], so assertions observe the same
//! request/response sequence a control plane would see. Mocked replies are isolated-dependency
//! fixtures; the recorded payload shapes live in `crates/ma-worker/tests/fixtures/work`.

use std::path::PathBuf;

use base64::Engine as _;
use serde_json::{Value, json};
use tokio::sync::watch;

pub(super) use crate::client::tests::mock_server::{
    MockServer, Reply, Route, WAIT_TIMEOUT, frame, route,
};
use crate::client::{WorkItem, WorkerClient, WorkerError};
use crate::config::{DeploymentProfile, WorkerConfig};
pub(super) use crate::worker::Worker;

use super::super::sse::SessionEnd;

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

/// Builds a worker straight from a configuration, bypassing profile validation. Lease-timing
/// tests use sub-second heartbeat intervals that the production validator rejects.
pub(super) fn raw_worker(configure: impl FnOnce(&mut WorkerConfig)) -> Worker {
    let mut config = WorkerConfig::new("http://127.0.0.1:1", "env_1", ENVIRONMENT_KEY);
    config.deployment_profile = DeploymentProfile::Development;
    config.work_root = temp_work_root("worker-suite");
    configure(&mut config);
    Worker {
        config,
        sandbox_factory: std::sync::Arc::new(crate::sandbox::LocalSandboxFactory::default()),
        claim_generations: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
    }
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
    }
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

/// `GET /v1/sessions/{id}` plus the tip-sequence probe, which yields an empty session history.
pub(super) fn session_routes(session: Value) -> Vec<Route> {
    vec![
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
    ]
}

/// Tip-sequence probe for a session that already holds `tip_seq` events.
pub(super) fn session_with_history(tip_seq: i64) -> Vec<Route> {
    let cursor = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(tip_seq.to_string());
    vec![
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
    ]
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

/// Drives one claimed session against `server` to completion.
pub(super) async fn drive_claimed_session(
    worker: &Worker,
    server: &MockServer,
    sandbox: &dyn crate::sandbox::Sandbox,
) -> Result<SessionEnd, WorkerError> {
    let client = WorkerClient::new(&server.base_url).expect("client");
    let work = work_item();
    let (stop_tx, mut stop_rx) = watch::channel(false);
    worker
        .run_claimed_session(&client, &work, sandbox, &mut stop_rx, &stop_tx)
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
