// SPDX-License-Identifier: Apache-2.0

//! Session event stream resume contracts.
//!
//! The stream is the worker's only source of session truth: a reconnect that loses or duplicates
//! a frame either stalls a session or executes a tool twice. These tests cut the stream in
//! different ways and assert the worker reconnects carrying the last applied sequence in
//! `last-event-id`, then continues without losing or repeating work.

use tokio::sync::watch;

use crate::client::WorkerClient;
use crate::client::tests::mock_server::{MockServer, Reply, WAIT_TIMEOUT, raw_frame};
use crate::sandbox::ToolExecution;

use super::super::sse::StreamDisposition;
use super::super::tools::{SessionToolState, tool_result_event_id};
use super::fakes::FakeSandbox;
use super::harness::*;

/// Frames the worker must apply before the connection is cut.
fn first_half() -> Vec<Vec<u8>> {
    vec![status_running(1), tool_use(2, "sevt_bash", "echo hi")]
}

async fn outcome_for(replies: Vec<Reply>) -> (MockServer, String) {
    let server = MockServer::start(session_fixture(replies)).await;
    let worker = dev_worker(|_| {});
    let sandbox = FakeSandbox::with_execution(".", ToolExecution::ok("hi"));
    let end = drive_claimed_session(&worker, &server, &sandbox)
        .await
        .expect("session driven");
    let name = outcome(&end).to_owned();
    (server, name)
}

#[tokio::test]
async fn disconnect_reconnects_with_the_last_applied_event_id() {
    let (server, end) = outcome_for(vec![
        // Frames 1 and 2 are delivered, then the control plane hangs up.
        Reply::Stream(first_half()),
        Reply::Stream(vec![terminated(3)]),
    ])
    .await;
    assert_eq!(end, "terminated");
    assert_eq!(
        stream_cursors(&server),
        vec!["0", "2"],
        "the reconnect must resume after the last applied frame"
    );
    // The tool announced before the disconnect is executed and posted exactly once.
    let sandbox_check = server.count("POST", "/v1/sessions/session_1/events");
    assert_eq!(sandbox_check, 1, "tool result must survive the reconnect");
}

#[tokio::test]
async fn error_frame_reconnects_without_waiting_for_the_socket_to_close() {
    let server = MockServer::start(session_fixture(vec![
        // The stream stays open: only the `error` frame tells the worker to reconnect.
        Reply::KeepOpen(vec![
            status_running(1),
            tool_use(2, "sevt_bash", "echo hi"),
            error_frame(),
        ]),
        Reply::Stream(vec![terminated(3)]),
    ]))
    .await;
    let worker = dev_worker(|_| {});
    let sandbox = FakeSandbox::with_execution(".", ToolExecution::ok("hi"));
    let end = drive_claimed_session(&worker, &server, &sandbox)
        .await
        .expect("session driven");
    assert_eq!(outcome(&end), "terminated");
    assert_eq!(
        stream_cursors(&server),
        vec!["0", "2"],
        "an error frame must resume from the last applied event, not restart the session"
    );
    assert_eq!(sandbox.executed(), vec!["bash echo hi"]);
    assert_eq!(
        server.count("POST", "/v1/sessions/session_1/events"),
        1,
        "the pre-error tool result must be posted exactly once"
    );
}

#[tokio::test]
async fn frame_without_numeric_id_reconnects_and_is_replayed() {
    let unframed = raw_frame(
        "event: agent.tool_use\ndata: {\"type\":\"agent.tool_use\",\"id\":\"sevt_bash\",\"name\":\"bash\",\"input\":{\"command\":\"echo hi\"},\"evaluated_permission\":\"allow\"}\n\n",
    );
    let (server, end) = outcome_for(vec![
        // The frame carrying the tool call has no sequence id, so it cannot be applied.
        Reply::Stream(vec![status_running(1), unframed]),
        Reply::Stream(vec![tool_use(2, "sevt_bash", "echo hi"), terminated(3)]),
    ])
    .await;
    assert_eq!(end, "terminated");
    assert_eq!(
        stream_cursors(&server),
        vec!["0", "1"],
        "an id-less frame must not advance the cursor: the event is replayed instead of dropped"
    );
    assert_eq!(
        server.count("POST", "/v1/sessions/session_1/events"),
        1,
        "the replayed tool call must execute exactly once"
    );
}

#[tokio::test]
async fn idle_stream_times_out_and_resumes_from_the_cursor() {
    let server = MockServer::start(session_fixture(vec![
        // One frame, then silence: the worker's own idle timeout must cut the stream.
        Reply::KeepOpen(vec![status_running(1)]),
        Reply::Stream(vec![tool_use(2, "sevt_bash", "echo hi"), terminated(3)]),
    ]))
    .await;
    let worker = dev_worker(|config| config.stream_idle_timeout_seconds = 1);
    let sandbox = FakeSandbox::with_execution(".", ToolExecution::ok("hi"));
    let end = drive_claimed_session(&worker, &server, &sandbox)
        .await
        .expect("session driven");
    assert_eq!(outcome(&end), "terminated");
    assert_eq!(stream_cursors(&server), vec!["0", "1"]);
    assert_eq!(sandbox.executed(), vec!["bash echo hi"]);
}

#[tokio::test]
async fn stream_connect_failure_is_retried_from_the_same_cursor() {
    let (server, end) = outcome_for(vec![
        Reply::envelope(503, "overloaded_error", "Overloaded"),
        Reply::Stream(first_half()),
        Reply::Stream(vec![terminated(3)]),
    ])
    .await;
    assert_eq!(end, "terminated");
    assert_eq!(
        stream_cursors(&server),
        vec!["0", "0", "2"],
        "a 5xx connect must be retried, not treated as a session end"
    );
}

#[tokio::test]
async fn session_fatal_stream_status_stops_work_without_retrying() {
    let (server, end) = outcome_for(vec![Reply::envelope(
        404,
        "not_found_error",
        "session was deleted",
    )])
    .await;
    assert_eq!(end, "fatal");
    assert_eq!(
        server.count("GET", "*/events/stream"),
        1,
        "a fatal status must not be retried in a loop"
    );
}

#[tokio::test]
async fn replayed_history_never_reexecutes_settled_tools() {
    // The session already holds two events: a tool call and its result. Only the tool that
    // arrives after the tip may execute.
    let mut routes = session_with_history(2);
    routes.extend([
        tool_result_route(),
        stream_route(vec![Reply::Stream(vec![
            tool_use(1, "sevt_historical", "echo old"),
            tool_result_frame(2, "sevt_historical"),
            tool_use(3, "sevt_fresh", "echo new"),
            terminated(4),
        ])]),
    ]);
    let server = MockServer::start(routes).await;
    let worker = dev_worker(|_| {});
    let sandbox = FakeSandbox::with_execution(".", ToolExecution::ok("ran"));
    let end = drive_claimed_session(&worker, &server, &sandbox)
        .await
        .expect("session driven");
    assert_eq!(outcome(&end), "terminated");
    assert_eq!(
        sandbox.executed(),
        vec!["bash echo new"],
        "replayed history must not re-execute settled tool calls"
    );
    let posted = server.matching("POST", "/v1/sessions/session_1/events");
    assert_eq!(posted.len(), 1, "{posted:?}");
    assert_eq!(posted[0].json()["events"][0]["tool_use_id"], "sevt_fresh");
}

#[tokio::test]
async fn reannounced_tool_call_after_reconnect_executes_once() {
    let server = MockServer::start(session_fixture(vec![
        Reply::Stream(vec![tool_use(1, "sevt_bash", "echo hi")]),
        // The control plane re-announces the same call under a new sequence number.
        Reply::Stream(vec![tool_use(2, "sevt_bash", "echo hi"), terminated(3)]),
    ]))
    .await;
    let worker = dev_worker(|_| {});
    let sandbox = FakeSandbox::with_execution(".", ToolExecution::ok("hi"));
    let end = drive_claimed_session(&worker, &server, &sandbox)
        .await
        .expect("session driven");
    assert_eq!(outcome(&end), "terminated");
    assert_eq!(sandbox.executed(), vec!["bash echo hi"]);
    let posted = server.matching("POST", "/v1/sessions/session_1/events");
    assert_eq!(posted.len(), 1, "replayed tool calls stay idempotent");
    assert_eq!(
        posted[0].json()["events"][0]["id"],
        tool_result_event_id("sevt_bash")
    );
}

#[tokio::test]
async fn stopped_work_does_not_reconnect_the_stream() {
    // A stop signal while the stream is open must end consumption without opening another
    // connection, even though the control plane is still holding the connection open.
    let server = MockServer::start(session_fixture(vec![Reply::KeepOpen(vec![
        status_running(1),
    ])]))
    .await;
    let worker = dev_worker(|_| {});
    let client = WorkerClient::new(&server.base_url).expect("client");
    let work = work_item();
    let sandbox = std::sync::Arc::new(FakeSandbox::at("."));
    let response = client
        .open_event_stream(SESSION_ID, SESSION_TOKEN, 0)
        .await
        .expect("stream opens");
    server.await_request("GET", "*/events/stream").await;
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let driver = {
        let worker = worker.clone();
        let client = client.clone();
        let work = work.clone();
        let task_stop_tx = stop_tx.clone();
        tokio::spawn(async move {
            let mut state = SessionToolState::default();
            let mut hydrated = crate::resources::HydratedResources::default();
            let mut cursor = 0i64;
            let mut replay_done = true;
            worker
                .consume_stream(
                    &client,
                    &work,
                    sandbox.as_ref(),
                    response,
                    &mut state,
                    &mut cursor,
                    0,
                    &mut replay_done,
                    &mut hydrated,
                    &mut stop_rx,
                    &task_stop_tx,
                )
                .await
        })
    };
    stop_tx.send(true).expect("stop work");
    let disposition = tokio::time::timeout(WAIT_TIMEOUT, driver)
        .await
        .expect("consumer returns")
        .expect("join")
        .expect("no transport error");
    assert!(matches!(disposition, StreamDisposition::Stopped));
    assert_eq!(
        server.count("GET", "*/events/stream"),
        1,
        "a stopped work item must not reconnect"
    );
}
