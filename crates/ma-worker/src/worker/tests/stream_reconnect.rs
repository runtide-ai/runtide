// SPDX-License-Identifier: Apache-2.0

//! Session event stream resume contracts.
//!
//! The stream is the worker's only source of session truth: a reconnect that loses or duplicates
//! a frame either stalls a session or executes a tool twice. These tests cut the stream in
//! different ways and assert the worker reconnects carrying the last applied sequence in
//! `last-event-id`, then continues without losing or repeating work.

use std::sync::Arc;

use serde_json::json;

use crate::client::tests::mock_server::{MockServer, Reply, raw_frame};
use crate::sandbox::ToolExecution;

use super::super::sse::MAX_SSE_BUFFER_BYTES;
use super::super::tools::tool_result_event_id;
use super::fakes::FakeSandbox;
use super::harness::*;

/// Frames the worker must apply before the connection is cut.
fn first_half() -> Vec<Vec<u8>> {
    vec![status_running(1), tool_use(2, "sevt_bash", "echo hi")]
}

async fn outcome_for(replies: Vec<Reply>) -> (MockServer, String) {
    let server = MockServer::start(session_fixture(replies)).await;
    let worker = dev_worker(|_| {});
    let sandbox = Arc::new(FakeSandbox::with_execution(".", ToolExecution::ok("hi")));
    let end = drive_claimed_session(&worker, &server, sandbox.clone())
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
    let sandbox = Arc::new(FakeSandbox::with_execution(".", ToolExecution::ok("hi")));
    let end = drive_claimed_session(&worker, &server, sandbox.clone())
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
    let sandbox = Arc::new(FakeSandbox::with_execution(".", ToolExecution::ok("hi")));
    let end = drive_claimed_session(&worker, &server, sandbox.clone())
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
    let sandbox = Arc::new(FakeSandbox::with_execution(".", ToolExecution::ok("ran")));
    let end = drive_claimed_session(&worker, &server, sandbox.clone())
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
    let sandbox = Arc::new(FakeSandbox::with_execution(".", ToolExecution::ok("hi")));
    let end = drive_claimed_session(&worker, &server, sandbox.clone())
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
async fn reclaimed_claim_suppresses_replayed_unsettled_tool_calls() {
    let mut routes = session_with_history(1);
    routes.extend([
        tool_result_route(),
        stream_route(vec![Reply::Stream(vec![
            tool_use(1, "sevt_previous_claim", "echo old"),
            tool_result_frame(2, "sevt_previous_claim"),
            tool_use(3, "sevt_live", "echo new"),
            terminated(4),
        ])]),
    ]);
    let server = MockServer::start(routes).await;
    let worker = dev_worker(|_| {});
    let sandbox = Arc::new(FakeSandbox::with_execution(".", ToolExecution::ok("ran")));
    let work = work_item_with_claim_generation(2);
    let end = drive_claimed_session_with_work(&worker, &server, sandbox.clone(), &work)
        .await
        .expect("session driven");
    assert_eq!(outcome(&end), "terminated");
    assert_eq!(
        sandbox.executed(),
        vec!["bash echo new"],
        "a reclaimed claim must not re-execute open calls from the previous claim"
    );
    let posted = server.matching("POST", "/v1/sessions/session_1/events");
    assert_eq!(posted.len(), 1, "{posted:?}");
    let event = &posted[0].json()["events"][0];
    assert_eq!(event["tool_use_id"], "sevt_live");
    assert_eq!(event["id"], tool_result_event_id("sevt_live"));
}

#[tokio::test]
async fn first_claim_generation_still_executes_replayed_unsettled_tool_calls() {
    for generation in [None, Some(1)] {
        let mut routes = session_with_history(1);
        routes.extend([
            tool_result_route(),
            stream_route(vec![Reply::Stream(vec![
                tool_use(1, "sevt_history", "echo old"),
                terminated(2),
            ])]),
        ]);
        let server = MockServer::start(routes).await;
        let worker = dev_worker(|_| {});
        let sandbox = Arc::new(FakeSandbox::with_execution(".", ToolExecution::ok("ran")));
        let mut work = work_item();
        work.claim_generation = generation;
        let end = drive_claimed_session_with_work(&worker, &server, sandbox.clone(), &work)
            .await
            .expect("session driven");
        assert_eq!(outcome(&end), "terminated");
        assert_eq!(
            sandbox.executed(),
            vec!["bash echo old"],
            "generation {generation:?} must keep executing replayed calls"
        );
        let posted = server.matching("POST", "/v1/sessions/session_1/events");
        assert_eq!(posted.len(), 1, "generation {generation:?}: {posted:?}");
        assert_eq!(posted[0].json()["events"][0]["tool_use_id"], "sevt_history");
    }
}

#[tokio::test]
async fn reconnect_does_not_suppress_live_calls_of_a_reclaimed_claim() {
    let mut routes = session_with_history(1);
    routes.extend([
        tool_result_route(),
        stream_route(vec![
            Reply::Stream(vec![
                status_running(1),
                frame(
                    2,
                    "agent.tool_use",
                    &json!({
                        "type": "agent.tool_use",
                        "id": "sevt_live",
                        "name": "bash",
                        "input": {"command": "echo live"},
                        "evaluated_permission": "ask",
                    }),
                ),
            ]),
            Reply::Stream(vec![
                frame(
                    3,
                    "user.tool_confirmation",
                    &json!({
                        "type": "user.tool_confirmation",
                        "tool_use_id": "sevt_live",
                        "result": "allow",
                    }),
                ),
                terminated(4),
            ]),
        ]),
    ]);
    let server = MockServer::start(routes).await;
    let worker = dev_worker(|_| {});
    let sandbox = Arc::new(FakeSandbox::with_execution(".", ToolExecution::ok("ran")));
    let work = work_item_with_claim_generation(2);
    let end = drive_claimed_session_with_work(&worker, &server, sandbox.clone(), &work)
        .await
        .expect("session driven");
    assert_eq!(outcome(&end), "terminated");
    assert_eq!(
        sandbox.executed(),
        vec!["bash echo live"],
        "a reconnect under the same claimed generation must not suppress a live call"
    );
    assert_eq!(server.count("POST", "/v1/sessions/session_1/events"), 1);
}

fn oversized_frame(seq: i64) -> Vec<u8> {
    let mut text = format!("event: user.tool_result\nid: {seq}\ndata: ");
    text.push_str(&"x".repeat(MAX_SSE_BUFFER_BYTES + 128));
    text.push_str("\n\n");
    raw_frame(&text)
}

#[tokio::test]
async fn oversized_durable_frame_is_skipped_and_replay_continues() {
    let (server, end) = outcome_for(vec![
        Reply::Stream(vec![status_running(1), oversized_frame(2)]),
        Reply::Stream(vec![tool_use(3, "sevt_bash", "echo hi"), terminated(4)]),
    ])
    .await;
    assert_eq!(end, "terminated");
    assert_eq!(
        stream_cursors(&server),
        vec!["0", "2"],
        "the reconnect must resume after the oversized frame id"
    );
    assert_eq!(
        server.count("POST", "/v1/sessions/session_1/events"),
        1,
        "events after the skipped frame must still execute"
    );
}

#[tokio::test]
async fn malformed_json_frame_with_numeric_id_is_skipped() {
    let malformed = raw_frame("event: agent.tool_use\nid: 2\ndata: {not-json}\n\n");
    let (server, end) = outcome_for(vec![
        Reply::Stream(vec![status_running(1), malformed]),
        Reply::Stream(vec![terminated(3)]),
    ])
    .await;
    assert_eq!(end, "terminated");
    assert_eq!(
        stream_cursors(&server),
        vec!["0", "2"],
        "a durable malformed frame with numeric id must not pin the cursor"
    );
}

#[tokio::test]
async fn repeated_no_progress_stream_failures_stop_work_instead_of_looping() {
    let error_frames = || Reply::Stream(vec![raw_frame("event: error\ndata: {}\n\n")]);
    let server = MockServer::start(session_fixture(vec![
        error_frames(),
        error_frames(),
        error_frames(),
        error_frames(),
    ]))
    .await;
    let worker = dev_worker(|_| {});
    let sandbox = Arc::new(FakeSandbox::with_execution(".", ToolExecution::ok("hi")));
    let error = drive_claimed_session(&worker, &server, sandbox)
        .await
        .expect_err("repeated no-progress reconnects must fail the attachment");
    assert!(
        error.to_string().contains("no progress"),
        "unexpected error: {error}"
    );
    assert_eq!(
        server.count("GET", "*/events/stream"),
        3,
        "the pump must escalate after bounded no-progress reconnects"
    );
    assert!(
        stream_cursors(&server).iter().all(|cursor| cursor == "0"),
        "no-progress reconnects must not advance the cursor"
    );
}
