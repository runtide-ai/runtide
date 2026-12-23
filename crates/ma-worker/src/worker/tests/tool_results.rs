// SPDX-License-Identifier: Apache-2.0

//! Tool-result posting semantics: transient failures retry with a stable idempotency identity,
//! permanent rejections stop the work item, and a stop signal never leaves a result half posted.

use std::time::Duration;

use tokio::sync::watch;

use crate::client::WorkerClient;
use crate::client::tests::mock_server::{MockServer, Reply, WAIT_TIMEOUT, route};
use crate::sandbox::ToolExecution;
use serde_json::json;

use super::super::results::{ToolDrive, post_result_with_retry};
use super::super::tools::{ToolUseCall, tool_result_event_id};
use super::harness::*;

fn bash_call(id: &str, session_thread_id: Option<&str>) -> ToolUseCall {
    ToolUseCall {
        id: id.to_owned(),
        name: "bash".to_owned(),
        input: json!({"command": "echo hi"}),
        evaluated_permission: Some("allow".to_owned()),
        session_thread_id: session_thread_id.map(str::to_owned),
    }
}

fn execution() -> ToolExecution {
    ToolExecution::ok("hi\n")
}

async fn tool_result_server(replies: Vec<Reply>) -> MockServer {
    MockServer::start(vec![route(
        "POST",
        "/v1/sessions/session_1/events",
        replies,
    )])
    .await
}

/// Drives one `post_result_with_retry` call and, when `stop_after_request` is set, stops the
/// work item as soon as that many tool-result posts have reached the control plane.
async fn post_with_retry(server: &MockServer, stop_after_request: Option<usize>) -> ToolDrive {
    let worker = dev_worker(|_| {});
    let client = WorkerClient::new(&server.base_url).expect("client");
    let work = work_item();
    let execution = execution();
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let posted = async {
        let Some(wanted) = stop_after_request else {
            return;
        };
        server
            .await_request_count("POST", "/v1/sessions/session_1/events", wanted)
            .await;
        let _ = stop_tx.send(true);
    };
    let call = bash_call("sevt_bash", None);
    let posting = post_result_with_retry(
        worker.config.max_output_bytes,
        &client,
        &work,
        &call,
        &execution,
        &mut stop_rx,
    );
    tokio::time::timeout(WAIT_TIMEOUT, async { tokio::join!(posting, posted).0 })
        .await
        .expect("retry loop returns")
}

#[tokio::test]
async fn transient_rejection_is_retried_with_the_same_event_id() {
    let server = tool_result_server(vec![
        Reply::envelope(429, "rate_limit_error", "slow down"),
        Reply::json(200, json!({"data": []})),
    ])
    .await;
    let drive = post_with_retry(&server, None).await;
    assert!(matches!(drive, ToolDrive::Continue));
    let posted = server.matching("POST", "/v1/sessions/session_1/events");
    assert_eq!(posted.len(), 2, "a rate limit must be retried: {posted:?}");
    let first = posted[0].json();
    let second = posted[1].json();
    let expected_id = tool_result_event_id("sevt_bash");
    assert_eq!(first["events"][0]["id"], expected_id);
    assert_eq!(
        second["events"][0]["id"], expected_id,
        "retries must reuse the deterministic event id so the server deduplicates"
    );
    assert_eq!(first["events"][0]["type"], "user.tool_result");
    assert_eq!(first["events"][0]["tool_use_id"], "sevt_bash");
    assert_eq!(first["events"][0]["content"][0]["text"], "hi\n");
    assert_eq!(first["events"][0]["is_error"], false);
    for request in &posted {
        assert_eq!(
            request.header("authorization"),
            Some("Bearer st_claim_token"),
            "tool results are posted with the claim-bound session token"
        );
    }
}

#[tokio::test]
async fn repeated_server_failures_keep_retrying_until_accepted() {
    let server = tool_result_server(vec![
        Reply::envelope(500, "api_error", "boom"),
        Reply::envelope(503, "overloaded_error", "Overloaded"),
        Reply::json(200, json!({"data": []})),
    ])
    .await;
    let drive = post_with_retry(&server, None).await;
    assert!(matches!(drive, ToolDrive::Continue));
    assert_eq!(
        server.count("POST", "/v1/sessions/session_1/events"),
        3,
        "5xx is retryable until it succeeds"
    );
}

#[tokio::test]
async fn permanently_rejected_tool_result_stops_the_work_item() {
    for status in [409u16, 422] {
        let server = tool_result_server(vec![Reply::envelope(
            status,
            "invalid_request_error",
            "event already exists",
        )])
        .await;
        let worker = dev_worker(|_| {});
        let client = WorkerClient::new(&server.base_url).expect("client");
        let work = work_item();
        let (_stop_tx, mut stop_rx) = watch::channel(false);
        let execution = execution();
        let call = bash_call("sevt_bash", None);
        let drive = post_result_with_retry(
            worker.config.max_output_bytes,
            &client,
            &work,
            &call,
            &execution,
            &mut stop_rx,
        )
        .await;
        assert!(
            matches!(drive, ToolDrive::Fatal),
            "status {status} must stop the work item"
        );
        assert_eq!(
            server.count("POST", "/v1/sessions/session_1/events"),
            1,
            "a permanent rejection must not be retried"
        );
    }
}

#[tokio::test]
async fn stopping_before_a_result_post_flushes_once_best_effort() {
    for reply in [
        Reply::json(200, json!({"data": []})),
        Reply::envelope(412, "precondition_failed_error", "stale claim"),
    ] {
        let server = tool_result_server(vec![reply]).await;
        let worker = dev_worker(|_| {});
        let client = WorkerClient::new(&server.base_url).expect("client");
        let work = work_item();
        let (_stop_tx, mut stop_rx) = watch::channel(true);
        let call = bash_call("sevt_bash", None);
        let drive = post_result_with_retry(
            worker.config.max_output_bytes,
            &client,
            &work,
            &call,
            &execution(),
            &mut stop_rx,
        )
        .await;
        assert!(
            matches!(drive, ToolDrive::Continue),
            "a stopped claim must not report a fatal rejection"
        );
        let posted = server.matching("POST", "/v1/sessions/session_1/events");
        assert_eq!(
            posted.len(),
            1,
            "stop must trigger exactly one flush attempt"
        );
        let event = &posted[0].json()["events"][0];
        assert_eq!(event["id"], tool_result_event_id("sevt_bash"));
        assert_eq!(event["tool_use_id"], "sevt_bash");
        assert_eq!(event["content"][0]["text"], "hi\n");
        assert_eq!(event["is_error"], false);
    }
}

#[tokio::test]
async fn stopping_while_result_post_is_in_flight_waits_for_a_bounded_flush() {
    for reply in [
        Reply::Delayed(
            Duration::from_millis(200),
            Box::new(Reply::json(200, json!({"data": []}))),
        ),
        Reply::Delayed(
            Duration::from_millis(200),
            Box::new(Reply::envelope(
                412,
                "precondition_failed_error",
                "stale claim",
            )),
        ),
    ] {
        let server = tool_result_server(vec![reply]).await;
        let drive = post_with_retry(&server, Some(1)).await;
        assert!(matches!(drive, ToolDrive::Continue));
        assert_eq!(
            server.count("POST", "/v1/sessions/session_1/events"),
            1,
            "an in-flight flush must not start a retry loop after stop"
        );
    }
}

#[tokio::test]
async fn stopping_while_result_post_hangs_returns_after_the_bounded_flush_timeout() {
    let server = tool_result_server(vec![Reply::Hang]).await;
    let drive = post_with_retry(&server, Some(1)).await;
    assert!(matches!(drive, ToolDrive::Continue));
    assert_eq!(server.count("POST", "/v1/sessions/session_1/events"), 1);
}

#[tokio::test]
async fn failed_tool_output_is_posted_as_an_error_result() {
    // An errored execution is still a result the model must see; only the transport is retried.
    let server = tool_result_server(vec![Reply::json(200, json!({"data": []}))]).await;
    let worker = dev_worker(|_| {});
    let client = WorkerClient::new(&server.base_url).expect("client");
    let work = work_item();
    let (_stop_tx, mut stop_rx) = watch::channel(false);
    let failed = ToolExecution::error("exit code 7");
    let call = bash_call("sevt_bash", None);
    post_result_with_retry(
        worker.config.max_output_bytes,
        &client,
        &work,
        &call,
        &failed,
        &mut stop_rx,
    )
    .await;
    let posted = server.matching("POST", "/v1/sessions/session_1/events");
    assert_eq!(posted.len(), 1);
    assert_eq!(posted[0].json()["events"][0]["is_error"], true);
    assert!(
        posted[0].json()["events"][0]
            .get("session_thread_id")
            .is_none()
    );
    assert_eq!(
        posted[0].json()["events"][0]["content"][0]["text"],
        "exit code 7"
    );
}

#[tokio::test]
async fn child_tool_result_echoes_session_thread_id() {
    let server = tool_result_server(vec![Reply::json(200, json!({"data": []}))]).await;
    let worker = dev_worker(|_| {});
    let client = WorkerClient::new(&server.base_url).expect("client");
    let work = work_item();
    let (_stop_tx, mut stop_rx) = watch::channel(false);
    let call = bash_call("sevt_child_bash", Some("sthr_child_1"));
    post_result_with_retry(
        worker.config.max_output_bytes,
        &client,
        &work,
        &call,
        &execution(),
        &mut stop_rx,
    )
    .await;
    let posted = server.matching("POST", "/v1/sessions/session_1/events");
    assert_eq!(posted.len(), 1);
    assert_eq!(
        posted[0].json()["events"][0]["session_thread_id"],
        "sthr_child_1"
    );
    assert_eq!(
        posted[0].json()["events"][0]["tool_use_id"],
        "sevt_child_bash"
    );
}
