// SPDX-License-Identifier: Apache-2.0

//! Tool-result posting for active claims and bounded best-effort flush after stop.

use std::time::Duration;

use tokio::sync::watch;
use tracing::warn;

use crate::client::{WorkItem, WorkerClient, WorkerError};
use crate::sandbox::ToolExecution;

use super::tools::{ToolUseCall, normalize_tool_output, tool_result_event_id};
use super::wait_for_true;

/// Upper bound on the single best-effort result POST attempted after stop.
pub(crate) const STOPPED_RESULT_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Whether execution continues after one tool-result post attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ToolDrive {
    Continue,
    Fatal,
}

/// Posts one tool result with retries while the claim is active.
///
/// Once stop is requested the worker switches to a single bounded best-effort flush: an
/// in-flight POST gets a bounded grace period to complete, a request that has not started
/// (or is waiting in retry backoff) is sent once, and any rejection or timeout logs a warning
/// and yields `Continue`. A stopped claim never turns a rejected flush into a fatal result.
pub(crate) async fn post_result_with_retry(
    max_output_bytes: usize,
    client: &WorkerClient,
    work: &WorkItem,
    call: &ToolUseCall,
    execution: &ToolExecution,
    stop_rx: &mut watch::Receiver<bool>,
) -> ToolDrive {
    let event_id = tool_result_event_id(&call.id);
    let content = normalize_tool_output(&execution.content, max_output_bytes);
    let send = || {
        client.post_tool_result(
            work,
            &call.id,
            call.session_thread_id.as_deref(),
            &event_id,
            &content,
            execution.is_error,
        )
    };
    let mut backoff = Duration::from_millis(250);
    loop {
        if *stop_rx.borrow() {
            return await_stopped_result_post(work, &call.id, send()).await;
        }
        let post = send();
        tokio::pin!(post);
        let mut stop_wait = stop_rx.clone();
        let stopped_in_flight = tokio::select! {
            biased;
            result = &mut post => {
                match result {
                    Ok(()) => return ToolDrive::Continue,
                    Err(error) if error.is_permanent_tool_result_rejection() => {
                        warn!(work_id = %work.id, tool_use_id = %call.id, error = %error, "tool result permanently rejected; stopping work");
                        return ToolDrive::Fatal;
                    }
                    Err(error) => {
                        warn!(work_id = %work.id, tool_use_id = %call.id, error = %error, "tool result post failed; retrying");
                    }
                }
                false
            }
            () = wait_for_true(&mut stop_wait) => true,
        };
        if stopped_in_flight {
            // Let the request already on the wire land within a bounded window; do not
            // begin an unbounded retry loop for a stopped claim.
            return await_stopped_result_post(work, &call.id, post).await;
        }
        let mut stop_wait = stop_rx.clone();
        tokio::select! {
            () = wait_for_true(&mut stop_wait) => continue,
            () = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(Duration::from_secs(2));
    }
}

async fn await_stopped_result_post<F>(work: &WorkItem, tool_use_id: &str, post: F) -> ToolDrive
where
    F: Future<Output = Result<(), WorkerError>>,
{
    match tokio::time::timeout(STOPPED_RESULT_FLUSH_TIMEOUT, post).await {
        Ok(Ok(())) => ToolDrive::Continue,
        Ok(Err(error)) => {
            warn!(work_id = %work.id, tool_use_id = %tool_use_id, error = %error, "stopped tool result post was rejected; leaving the result to claim recovery");
            ToolDrive::Continue
        }
        Err(_) => {
            warn!(work_id = %work.id, tool_use_id = %tool_use_id, "stopped tool result post timed out; leaving the result to claim recovery");
            ToolDrive::Continue
        }
    }
}
