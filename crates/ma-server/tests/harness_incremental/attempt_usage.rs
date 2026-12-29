// SPDX-License-Identifier: Apache-2.0

//! Attempt usage retention across stream failure, timeout, interrupt, and child abort paths.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use ma_api::ids::{IdPrefix, new_id};
use ma_harness::model::ModelEventStream as EventStream;
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_server::harness::HarnessRuntime;
use ma_store::Store;
use ma_store::sessions::NewSessionEvent;
use ma_store::usage::WorkspaceLimitsUpdate;
use serde_json::{Value, json};

use super::multiagent::{create_named_agent, drain_runs};
use super::outcomes::{
    create_outcome_session, define_outcome_event, events_of_type, get_session, judge_reply,
};
use super::*;
use super::{ScriptedReply, reply_stream, setup};

fn usage(input: u64, output: u64) -> Usage {
    Usage {
        input_tokens: Some(input),
        output_tokens: Some(output),
        ..Default::default()
    }
}

async fn attempts_for(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
) -> Vec<ma_store::harness::HarnessModelAttemptRow> {
    store
        .list_harness_attempts(workspace_id, session_id)
        .await
        .expect("attempt rows")
}

async fn ledger_totals(store: &Store, workspace_id: &str) -> (i64, i64, i64) {
    let report = store
        .usage_cost_report(workspace_id, None, None)
        .await
        .expect("usage report");
    (
        report.totals.requests,
        report.totals.input_tokens,
        report.totals.output_tokens,
    )
}

fn end_events(listing: &[Value]) -> Vec<&Value> {
    listing
        .iter()
        .filter(|event| event["type"] == "span.model_request_end")
        .collect()
}

#[tokio::test]
async fn stream_error_after_step_finish_retains_failed_attempt_usage() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::StepFinishThenError {
                usage: usage(7, 3),
                message: "stream failed after usage".to_owned(),
            },
            ScriptedReply::Text("done".to_owned()),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let attempts = attempts_for(&store, &workspace_id, &session_id).await;
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    let failed = attempts
        .iter()
        .find(|attempt| attempt.state == "failed")
        .expect("failed attempt");
    assert_eq!(failed.usage["input_tokens"], 7);
    assert_eq!(failed.usage["output_tokens"], 3);
    let completed = attempts
        .iter()
        .find(|attempt| attempt.state == "completed")
        .expect("completed attempt");
    assert_eq!(completed.usage["input_tokens"], 10);
    assert_eq!(completed.usage["output_tokens"], 5);

    let listing = events(&router, &admin_key, &session_id).await;
    let ends = end_events(&listing);
    assert_eq!(ends.len(), 2, "{listing:?}");
    assert!(ends.iter().any(|end| {
        end["is_error"] == json!(true)
            && end["model_usage"]["input_tokens"] == json!(7)
            && end["model_usage"]["output_tokens"] == json!(3)
    }));
    assert!(ends.iter().any(|end| {
        end["is_error"] == json!(false)
            && end["model_usage"]["input_tokens"] == json!(10)
            && end["model_usage"]["output_tokens"] == json!(5)
    }));

    assert_eq!(ledger_totals(&store, &workspace_id).await, (2, 17, 8));
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["usage"]["input_tokens"], 17);
    assert_eq!(session["usage"]["output_tokens"], 8);
}

#[tokio::test]
async fn outcome_budget_stop_usage_snapshot_includes_final_attempt_usage() {
    let (router, store, workspace_id, admin_key) = setup().await;
    store
        .set_workspace_limits(
            &workspace_id,
            WorkspaceLimitsUpdate {
                requests_per_minute: None,
                monthly_token_budget: Some(1),
                max_active_sessions: None,
                max_active_workers: None,
            },
            "test",
        )
        .await
        .expect("limits");
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Budgeted",
            json!({"type": "text", "content": "Done"}),
            Some(3),
        )]),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::Text("done".to_owned())],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let listing = events(&router, &admin_key, &session_id).await;
    let usage_event = listing
        .iter()
        .find(|event| event["type"] == "session.usage")
        .expect("budget stop emits session.usage");
    let stored = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(usage_event["usage"]["input_tokens"], 10, "{usage_event}");
    assert_eq!(usage_event["usage"]["output_tokens"], 5, "{usage_event}");
    assert_eq!(
        usage_event["usage"], stored["usage"],
        "budget-stop snapshot must match the committed session usage"
    );
}

#[tokio::test]
async fn timeout_after_step_finish_retains_accumulated_usage() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::StepFinishThenStall { usage: usage(7, 3) }],
        None,
    );
    let runtime = HarnessRuntime::new(
        store.clone(),
        Arc::new(ScriptedResolver(route.clone())),
        "attempt-usage-owner".to_owned(),
        30,
        1,
        10,
    )
    .with_model_timeout(Duration::from_millis(50));
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let attempts = attempts_for(&store, &workspace_id, &session_id).await;
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    assert_eq!(attempts[0].state, "failed");
    assert_eq!(attempts[0].usage["input_tokens"], 7);
    assert_eq!(attempts[0].usage["output_tokens"], 3);

    let listing = events(&router, &admin_key, &session_id).await;
    let ends = end_events(&listing);
    assert_eq!(ends.len(), 1, "{listing:?}");
    assert_eq!(ends[0]["is_error"], json!(true));
    assert_eq!(ends[0]["model_usage"]["input_tokens"], 7);
    assert_eq!(ends[0]["model_usage"]["output_tokens"], 3);
    assert!(listing.iter().any(|event| {
        event["type"] == "session.error"
            && event["error"]["message"]
                .as_str()
                .is_some_and(|message| message.contains("timed out"))
    }));

    assert_eq!(ledger_totals(&store, &workspace_id).await, (1, 7, 3));
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["usage"]["input_tokens"], 7);
    assert_eq!(session["usage"]["output_tokens"], 3);
}

#[tokio::test]
async fn interrupt_after_step_finish_retains_accumulated_usage() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::StepFinishThenStall { usage: usage(7, 3) }],
        Some(0),
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let attempts = attempts_for(&store, &workspace_id, &session_id).await;
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    assert_eq!(attempts[0].state, "aborted");
    assert_eq!(attempts[0].usage["input_tokens"], 7);
    assert_eq!(attempts[0].usage["output_tokens"], 3);

    let listing = events(&router, &admin_key, &session_id).await;
    let ends = end_events(&listing);
    assert_eq!(ends.len(), 1, "{listing:?}");
    assert_eq!(ends[0]["is_error"], json!(true));
    assert_eq!(ends[0]["model_usage"]["input_tokens"], 7);
    assert_eq!(ends[0]["model_usage"]["output_tokens"], 3);
    let idle = listing
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("idle");
    assert_eq!(idle["stop_reason"], json!({"type": "end_turn"}));

    assert_eq!(ledger_totals(&store, &workspace_id).await, (1, 7, 3));
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["usage"]["input_tokens"], 7);
    assert_eq!(session["usage"]["output_tokens"], 3);
}

#[tokio::test]
async fn successful_attempt_usage_is_billed_once() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::Text("done".to_owned())],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let attempts = attempts_for(&store, &workspace_id, &session_id).await;
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    assert_eq!(attempts[0].state, "completed");
    assert_eq!(attempts[0].usage["input_tokens"], 10);
    assert_eq!(attempts[0].usage["output_tokens"], 5);
    let listing = events(&router, &admin_key, &session_id).await;
    let ends = end_events(&listing);
    assert_eq!(ends.len(), 1, "{listing:?}");
    assert_eq!(ends[0]["model_usage"]["input_tokens"], 10);
    assert_eq!(ends[0]["model_usage"]["output_tokens"], 5);
    assert_eq!(ledger_totals(&store, &workspace_id).await, (1, 10, 5));
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["usage"]["input_tokens"], 10);
    assert_eq!(session["usage"]["output_tokens"], 5);
}

struct ChildInterruptRoute {
    store: Store,
    workspace_id: String,
    session_id: String,
    coordinator: Mutex<VecDeque<ScriptedReply>>,
    child: Mutex<VecDeque<ScriptedReply>>,
}

impl ChildInterruptRoute {
    fn new(
        store: &Store,
        workspace_id: &str,
        session_id: &str,
        coordinator: Vec<ScriptedReply>,
        child: Vec<ScriptedReply>,
    ) -> Arc<Self> {
        Arc::new(Self {
            store: store.clone(),
            workspace_id: workspace_id.to_owned(),
            session_id: session_id.to_owned(),
            coordinator: Mutex::new(coordinator.into()),
            child: Mutex::new(child.into()),
        })
    }
}

#[async_trait]
impl ModelProviderRoute for ChildInterruptRoute {
    fn provider_id(&self) -> &str {
        "scripted"
    }

    fn route(&self) -> &str {
        "scripted://child-interrupt"
    }

    fn wire_model(&self) -> &str {
        "scripted-model"
    }

    async fn stream(&self, request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        let reply = if request.system == "CHILD_ABORT_COORD" {
            self.coordinator.lock().unwrap().pop_front()
        } else if request.system == "CHILD_ABORT_CHILD" {
            let id = new_id(IdPrefix::Event);
            let interrupt = NewSessionEvent {
                payload: json!({"type": "user.interrupt", "id": id}),
                id,
                event_type: "user.interrupt".to_owned(),
                thread_id: None,
                outcome: None,
            };
            self.store
                .append_events(
                    &self.workspace_id,
                    &self.session_id,
                    &[interrupt],
                    None,
                    None,
                    "test",
                )
                .await
                .map_err(|error| ProviderFailure {
                    message: format!("failed to append interrupt: {error}"),
                    retryable: false,
                    retry_after: None,
                    error_type: "model_request_failed_error".to_owned(),
                    context_overflow: false,
                })?;
            self.child.lock().unwrap().pop_front()
        } else {
            None
        };
        let reply = reply.ok_or_else(|| ProviderFailure {
            message: format!("no scripted reply left for system {:?}", request.system),
            retryable: false,
            retry_after: None,
            error_type: "model_request_failed_error".to_owned(),
            context_overflow: false,
        })?;
        reply_stream(reply)
    }
}

struct ChildInterruptResolver(Arc<ChildInterruptRoute>);

impl ModelRouteResolver for ChildInterruptResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn child_thread_abort_retains_accumulated_usage() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let child_id = create_named_agent(
        &router,
        &admin_key,
        "ChildAbort",
        "CHILD_ABORT_CHILD",
        json!([]),
        None,
    )
    .await;
    let coordinator_id = create_named_agent(
        &router,
        &admin_key,
        "ChildAbortCoordinator",
        "CHILD_ABORT_COORD",
        json!([]),
        Some(json!({
            "type": "multiagent_20261001",
            "subagents": {"type": "enabled", "predefined_agents": [child_id.clone()]},
            "workflows": {"type": "disabled"}
        })),
    )
    .await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &coordinator_id, &env_id).await;
    let route = ChildInterruptRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::Tool {
            name: "send_to_agent".to_owned(),
            input: json!({"agent_id": child_id, "message": "work"}),
        }],
        vec![ScriptedReply::StepFinishThenStall { usage: usage(7, 3) }],
    );
    let runtime = HarnessRuntime::new(
        store.clone(),
        Arc::new(ChildInterruptResolver(route)),
        "child-usage-owner".to_owned(),
        30,
        2,
        10,
    );
    assert!(drain_runs(&runtime, &workspace_id, 10).await >= 2);

    let attempts = attempts_for(&store, &workspace_id, &session_id).await;
    let aborted = attempts
        .iter()
        .find(|attempt| attempt.state == "aborted")
        .expect("aborted child attempt");
    assert_eq!(aborted.usage["input_tokens"], 7);
    assert_eq!(aborted.usage["output_tokens"], 3);
    assert_eq!(
        aborted
            .error
            .as_ref()
            .and_then(|error| error.get("message"))
            .and_then(Value::as_str),
        Some("interrupted while streaming")
    );

    let rows = store
        .load_all_session_events(&workspace_id, &session_id)
        .await
        .expect("session events");
    assert!(
        rows.iter().any(|row| {
            row.event_type == "span.model_request_end"
                && row.data["is_error"] == json!(true)
                && row.data["model_usage"]["input_tokens"] == json!(7)
                && row.data["model_usage"]["output_tokens"] == json!(3)
        }),
        "child abort must close its attempt span with the accumulated usage"
    );
    assert_eq!(ledger_totals(&store, &workspace_id).await, (2, 17, 8));
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["usage"]["input_tokens"], 17);
    assert_eq!(session["usage"]["output_tokens"], 8);
}

#[tokio::test]
async fn judge_retry_merges_failed_and_successful_attempt_usage() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Judge retry usage",
            json!({"type": "text", "content": "Done"}),
            Some(1),
        )]),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Text("agent work".to_owned()),
            ScriptedReply::StepFinishThenError {
                usage: usage(7, 3),
                message: "judge stream broke after usage".to_owned(),
            },
            judge_reply("satisfied", "recovered judge verdict"),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    assert_eq!(route.requests().len(), 3);

    let listing = events(&router, &admin_key, &session_id).await;
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 1, "{listing:?}");
    assert_eq!(ends[0]["result"], "satisfied");
    assert_eq!(ends[0]["explanation"], "recovered judge verdict");
    assert_eq!(
        ends[0]["usage"],
        json!({
            "input_tokens": 17,
            "output_tokens": 8,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        }),
        "failed judge retry usage must be summed with the successful attempt"
    );
    assert_eq!(ledger_totals(&store, &workspace_id).await, (2, 27, 13));
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["usage"]["input_tokens"], 10);
    assert_eq!(session["usage"]["output_tokens"], 5);
}
