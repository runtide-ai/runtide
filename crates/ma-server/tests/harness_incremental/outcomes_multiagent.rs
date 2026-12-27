// SPDX-License-Identifier: Apache-2.0

//! Multiagent outcome evaluation: coordinator/child execution and primary-visible evidence.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use ma_harness::model::ModelEventStream as EventStream;
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_server::harness::HarnessRuntime;
use serde_json::{Value, json};

use super::multiagent::{create_named_agent, drain_runs};
use super::outcomes::{
    assert_span_schemas, create_outcome_session, define_outcome_event, events_of_type, get_session,
    judge_reply,
};
use super::*;
use super::{ScriptedReply, reply_stream, setup};

struct OutcomeMultiRoute {
    coordinator: Mutex<VecDeque<ScriptedReply>>,
    child: Mutex<VecDeque<ScriptedReply>>,
    judge: Mutex<VecDeque<ScriptedReply>>,
    requests: Mutex<Vec<(String, ModelRequest)>>,
}

impl OutcomeMultiRoute {
    fn new(
        coordinator: Vec<ScriptedReply>,
        child: Vec<ScriptedReply>,
        judge: Vec<ScriptedReply>,
    ) -> Arc<Self> {
        Arc::new(Self {
            coordinator: Mutex::new(coordinator.into()),
            child: Mutex::new(child.into()),
            judge: Mutex::new(judge.into()),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn judge_requests(&self) -> Vec<ModelRequest> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(system, _)| system.contains("You are an outcome evaluator."))
            .map(|(_, request)| request.clone())
            .collect()
    }
}

#[async_trait]
impl ModelProviderRoute for OutcomeMultiRoute {
    fn provider_id(&self) -> &str {
        "scripted"
    }

    fn route(&self) -> &str {
        "scripted://outcome-multi"
    }

    fn wire_model(&self) -> &str {
        "scripted-model"
    }

    async fn stream(&self, request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        let system = request.system.clone();
        self.requests
            .lock()
            .unwrap()
            .push((system.clone(), (*request).clone()));
        let reply = if system.contains("You are an outcome evaluator.") {
            self.judge.lock().unwrap().pop_front()
        } else if system == "OUTCOME_COORD" {
            self.coordinator.lock().unwrap().pop_front()
        } else if system == "OUTCOME_CHILD" {
            self.child.lock().unwrap().pop_front()
        } else {
            None
        };
        let reply = reply.ok_or_else(|| ProviderFailure {
            message: format!("no scripted reply left for system {system:?}"),
            retryable: false,
            retry_after: None,
            error_type: "model_request_failed_error".to_owned(),
            context_overflow: false,
        })?;
        reply_stream(reply)
    }
}

struct OutcomeMultiResolver(Arc<OutcomeMultiRoute>);

impl ModelRouteResolver for OutcomeMultiResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn multiagent_outcome_evaluates_primary_visible_child_evidence() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let child_id = create_named_agent(
        &router,
        &admin_key,
        "OutcomeChild",
        "OUTCOME_CHILD",
        json!([]),
        None,
    )
    .await;
    let coordinator_id = create_named_agent(
        &router,
        &admin_key,
        "OutcomeCoordinator",
        "OUTCOME_COORD",
        json!([]),
        Some(json!({
            "type": "multiagent_20261001",
            "subagents": {"type": "enabled", "predefined_agents": [child_id.clone()]},
            "workflows": {"type": "disabled"}
        })),
    )
    .await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &coordinator_id,
        &env_id,
        json!([define_outcome_event(
            "Use child research",
            json!({"type": "text", "content": "Child finding is included"}),
            Some(2),
        )]),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();

    let route = OutcomeMultiRoute::new(
        vec![
            ScriptedReply::Tool {
                name: "send_to_agent".to_owned(),
                input: json!({"agent_id": child_id, "message": "research"}),
            },
            ScriptedReply::Text("coordinator summary".to_owned()),
        ],
        vec![ScriptedReply::Text("child finding".to_owned())],
        vec![judge_reply("satisfied", "child work supports outcome")],
    );
    let runtime = HarnessRuntime::new(
        store.clone(),
        Arc::new(OutcomeMultiResolver(route.clone())),
        "outcome-multi-owner".to_owned(),
        30,
        2,
        10,
    );
    let ran = drain_runs(&runtime, &workspace_id, 10).await;
    assert!(
        ran >= 3,
        "coordinator, child, and coordinator final turns must run"
    );

    let listing = events(&router, &admin_key, &session_id).await;
    assert_span_schemas(&listing);
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "session.thread_created"),
        "coordinator must spawn a child thread: {listing:?}"
    );
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0]["result"], "satisfied");
    let start = events_of_type(&listing, "span.outcome_evaluation_start")[0];
    assert_eq!(start["outcome_id"], ends[0]["outcome_id"]);
    assert_eq!(ends[0]["outcome_evaluation_start_id"], start["id"]);

    let judge_requests = route.judge_requests();
    assert_eq!(judge_requests.len(), 1);
    let judge_prompt =
        serde_json::to_string(&judge_requests[0].messages).expect("judge messages serialize");
    assert!(judge_prompt.contains("child finding"));
    assert!(judge_prompt.contains("session.thread_"));
    assert!(judge_prompt.contains("session_thread_id"));

    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["outcome_evaluations"][0]["result"], "satisfied");
    assert_eq!(
        session["outcome_evaluations"][0]["completed_at"],
        ends[0]["processed_at"]
    );
}
