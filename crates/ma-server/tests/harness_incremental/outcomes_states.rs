// SPDX-License-Identifier: Apache-2.0

//! Integration coverage for `outcome_evaluations.result` transitions through running/evaluating.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use ma_harness::model::ModelEventStream as EventStream;
use ma_harness::outcome::MAX_OUTCOME_EXPLANATION_CHARS;
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_server::harness::HarnessRuntime;
use ma_store::Store;
use serde_json::{Value, json};

use super::outcomes::{
    create_outcome_session, define_outcome_event, events_of_type, get_session, judge_reply,
};
use super::{
    ScriptedReply, ScriptedRoute, create_agent, create_environment, events, reply_stream,
    scripted_runtime, setup,
};

struct OutcomeStateRoute {
    store: Store,
    workspace_id: String,
    session_id: String,
    replies: Mutex<VecDeque<ScriptedReply>>,
    observed: Mutex<Vec<String>>,
}

impl OutcomeStateRoute {
    fn new(
        store: &Store,
        workspace_id: &str,
        session_id: &str,
        replies: Vec<ScriptedReply>,
    ) -> Arc<Self> {
        Arc::new(Self {
            store: store.clone(),
            workspace_id: workspace_id.to_owned(),
            session_id: session_id.to_owned(),
            replies: Mutex::new(replies.into()),
            observed: Mutex::new(Vec::new()),
        })
    }

    fn observed(&self) -> Vec<String> {
        self.observed.lock().unwrap().clone()
    }
}

#[async_trait]
impl ModelProviderRoute for OutcomeStateRoute {
    fn provider_id(&self) -> &str {
        "scripted"
    }

    fn route(&self) -> &str {
        "scripted://outcome-state"
    }

    fn wire_model(&self) -> &str {
        "scripted-model"
    }

    async fn stream(&self, _request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        let session = self
            .store
            .get_session(&self.workspace_id, &self.session_id)
            .await
            .map_err(|error| ProviderFailure {
                message: format!("failed to observe outcome state: {error}"),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            })?;
        let result = session
            .outcome_evaluations
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(|row| row.get("result"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        self.observed.lock().unwrap().push(result);
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .ok_or_else(|| ProviderFailure {
                message: "no scripted reply left".to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            })?;
        reply_stream(reply)
    }
}

struct OutcomeStateResolver(Arc<OutcomeStateRoute>);

impl ModelRouteResolver for OutcomeStateResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn judge_retry_budget_is_fixed_independent_of_step_attempt_setting() {
    let (router, store, workspace_id, admin_key) = setup().await;
    store
        .set_workspace_runtime_settings(
            &workspace_id,
            &json!({"harness_max_model_attempts": 1}),
            "test",
        )
        .await
        .expect("set override");
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Fixed judge retries",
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
            ScriptedReply::Text("not json".to_owned()),
            ScriptedReply::Text("not json".to_owned()),
            ScriptedReply::Text("not json".to_owned()),
            ScriptedReply::Text("not json".to_owned()),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    assert_eq!(
        route.requests().len(),
        5,
        "step override of one attempt must not narrow the judge's four attempts"
    );
    let listing = events(&router, &admin_key, &session_id).await;
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 1);
    assert!(
        ends[0]["explanation"]
            .as_str()
            .is_some_and(|text| text.starts_with("llm judge exhausted retries"))
    );
}

#[tokio::test]
async fn outcome_aggregate_tracks_running_evaluating_and_revision_states() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "State transitions",
            json!({"type": "text", "content": "Done"}),
            Some(3),
        )]),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();
    assert_eq!(session["outcome_evaluations"][0]["result"], "pending");

    let route = OutcomeStateRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Text("draft".to_owned()),
            judge_reply("needs_revision", "fix it"),
            ScriptedReply::Text("revised".to_owned()),
            judge_reply("satisfied", "all good"),
        ],
    );
    let runtime = HarnessRuntime::new(
        store.clone(),
        Arc::new(OutcomeStateResolver(route.clone())),
        "outcome-state-owner".to_owned(),
        30,
        3,
        10,
    );
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    assert_eq!(
        route.observed(),
        vec![
            "running".to_owned(),
            "evaluating".to_owned(),
            "running".to_owned(),
            "evaluating".to_owned(),
        ]
    );

    let session = get_session(&router, &admin_key, &session_id).await;
    let evaluation = &session["outcome_evaluations"][0];
    assert_eq!(evaluation["result"], "satisfied");
    assert_eq!(evaluation["iteration"], 1);
    assert!(evaluation["completed_at"].is_string());
    assert_eq!(evaluation["explanation"], "all good");
}

#[tokio::test]
async fn outcome_explanations_and_feedback_are_normalized_and_bounded() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Bounded explanation",
            json!({"type": "text", "content": "Done"}),
            Some(2),
        )]),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();

    let expected = "z".repeat(MAX_OUTCOME_EXPLANATION_CHARS);
    let huge = format!(" {expected}trailing explanation text must be dropped ");
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Text("draft".to_owned()),
            judge_reply("needs_revision", &huge),
            ScriptedReply::Text("revised".to_owned()),
            judge_reply("satisfied", "ok"),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let listing = events(&router, &admin_key, &session_id).await;
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 2);
    assert_eq!(ends[0]["result"], "needs_revision");
    assert_eq!(ends[0]["explanation"], expected);
    let feedback = listing
        .iter()
        .find(|event| {
            event["type"] == "user.message"
                && event["content"][0]["text"]
                    .as_str()
                    .is_some_and(|text| text.starts_with("<outcome_feedback"))
        })
        .and_then(|event| event["content"][0]["text"].as_str())
        .expect("outcome feedback message");
    assert!(feedback.contains(&expected));
    assert!(!feedback.contains(&"z".repeat(MAX_OUTCOME_EXPLANATION_CHARS + 1)));
}
