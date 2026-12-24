// SPDX-License-Identifier: Apache-2.0

//! Regression test: the outer driver-step watchdog timeout closes a started
//! model attempt before terminating the session.

use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use ma_harness::driver::{
    AttemptStartOutcome, DriverAttemptStart, DriverError, DriverStepInput, DriverStepOutcome,
    HarnessCapabilities, HarnessDescriptor, HarnessDriver, HarnessHost, HarnessLane,
};
use ma_harness::registry::HarnessRegistry;
use ma_server::harness::HarnessRuntime;
use serde_json::{Value, json};

use super::common::{self, Auth, SetupOptions};
use super::{
    ScriptedResolver, ScriptedRoute, create_agent, create_environment, create_session, events, send,
};

struct StallingAttemptDriver;

#[async_trait::async_trait]
impl HarnessDriver for StallingAttemptDriver {
    fn descriptor(&self) -> HarnessDescriptor {
        HarnessDescriptor {
            id: "stalling-attempt".to_owned(),
            version: 1,
            lane: HarnessLane::ServerLoop,
            description: "Driver that starts a model attempt and never finishes the step"
                .to_owned(),
            capabilities: HarnessCapabilities::native_v1(),
        }
    }

    fn id(&self) -> &str {
        "stalling-attempt"
    }

    fn version(&self) -> i32 {
        1
    }

    async fn execute_step(
        &self,
        host: &dyn HarnessHost,
        input: &DriverStepInput,
    ) -> Result<DriverStepOutcome, DriverError> {
        match host
            .begin_attempt(DriverAttemptStart {
                provider_id: "stalling-attempt".to_owned(),
                wire_model: "stalling-attempt-v1".to_owned(),
                system_prompt: String::new(),
                message_count: input.events.len(),
                tool_count: 0,
                tools_sha256: ma_harness::manifest::tools_sha256(&[]),
            })
            .await?
        {
            AttemptStartOutcome::Started(_) => {}
            AttemptStartOutcome::Interrupted => {
                return Ok(DriverStepOutcome::InterruptedBeforeAttempt);
            }
        }
        std::future::pending::<()>().await;
        Ok(DriverStepOutcome::InterruptedBeforeAttempt)
    }
}

#[tokio::test]
async fn step_timeout_closes_started_attempt_before_terminating_session() {
    let ctx = common::TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let mut registry = HarnessRegistry::new();
    registry
        .register(Arc::new(StallingAttemptDriver))
        .expect("register stalling-attempt driver");
    let registry = Arc::new(registry);
    let mut state = ctx.state();
    state.harnesses = Arc::clone(&registry);
    let router = ma_server::build_router(state);
    let admin_key = ctx.admin_key.clone();
    let workspace_id = ctx.workspace_id.clone();

    let agent_id = create_agent(&router, &admin_key).await;
    let (status, bound) = send(
        &router,
        "PUT",
        &format!("/v1/runtide/admin/agents/{agent_id}/harness"),
        Auth::ApiKey(&admin_key),
        Some(json!({"harness_id": "stalling-attempt", "harness_version": 1})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{bound}");
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = ScriptedRoute::new(&ctx.store, &workspace_id, &session_id, vec![], None);
    let runtime = HarnessRuntime::new(
        ctx.store.clone(),
        Arc::new(ScriptedResolver(route)),
        "timeout-attempt-owner".to_owned(),
        30,
        1,
        1,
    )
    .with_model_timeout(Duration::from_millis(100))
    .with_registry(registry);

    assert!(
        runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("timeout run")
    );

    let listing = events(&router, &admin_key, &session_id).await;
    let start = listing
        .iter()
        .find(|event| event["type"] == "span.model_request_start")
        .expect("model request start");
    let start_id = start["id"].as_str().expect("start event id");
    let ends: Vec<&Value> = listing
        .iter()
        .filter(|event| event["type"] == "span.model_request_end")
        .collect();
    assert_eq!(ends.len(), 1, "{listing:?}");
    assert_eq!(ends[0]["model_request_start_id"], json!(start_id));
    assert_eq!(ends[0]["is_error"], json!(true));
    assert!(
        listing.iter().any(|event| {
            event["type"] == "session.error"
                && event["error"]["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("timed out"))
        }),
        "{listing:?}"
    );
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "session.status_terminated"),
        "{listing:?}"
    );
    let kinds: Vec<&str> = listing
        .iter()
        .filter_map(|event| event["type"].as_str())
        .collect();
    let start_index = kinds
        .iter()
        .position(|kind| *kind == "span.model_request_start")
        .expect("start position");
    let end_index = kinds
        .iter()
        .position(|kind| *kind == "span.model_request_end")
        .expect("end position");
    let terminated_index = kinds
        .iter()
        .rposition(|kind| *kind == "session.status_terminated")
        .expect("terminated position");
    assert!(
        start_index < end_index && end_index < terminated_index,
        "timeout must close the attempt before terminating the session: {kinds:?}"
    );

    let attempts = ctx
        .store
        .list_harness_attempts(&workspace_id, &session_id)
        .await
        .expect("attempt rows");
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    let attempt = &attempts[0];
    assert_eq!(attempt.start_event_id, start_id);
    assert_eq!(attempt.state, "aborted", "{attempt:?}");
    assert!(
        attempt.ended_at.is_some(),
        "aborted attempt must record an end time: {attempt:?}"
    );
    assert_eq!(
        attempt
            .error
            .as_ref()
            .and_then(|error| error.get("message"))
            .and_then(Value::as_str),
        Some("model attempt was interrupted before completion")
    );
    assert!(
        !runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("second claim attempt"),
        "a terminated run must not be claimable again"
    );
}
