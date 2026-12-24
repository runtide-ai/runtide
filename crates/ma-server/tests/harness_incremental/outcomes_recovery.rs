// SPDX-License-Identifier: Apache-2.0

//! Outcome recovery, rubric resolution, supersession, and construction-failure tests.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::http::StatusCode;
use ma_harness::EventDraft;
use ma_harness::outcome::{
    outcome_evaluation_end, outcome_evaluation_ongoing, outcome_evaluation_start,
    outcome_feedback_message, outcome_feedback_text,
};
use ma_harness::provider::{ModelProviderRoute, ModelRouteResolver, ProviderFailure};
use ma_server::harness::HarnessRuntime;
use ma_store::blob::{BlobStore, LocalBlobStore};
use ma_store::sessions::NewSessionEvent;
use serde_json::{Value, json};
use sha2::Digest;

use super::common::Auth;
use super::outcomes::{
    assert_span_schemas, create_outcome_session, define_outcome_event, events_of_type, get_session,
    judge_reply, positions_of_type,
};
use super::*;
use super::{ScriptedReply, ScriptedRoute, claim_work, create_env_key};

fn new_event_from_draft(draft: EventDraft) -> NewSessionEvent {
    NewSessionEvent {
        id: draft.id,
        event_type: draft.event_type,
        payload: draft.payload,
        thread_id: draft.thread_id,
        outcome: None,
    }
}

async fn create_rubric_file(
    store: &Store,
    blob: &Arc<dyn BlobStore>,
    workspace_id: &str,
    filename: &str,
    bytes: &[u8],
) -> String {
    let id = new_id(IdPrefix::File);
    let blob_key = format!("{workspace_id}/{id}");
    blob.put(&blob_key, bytes::Bytes::copy_from_slice(bytes))
        .await
        .expect("store blob");
    let digest = hex::encode(sha2::Sha256::digest(bytes));
    store
        .create_file(
            &id,
            workspace_id,
            filename,
            "text/markdown",
            i64::try_from(bytes.len()).expect("size"),
            &digest,
            &blob_key,
            "test",
        )
        .await
        .expect("create file");
    id
}

#[tokio::test]
async fn persists_iteration_and_resumes_next_cycle() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Resume",
            json!({"type": "text", "content": "Done"}),
            Some(3),
        )]),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let outcome_id = session["outcome_evaluations"][0]["outcome_id"]
        .as_str()
        .expect("outcome id")
        .to_owned();

    let ts = "2026-01-01T00:00:00.000Z";
    let start = outcome_evaluation_start(&outcome_id, 0, ts);
    let ongoing = outcome_evaluation_ongoing(&outcome_id, 0, ts);
    let end = outcome_evaluation_end(
        &outcome_id,
        &start.id,
        0,
        "needs_revision",
        "iterate once",
        &json!({
            "input_tokens": 0,
            "output_tokens": 0,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        }),
        ts,
    );
    let feedback = outcome_feedback_message(&outcome_feedback_text(0, "iterate once"), ts);
    store
        .append_events(
            &workspace_id,
            &session_id,
            &[
                new_event_from_draft(start),
                new_event_from_draft(ongoing),
                new_event_from_draft(end),
                new_event_from_draft(feedback),
            ],
            None,
            None,
            "test",
        )
        .await
        .expect("seed persisted iteration");

    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Text("revised".to_owned()),
            judge_reply("satisfied", "done"),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let listing = events(&router, &admin_key, &session_id).await;
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 2);
    assert_eq!(ends[0]["result"], "needs_revision");
    assert_eq!(ends[1]["result"], "satisfied");
    assert_eq!(ends[1]["iteration"], 1);
    let starts = events_of_type(&listing, "span.outcome_evaluation_start");
    assert_eq!(starts.len(), 2);
    assert_eq!(starts[1]["iteration"], 1);
    assert_eq!(starts[1]["outcome_id"], outcome_id);

    let requests = route.requests();
    assert_eq!(requests.len(), 2);
    let revision_prompt =
        serde_json::to_string(&requests[0].messages).expect("revision messages serialize");
    assert!(revision_prompt.contains("<outcome_feedback iteration=\\\"0\\\">"));
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["outcome_evaluations"][0]["result"], "satisfied");
    assert_eq!(session["outcome_evaluations"][0]["iteration"], 1);
}

#[tokio::test]
async fn orphan_start_spans_reevaluate_once_and_settle_satisfied() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Recover",
            json!({"type": "text", "content": "Done"}),
            Some(3),
        )]),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let outcome_id = session["outcome_evaluations"][0]["outcome_id"]
        .as_str()
        .expect("outcome id")
        .to_owned();
    let ts = "2026-01-01T00:00:00.000Z";
    let first_start = outcome_evaluation_start(&outcome_id, 0, ts);
    let first_ongoing = outcome_evaluation_ongoing(&outcome_id, 0, ts);
    let second_start = outcome_evaluation_start(&outcome_id, 0, ts);
    let second_ongoing = outcome_evaluation_ongoing(&outcome_id, 0, ts);
    let orphan_ids = vec![first_start.id.clone(), second_start.id.clone()];
    store
        .append_events(
            &workspace_id,
            &session_id,
            &[
                new_event_from_draft(ma_harness::events::agent_message(
                    &["work completed".to_owned()],
                    ts,
                )),
                new_event_from_draft(first_start),
                new_event_from_draft(first_ongoing),
                new_event_from_draft(second_start),
                new_event_from_draft(second_ongoing),
            ],
            None,
            None,
            "test",
        )
        .await
        .expect("seed orphan starts");

    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![judge_reply("satisfied", "recovered")],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let requests = route.requests();
    assert_eq!(
        requests.len(),
        1,
        "recovery must re-enter evaluation without a model turn"
    );
    assert!(requests[0].system.contains("You are an outcome evaluator."));

    let listing = events(&router, &admin_key, &session_id).await;
    assert_span_schemas(&listing);
    let starts = events_of_type(&listing, "span.outcome_evaluation_start");
    let ongoing = events_of_type(&listing, "span.outcome_evaluation_ongoing");
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!((starts.len(), ongoing.len(), ends.len()), (3, 3, 1));
    let new_start_id = starts[2]["id"].as_str().expect("new start id");
    assert!(!orphan_ids.iter().any(|id| id == new_start_id));
    assert_eq!(ends[0]["result"], "satisfied");
    assert_eq!(ends[0]["iteration"], 0);
    assert_eq!(ends[0]["explanation"], "recovered");
    assert_eq!(ends[0]["outcome_evaluation_start_id"], json!(new_start_id));
    assert_eq!(
        ends[0]["usage"],
        json!({
            "input_tokens": 10,
            "output_tokens": 5,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        })
    );
    for orphan in &orphan_ids {
        assert!(
            !ends
                .iter()
                .any(|end| end["outcome_evaluation_start_id"] == json!(orphan)),
            "old orphan starts must not receive duplicate end spans"
        );
    }

    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["outcome_evaluations"][0]["result"], "satisfied");
    assert_eq!(session["outcome_evaluations"][0]["iteration"], 0);
    assert_eq!(
        session["outcome_evaluations"][0]["explanation"],
        "recovered"
    );
    assert_eq!(
        session["outcome_evaluations"][0]["completed_at"],
        ends[0]["processed_at"]
    );

    assert!(
        !runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("no more runs"),
        "a satisfied evaluation must not be re-entered"
    );
    let listing = events(&router, &admin_key, &session_id).await;
    assert_eq!(
        events_of_type(&listing, "span.outcome_evaluation_end").len(),
        1
    );
}

#[tokio::test]
async fn rubric_file_resolves_workspace_scoped_text() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let blob_dir =
        std::env::temp_dir().join(format!("runtide-outcome-{}", new_id(IdPrefix::Workspace)));
    std::fs::create_dir_all(&blob_dir).expect("blob dir");
    let blob: Arc<dyn BlobStore> = Arc::new(LocalBlobStore::new(&blob_dir));
    let file_id = create_rubric_file(
        &store,
        &blob,
        &workspace_id,
        "rubric.md",
        b"Checks that summary.md exists",
    )
    .await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "File rubric",
            json!({"type": "file", "file_id": file_id}),
            Some(2),
        )]),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Text("done".to_owned()),
            judge_reply("satisfied", "file rubric met"),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route).with_blob(blob);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    assert_span_schemas(&listing);
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0]["result"], "satisfied");
    let requests = route.requests();
    let judge_prompt =
        serde_json::to_string(&requests[1].messages).expect("judge messages serialize");
    assert!(judge_prompt.contains("Checks that summary.md exists"));
    let _ = std::fs::remove_dir_all(&blob_dir);
}

#[tokio::test]
async fn rubric_file_failure_is_scoped_to_workspace_and_records_failed() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let blob_dir =
        std::env::temp_dir().join(format!("runtide-outcome-{}", new_id(IdPrefix::Workspace)));
    std::fs::create_dir_all(&blob_dir).expect("blob dir");
    let blob: Arc<dyn BlobStore> = Arc::new(LocalBlobStore::new(&blob_dir));
    let other_workspace = new_id(IdPrefix::Workspace);
    store
        .bootstrap_workspace(
            &other_workspace,
            &new_id(IdPrefix::ApiKey),
            &other_workspace,
            false,
        )
        .await
        .expect("bootstrap other workspace");
    let foreign_file = create_rubric_file(
        &store,
        &blob,
        &other_workspace,
        "foreign.md",
        b"secret rubric",
    )
    .await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Foreign rubric",
            json!({"type": "file", "file_id": foreign_file}),
            Some(2),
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
    let runtime = scripted_runtime(&store, &route).with_blob(blob);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    assert_eq!(
        route.requests().len(),
        1,
        "failed rubric must not call the judge"
    );
    let listing = events(&router, &admin_key, &session_id).await;
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0]["result"], "failed");
    let explanation = ends[0]["explanation"].as_str().expect("explanation");
    assert!(explanation.contains("rubric file fetch failed: not found"));
    assert!(!explanation.contains(&other_workspace));
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["outcome_evaluations"][0]["result"], "failed");
    assert_eq!(
        session["outcome_evaluations"][0]["completed_at"],
        ends[0]["processed_at"]
    );
    let _ = std::fs::remove_dir_all(&blob_dir);
}

struct FailSecondResolver {
    route: Arc<ScriptedRoute>,
    calls: AtomicUsize,
}

impl ModelRouteResolver for FailSecondResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call == 0 {
            Ok(self.route.clone())
        } else {
            Err(ProviderFailure {
                message: "judge model unavailable".to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            })
        }
    }
}

#[tokio::test]
async fn judge_construction_failure_records_failed_end_span() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Construction",
            json!({"type": "text", "content": "Done"}),
            Some(2),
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
    let runtime = HarnessRuntime::new(
        store.clone(),
        Arc::new(FailSecondResolver {
            route: route.clone(),
            calls: AtomicUsize::new(0),
        }),
        "outcome-owner".to_owned(),
        30,
        3,
        10,
    );
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0]["result"], "failed");
    assert_eq!(
        ends[0]["explanation"],
        "verifier error: judge model unavailable"
    );
    assert_eq!(
        ends[0]["usage"],
        json!({
            "input_tokens": 0,
            "output_tokens": 0,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        })
    );
    let idle = events_of_type(&listing, "session.status_idle");
    assert_eq!(
        idle.last().expect("idle")["stop_reason"],
        json!({"type": "end_turn"})
    );
}

#[tokio::test]
async fn parked_worker_turn_skips_evaluation_until_tool_result() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let env_key = create_env_key(&router, &admin_key, &env_id).await;
    let (status, session) = send(
        &router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "run bash"}]}],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Tool {
                name: "bash".to_owned(),
                input: json!({"command": "echo hi"}),
            },
            ScriptedReply::Text("finished after tool".to_owned()),
            judge_reply("satisfied", "tool evidence present"),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    assert_eq!(route.requests().len(), 1);
    let listing = events(&router, &admin_key, &session_id).await;
    let tool_use_id = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_use")
        .and_then(|event| event["id"].as_str())
        .expect("tool use id")
        .to_owned();

    let (status, sent) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [define_outcome_event(
            "Parked",
            json!({"type": "text", "content": "Run bash"}),
            Some(2),
        )]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{sent}");
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    assert_eq!(
        route.requests().len(),
        1,
        "parked worker call must skip model/evaluation"
    );
    let listing = events(&router, &admin_key, &session_id).await;
    assert!(events_of_type(&listing, "span.outcome_evaluation_start").is_empty());

    let (_work_id, token) = claim_work(&router, &env_key, &env_id, "worker-outcome").await;
    let (status, accepted) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::Bearer(&token),
        Some(json!({"events": [{
            "type": "user.tool_result",
            "tool_use_id": tool_use_id,
            "content": [{"type": "text", "text": "hi"}],
            "is_error": false,
        }]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{accepted}");
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    assert_eq!(route.requests().len(), 3);

    let listing = events(&router, &admin_key, &session_id).await;
    let tool_result_pos = positions_of_type(&listing, "user.tool_result")[0];
    let start_pos = positions_of_type(&listing, "span.outcome_evaluation_start")[0];
    assert!(tool_result_pos < start_pos);
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0]["result"], "satisfied");
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["outcome_evaluations"][0]["result"], "satisfied");
}

#[tokio::test]
async fn judge_retry_exhaustion_yields_needs_revision_when_iterations_remain() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Retry loop",
            json!({"type": "text", "content": "Done"}),
            Some(2),
        )]),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Text("draft".to_owned()),
            ScriptedReply::Text("bad".to_owned()),
            ScriptedReply::Text("bad".to_owned()),
            ScriptedReply::Text("bad".to_owned()),
            ScriptedReply::Text("bad".to_owned()),
            ScriptedReply::Text("revised".to_owned()),
            judge_reply("satisfied", "now good"),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 2);
    assert_eq!(ends[0]["result"], "needs_revision");
    assert_eq!(ends[0]["iteration"], 0);
    assert!(
        ends[0]["explanation"]
            .as_str()
            .is_some_and(|text| text.starts_with("llm judge exhausted retries"))
    );
    assert_eq!(
        ends[0]["usage"],
        json!({
            "input_tokens": 30,
            "output_tokens": 15,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        })
    );
    assert_eq!(ends[1]["result"], "satisfied");
    assert_eq!(ends[1]["iteration"], 1);
    assert_eq!(route.requests().len(), 7);
    let feedback_count = listing
        .iter()
        .filter(|event| {
            event["type"] == "user.message"
                && event["content"][0]["text"]
                    .as_str()
                    .is_some_and(|text| text.starts_with("<outcome_feedback"))
        })
        .count();
    assert_eq!(feedback_count, 1);
}

#[tokio::test]
async fn user_message_supersedes_active_outcome_without_spans() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Superseded",
            json!({"type": "text", "content": "Done"}),
            Some(3),
        )]),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let (status, sent) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{
            "type": "user.message",
            "content": [{"type": "text", "text": "new direction"}],
        }]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{sent}");
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::Text("new reply".to_owned())],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    assert_eq!(route.requests().len(), 1);
    let listing = events(&router, &admin_key, &session_id).await;
    assert!(events_of_type(&listing, "span.outcome_evaluation_start").is_empty());
    assert!(events_of_type(&listing, "span.outcome_evaluation_end").is_empty());
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["outcome_evaluations"][0]["result"], "interrupted");
    assert_eq!(
        session["outcome_evaluations"][0]["explanation"],
        "outcome evaluation superseded by newer user input"
    );
    assert!(session["outcome_evaluations"][0]["completed_at"].is_string());
}
