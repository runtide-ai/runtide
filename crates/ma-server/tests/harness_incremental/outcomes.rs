// SPDX-License-Identifier: Apache-2.0

//! End-to-end Postgres integration tests for ADR 0047 outcome evaluation.

use axum::http::StatusCode;
use ma_harness::outcome::outcome_feedback_text;
use ma_store::usage::WorkspaceLimitsUpdate;
use serde_json::{Value, json};

use super::common::Auth;
use super::*;

pub(super) fn define_outcome_event(
    description: &str,
    rubric: Value,
    max_iterations: Option<i64>,
) -> Value {
    let mut event = json!({
        "type": "user.define_outcome",
        "description": description,
        "rubric": rubric,
    });
    if let Some(max_iterations) = max_iterations {
        event["max_iterations"] = json!(max_iterations);
    }
    event
}

pub(super) fn judge_reply(result: &str, explanation: &str) -> ScriptedReply {
    ScriptedReply::Text(
        serde_json::to_string(&json!({
            "result": result,
            "explanation": explanation,
        }))
        .expect("judge json"),
    )
}

pub(super) async fn create_outcome_session(
    router: &Router,
    key: &str,
    agent_id: &str,
    env_id: &str,
    initial_events: Value,
) -> Value {
    let (status, session) = send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(key),
        Some(json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": initial_events,
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    session
}

pub(super) async fn get_session(router: &Router, key: &str, session_id: &str) -> Value {
    let (status, session) = send(
        router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    session
}

pub(super) fn events_of_type<'a>(listing: &'a [Value], event_type: &str) -> Vec<&'a Value> {
    listing
        .iter()
        .filter(|event| event["type"] == event_type)
        .collect()
}

pub(super) fn positions_of_type(listing: &[Value], event_type: &str) -> Vec<usize> {
    listing
        .iter()
        .enumerate()
        .filter(|(_, event)| event["type"] == event_type)
        .map(|(index, _)| index)
        .collect()
}

pub(super) fn assert_keys(value: &Value, expected: &[&str]) {
    let object = value.as_object().expect("object");
    let mut actual: Vec<&str> = object.keys().map(String::as_str).collect();
    let mut expected = expected.to_vec();
    actual.sort_unstable();
    expected.sort_unstable();
    assert_eq!(actual, expected, "unexpected wire keys on {value}");
}

pub(super) fn assert_span_schemas(listing: &[Value]) {
    for start in events_of_type(listing, "span.outcome_evaluation_start") {
        assert_keys(
            start,
            &["type", "id", "processed_at", "iteration", "outcome_id"],
        );
    }
    for ongoing in events_of_type(listing, "span.outcome_evaluation_ongoing") {
        assert_keys(
            ongoing,
            &["type", "id", "processed_at", "iteration", "outcome_id"],
        );
    }
    for end in events_of_type(listing, "span.outcome_evaluation_end") {
        assert_keys(
            end,
            &[
                "type",
                "id",
                "processed_at",
                "outcome_evaluation_start_id",
                "iteration",
                "result",
                "explanation",
                "usage",
                "outcome_id",
            ],
        );
        assert_keys(
            &end["usage"],
            &[
                "input_tokens",
                "output_tokens",
                "cache_creation_input_tokens",
                "cache_read_input_tokens",
            ],
        );
    }
}

#[tokio::test]
async fn define_outcome_starts_work_and_emits_evaluation_cycle() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Produce summary.md",
            json!({"type": "text", "content": "Includes a summary section"}),
            None,
        )]),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();
    assert_eq!(session["outcome_evaluations"][0]["result"], "pending");
    assert!(session["outcome_evaluations"][0]["completed_at"].is_null());

    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Text("summary written".to_owned()),
            judge_reply("satisfied", "rubric met"),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let listing = events(&router, &admin_key, &session_id).await;
    assert_span_schemas(&listing);
    let define = listing
        .iter()
        .find(|event| event["type"] == "user.define_outcome")
        .expect("define outcome event");
    let outcome_id = define["outcome_id"]
        .as_str()
        .expect("outcome id")
        .to_owned();
    assert!(outcome_id.starts_with("outc_"));

    let starts = events_of_type(&listing, "span.outcome_evaluation_start");
    let ongoing = events_of_type(&listing, "span.outcome_evaluation_ongoing");
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!((starts.len(), ongoing.len(), ends.len()), (1, 1, 1));
    let start = starts[0];
    let end = ends[0];
    assert_eq!(start["outcome_id"], outcome_id);
    assert_eq!(start["iteration"], 0);
    assert_eq!(ongoing[0]["outcome_id"], outcome_id);
    assert_eq!(ongoing[0]["iteration"], 0);
    assert_eq!(end["outcome_id"], outcome_id);
    assert_eq!(end["outcome_evaluation_start_id"], start["id"]);
    assert_eq!(end["iteration"], 0);
    assert_eq!(end["result"], "satisfied");
    assert_eq!(end["explanation"], "rubric met");
    assert_eq!(
        end["usage"],
        json!({
            "input_tokens": 10,
            "output_tokens": 5,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        })
    );

    let start_pos = positions_of_type(&listing, "span.outcome_evaluation_start")[0];
    let ongoing_pos = positions_of_type(&listing, "span.outcome_evaluation_ongoing")[0];
    let end_pos = positions_of_type(&listing, "span.outcome_evaluation_end")[0];
    let idle_pos = positions_of_type(&listing, "session.status_idle")
        .last()
        .copied()
        .expect("idle");
    assert_eq!(start_pos + 1, ongoing_pos);
    assert!(ongoing_pos < end_pos && end_pos < idle_pos);
    let idle = &listing[idle_pos];
    assert_eq!(idle["stop_reason"], json!({"type": "end_turn"}));

    let session = get_session(&router, &admin_key, &session_id).await;
    let evaluation = &session["outcome_evaluations"][0];
    assert_eq!(evaluation["result"], "satisfied");
    assert_eq!(evaluation["iteration"], 0);
    assert_eq!(evaluation["explanation"], "rubric met");
    assert_eq!(evaluation["completed_at"], end["processed_at"]);

    let requests = route.requests();
    assert_eq!(requests.len(), 2);
    let agent_prompt =
        serde_json::to_string(&requests[0].messages).expect("agent messages serialize");
    assert!(agent_prompt.contains("<outcome id=\\\"outc_"));
    assert!(agent_prompt.contains("Produce summary.md"));
    assert!(agent_prompt.contains("Includes a summary section"));
    assert!(requests[1].system.contains("You are an outcome evaluator"));
    let judge_prompt =
        serde_json::to_string(&requests[1].messages).expect("judge messages serialize");
    assert!(judge_prompt.contains("summary written"));
    assert!(judge_prompt.contains("Includes a summary section"));
}

#[tokio::test]
async fn needs_revision_injects_feedback_and_reruns_until_satisfied() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Write tests",
            json!({"type": "text", "content": "Tests exist"}),
            Some(3),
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
            judge_reply("needs_revision", "add tests"),
            ScriptedReply::Text("revised".to_owned()),
            judge_reply("satisfied", "tests present"),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let listing = events(&router, &admin_key, &session_id).await;
    assert_span_schemas(&listing);
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 2);
    assert_eq!(ends[0]["result"], "needs_revision");
    assert_eq!(ends[0]["iteration"], 0);
    assert!(ends[0]["usage"]["input_tokens"].is_i64());
    assert_eq!(ends[1]["result"], "satisfied");
    assert_eq!(ends[1]["iteration"], 1);
    assert_eq!(ends[1]["outcome_evaluation_start_id"], {
        events_of_type(&listing, "span.outcome_evaluation_start")[1]["id"].clone()
    });

    let feedback_events: Vec<&Value> = listing
        .iter()
        .filter(|event| {
            event["type"] == "user.message"
                && event["content"][0]["text"]
                    .as_str()
                    .is_some_and(|text| text.starts_with("<outcome_feedback"))
        })
        .collect();
    assert_eq!(feedback_events.len(), 1);
    assert_eq!(
        feedback_events[0]["content"][0]["text"],
        outcome_feedback_text(0, "add tests")
    );

    let end0 = positions_of_type(&listing, "span.outcome_evaluation_end")[0];
    let start1 = positions_of_type(&listing, "span.outcome_evaluation_start")[1];
    let between = &listing[end0 + 1..start1];
    assert!(
        between
            .iter()
            .all(|event| event["type"] != "session.status_idle"),
        "session must stay running between evaluation cycles: {between:?}"
    );
    assert!(between.iter().any(|event| event["type"] == "user.message"));

    let requests = route.requests();
    assert_eq!(requests.len(), 4);
    let revision_prompt =
        serde_json::to_string(&requests[2].messages).expect("revision messages serialize");
    assert!(revision_prompt.contains("<outcome_feedback iteration=\\\"0\\\">"));
    let second_judge_prompt =
        serde_json::to_string(&requests[3].messages).expect("judge messages serialize");
    assert!(second_judge_prompt.contains("revised"));

    let session = get_session(&router, &admin_key, &session_id).await;
    let evaluation = &session["outcome_evaluations"][0];
    assert_eq!(evaluation["result"], "satisfied");
    assert_eq!(evaluation["iteration"], 1);
    assert_eq!(evaluation["completed_at"], ends[1]["processed_at"]);
    let idle = events_of_type(&listing, "session.status_idle");
    assert_eq!(idle.len(), 1);
    assert_eq!(idle[0]["stop_reason"], json!({"type": "end_turn"}));
}

#[tokio::test]
async fn max_iterations_reached_is_terminal_without_extra_feedback() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Ship it",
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
            ScriptedReply::Text("attempt 1".to_owned()),
            judge_reply("needs_revision", "missing"),
            ScriptedReply::Text("attempt 2".to_owned()),
            judge_reply("needs_revision", "still missing"),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let listing = events(&router, &admin_key, &session_id).await;
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    let results: Vec<&str> = ends
        .iter()
        .filter_map(|event| event["result"].as_str())
        .collect();
    assert_eq!(results, vec!["needs_revision", "max_iterations_reached"]);
    assert_eq!(ends[1]["iteration"], 1);
    assert_eq!(ends[1]["explanation"], "still missing");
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

    let session = get_session(&router, &admin_key, &session_id).await;
    let evaluation = &session["outcome_evaluations"][0];
    assert_eq!(evaluation["result"], "max_iterations_reached");
    assert_eq!(evaluation["iteration"], 1);
    assert_eq!(evaluation["completed_at"], ends[1]["processed_at"]);
    let idle = events_of_type(&listing, "session.status_idle");
    assert_eq!(
        idle.last().expect("idle")["stop_reason"],
        json!({"type": "end_turn"})
    );
}

#[tokio::test]
async fn default_max_iterations_is_three() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Loop",
            json!({"type": "text", "content": "Done"}),
            None,
        )]),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Text("draft 0".to_owned()),
            judge_reply("needs_revision", "gap 0"),
            ScriptedReply::Text("draft 1".to_owned()),
            judge_reply("needs_revision", "gap 1"),
            ScriptedReply::Text("draft 2".to_owned()),
            judge_reply("needs_revision", "gap 2"),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    let results: Vec<&str> = ends
        .iter()
        .filter_map(|event| event["result"].as_str())
        .collect();
    assert_eq!(
        results,
        vec!["needs_revision", "needs_revision", "max_iterations_reached"]
    );
    assert_eq!(ends[2]["iteration"], 2);
    assert_eq!(ends[2]["explanation"], "gap 2");
}

#[tokio::test]
async fn judge_retry_exhaustion_merges_usage_and_records_ledger() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Judge retries",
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
    let requests = route.requests();
    assert_eq!(requests.len(), 5, "one agent call plus four judge attempts");

    let listing = events(&router, &admin_key, &session_id).await;
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0]["result"], "max_iterations_reached");
    assert!(
        ends[0]["explanation"]
            .as_str()
            .is_some_and(|text| text.starts_with("llm judge exhausted retries: parse failure"))
    );
    assert_eq!(
        ends[0]["usage"],
        json!({
            "input_tokens": 40,
            "output_tokens": 20,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        })
    );

    let report = store
        .usage_cost_report(&workspace_id, None, None)
        .await
        .expect("usage report");
    assert_eq!(report.totals.requests, 2);
    assert_eq!(report.totals.input_tokens, 50);
    assert_eq!(report.totals.output_tokens, 25);
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["usage"]["input_tokens"], 10);
    assert_eq!(session["usage"]["output_tokens"], 5);
}

#[tokio::test]
async fn interrupt_during_evaluation_emits_interrupted_end() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Interruptible",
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
        vec![
            ScriptedReply::Text("done".to_owned()),
            judge_reply("satisfied", "ok"),
        ],
        Some(1),
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    assert_eq!(route.requests().len(), 2);

    let listing = events(&router, &admin_key, &session_id).await;
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0]["result"], "interrupted");
    assert_eq!(
        ends[0]["explanation"],
        "outcome evaluation interrupted by user"
    );
    assert_eq!(
        ends[0]["usage"],
        json!({
            "input_tokens": 10,
            "output_tokens": 5,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        }),
        "an interrupt after judge usage was reported must keep that usage on the end span"
    );
    let idle = events_of_type(&listing, "session.status_idle");
    assert_eq!(
        idle.last().expect("idle")["stop_reason"],
        json!({"type": "end_turn"})
    );
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["outcome_evaluations"][0]["result"], "interrupted");
    assert!(session["outcome_evaluations"][0]["completed_at"].is_string());
}

#[tokio::test]
async fn interrupt_before_evaluation_leaves_no_spans() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Interrupt early",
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
        Some(0),
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let listing = events(&router, &admin_key, &session_id).await;
    assert!(events_of_type(&listing, "span.outcome_evaluation_start").is_empty());
    assert!(events_of_type(&listing, "span.outcome_evaluation_end").is_empty());
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "user.interrupt")
    );
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["outcome_evaluations"][0]["result"], "interrupted");
    assert!(session["outcome_evaluations"][0]["completed_at"].is_string());
    assert_eq!(
        session["outcome_evaluations"][0]["explanation"],
        "outcome evaluation interrupted by user"
    );
}

#[tokio::test]
async fn budget_exhaustion_takes_precedence_over_evaluation() {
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
    assert!(events_of_type(&listing, "span.outcome_evaluation_start").is_empty());
    let idle = events_of_type(&listing, "session.status_idle");
    assert_eq!(
        idle.last().expect("idle")["stop_reason"],
        json!({"type": "budget_reached"})
    );
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["outcome_evaluations"][0]["result"], "running");
    assert!(session["outcome_evaluations"][0]["completed_at"].is_null());
    assert_eq!(route.requests().len(), 1);
}

#[tokio::test]
async fn budget_exhaustion_stops_needs_revision_before_revision_turn() {
    let (router, store, workspace_id, admin_key) = setup().await;
    store
        .set_workspace_limits(
            &workspace_id,
            WorkspaceLimitsUpdate {
                requests_per_minute: None,
                monthly_token_budget: Some(20),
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
            "Budgeted revision",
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
        vec![
            ScriptedReply::Text("draft".to_owned()),
            judge_reply("needs_revision", "more work"),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    assert_eq!(route.requests().len(), 2);

    let listing = events(&router, &admin_key, &session_id).await;
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0]["result"], "needs_revision");
    assert_eq!(ends[0]["iteration"], 0);
    let feedback_count = listing
        .iter()
        .filter(|event| {
            event["type"] == "user.message"
                && event["content"][0]["text"]
                    .as_str()
                    .is_some_and(|text| text.starts_with("<outcome_feedback"))
        })
        .count();
    assert_eq!(feedback_count, 0);
    let idle = events_of_type(&listing, "session.status_idle");
    assert_eq!(
        idle.last().expect("idle")["stop_reason"],
        json!({"type": "budget_reached"})
    );
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(
        session["outcome_evaluations"][0]["result"],
        "needs_revision"
    );
    assert!(session["outcome_evaluations"][0]["completed_at"].is_null());
    let report = store
        .usage_cost_report(&workspace_id, None, None)
        .await
        .expect("usage report");
    assert_eq!(report.totals.requests, 2);
    assert_eq!(report.totals.input_tokens, 20);
    assert_eq!(report.totals.output_tokens, 10);
}

#[tokio::test]
async fn incomplete_evidence_cannot_satisfy() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Empty evidence",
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
            ScriptedReply::Text(String::new()),
            judge_reply("satisfied", "looks good"),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0]["result"], "max_iterations_reached");
    assert!(
        ends[0]["explanation"]
            .as_str()
            .is_some_and(|text| text.starts_with(
                "Evidence incomplete, truncated, failed, or contradicted by independent verification."
            ))
    );
}
