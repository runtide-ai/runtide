// SPDX-License-Identifier: Apache-2.0

//! Lease-loss outcome recovery: a recovered primary run re-enters evaluation (ADR 0063) and a
//! pending `user.interrupt` closes the lost cycle with the terminal `interrupted` verdict.

use super::common::Auth;
use axum::http::StatusCode;
use ma_harness::outcome::{
    outcome_evaluation_end, outcome_evaluation_ongoing, outcome_evaluation_start,
};
use ma_harness::{EventDraft, events};
use ma_store::StoreError;
use ma_store::harness::{HarnessCommit, HarnessRunUpdate};
use ma_store::sessions::NewSessionEvent;
use serde_json::json;

use super::outcomes::{
    assert_span_schemas, create_outcome_session, define_outcome_event, events_of_type, get_session,
    judge_reply,
};
use super::*;

fn new_session_event(draft: EventDraft) -> NewSessionEvent {
    NewSessionEvent {
        id: draft.id,
        event_type: draft.event_type,
        payload: draft.payload,
        thread_id: draft.thread_id,
        outcome: None,
    }
}

fn interrupt_event() -> NewSessionEvent {
    let id = new_id(IdPrefix::Event);
    NewSessionEvent {
        payload: json!({"type": "user.interrupt", "id": id}),
        id,
        event_type: "user.interrupt".to_owned(),
        thread_id: None,
        outcome: None,
    }
}

fn user_message_event(text: &str, timestamp: &str) -> NewSessionEvent {
    let id = new_id(IdPrefix::Event);
    NewSessionEvent {
        payload: json!({
            "type": "user.message",
            "id": id,
            "processed_at": timestamp,
            "content": [{"type": "text", "text": text}],
        }),
        id,
        event_type: "user.message".to_owned(),
        thread_id: None,
        outcome: None,
    }
}

async fn expire_harness_lease(store: &Store, run_id: &str) {
    sqlx::query(
        "UPDATE harness_runs SET lease_expires_at = now() - interval '1 second' WHERE id = $1",
    )
    .bind(run_id)
    .execute(store.pool())
    .await
    .expect("expire harness lease");
}

async fn seed_lost_evaluation(
    store: &Store,
    workspace_id: &str,
    outcome_id: &str,
) -> (ma_store::harness::ClaimedRun, String) {
    let claimed = store
        .claim_harness_run(Some(workspace_id), "dead-owner", 30)
        .await
        .expect("claim run")
        .expect("fresh outcome session must expose a claimable run");
    let ts = "2026-01-01T00:00:00.000Z";
    let start = outcome_evaluation_start(outcome_id, 0, ts);
    let start_id = start.id.clone();
    let ongoing = outcome_evaluation_ongoing(outcome_id, 0, ts);
    let agent_message = events::agent_message(&["work completed".to_owned()], ts);
    store
        .commit_harness(
            &claimed.lease,
            HarnessCommit {
                events: vec![
                    new_session_event(agent_message),
                    new_session_event(start),
                    new_session_event(ongoing),
                ],
                run: HarnessRunUpdate {
                    state: Some("running".to_owned()),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect("seed lost evaluation start");
    expire_harness_lease(store, &claimed.run.id).await;
    (claimed, start_id)
}

async fn create_recoverable_outcome_session(
    router: &Router,
    admin_key: &str,
) -> (String, String, String) {
    let agent_id = create_agent(router, admin_key).await;
    let env_id = create_environment(router, admin_key).await;
    let session = create_outcome_session(
        router,
        admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Recover evaluation",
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
    (agent_id, session_id, outcome_id)
}

#[tokio::test]
async fn lease_loss_during_evaluation_reevaluates_and_fences_the_stale_owner() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let (_agent_id, session_id, outcome_id) =
        create_recoverable_outcome_session(&router, &admin_key).await;
    let (dead, lost_start_id) = seed_lost_evaluation(&store, &workspace_id, &outcome_id).await;

    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![judge_reply("satisfied", "recovered after lease loss")],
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
    assert_eq!((starts.len(), ongoing.len(), ends.len()), (2, 2, 1));
    let new_start_id = starts[1]["id"].as_str().expect("new start id");
    assert_ne!(new_start_id, lost_start_id);
    assert_eq!(ends[0]["result"], "satisfied");
    assert_eq!(ends[0]["outcome_evaluation_start_id"], json!(new_start_id));
    assert_eq!(ends[0]["explanation"], "recovered after lease loss");
    assert_eq!(
        ends[0]["usage"],
        json!({
            "input_tokens": 10,
            "output_tokens": 5,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        })
    );

    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["outcome_evaluations"][0]["result"], "satisfied");
    assert_eq!(session["outcome_evaluations"][0]["iteration"], 0);
    assert_eq!(
        session["outcome_evaluations"][0]["completed_at"],
        ends[0]["processed_at"]
    );

    let stale_end = outcome_evaluation_end(
        &outcome_id,
        &lost_start_id,
        0,
        "interrupted",
        "stale owner",
        &json!({
            "input_tokens": 0,
            "output_tokens": 0,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        }),
        "2026-01-02T00:00:00.000Z",
    );
    let stale_commit = store
        .commit_harness(
            &dead.lease,
            HarnessCommit {
                events: vec![new_session_event(stale_end)],
                run: HarnessRunUpdate {
                    state: Some("completed".to_owned()),
                    release_lease: true,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await;
    assert!(
        matches!(stale_commit, Err(StoreError::HarnessLeaseLost)),
        "a stale owner must never settle the lost cycle: {stale_commit:?}"
    );
    let listing = events(&router, &admin_key, &session_id).await;
    assert_eq!(
        events_of_type(&listing, "span.outcome_evaluation_end").len(),
        1,
        "recovery must not emit a duplicate end span"
    );
    assert!(
        !runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("no more runs"),
        "a completed outcome must not be re-evaluated"
    );
}

#[tokio::test]
async fn explicit_interrupt_after_lease_loss_writes_interrupted_terminal() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let (_agent_id, session_id, outcome_id) =
        create_recoverable_outcome_session(&router, &admin_key).await;
    let (_dead, lost_start_id) = seed_lost_evaluation(&store, &workspace_id, &outcome_id).await;
    store
        .append_events(
            &workspace_id,
            &session_id,
            &[interrupt_event()],
            None,
            None,
            "test",
        )
        .await
        .expect("append explicit interrupt");

    let route = ScriptedRoute::new(&store, &workspace_id, &session_id, Vec::new(), None);
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    assert!(
        route.requests().is_empty(),
        "an explicit interrupt must not start a new judge request"
    );

    let listing = events(&router, &admin_key, &session_id).await;
    assert_span_schemas(&listing);
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 1, "{listing:?}");
    assert_eq!(ends[0]["result"], "interrupted");
    assert_eq!(ends[0]["iteration"], 0);
    assert_eq!(ends[0]["outcome_evaluation_start_id"], json!(lost_start_id));
    assert_eq!(
        ends[0]["explanation"],
        "outcome evaluation interrupted by user"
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
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["outcome_evaluations"][0]["result"], "interrupted");
    assert_eq!(
        session["outcome_evaluations"][0]["completed_at"],
        ends[0]["processed_at"]
    );
    assert!(
        !runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("no more runs")
    );
}

#[tokio::test]
async fn superseded_orphan_after_user_message_converges_without_judge() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let (_agent_id, session_id, outcome_id) =
        create_recoverable_outcome_session(&router, &admin_key).await;
    let (_dead, lost_start_id) = seed_lost_evaluation(&store, &workspace_id, &outcome_id).await;
    let superseded_at = "2026-01-02T00:00:00.000Z";
    store
        .append_events(
            &workspace_id,
            &session_id,
            &[user_message_event("new direction", superseded_at)],
            None,
            None,
            "test",
        )
        .await
        .expect("append superseding user message");

    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["outcome_evaluations"][0]["result"], "interrupted");
    assert_eq!(
        session["outcome_evaluations"][0]["explanation"],
        "outcome evaluation superseded by newer user input"
    );
    assert_eq!(
        session["outcome_evaluations"][0]["completed_at"],
        superseded_at
    );

    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::Text("new reply".to_owned())],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let requests = route.requests();
    assert_eq!(requests.len(), 1, "only the new user turn model call runs");
    assert!(!requests[0].system.contains("You are an outcome evaluator."));

    let listing = events(&router, &admin_key, &session_id).await;
    assert_eq!(
        events_of_type(&listing, "span.outcome_evaluation_start").len(),
        1,
        "the seeded orphan start is not extended with a new cycle"
    );
    assert_eq!(
        events_of_type(&listing, "span.outcome_evaluation_start")[0]["id"],
        json!(lost_start_id)
    );
    assert!(
        events_of_type(&listing, "span.outcome_evaluation_end").is_empty(),
        "supersession must not synthesize an outcome end span"
    );
    let session = get_session(&router, &admin_key, &session_id).await;
    assert_eq!(session["outcome_evaluations"][0]["result"], "interrupted");
    assert_eq!(
        session["outcome_evaluations"][0]["completed_at"],
        superseded_at
    );
}

#[tokio::test]
async fn new_define_outcome_converges_old_outcome_and_evaluates_new_one() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let (_agent_id, session_id, old_outcome_id) =
        create_recoverable_outcome_session(&router, &admin_key).await;
    let (_dead, _lost_start_id) =
        seed_lost_evaluation(&store, &workspace_id, &old_outcome_id).await;
    let (status, accepted) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [define_outcome_event(
            "New target",
            json!({"type": "text", "content": "New done"}),
            Some(3),
        )]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{accepted}");

    let session = get_session(&router, &admin_key, &session_id).await;
    let evaluations = session["outcome_evaluations"]
        .as_array()
        .expect("outcome evaluations");
    assert_eq!(evaluations.len(), 2, "{session}");
    assert_eq!(evaluations[0]["outcome_id"], json!(old_outcome_id));
    assert_eq!(evaluations[0]["result"], "interrupted");
    assert_eq!(
        evaluations[0]["explanation"],
        "outcome evaluation superseded by newer user input"
    );
    assert!(evaluations[0]["completed_at"].is_string());
    let new_outcome_id = evaluations[1]["outcome_id"]
        .as_str()
        .expect("new outcome id")
        .to_owned();
    assert_ne!(new_outcome_id, old_outcome_id);
    assert_eq!(evaluations[1]["result"], "pending");
    assert!(evaluations[1]["completed_at"].is_null());

    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Text("new work".to_owned()),
            judge_reply("satisfied", "new outcome done"),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    assert_eq!(route.requests().len(), 2);

    let listing = events(&router, &admin_key, &session_id).await;
    let ends = events_of_type(&listing, "span.outcome_evaluation_end");
    assert_eq!(ends.len(), 1, "{listing:?}");
    assert_eq!(ends[0]["outcome_id"], json!(new_outcome_id));
    assert_eq!(ends[0]["result"], "satisfied");
    let session = get_session(&router, &admin_key, &session_id).await;
    let evaluations = session["outcome_evaluations"]
        .as_array()
        .expect("outcome evaluations");
    assert_eq!(evaluations[0]["result"], "interrupted");
    assert!(evaluations[0]["completed_at"].is_string());
    assert_eq!(evaluations[1]["result"], "satisfied");
    assert_eq!(evaluations[1]["completed_at"], ends[0]["processed_at"]);
}
