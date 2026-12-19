// SPDX-License-Identifier: Apache-2.0

//! Concurrency and fault-injection stress tests for the native harness.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

#[path = "../../../tests/support/mod.rs"]
mod support;

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::http::StatusCode;
use common::{Auth, SetupOptions, TestServer};
use ma_api::ids::{IdPrefix, new_id};
use ma_harness::events;
use ma_harness::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream as EventStream,
    ModelStreamEvent as StreamEvent, ModelUsage as Usage, TextDeltaEvent, TextEndEvent,
    TextStartEvent,
};
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_server::harness::HarnessRuntime;
use ma_store::Store;
use ma_store::StoreError;
use ma_store::harness::{HarnessCommit, HarnessRunUpdate, HarnessSessionUpdate};
use ma_store::sessions::NewSessionEvent;
use serde_json::{Value, json};
use tokio::sync::{Barrier, watch};

async fn setup() -> (Router, Store, String, String) {
    let server = TestServer::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    (
        server.router,
        server.store,
        server.workspace_id,
        server.admin_key,
    )
}

async fn send(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    common::send(router, method, uri, auth, body, headers).await
}

async fn create_agent(router: &Router, key: &str) -> String {
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(key),
        Some(json!({
            "name": "stress-agent",
            "model": "claude-sonnet-4-6",
            "tools": [{"type": "agent_toolset_20260401"}],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

async fn create_environment(router: &Router, key: &str) -> String {
    let (status, environment) = send(
        router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(key),
        Some(json!({
            "name": format!("env-{}", new_id(IdPrefix::Environment)),
            "config": {"type": "self_hosted"},
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    environment["id"].as_str().expect("env id").to_owned()
}

async fn create_session(router: &Router, key: &str, body: Value) -> String {
    let (status, session) = send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(key),
        Some(body),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    session["id"].as_str().expect("session id").to_owned()
}

fn text_stream(text: &str) -> Vec<Result<StreamEvent, ProviderFailure>> {
    vec![
        Ok(StreamEvent::TextStart(TextStartEvent {
            id: "text_1".to_owned(),
            native: None,
        })),
        Ok(StreamEvent::TextDelta(TextDeltaEvent {
            id: "text_1".to_owned(),
            text: text.to_owned(),
            native: None,
        })),
        Ok(StreamEvent::TextEnd(TextEndEvent {
            id: "text_1".to_owned(),
            text: None,
            native: None,
        })),
        Ok(StreamEvent::Finish(FinishEvent {
            finish: FinishDetails::new(FinishReason::Stop),
            usage: Some(Usage {
                input_tokens: Some(10),
                output_tokens: Some(5),
                ..Default::default()
            }),
            message: None,
            native: None,
        })),
    ]
}

fn status_terminated_event() -> NewSessionEvent {
    let draft = events::status_terminated(&events::now_timestamp());
    NewSessionEvent {
        id: draft.id,
        event_type: draft.event_type,
        payload: draft.payload,
        thread_id: draft.thread_id,
        outcome: None,
    }
}

fn terminal_commit() -> HarnessCommit {
    HarnessCommit {
        events: vec![status_terminated_event()],
        session: Some(HarnessSessionUpdate {
            status: Some("terminated".to_owned()),
            stop_reason: Some(Value::Null),
            usage: None,
        }),
        run: HarnessRunUpdate {
            state: Some("failed".to_owned()),
            release_lease: true,
            ..Default::default()
        },
        ..Default::default()
    }
}

fn user_message_event(text: &str) -> NewSessionEvent {
    let id = new_id(IdPrefix::Event);
    NewSessionEvent {
        payload: json!({
            "type": "user.message",
            "id": id,
            "processed_at": events::now_timestamp(),
            "content": [{"type": "text", "text": text}],
        }),
        id,
        event_type: "user.message".to_owned(),
        thread_id: None,
        outcome: None,
    }
}

fn user_interrupt_event() -> NewSessionEvent {
    let id = new_id(IdPrefix::Event);
    NewSessionEvent {
        payload: json!({
            "type": "user.interrupt",
            "id": id,
            "processed_at": events::now_timestamp(),
        }),
        id,
        event_type: "user.interrupt".to_owned(),
        thread_id: None,
        outcome: None,
    }
}

struct CountingTextRoute {
    requests: Mutex<HashMap<String, usize>>,
}

impl CountingTextRoute {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(HashMap::new()),
        })
    }

    fn counts(&self) -> HashMap<String, usize> {
        self.requests.lock().expect("requests lock").clone()
    }
}

#[async_trait]
impl ModelProviderRoute for CountingTextRoute {
    fn provider_id(&self) -> &str {
        "mock"
    }

    fn route(&self) -> &str {
        "mock://local"
    }

    fn wire_model(&self) -> &str {
        "mock-model"
    }

    async fn stream(&self, request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        if let Some(session_id) = request.session_id.as_ref() {
            let mut counts = self.requests.lock().expect("requests lock");
            *counts.entry(session_id.clone()).or_default() += 1;
        }
        Ok(EventStream::new(tokio_stream::iter(text_stream("done"))))
    }
}

struct CountingResolver(Arc<CountingTextRoute>);

impl ModelRouteResolver for CountingResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

struct GatedTextRoute {
    release: watch::Receiver<bool>,
    requests: Arc<AtomicUsize>,
}

#[async_trait]
impl ModelProviderRoute for GatedTextRoute {
    fn provider_id(&self) -> &str {
        "mock"
    }

    fn route(&self) -> &str {
        "mock://local"
    }

    fn wire_model(&self) -> &str {
        "mock-model"
    }

    async fn stream(&self, _request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        let mut release = self.release.clone();
        while !*release.borrow() {
            if release.changed().await.is_err() {
                break;
            }
        }
        Ok(EventStream::new(tokio_stream::iter(text_stream(
            "late response",
        ))))
    }
}

struct GatedResolver(Arc<GatedTextRoute>);

impl ModelRouteResolver for GatedResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn terminal_commit_races_stop_and_expired_stopping_without_deadlock() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    for iteration in 0..12 {
        let session_id = create_session(
            &router,
            &admin_key,
            json!({
                "agent": agent_id,
                "environment_id": env_id,
                "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "race"}]}],
            }),
        )
        .await;
        let (claimed_work, _secret) = store
            .poll_environment_work(&workspace_id, &env_id, Some("stress-worker"), 5_000)
            .await
            .expect("poll work")
            .expect("queued work");
        let work_id = claimed_work.id;
        store
            .ack_environment_work(&workspace_id, &env_id, &work_id, Some("stress-worker"))
            .await
            .expect("ack work");
        let stopping = store
            .stop_environment_work(&workspace_id, &env_id, &work_id, false, None)
            .await
            .expect("request stop");
        assert_eq!(stopping.state, "stopping");
        sqlx::query(
            "UPDATE environment_work \
             SET stop_requested_at = now() - interval '1 hour' WHERE id = $1",
        )
        .bind(&work_id)
        .execute(store.pool())
        .await
        .expect("backdate stop request");
        let claimed = store
            .claim_harness_run(
                Some(&workspace_id),
                &format!("terminal-race-{iteration}"),
                30,
            )
            .await
            .expect("claim run")
            .expect("runnable run");
        assert_eq!(claimed.run.session_id, session_id);
        let barrier = Arc::new(Barrier::new(3));
        let commit_task = {
            let store = store.clone();
            let barrier = barrier.clone();
            let lease = claimed.lease.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                store.commit_harness(&lease, terminal_commit()).await
            })
        };
        let stop_task = {
            let store = store.clone();
            let barrier = barrier.clone();
            let workspace_id = workspace_id.clone();
            let env_id = env_id.clone();
            let work_id = work_id.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                store
                    .stop_environment_work(&workspace_id, &env_id, &work_id, false, None)
                    .await
            })
        };
        let finalize_task = {
            let store = store.clone();
            let barrier = barrier.clone();
            let workspace_id = workspace_id.clone();
            let env_id = env_id.clone();
            let work_id = work_id.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                store
                    .get_environment_work(&workspace_id, &env_id, &work_id)
                    .await
            })
        };
        let (commit_result, stop_result, get_result) = tokio::time::timeout(
            Duration::from_secs(4),
            async { tokio::join!(commit_task, stop_task, finalize_task) },
        )
        .await
        .unwrap_or_else(|_| {
            panic!(
                "iteration {iteration}: terminal commit race timed out (deadlock or pool timeout)"
            )
        });
        commit_result
            .expect("commit task join")
            .unwrap_or_else(|error| {
                panic!("iteration {iteration}: terminal commit failed: {error}")
            });
        match stop_result.expect("stop task join") {
            Ok(_) => {}
            Err(StoreError::Conflict(message)) if message == "work is already stopped" => {}
            Err(error) => panic!("iteration {iteration}: stop work failed: {error}"),
        }
        get_result
            .expect("get task join")
            .unwrap_or_else(|error| panic!("iteration {iteration}: get work failed: {error}"));
        // The read path no longer finalizes; the reaper owns the transition.
        store
            .reap_expired_stopping_work(ma_store::work::DEFAULT_EXPIRED_STOPPING_BATCH)
            .await
            .expect("reap expired stopping work");
        let work = store
            .get_environment_work(&workspace_id, &env_id, &work_id)
            .await
            .expect("final work");
        assert_eq!(work.state, "stopped", "iteration {iteration}");
        let session = store
            .get_session(&workspace_id, &session_id)
            .await
            .expect("session");
        assert_eq!(session.status, "terminated", "iteration {iteration}");
        let run_state: String = sqlx::query_scalar(
            "SELECT state FROM harness_runs \
             WHERE workspace_id = $1 AND session_id = $2 \
             ORDER BY created_at DESC LIMIT 1",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_one(store.pool())
        .await
        .expect("run state");
        assert_eq!(run_state, "failed", "iteration {iteration}");
        let events = store
            .load_all_session_events(&workspace_id, &session_id)
            .await
            .expect("events");
        assert!(
            events
                .iter()
                .any(|event| event.event_type == "session.status_terminated"),
            "iteration {iteration}: missing terminal event"
        );
    }
}

#[tokio::test]
async fn concurrent_runtimes_process_each_session_once() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_count = 8usize;
    let mut session_ids = Vec::new();
    for _ in 0..session_count {
        session_ids.push(
            create_session(
                &router,
                &admin_key,
                json!({
                    "agent": agent_id,
                    "environment_id": env_id,
                    "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "go"}]}],
                }),
            )
            .await,
        );
    }

    let route = CountingTextRoute::new();
    let (stop_tx, stop_rx) = watch::channel(false);
    let barrier = Arc::new(Barrier::new(4));
    let mut tasks = Vec::new();
    for owner in 0..4 {
        let runtime = HarnessRuntime::new(
            store.clone(),
            Arc::new(CountingResolver(route.clone())),
            format!("stress-owner-{owner}"),
            30,
            3,
            10,
        );
        let workspace_id = workspace_id.clone();
        let barrier = barrier.clone();
        let stop_rx = stop_rx.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            loop {
                if *stop_rx.borrow() {
                    break;
                }
                let ran = runtime
                    .run_once(Some(&workspace_id))
                    .await
                    .expect("runtime run");
                if !ran {
                    tokio::task::yield_now().await;
                }
            }
        }));
    }

    let finished = support::wait::wait_until(Duration::from_secs(15), || async {
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT session_id, COUNT(*) FROM session_events \
             WHERE workspace_id = $1 AND type = 'agent.message' \
             GROUP BY session_id",
        )
        .bind(&workspace_id)
        .fetch_all(store.pool())
        .await
        .expect("message counts");
        rows.len() == session_count && rows.iter().all(|(_, count)| *count == 1)
    })
    .await;
    if !finished {
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT session_id, COUNT(*) FROM session_events \
             WHERE workspace_id = $1 AND type = 'agent.message' \
             GROUP BY session_id",
        )
        .bind(&workspace_id)
        .fetch_all(store.pool())
        .await
        .expect("message counts");
        panic!("sessions did not all finish: {rows:?}");
    }
    let _ = stop_tx.send(true);
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("runtime task stop timeout")
            .expect("runtime task join");
    }

    let counts = route.counts();
    assert_eq!(counts.len(), session_count, "{counts:?}");
    for session_id in &session_ids {
        assert_eq!(counts.get(session_id).copied(), Some(1), "{session_id}");
        let events = store
            .load_all_session_events(&workspace_id, session_id)
            .await
            .expect("events");
        let messages: Vec<_> = events
            .iter()
            .filter(|event| event.event_type == "agent.message")
            .collect();
        assert_eq!(messages.len(), 1, "{session_id}");
        assert_eq!(messages[0].data["content"][0]["text"], "done");
        let starts = events
            .iter()
            .filter(|event| event.event_type == "span.model_request_start")
            .count();
        assert_eq!(starts, 1, "{session_id}");
        let session = store
            .get_session(&workspace_id, session_id)
            .await
            .expect("session");
        assert_eq!(session.status, "idle", "{session_id}");
    }
    let attempts: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM harness_model_attempts \
         WHERE workspace_id = $1 AND state = 'completed'",
    )
    .bind(&workspace_id)
    .fetch_one(store.pool())
    .await
    .expect("attempts");
    assert_eq!(attempts as usize, session_count);
}

#[tokio::test]
async fn concurrent_append_events_and_ensure_harness_work_are_serialized() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(
        &router,
        &admin_key,
        json!({"agent": agent_id, "environment_id": env_id}),
    )
    .await;

    let mut expected_work_id: Option<String> = None;
    for round in 0..3 {
        let barrier = Arc::new(Barrier::new(8));
        let mut append_tasks = Vec::new();
        let mut ensure_tasks = Vec::new();
        for index in 0..4 {
            let event = user_message_event(&format!("round-{round}-msg-{index}"));
            let store = store.clone();
            let workspace_id = workspace_id.clone();
            let session_id = session_id.clone();
            let barrier = barrier.clone();
            append_tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                store
                    .append_events(&workspace_id, &session_id, &[event], None, None, "stress")
                    .await
            }));
        }
        for _ in 0..4 {
            let store = store.clone();
            let workspace_id = workspace_id.clone();
            let session_id = session_id.clone();
            let env_id = env_id.clone();
            let barrier = barrier.clone();
            ensure_tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                store
                    .ensure_harness_work(&workspace_id, &session_id, &env_id)
                    .await
            }));
        }
        let (append_results, ensure_results) =
            tokio::time::timeout(Duration::from_secs(5), async {
                let mut append_results = Vec::new();
                for task in append_tasks {
                    append_results.push(task.await.expect("append task join"));
                }
                let mut ensure_results = Vec::new();
                for task in ensure_tasks {
                    ensure_results.push(task.await.expect("ensure task join"));
                }
                (append_results, ensure_results)
            })
            .await
            .unwrap_or_else(|_| panic!("round {round}: concurrent append/ensure timed out"));

        for (position, result) in append_results.into_iter().enumerate() {
            let rows = result.unwrap_or_else(|error| {
                panic!("round {round} append task {position}: conflict/error: {error}")
            });
            assert_eq!(rows.len(), 1, "round {round} append task {position}");
        }
        for (position, result) in ensure_results.into_iter().enumerate() {
            let work = result
                .unwrap_or_else(|error| {
                    panic!("round {round} ensure task {position}: conflict/error: {error}")
                })
                .expect("some work");
            match &expected_work_id {
                Some(id) => assert_eq!(&work.id, id, "round {round}"),
                None => expected_work_id = Some(work.id.clone()),
            }
            assert!(
                matches!(work.state.as_str(), "queued" | "starting" | "active"),
                "round {round}: invalid work state {}",
                work.state
            );
        }

        let work_rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT id, state FROM environment_work \
             WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_all(store.pool())
        .await
        .expect("work rows");
        assert_eq!(work_rows.len(), 1, "round {round}: {work_rows:?}");
        assert_eq!(work_rows[0].0, *expected_work_id.as_ref().expect("work id"));
        assert!(
            matches!(work_rows[0].1.as_str(), "queued" | "starting" | "active"),
            "round {round}: {}",
            work_rows[0].1
        );
        let active_runs: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM harness_runs \
             WHERE workspace_id = $1 AND session_id = $2 \
               AND state NOT IN ('completed', 'cancelled', 'failed')",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_one(store.pool())
        .await
        .expect("active runs");
        assert_eq!(active_runs, 1, "round {round}");
    }

    let event_rows = store
        .load_all_session_events(&workspace_id, &session_id)
        .await
        .expect("events");
    let messages = event_rows
        .iter()
        .filter(|event| event.event_type == "user.message")
        .count();
    assert_eq!(messages, 12);
}

#[tokio::test]
async fn interrupt_racing_start_commit_never_commits_agent_response() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;

    for iteration in 0..12 {
        let session_id = create_session(
            &router,
            &admin_key,
            json!({
                "agent": agent_id,
                "environment_id": env_id,
                "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "turn"}]}],
            }),
        )
        .await;
        let (release_tx, release_rx) = watch::channel(false);
        let requests = Arc::new(AtomicUsize::new(0));
        let route = Arc::new(GatedTextRoute {
            release: release_rx,
            requests: requests.clone(),
        });
        let runtime = HarnessRuntime::new(
            store.clone(),
            Arc::new(GatedResolver(route)),
            format!("interrupt-race-{iteration}"),
            30,
            1,
            10,
        );
        let barrier = Arc::new(Barrier::new(2));

        let runtime_task = {
            let barrier = barrier.clone();
            let workspace_id = workspace_id.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                runtime.run_once(Some(&workspace_id)).await
            })
        };
        let interrupt_task = {
            let barrier = barrier.clone();
            let store = store.clone();
            let workspace_id = workspace_id.clone();
            let session_id = session_id.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                let result = store
                    .append_events(
                        &workspace_id,
                        &session_id,
                        &[user_interrupt_event()],
                        None,
                        None,
                        "stress",
                    )
                    .await;
                let _ = release_tx.send(true);
                result
            })
        };

        let (run_result, interrupt_result) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(runtime_task, interrupt_task)
        })
        .await
        .unwrap_or_else(|_| panic!("iteration {iteration}: interrupt race timed out"));
        assert!(
            run_result.expect("runtime join").expect("runtime run"),
            "iteration {iteration}: run was not claimed"
        );
        assert_eq!(
            interrupt_result
                .expect("interrupt join")
                .expect("interrupt append")
                .len(),
            1,
            "iteration {iteration}"
        );

        let rows = store
            .load_all_session_events(&workspace_id, &session_id)
            .await
            .expect("events");
        let interrupt_seq = rows
            .iter()
            .find(|row| row.event_type == "user.interrupt")
            .expect("interrupt event")
            .seq;
        assert!(
            !rows
                .iter()
                .any(|row| row.event_type == "agent.message" && row.seq > interrupt_seq),
            "iteration {iteration}: agent response committed after interrupt: {rows:?}"
        );
        assert!(
            !rows.iter().any(|row| row.event_type == "agent.message"),
            "iteration {iteration}: gated response must never be committed: {rows:?}"
        );
        if requests.load(Ordering::SeqCst) == 0 {
            assert!(
                !rows
                    .iter()
                    .any(|row| row.event_type == "span.model_request_start"),
                "iteration {iteration}: model request started without provider call"
            );
        } else {
            let end = rows
                .iter()
                .find(|row| row.event_type == "span.model_request_end")
                .expect("model request end");
            assert_eq!(end.data["is_error"], true, "iteration {iteration}");
        }
        let session = store
            .get_session(&workspace_id, &session_id)
            .await
            .expect("session");
        assert_eq!(session.status, "idle", "iteration {iteration}");

        // A follow-up wake on interrupt may requeue the run; terminalize it so
        // the next iteration claims only its own new session run.
        sqlx::query(
            "UPDATE harness_runs \
             SET state = 'cancelled', runnable = false, wake_reason = NULL, \
                 lease_owner = NULL, lease_expires_at = NULL, \
                 completed_at = COALESCE(completed_at, now()) \
             WHERE workspace_id = $1 AND session_id = $2 \
               AND state NOT IN ('completed', 'cancelled', 'failed')",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .execute(store.pool())
        .await
        .expect("terminalize run");
    }
}
