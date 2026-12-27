// SPDX-License-Identifier: Apache-2.0

//! Scenario fixtures and assertions for multi-child thread cascade tests.

use ma_store::Store;
use ma_store::sessions::SessionThreadRow;
use serde_json::{Value, json};
use time::OffsetDateTime;

use super::super::{kms, new_session_input, session_lifecycle, unique};

struct ChildSpec<'a> {
    id: &'a str,
    spawn_seq: i64,
    status: &'a str,
    agent_name: Option<&'a str>,
    active_seconds: f64,
    active_since_seconds: Option<i64>,
    created_seconds_ago: i64,
    stop_reason: Option<Value>,
    stats: Option<Value>,
}

struct RunSpec<'a> {
    id: &'a str,
    thread_id: &'a str,
    state: &'a str,
    runnable: bool,
    wake_reason: Option<&'a str>,
    lease_owner: Option<&'a str>,
    lease_expires_soon: bool,
    completed: bool,
}

pub(super) struct Scenario {
    pub(super) workspace_id: String,
    pub(super) session_id: String,
    pub(super) resched_id: String,
    pub(super) running_id: String,
    pub(super) idle_id: String,
    pub(super) terminated_id: String,
    pub(super) other_session_id: String,
    pub(super) other_child_id: String,
    pub(super) resched_run: String,
    pub(super) running_run: String,
    pub(super) idle_run: String,
    pub(super) terminated_run: String,
    pub(super) other_run: String,
}

async fn insert_child(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
    primary: &str,
    spec: &ChildSpec<'_>,
) {
    let snapshot = match spec.agent_name {
        Some(name) => json!({"name": name}),
        None => json!({}),
    };
    sqlx::query(
        "INSERT INTO session_threads \
         (id, workspace_id, session_id, parent_thread_id, spawn_seq, status, agent_snapshot, \
          stop_reason, active_since, active_seconds, stats, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, \
                 CASE WHEN $9::bigint IS NULL THEN NULL \
                      ELSE now() - ($9::double precision * interval '1 second') END, \
                 $10, $11, now() - ($12::double precision * interval '1 second'))",
    )
    .bind(spec.id)
    .bind(workspace_id)
    .bind(session_id)
    .bind(primary)
    .bind(spec.spawn_seq)
    .bind(spec.status)
    .bind(snapshot)
    .bind(&spec.stop_reason)
    .bind(spec.active_since_seconds)
    .bind(spec.active_seconds)
    .bind(&spec.stats)
    .bind(spec.created_seconds_ago as f64)
    .execute(store.pool())
    .await
    .expect("insert child thread");
}

async fn insert_run(store: &Store, workspace_id: &str, session_id: &str, spec: &RunSpec<'_>) {
    sqlx::query(
        "INSERT INTO harness_runs \
         (id, workspace_id, session_id, thread_id, turn_start_seq, state, runnable, \
          wake_reason, cursor_seq, lease_owner, lease_expires_at, completed_at) \
         VALUES ($1, $2, $3, $4, 1, $5, $6, $7, 0, $8, \
                 CASE WHEN $9::bool THEN now() + interval '5 minutes' ELSE NULL END, \
                 CASE WHEN $10::bool THEN now() ELSE NULL END)",
    )
    .bind(spec.id)
    .bind(workspace_id)
    .bind(session_id)
    .bind(spec.thread_id)
    .bind(spec.state)
    .bind(spec.runnable)
    .bind(spec.wake_reason)
    .bind(spec.lease_owner)
    .bind(spec.lease_expires_soon)
    .bind(spec.completed)
    .execute(store.pool())
    .await
    .expect("insert harness run");
}

async fn insert_tool_call(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
    thread_id: &str,
    run_id: &str,
    name: &str,
    state: &str,
) {
    let tool_use_id = tool_id(session_id, name);
    sqlx::query(
        "INSERT INTO harness_tool_calls \
         (tool_use_id, workspace_id, session_id, thread_id, run_id, family, name, state) \
         VALUES ($1, $2, $3, $4, $5, 'builtin', 'tool', $6)",
    )
    .bind(tool_use_id)
    .bind(workspace_id)
    .bind(session_id)
    .bind(thread_id)
    .bind(run_id)
    .bind(state)
    .execute(store.pool())
    .await
    .expect("insert tool call");
}

fn tool_id(session_id: &str, name: &str) -> String {
    format!("{session_id}_tool_{name}")
}

pub(super) async fn seed_scenario(store: &Store) -> Scenario {
    let (workspace_id, session_id, env_id) = session_lifecycle::claimable_session(store).await;
    let agent_id: String =
        sqlx::query_scalar("SELECT agent_id FROM sessions WHERE workspace_id = $1 AND id = $2")
            .bind(&workspace_id)
            .bind(&session_id)
            .fetch_one(store.pool())
            .await
            .expect("session agent id");
    let other_input = new_session_input(&workspace_id, &agent_id, &env_id, Vec::new());
    let other_session_id = other_input.id.clone();
    store
        .create_session(&other_input, &kms(), "test")
        .await
        .expect("create other session");
    let primary = store
        .session_primary_thread_id(&workspace_id, &session_id)
        .await
        .expect("primary thread");
    let other_primary = store
        .session_primary_thread_id(&workspace_id, &other_session_id)
        .await
        .expect("other primary thread");

    let resched_id = unique("thrd_resched");
    let running_id = unique("thrd_running");
    let idle_id = unique("thrd_idle");
    let terminated_id = unique("thrd_terminated");
    let other_child_id = unique("thrd_other");
    let children = [
        ChildSpec {
            id: &resched_id,
            spawn_seq: 1,
            status: "rescheduling",
            agent_name: Some("Researcher"),
            active_seconds: 4.25,
            active_since_seconds: None,
            created_seconds_ago: 25,
            stop_reason: Some(json!({"type": "end_turn"})),
            stats: None,
        },
        ChildSpec {
            id: &running_id,
            spawn_seq: 2,
            status: "running",
            agent_name: Some("Coder"),
            active_seconds: 1.5,
            active_since_seconds: Some(30),
            created_seconds_ago: 45,
            stop_reason: None,
            stats: None,
        },
        ChildSpec {
            id: &idle_id,
            spawn_seq: 3,
            status: "idle",
            agent_name: None,
            active_seconds: 0.75,
            active_since_seconds: None,
            created_seconds_ago: 15,
            stop_reason: Some(json!({"type": "requires_action", "event_ids": ["sevt_wait"]})),
            stats: None,
        },
        ChildSpec {
            id: &terminated_id,
            spawn_seq: 4,
            status: "terminated",
            agent_name: Some("Done"),
            active_seconds: 7.0,
            active_since_seconds: None,
            created_seconds_ago: 60,
            stop_reason: Some(json!({"type": "cancelled"})),
            stats: Some(json!({
                "duration_seconds": 60.0,
                "startup_seconds": 3.0,
                "active_seconds": 7.0
            })),
        },
    ];
    for child in &children {
        insert_child(store, &workspace_id, &session_id, &primary, child).await;
    }
    insert_child(
        store,
        &workspace_id,
        &other_session_id,
        &other_primary,
        &ChildSpec {
            id: &other_child_id,
            spawn_seq: 1,
            status: "running",
            agent_name: Some("Other"),
            active_seconds: 2.0,
            active_since_seconds: Some(10),
            created_seconds_ago: 20,
            stop_reason: None,
            stats: None,
        },
    )
    .await;

    let resched_run = unique("hrun_resched");
    let running_run = unique("hrun_running");
    let idle_run = unique("hrun_idle");
    let terminated_run = unique("hrun_terminated");
    let other_run = unique("hrun_other");
    let runs = [
        RunSpec {
            id: &resched_run,
            thread_id: &resched_id,
            state: "queued",
            runnable: true,
            wake_reason: Some("user.message"),
            lease_owner: None,
            lease_expires_soon: false,
            completed: false,
        },
        RunSpec {
            id: &running_run,
            thread_id: &running_id,
            state: "running",
            runnable: true,
            wake_reason: Some("work_expired"),
            lease_owner: Some("child-owner"),
            lease_expires_soon: true,
            completed: false,
        },
        RunSpec {
            id: &idle_run,
            thread_id: &idle_id,
            state: "waiting_thread",
            runnable: true,
            wake_reason: Some("user.message"),
            lease_owner: None,
            lease_expires_soon: false,
            completed: false,
        },
        RunSpec {
            id: &terminated_run,
            thread_id: &terminated_id,
            state: "completed",
            runnable: false,
            wake_reason: None,
            lease_owner: None,
            lease_expires_soon: false,
            completed: true,
        },
        RunSpec {
            id: &other_run,
            thread_id: &other_child_id,
            state: "queued",
            runnable: true,
            wake_reason: Some("user.message"),
            lease_owner: None,
            lease_expires_soon: false,
            completed: false,
        },
    ];
    for run in &runs {
        let session = if run.id == other_run.as_str() {
            &other_session_id
        } else {
            &session_id
        };
        insert_run(store, &workspace_id, session, run).await;
    }

    let tool_calls = [
        (&resched_id, &resched_run, "resched_dispatch", "dispatched"),
        (&resched_id, &resched_run, "resched_done", "completed"),
        (
            &resched_id,
            &resched_run,
            "resched_confirm",
            "pending_confirmation",
        ),
        (&running_id, &running_run, "running_wait", "waiting_thread"),
        (&idle_id, &idle_run, "idle_custom", "waiting_custom_result"),
        (
            &terminated_id,
            &terminated_run,
            "term_pending",
            "pending_confirmation",
        ),
        (&other_child_id, &other_run, "other_dispatch", "dispatched"),
    ];
    for (thread_id, run_id, name, state) in tool_calls {
        let session = if thread_id.as_str() == other_child_id {
            &other_session_id
        } else {
            &session_id
        };
        insert_tool_call(
            store,
            &workspace_id,
            session,
            thread_id,
            run_id,
            name,
            state,
        )
        .await;
    }

    Scenario {
        workspace_id,
        session_id,
        resched_id,
        running_id,
        idle_id,
        terminated_id,
        other_session_id,
        other_child_id,
        resched_run,
        running_run,
        idle_run,
        terminated_run,
        other_run,
    }
}

pub(super) fn assert_frozen_child(
    row: &SessionThreadRow,
    active_min: f64,
    active_max: f64,
    duration_min: f64,
) {
    assert_eq!(row.status, "terminated", "{row:?}");
    assert!(row.stop_reason.is_none(), "{row:?}");
    assert!(row.active_since.is_none(), "{row:?}");
    assert!(
        row.active_seconds >= active_min && row.active_seconds <= active_max,
        "active {} not in [{active_min}, {active_max}]: {row:?}",
        row.active_seconds
    );
    let stats = row.stats.as_ref().expect("stats");
    let stats_active = stats["active_seconds"]
        .as_f64()
        .expect("stats.active_seconds");
    assert!(
        (stats_active - row.active_seconds).abs() < 1e-9,
        "stats active {stats_active} != row active {}: {row:?}",
        row.active_seconds
    );
    assert_eq!(stats["startup_seconds"].as_f64(), Some(0.0));
    let duration = stats["duration_seconds"]
        .as_f64()
        .expect("stats.duration_seconds");
    assert!(
        duration >= duration_min && duration <= duration_min + 15.0,
        "duration {duration} not near {duration_min}: {row:?}"
    );
}

pub(super) async fn thread(
    store: &Store,
    ws: &str,
    session_id: &str,
    id: &str,
) -> SessionThreadRow {
    store
        .get_session_thread(ws, session_id, id)
        .await
        .expect("thread row")
}

pub(super) async fn terminated_events(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
) -> Vec<(Option<String>, String, Value, i64)> {
    sqlx::query_as(
        "SELECT thread_id, id, data, seq FROM session_events \
         WHERE workspace_id = $1 AND session_id = $2 \
           AND type = 'session.thread_status_terminated' \
         ORDER BY seq ASC",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_all(store.pool())
    .await
    .expect("terminated events")
}

pub(super) fn assert_event_sequence(
    events: &[(Option<String>, String, Value, i64)],
    expected: &[(&str, &str)],
) {
    assert_eq!(events.len(), expected.len(), "{events:?}");
    let mut previous_seq: Option<i64> = None;
    let mut processed_at: Option<&str> = None;
    for (event, (expected_thread, expected_name)) in events.iter().zip(expected) {
        let (thread_id, event_id, data, seq) = event;
        assert_eq!(thread_id.as_deref(), Some(*expected_thread));
        assert_eq!(
            data["type"].as_str(),
            Some("session.thread_status_terminated")
        );
        assert_eq!(data["session_thread_id"].as_str(), Some(*expected_thread));
        assert_eq!(data["agent_name"].as_str(), Some(*expected_name));
        assert_eq!(data["id"].as_str(), Some(event_id.as_str()));
        if let Some(previous) = previous_seq {
            assert!(
                seq > &previous,
                "event seq {seq} after {previous}: {events:?}"
            );
        }
        previous_seq = Some(*seq);
        let ts = data["processed_at"].as_str().expect("processed_at");
        if let Some(first) = processed_at {
            assert_eq!(first, ts, "batched events share one timestamp");
        } else {
            processed_at = Some(ts);
        }
    }
}

pub(super) async fn tool_state(store: &Store, session_id: &str, name: &str) -> String {
    sqlx::query_scalar("SELECT state FROM harness_tool_calls WHERE tool_use_id = $1")
        .bind(tool_id(session_id, name))
        .fetch_one(store.pool())
        .await
        .expect("tool call state")
}

async fn run_row(
    store: &Store,
    run_id: &str,
) -> (
    String,
    bool,
    Option<String>,
    Option<String>,
    Option<OffsetDateTime>,
    Option<OffsetDateTime>,
) {
    sqlx::query_as(
        "SELECT state, runnable, wake_reason, lease_owner, lease_expires_at, completed_at \
         FROM harness_runs WHERE id = $1",
    )
    .bind(run_id)
    .fetch_one(store.pool())
    .await
    .expect("run row")
}

pub(super) async fn assert_cancelled_run(store: &Store, run_id: &str, expected_wake: Option<&str>) {
    let (state, runnable, wake, owner, expires, completed) = run_row(store, run_id).await;
    assert_eq!(state, "cancelled", "{run_id}");
    assert!(!runnable, "{run_id}");
    assert_eq!(wake.as_deref(), expected_wake, "{run_id}");
    assert_eq!(owner, None, "{run_id}");
    assert!(expires.is_none(), "{run_id}");
    assert!(completed.is_some(), "{run_id}");
}

pub(super) async fn assert_untouched_run(
    store: &Store,
    run_id: &str,
    state: &str,
    runnable: bool,
    wake: Option<&str>,
    completed: bool,
) {
    let (actual_state, actual_runnable, actual_wake, owner, expires, actual_completed) =
        run_row(store, run_id).await;
    assert_eq!(actual_state, state, "{run_id}");
    assert_eq!(actual_runnable, runnable, "{run_id}");
    assert_eq!(actual_wake.as_deref(), wake, "{run_id}");
    assert_eq!(owner, None, "{run_id}");
    assert!(expires.is_none(), "{run_id}");
    assert_eq!(actual_completed.is_some(), completed, "{run_id}");
}

pub(super) async fn assert_other_session_untouched(store: &Store, scenario: &Scenario) {
    let other = thread(
        store,
        &scenario.workspace_id,
        &scenario.other_session_id,
        &scenario.other_child_id,
    )
    .await;
    assert_eq!(other.status, "running", "{other:?}");
    assert_eq!(other.active_seconds, 2.0);
    assert!(other.active_since.is_some());
    assert_untouched_run(
        store,
        &scenario.other_run,
        "queued",
        true,
        Some("user.message"),
        false,
    )
    .await;
    assert_eq!(
        tool_state(store, &scenario.other_session_id, "other_dispatch").await,
        "dispatched"
    );
}

pub(super) async fn assert_terminated_child_untouched(store: &Store, scenario: &Scenario) {
    let row = thread(
        store,
        &scenario.workspace_id,
        &scenario.session_id,
        &scenario.terminated_id,
    )
    .await;
    assert_eq!(row.status, "terminated");
    assert_eq!(row.stop_reason, Some(json!({"type": "cancelled"})));
    assert_eq!(row.active_seconds, 7.0);
    assert_eq!(
        row.stats,
        Some(json!({
            "duration_seconds": 60.0,
            "startup_seconds": 3.0,
            "active_seconds": 7.0
        }))
    );
    assert!(row.archived_at.is_none());
    assert_eq!(
        tool_state(store, &scenario.session_id, "term_pending").await,
        "pending_confirmation"
    );
    assert_untouched_run(
        store,
        &scenario.terminated_run,
        "completed",
        false,
        None,
        true,
    )
    .await;
}
