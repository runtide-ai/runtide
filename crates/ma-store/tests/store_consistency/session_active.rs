// SPDX-License-Identifier: Apache-2.0

//! Session active-seconds accounting across status transitions, archive,
//! multiagent aggregate intervals, workspace isolation, and concurrency.

use ma_store::harness::{HarnessCommit, HarnessSessionUpdate, HarnessThreadUpdate};
use serde_json::{Value, json};
use time::{Duration, OffsetDateTime};

use super::{
    default_agent_config, seed_workspace, session_lifecycle, setup, shared_access, unique,
};

#[path = "session_active/support.rs"]
mod support;
use support::*;

#[tokio::test]
async fn status_transitions_accumulate_only_running_intervals() {
    let store = setup().await;
    let (workspace_id, session_id, _env_id) = idle_session(&store).await;
    sqlx::query(
        "UPDATE sessions SET created_at = now() - interval '60 seconds' \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .expect("backdate session start");

    let running = store
        .set_session_status(&workspace_id, &session_id, "running", None, "test")
        .await
        .expect("idle -> running");
    assert_eq!(running.status, "running");
    let started = running.active_since.expect("running active_since");
    assert_eq!(running.active_seconds, 0.0);
    let running_event =
        latest_event_data(&store, &workspace_id, &session_id, "session.status_running").await;
    assert_same_clock(
        event_time(&running_event),
        started,
        "idle->running timestamp",
    );

    backdate_running_session(&store, &workspace_id, &session_id, 4).await;
    let reschedule_since = session_row(&store, &workspace_id, &session_id)
        .await
        .active_since
        .expect("running interval before reschedule");
    let rescheduled = store
        .set_session_status(&workspace_id, &session_id, "rescheduling", None, "test")
        .await
        .expect("running -> rescheduling");
    assert_eq!(rescheduled.status, "rescheduling");
    assert!(rescheduled.active_since.is_none());
    assert!(
        rescheduled.active_seconds >= 4.0 && rescheduled.active_seconds < 12.0,
        "{rescheduled:?}"
    );
    let rescheduled_event = latest_event_data(
        &store,
        &workspace_id,
        &session_id,
        "session.status_rescheduled",
    )
    .await;
    assert_settlement_matches_event(
        rescheduled.active_seconds,
        reschedule_since,
        event_time(&rescheduled_event),
        "running->rescheduling settlement",
    );
    let first_total = rescheduled.active_seconds;

    let running_again = store
        .set_session_status(&workspace_id, &session_id, "running", None, "test")
        .await
        .expect("rescheduling -> running");
    assert!(running_again.active_since.is_some());
    assert_eq!(running_again.active_seconds, first_total);

    backdate_running_session(&store, &workspace_id, &session_id, 3).await;
    let idle_since = session_row(&store, &workspace_id, &session_id)
        .await
        .active_since
        .expect("running interval before idle");
    let requires_action = json!({"type": "requires_action", "event_ids": ["sevt_block"]});
    let idle = store
        .set_session_status(
            &workspace_id,
            &session_id,
            "idle",
            Some(requires_action.clone()),
            "test",
        )
        .await
        .expect("running -> idle requires_action");
    assert_eq!(idle.status, "idle");
    assert_eq!(idle.stop_reason.as_ref(), Some(&requires_action));
    assert!(idle.active_since.is_none());
    assert!(
        idle.active_seconds >= first_total + 3.0 && idle.active_seconds < first_total + 12.0,
        "{idle:?}"
    );
    let idle_event =
        latest_event_data(&store, &workspace_id, &session_id, "session.status_idle").await;
    assert_settlement_matches_event(
        idle.active_seconds - first_total,
        idle_since,
        event_time(&idle_event),
        "running->idle requires_action settlement",
    );
    assert_active_within_duration(&idle);
    let second_total = idle.active_seconds;

    store
        .set_session_status(&workspace_id, &session_id, "running", None, "test")
        .await
        .expect("idle -> running");
    backdate_running_session(&store, &workspace_id, &session_id, 2).await;
    let terminated_since = session_row(&store, &workspace_id, &session_id)
        .await
        .active_since
        .expect("running interval before terminate");
    let terminated = store
        .set_session_status(&workspace_id, &session_id, "terminated", None, "test")
        .await
        .expect("running -> terminated");
    assert_eq!(terminated.status, "terminated");
    assert!(terminated.active_since.is_none());
    assert!(
        terminated.active_seconds >= second_total + 2.0
            && terminated.active_seconds < second_total + 12.0,
        "{terminated:?}"
    );
    let terminated_event = latest_event_data(
        &store,
        &workspace_id,
        &session_id,
        "session.status_terminated",
    )
    .await;
    assert_settlement_matches_event(
        terminated.active_seconds - second_total,
        terminated_since,
        event_time(&terminated_event),
        "running->terminated settlement",
    );
    assert_active_within_duration(&terminated);

    // Repeated terminal-adjacent archive writes never add active time.
    let access = shared_access(&workspace_id);
    let archived = store
        .authorized_archive_session(&access.as_access(), &session_id)
        .await
        .expect("archive terminated");
    assert_eq!(archived.active_seconds, terminated.active_seconds);
    assert!(archived.archived_at.is_some());
    let rearchived = store
        .authorized_archive_session(&access.as_access(), &session_id)
        .await
        .expect("repeat archive terminated");
    assert_eq!(rearchived.active_seconds, terminated.active_seconds);
    assert_eq!(rearchived.archived_at, archived.archived_at);
}

#[tokio::test]
async fn stale_future_and_negative_active_values_are_clamped() {
    let store = setup().await;
    let (workspace_id, session_id, _env_id) = idle_session(&store).await;
    store
        .set_session_status(&workspace_id, &session_id, "running", None, "test")
        .await
        .expect("running");

    sqlx::query(
        "UPDATE sessions \
         SET active_since = now() + interval '30 seconds', active_seconds = -4 \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .expect("corrupt active columns");

    let idle = store
        .set_session_status(&workspace_id, &session_id, "idle", None, "test")
        .await
        .expect("running -> idle");
    assert_eq!(idle.active_seconds, 0.0);
    assert!(idle.active_since.is_none());

    // A stale interval on a non-running row is replaced when a new interval starts.
    sqlx::query(
        "UPDATE sessions \
         SET status = 'idle', active_since = now() - interval '20 seconds', active_seconds = 0 \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .expect("plant stale interval");
    let before = OffsetDateTime::now_utc();
    let running = store
        .set_session_status(&workspace_id, &session_id, "running", None, "test")
        .await
        .expect("idle -> running");
    let started = running.active_since.expect("active_since");
    assert!(
        started >= before - Duration::seconds(1),
        "stale interval was not replaced: {started:?} before {before:?}"
    );
    assert_eq!(running.active_seconds, 0.0);

    // A running row missing its interval start closes safely with its base value.
    sqlx::query(
        "UPDATE sessions SET status = 'running', active_since = NULL, active_seconds = 5 \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .expect("plant running row without interval");
    let closed = store
        .set_session_status(&workspace_id, &session_id, "idle", None, "test")
        .await
        .expect("running -> idle without interval");
    assert_eq!(closed.active_seconds, 5.0);
    assert!(closed.active_since.is_none());
}

#[tokio::test]
async fn archive_terminates_running_session_and_is_idempotent() {
    let store = setup().await;
    let (workspace_id, session_id, _env_id) = idle_session(&store).await;
    store
        .set_session_status(&workspace_id, &session_id, "running", None, "test")
        .await
        .expect("running");
    backdate_running_session(&store, &workspace_id, &session_id, 6).await;
    let primary_thread: String = sqlx::query_scalar(
        "SELECT id FROM session_threads \
         WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("primary thread");
    let child_id = unique("thrd_archive_active_child");
    sqlx::query(
        "INSERT INTO session_threads \
         (id, workspace_id, session_id, parent_thread_id, spawn_seq, status, agent_snapshot, \
          active_since, active_seconds, created_at) \
         VALUES ($1, $2, $3, $4, 1, 'running', '{}'::jsonb, \
                 now() - interval '6 seconds', 0, now() - interval '6 seconds')",
    )
    .bind(&child_id)
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&primary_thread)
    .execute(store.pool())
    .await
    .expect("spawn running child");
    let archived_since = session_row(&store, &workspace_id, &session_id)
        .await
        .active_since
        .expect("running session interval");
    let child_since = store
        .get_session_thread(&workspace_id, &session_id, &child_id)
        .await
        .expect("child before archive")
        .active_since
        .expect("running child interval");

    let access = shared_access(&workspace_id);
    let archived = store
        .authorized_archive_session(&access.as_access(), &session_id)
        .await
        .expect("archive running session");
    assert_eq!(archived.status, "terminated");
    let archived_at = archived.archived_at.expect("archived_at");
    let terminated_event: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM session_events \
         WHERE workspace_id = $1 AND session_id = $2 AND type = 'session.status_terminated'",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("terminated event count");
    assert_eq!(terminated_event, 1);
    assert!(archived.active_since.is_none());
    assert!(
        archived.active_seconds >= 6.0 && archived.active_seconds < 14.0,
        "{archived:?}"
    );
    assert_settlement_matches_event(
        archived.active_seconds,
        archived_since,
        archived_at,
        "archive session settlement",
    );
    assert_active_within_duration(&archived);

    let child = store
        .get_session_thread(&workspace_id, &session_id, &child_id)
        .await
        .expect("archived child");
    assert_eq!(child.status, "terminated");
    let child_event = thread_event_data(
        &store,
        &workspace_id,
        &session_id,
        &child_id,
        "session.thread_status_terminated",
    )
    .await;
    let child_event_time = event_time(&child_event);
    assert_same_clock(
        child_event_time,
        archived_at,
        "session archive and child termination event",
    );
    assert_settlement_matches_event(
        child.active_seconds,
        child_since,
        child_event_time,
        "archived child settlement",
    );

    let second = store
        .authorized_archive_session(&access.as_access(), &session_id)
        .await
        .expect("repeat archive");
    assert_eq!(second.active_seconds, archived.active_seconds);
    assert_eq!(second.archived_at, archived.archived_at);
}

#[tokio::test]
async fn harness_turns_accumulate_only_running_time_across_idle_gaps() {
    let store = setup().await;
    let (workspace_id, session_id, _env_id) = session_lifecycle::claimable_session(&store).await;
    let claimed = store
        .claim_harness_run(Some(&workspace_id), "active-turn-owner", 300)
        .await
        .expect("claim")
        .expect("queued run");

    store
        .with_workspace_context(&workspace_id, async {
            store
                .commit_harness(
                    &claimed.lease,
                    HarnessCommit {
                        session: Some(HarnessSessionUpdate {
                            status: Some("running".to_owned()),
                            stop_reason: Some(Value::Null),
                            usage: None,
                        }),
                        thread: Some(HarnessThreadUpdate {
                            status: Some("running".to_owned()),
                            stop_reason: Some(Value::Null),
                            snapshot_usage: false,
                        }),
                        ..Default::default()
                    },
                )
                .await
                .expect("turn 1 running")
        })
        .await;
    backdate_running_session(&store, &workspace_id, &session_id, 5).await;

    store
        .with_workspace_context(&workspace_id, async {
            store
                .commit_harness(
                    &claimed.lease,
                    HarnessCommit {
                        session: Some(HarnessSessionUpdate {
                            status: Some("idle".to_owned()),
                            stop_reason: Some(json!({"type": "end_turn"})),
                            usage: None,
                        }),
                        thread: Some(HarnessThreadUpdate {
                            status: Some("idle".to_owned()),
                            stop_reason: Some(json!({"type": "end_turn"})),
                            snapshot_usage: true,
                        }),
                        ..Default::default()
                    },
                )
                .await
                .expect("turn 1 idle")
        })
        .await;
    let first_idle = session_row(&store, &workspace_id, &session_id).await;
    assert_eq!(first_idle.status, "idle");
    assert!(first_idle.active_since.is_none());
    assert!(
        first_idle.active_seconds >= 5.0 && first_idle.active_seconds < 15.0,
        "{first_idle:?}"
    );
    assert_active_within_duration(&first_idle);

    // Long idle wall time grows duration but must not grow active time.
    sqlx::query(
        "UPDATE sessions SET created_at = now() - interval '100 seconds' \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .expect("stretch idle duration");
    let still_idle = session_row(&store, &workspace_id, &session_id).await;
    assert_eq!(still_idle.active_seconds, first_idle.active_seconds);
    assert!(still_idle.active_since.is_none());

    store
        .with_workspace_context(&workspace_id, async {
            store
                .commit_harness(
                    &claimed.lease,
                    HarnessCommit {
                        session: Some(HarnessSessionUpdate {
                            status: Some("running".to_owned()),
                            stop_reason: Some(Value::Null),
                            usage: None,
                        }),
                        thread: Some(HarnessThreadUpdate {
                            status: Some("running".to_owned()),
                            stop_reason: Some(Value::Null),
                            snapshot_usage: false,
                        }),
                        ..Default::default()
                    },
                )
                .await
                .expect("turn 2 running")
        })
        .await;
    let turn_two_running = session_row(&store, &workspace_id, &session_id).await;
    assert!(turn_two_running.active_since.is_some());
    assert_eq!(turn_two_running.active_seconds, first_idle.active_seconds);
    backdate_running_session(&store, &workspace_id, &session_id, 3).await;

    store
        .with_workspace_context(&workspace_id, async {
            store
                .commit_harness(
                    &claimed.lease,
                    HarnessCommit {
                        session: Some(HarnessSessionUpdate {
                            status: Some("idle".to_owned()),
                            stop_reason: Some(json!({"type": "end_turn"})),
                            usage: None,
                        }),
                        thread: Some(HarnessThreadUpdate {
                            status: Some("idle".to_owned()),
                            stop_reason: Some(json!({"type": "end_turn"})),
                            snapshot_usage: true,
                        }),
                        ..Default::default()
                    },
                )
                .await
                .expect("turn 2 idle")
        })
        .await;
    let final_row = session_row(&store, &workspace_id, &session_id).await;
    assert_eq!(final_row.status, "idle");
    assert!(final_row.active_since.is_none());
    assert!(
        final_row.active_seconds >= first_idle.active_seconds + 3.0
            && final_row.active_seconds < first_idle.active_seconds + 12.0,
        "turn 2 active {} vs turn 1 {}",
        final_row.active_seconds,
        first_idle.active_seconds
    );
    assert_active_within_duration(&final_row);
}

#[tokio::test]
async fn multiagent_session_active_counts_union_not_thread_sum() {
    let store = setup().await;
    let (workspace_id, session_id, _env_id) = session_lifecycle::claimable_session(&store).await;
    let claimed = store
        .claim_harness_run(Some(&workspace_id), "multi-active-owner", 300)
        .await
        .expect("claim")
        .expect("queued run");

    store
        .with_workspace_context(&workspace_id, async {
            store
                .commit_harness(
                    &claimed.lease,
                    HarnessCommit {
                        session: Some(HarnessSessionUpdate {
                            status: Some("running".to_owned()),
                            stop_reason: Some(Value::Null),
                            usage: None,
                        }),
                        thread: Some(HarnessThreadUpdate {
                            status: Some("running".to_owned()),
                            stop_reason: Some(Value::Null),
                            snapshot_usage: false,
                        }),
                        ..Default::default()
                    },
                )
                .await
                .expect("start primary")
        })
        .await;
    let primary_thread: String = sqlx::query_scalar(
        "SELECT id FROM session_threads \
         WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("primary thread");

    sqlx::query(
        "WITH marker AS (SELECT now() - interval '30 seconds' AS ts) \
         UPDATE sessions \
         SET active_since = (SELECT ts FROM marker), \
             created_at = LEAST(created_at, (SELECT ts FROM marker)) \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .expect("backdate session interval");
    sqlx::query(
        "UPDATE session_threads \
         SET active_since = (SELECT active_since FROM sessions \
                             WHERE workspace_id = $1 AND id = $2), \
             created_at = LEAST(created_at, (SELECT active_since FROM sessions \
                             WHERE workspace_id = $1 AND id = $2)) \
         WHERE workspace_id = $1 AND session_id = $2 AND id = $3",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&primary_thread)
    .execute(store.pool())
    .await
    .expect("backdate primary thread interval");

    let child_id = unique("thrd_active_child");
    sqlx::query(
        "INSERT INTO session_threads \
         (id, workspace_id, session_id, parent_thread_id, spawn_seq, status, agent_snapshot, \
          active_since, active_seconds, created_at) \
         VALUES ($1, $2, $3, $4, 1, 'running', '{}'::jsonb, \
                 (SELECT active_since FROM sessions WHERE workspace_id = $2 AND id = $3), 0, \
                 (SELECT active_since FROM sessions WHERE workspace_id = $2 AND id = $3))",
    )
    .bind(&child_id)
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&primary_thread)
    .execute(store.pool())
    .await
    .expect("spawn running child");
    let child_since = store
        .get_session_thread(&workspace_id, &session_id, &child_id)
        .await
        .expect("child before archive")
        .active_since
        .expect("running child interval");

    let access = shared_access(&workspace_id);
    let child = store
        .authorized_archive_session_thread(&access.as_access(), &session_id, &child_id)
        .await
        .expect("archive child");
    assert_eq!(child.status, "terminated");
    assert!(
        child.active_seconds >= 29.0 && child.active_seconds < 45.0,
        "{child:?}"
    );
    let child_event = thread_event_data(
        &store,
        &workspace_id,
        &session_id,
        &child_id,
        "session.thread_status_terminated",
    )
    .await;
    let child_event_time = event_time(&child_event);
    let child_archived_at = child.archived_at.expect("child archived_at");
    assert_same_clock(
        child_event_time,
        child_archived_at,
        "child archive and termination event",
    );
    assert_settlement_matches_event(
        child.active_seconds,
        child_since,
        child_event_time,
        "child thread archive settlement",
    );

    // Archiving a child while the primary stays running recalculates the same
    // aggregate status; the session interval must stay open and uncounted.
    let during = session_row(&store, &workspace_id, &session_id).await;
    assert_eq!(during.status, "running");
    assert_eq!(during.active_seconds, 0.0);
    assert!(during.active_since.is_some());
    let session_since = during.active_since.expect("running session interval");

    store
        .with_workspace_context(&workspace_id, async {
            store
                .commit_harness(
                    &claimed.lease,
                    HarnessCommit {
                        thread: Some(HarnessThreadUpdate {
                            status: Some("idle".to_owned()),
                            stop_reason: Some(json!({"type": "end_turn"})),
                            snapshot_usage: true,
                        }),
                        recompute_session_aggregate: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("aggregate idle")
        })
        .await;

    let final_row = session_row(&store, &workspace_id, &session_id).await;
    assert_eq!(final_row.status, "idle");
    assert!(final_row.active_since.is_none());
    assert!(
        final_row.active_seconds >= 29.0 && final_row.active_seconds < 45.0,
        "union interval must not sum thread active intervals: {:?} child {}",
        final_row.active_seconds,
        child.active_seconds
    );
    let idle_event =
        latest_event_data(&store, &workspace_id, &session_id, "session.status_idle").await;
    assert_settlement_matches_event(
        final_row.active_seconds,
        session_since,
        event_time(&idle_event),
        "aggregate idle event and session settlement",
    );
    assert_active_within_duration(&final_row);
}

#[tokio::test]
async fn concurrent_transitions_settle_active_interval_once() {
    let store = setup().await;
    let (workspace_id, session_id, _env_id) = idle_session(&store).await;
    sqlx::query(
        "UPDATE sessions SET created_at = now() - interval '60 seconds' \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .expect("backdate session start");
    store
        .set_session_status(&workspace_id, &session_id, "running", None, "test")
        .await
        .expect("running");
    backdate_running_session(&store, &workspace_id, &session_id, 10).await;

    let (first, second) = tokio::join!(
        store.set_session_status(&workspace_id, &session_id, "idle", None, "test"),
        store.set_session_status(&workspace_id, &session_id, "idle", None, "test"),
    );
    let outcomes = [first, second];
    assert_eq!(
        outcomes.iter().filter(|outcome| outcome.is_ok()).count(),
        1,
        "exactly one concurrent transition may win: {outcomes:?}"
    );
    assert!(
        outcomes
            .iter()
            .any(|outcome| matches!(outcome, Err(ma_store::StoreError::Invalid(_))))
    );
    let row = session_row(&store, &workspace_id, &session_id).await;
    assert_eq!(row.status, "idle");
    assert!(row.active_since.is_none());
    assert!(
        row.active_seconds >= 10.0 && row.active_seconds < 20.0,
        "{row:?}"
    );

    store
        .set_session_status(&workspace_id, &session_id, "running", None, "test")
        .await
        .expect("second running interval");
    backdate_running_session(&store, &workspace_id, &session_id, 8).await;
    let fixture = shared_access(&workspace_id);
    let access = fixture.as_access();
    let (archive_a, archive_b) = tokio::join!(
        store.authorized_archive_session(&access, &session_id),
        store.authorized_archive_session(&access, &session_id),
    );
    let archive_a = archive_a.expect("archive a");
    let archive_b = archive_b.expect("archive b");
    assert_eq!(archive_a.active_seconds, archive_b.active_seconds);
    assert!(
        archive_a.active_seconds >= row.active_seconds + 8.0
            && archive_a.active_seconds < row.active_seconds + 20.0,
        "double-settled interval: {} -> {}",
        row.active_seconds,
        archive_a.active_seconds
    );
}

#[tokio::test]
async fn active_accounting_is_workspace_scoped() {
    let store = setup().await;
    let (workspace_id, session_id, _env_id) = idle_session(&store).await;
    let other_workspace = unique("ws_active_other");
    let other_agent = unique("agt_active_other");
    let other_env = unique("env_active_other");
    seed_workspace(
        &store,
        &other_workspace,
        &other_agent,
        &other_env,
        &default_agent_config(),
    )
    .await;

    store
        .set_session_status(&workspace_id, &session_id, "running", None, "test")
        .await
        .expect("running");
    backdate_running_session(&store, &workspace_id, &session_id, 5).await;

    assert!(matches!(
        store
            .set_session_status(&other_workspace, &session_id, "idle", None, "test")
            .await,
        Err(ma_store::StoreError::NotFound)
    ));
    let other_access = shared_access(&other_workspace);
    assert!(matches!(
        store
            .authorized_archive_session(&other_access.as_access(), &session_id)
            .await,
        Err(ma_store::StoreError::NotFound)
    ));
    let row = session_row(&store, &workspace_id, &session_id).await;
    assert_eq!(row.status, "running");
    assert!(row.active_since.is_some());
    assert_eq!(row.active_seconds, 0.0);
    assert!(row.archived_at.is_none());
}
