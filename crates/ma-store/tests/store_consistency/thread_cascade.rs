// SPDX-License-Identifier: Apache-2.0

//! Multi-child thread cascade cancellation/termination: batched stats alignment,
//! spawn-order event sequencing, tool-call/run cancellation, and isolation.

use ma_store::harness::{
    CancelChildrenMode, HarnessCommit, HarnessRunUpdate, HarnessSessionUpdate, HarnessThreadUpdate,
};
use serde_json::{Value, json};

use super::{session_lifecycle, setup, shared_access};

#[path = "thread_cascade/support.rs"]
mod support;
use support::*;

#[tokio::test]
async fn terminate_and_archive_cascades_batch_children_with_stats_and_spawn_order() {
    let store = setup().await;

    for archive in [false, true] {
        let scenario = seed_scenario(&store).await;
        if archive {
            let access = shared_access(&scenario.workspace_id);
            let row = store
                .authorized_archive_session(&access.as_access(), &scenario.session_id)
                .await
                .expect("archive session");
            assert!(row.archived_at.is_some());
        } else {
            let row = store
                .set_session_status(
                    &scenario.workspace_id,
                    &scenario.session_id,
                    "terminated",
                    Some(json!({"type": "user_confirmed"})),
                    "test",
                )
                .await
                .expect("terminate session");
            assert_eq!(row.stop_reason, None);
        }

        let resched = thread(
            &store,
            &scenario.workspace_id,
            &scenario.session_id,
            &scenario.resched_id,
        )
        .await;
        assert_frozen_child(&resched, 4.25, 4.25, 24.0);
        let running = thread(
            &store,
            &scenario.workspace_id,
            &scenario.session_id,
            &scenario.running_id,
        )
        .await;
        assert_frozen_child(&running, 30.5, 60.5, 44.0);
        let idle = thread(
            &store,
            &scenario.workspace_id,
            &scenario.session_id,
            &scenario.idle_id,
        )
        .await;
        assert_frozen_child(&idle, 0.75, 0.75, 14.0);
        assert_terminated_child_untouched(&store, &scenario).await;
        assert_other_session_untouched(&store, &scenario).await;

        let events = terminated_events(&store, &scenario.workspace_id, &scenario.session_id).await;
        assert_event_sequence(
            &events,
            &[
                (&scenario.resched_id, "Researcher"),
                (&scenario.running_id, "Coder"),
                (&scenario.idle_id, "agent"),
            ],
        );

        let sid = &scenario.session_id;
        assert_eq!(
            tool_state(&store, sid, "resched_dispatch").await,
            "cancelled"
        );
        assert_eq!(
            tool_state(&store, sid, "resched_confirm").await,
            "cancelled"
        );
        assert_eq!(tool_state(&store, sid, "resched_done").await, "completed");
        assert_eq!(tool_state(&store, sid, "running_wait").await, "cancelled");
        assert_eq!(tool_state(&store, sid, "idle_custom").await, "cancelled");
        assert_cancelled_run(&store, &scenario.resched_run, None).await;
        assert_cancelled_run(&store, &scenario.running_run, None).await;
        assert_cancelled_run(&store, &scenario.idle_run, None).await;
    }
}

#[tokio::test]
async fn commit_all_active_cancel_batches_running_and_rescheduling_children_only() {
    let store = setup().await;
    let scenario = seed_scenario(&store).await;
    let claimed = store
        .claim_harness_run(Some(&scenario.workspace_id), "cascade-owner", 300)
        .await
        .expect("claim")
        .expect("queued primary run");

    store
        .with_workspace_context(&scenario.workspace_id, async {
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
                        cancel_children: CancelChildrenMode::AllActive,
                        run: HarnessRunUpdate {
                            state: Some("completed".to_owned()),
                            release_lease: true,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
                .await
                .expect("commit cancelling children")
        })
        .await;

    let sid = &scenario.session_id;
    let resched = thread(&store, &scenario.workspace_id, sid, &scenario.resched_id).await;
    assert_frozen_child(&resched, 4.25, 4.25, 24.0);
    let running = thread(&store, &scenario.workspace_id, sid, &scenario.running_id).await;
    assert_frozen_child(&running, 30.5, 60.5, 44.0);
    let idle = thread(&store, &scenario.workspace_id, sid, &scenario.idle_id).await;
    assert_eq!(idle.status, "idle", "{idle:?}");
    assert_eq!(idle.active_seconds, 0.75);
    assert_eq!(
        idle.stop_reason,
        Some(json!({"type": "requires_action", "event_ids": ["sevt_wait"]}))
    );
    assert_terminated_child_untouched(&store, &scenario).await;
    assert_other_session_untouched(&store, &scenario).await;

    let events = terminated_events(&store, &scenario.workspace_id, sid).await;
    assert_event_sequence(
        &events,
        &[
            (&scenario.resched_id, "Researcher"),
            (&scenario.running_id, "Coder"),
        ],
    );

    assert_eq!(
        tool_state(&store, sid, "resched_dispatch").await,
        "cancelled"
    );
    assert_eq!(
        tool_state(&store, sid, "resched_confirm").await,
        "cancelled"
    );
    assert_eq!(tool_state(&store, sid, "resched_done").await, "completed");
    assert_eq!(tool_state(&store, sid, "running_wait").await, "cancelled");
    assert_eq!(
        tool_state(&store, sid, "idle_custom").await,
        "waiting_custom_result"
    );
    assert_cancelled_run(&store, &scenario.resched_run, Some("user.message")).await;
    assert_cancelled_run(&store, &scenario.running_run, Some("work_expired")).await;
    assert_untouched_run(
        &store,
        &scenario.idle_run,
        "waiting_thread",
        true,
        Some("user.message"),
        false,
    )
    .await;
}

#[tokio::test]
async fn commit_unsettled_target_cancels_only_requested_child_id() {
    let store = setup().await;
    let scenario = seed_scenario(&store).await;
    let claimed = store
        .claim_harness_run(Some(&scenario.workspace_id), "target-owner", 300)
        .await
        .expect("claim")
        .expect("queued primary run");

    store
        .with_workspace_context(&scenario.workspace_id, async {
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
                        cancel_children: CancelChildrenMode::UnsettledFromTurn,
                        cancel_child_thread_ids: vec![scenario.running_id.clone()],
                        run: HarnessRunUpdate {
                            state: Some("completed".to_owned()),
                            release_lease: true,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
                .await
                .expect("commit targeted cancel")
        })
        .await;

    let sid = &scenario.session_id;
    let running = thread(&store, &scenario.workspace_id, sid, &scenario.running_id).await;
    assert_frozen_child(&running, 30.5, 60.5, 44.0);
    let resched = thread(&store, &scenario.workspace_id, sid, &scenario.resched_id).await;
    assert_eq!(resched.status, "rescheduling", "{resched:?}");
    assert_eq!(resched.active_seconds, 4.25);
    let idle = thread(&store, &scenario.workspace_id, sid, &scenario.idle_id).await;
    assert_eq!(idle.status, "idle", "{idle:?}");
    let events = terminated_events(&store, &scenario.workspace_id, sid).await;
    assert_event_sequence(&events, &[(&scenario.running_id, "Coder")]);

    assert_eq!(
        tool_state(&store, sid, "resched_dispatch").await,
        "dispatched"
    );
    assert_eq!(tool_state(&store, sid, "running_wait").await, "cancelled");
    assert_eq!(
        tool_state(&store, sid, "idle_custom").await,
        "waiting_custom_result"
    );
    assert_untouched_run(
        &store,
        &scenario.resched_run,
        "queued",
        true,
        Some("user.message"),
        false,
    )
    .await;
    assert_cancelled_run(&store, &scenario.running_run, Some("work_expired")).await;
    assert_other_session_untouched(&store, &scenario).await;
}

#[tokio::test]
async fn cascade_termination_ignores_empty_child_sessions() {
    let store = setup().await;
    let (workspace_id, session_id, _env_id) = session_lifecycle::claimable_session(&store).await;
    let terminated = store
        .set_session_status(&workspace_id, &session_id, "terminated", None, "test")
        .await
        .expect("terminate childless session");
    assert_eq!(terminated.status, "terminated");
    assert!(
        terminated_events(&store, &workspace_id, &session_id)
            .await
            .is_empty()
    );
}
