// SPDX-License-Identifier: Apache-2.0

//! Reaper-era work queue semantics: heartbeat/stop/ack outcome contracts,
//! expired-stopping non-blocking admission, and reaper batching. Requires
//! `MA_DATABASE_URL`; each test runs against a fresh temporary database.

use super::*;
use std::time::Instant;

/// Regression gate for the work-claim hot path: 25 consecutive polls on an isolated
/// database must stay within a seconds-level budget. Full-scale contention benchmarks stay in
/// `scripts/performance-benchmark.py`.
#[tokio::test]
async fn hotpath_microbench_work_claim_within_seconds_budget() {
    with_temp_database("runtide_work_claim_microbench", |url| async move {
        let store = connect_migrated(&url).await?;
        let seeded = seed_workspace(&store).await?;
        for _ in 0..25 {
            create_session(&store, &seeded, &["user.message"]).await?;
        }
        let started = Instant::now();
        for index in 0..25 {
            let worker = format!("claim-bench-{index}");
            let claimed = store
                .poll_environment_work(&seeded.workspace_id, &seeded.env_id, Some(&worker), 1_000)
                .await?;
            ensure!(
                claimed.is_some(),
                "expected a queued work row for claim {index}"
            );
        }
        let elapsed = started.elapsed();
        ensure!(
            elapsed <= Duration::from_secs(5),
            "work-claim microbenchmark exceeded 5s budget: {elapsed:?}"
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn heartbeat_stop_ack_outcomes_and_environment_guards_are_preserved() {
    with_temp_database("runtide_work_outcomes", |url| async move {
        let store = connect_migrated(&url).await?;
        let seeded = seed_workspace(&store).await?;
        let workspace_id = &seeded.workspace_id;
        let env_id = &seeded.env_id;
        let session_id = create_session(&store, &seeded, &[]).await?;

        let ensured = store
            .ensure_harness_work(workspace_id, &session_id, env_id)
            .await?
            .ok_or("ensure_harness_work did not enqueue work")?;
        let work_id = ensured.id.clone();
        ensure!(
            ensured.state == "queued"
                && ensured.claim_generation == 0
                && ensured.claimed_at.is_none(),
            "unexpected unclaimed work: {ensured:?}"
        );
        let stats = store.environment_work_stats(workspace_id, env_id).await?;
        ensure!(
            stats.depth == 1 && stats.pending == 0,
            "unexpected initial stats: {stats:?}"
        );
        expect_conflict(
            store
                .ack_environment_work(workspace_id, env_id, &work_id, Some("worker-a"))
                .await,
            "ack unclaimed work",
        )?;
        expect_precondition(
            &store,
            workspace_id,
            env_id,
            &work_id,
            None,
            None,
            "heartbeat unclaimed work",
        )
        .await?;

        let (claimed, secret) = store
            .poll_environment_work(workspace_id, env_id, Some("worker-a"), 5_000)
            .await?
            .ok_or("expected queued work to claim")?;
        ensure!(
            claimed.id == work_id && claimed.claim_generation == 1 && claimed.state == "queued",
            "unexpected claim: {claimed:?}"
        );
        let (_token, fence) = authenticate_fence(&store, &secret).await?;
        let stats = store.environment_work_stats(workspace_id, env_id).await?;
        ensure!(
            stats.depth == 0
                && stats.pending == 1
                && stats.workers_total == 1
                && stats.workers_active == 1,
            "unexpected claimed stats: {stats:?}"
        );
        expect_conflict(
            store
                .ack_environment_work(workspace_id, env_id, &work_id, Some("worker-b"))
                .await,
            "ack with wrong worker",
        )?;
        let error = store
            .heartbeat_environment_work(workspace_id, env_id, &work_id, None, None, Some(&fence))
            .await
            .err()
            .ok_or("heartbeat on queued work unexpectedly succeeded")?;
        match &error {
            StoreError::PreconditionFailed(message) => {
                ensure!(
                    message.contains("acknowledged"),
                    "unexpected queued heartbeat message: {message}"
                );
            }
            other => return Err(format!("queued heartbeat: {other:?}").into()),
        }

        let acked = store
            .ack_environment_work(workspace_id, env_id, &work_id, Some("worker-a"))
            .await?;
        ensure!(acked.state == "starting", "unexpected ack state");
        let repeated = store
            .ack_environment_work(workspace_id, env_id, &work_id, Some("worker-a"))
            .await?;
        ensure!(
            repeated.state == "starting" && repeated.id == work_id,
            "ack repeat was not idempotent: {repeated:?}"
        );

        let heartbeat = store
            .heartbeat_environment_work(
                workspace_id,
                env_id,
                &work_id,
                Some("NO_HEARTBEAT"),
                Some(30),
                Some(&fence),
            )
            .await?;
        ensure!(
            heartbeat.state == "active" && heartbeat.lease_extended && heartbeat.ttl_seconds == 30,
            "unexpected active heartbeat: {heartbeat:?}"
        );
        let active_row = store
            .get_environment_work(workspace_id, env_id, &work_id)
            .await?;
        ensure!(
            active_row.state == "active"
                && active_row.started_at.is_some()
                && active_row.acknowledged_at.is_some()
                && active_row.latest_heartbeat_at.is_some(),
            "unexpected active row after heartbeat: {active_row:?}"
        );
        let repeated_active = store
            .ack_environment_work(workspace_id, env_id, &work_id, Some("worker-a"))
            .await?;
        ensure!(
            repeated_active.state == "active",
            "ack on active work must be idempotent: {repeated_active:?}"
        );
        expect_precondition(
            &store,
            workspace_id,
            env_id,
            &work_id,
            Some("NO_HEARTBEAT"),
            Some(&fence),
            "repeated NO_HEARTBEAT",
        )
        .await?;
        let error = store
            .heartbeat_environment_work(workspace_id, env_id, &work_id, None, Some(0), Some(&fence))
            .await
            .err()
            .ok_or("zero TTL heartbeat unexpectedly succeeded")?;
        ensure!(
            matches!(&error, StoreError::Invalid(_)),
            "zero TTL heartbeat: {error:?}"
        );

        let stopping = store
            .stop_environment_work(workspace_id, env_id, &work_id, false, None)
            .await?;
        ensure!(
            stopping.state == "stopping"
                && stopping.stop_requested_at.is_some()
                && stopping.stopped_at.is_none(),
            "unexpected graceful stop: {stopping:?}"
        );
        expect_conflict(
            store
                .ack_environment_work(workspace_id, env_id, &work_id, Some("worker-a"))
                .await,
            "ack while stopping",
        )?;
        let stopping_heartbeat: WorkHeartbeat = store
            .heartbeat_environment_work(workspace_id, env_id, &work_id, None, Some(20), None)
            .await?;
        ensure!(
            stopping_heartbeat.state == "stopping"
                && !stopping_heartbeat.lease_extended
                && stopping_heartbeat.ttl_seconds == 20,
            "unexpected stopping heartbeat: {stopping_heartbeat:?}"
        );

        // Expired stopping work is finalized by the background reaper only;
        // reads must not write.
        sqlx::query(
            "UPDATE environment_work \
             SET stop_requested_at = now() - interval '1 hour' \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(&work_id)
        .execute(store.pool())
        .await?;
        let unfinalized = store
            .get_environment_work(workspace_id, env_id, &work_id)
            .await?;
        ensure!(
            unfinalized.state == "stopping" && unfinalized.stopped_at.is_none(),
            "read path must not finalize expired stopping work: {unfinalized:?}"
        );
        let reaped = store
            .reap_expired_stopping_work(ma_store::work::DEFAULT_EXPIRED_STOPPING_BATCH)
            .await?;
        ensure!(reaped >= 1, "reaper finalized {reaped} rows");
        let finalized = store
            .get_environment_work(workspace_id, env_id, &work_id)
            .await?;
        ensure!(
            finalized.state == "stopped"
                && finalized.stopped_at.is_some()
                && finalized.claim_worker_id.is_none()
                && finalized.claimed_at.is_none(),
            "expired stopping work was not finalized: {finalized:?}"
        );
        let stopped_heartbeat = store
            .heartbeat_environment_work(workspace_id, env_id, &work_id, None, None, None)
            .await?;
        ensure!(
            stopped_heartbeat.state == "stopped"
                && !stopped_heartbeat.lease_extended
                && stopped_heartbeat.ttl_seconds == 20,
            "unexpected stopped heartbeat: {stopped_heartbeat:?}"
        );
        expect_conflict(
            store
                .stop_environment_work(workspace_id, env_id, &work_id, false, None)
                .await,
            "stop already stopped",
        )?;
        expect_conflict(
            store
                .ack_environment_work(workspace_id, env_id, &work_id, None)
                .await,
            "ack stopped work",
        )?;

        // Queued work stops immediately even without force.
        let queued_session = create_session(&store, &seeded, &[]).await?;
        let queued_work = store
            .ensure_harness_work(workspace_id, &queued_session, env_id)
            .await?
            .ok_or("expected queued work")?;
        let (queued_claim, _) = store
            .poll_environment_work(workspace_id, env_id, Some("worker-q"), 5_000)
            .await?
            .ok_or("expected queued work claim")?;
        ensure!(
            queued_claim.id == queued_work.id,
            "unexpected queued claim id"
        );
        let queued_stopped = store
            .stop_environment_work(workspace_id, env_id, &queued_work.id, false, None)
            .await?;
        ensure!(
            queued_stopped.state == "stopped"
                && queued_stopped.stop_requested_at.is_some()
                && queued_stopped.stopped_at.is_some()
                && queued_stopped.claim_worker_id.is_none()
                && queued_stopped.claimed_at.is_none(),
            "queued work must stop immediately: {queued_stopped:?}"
        );

        // Archived environments reject every work endpoint and do not finalize
        // expired stopping rows.
        let archived_session = create_session(&store, &seeded, &[]).await?;
        let archived_work = store
            .ensure_harness_work(workspace_id, &archived_session, env_id)
            .await?
            .ok_or("expected work for archived-env check")?;
        let (archived_claim, _) = store
            .poll_environment_work(workspace_id, env_id, Some("worker-z"), 5_000)
            .await?
            .ok_or("expected archived-env work claim")?;
        ensure!(
            archived_claim.id == archived_work.id,
            "unexpected archived claim id"
        );
        store
            .ack_environment_work(workspace_id, env_id, &archived_work.id, Some("worker-z"))
            .await?;
        let archived_stopping = store
            .stop_environment_work(workspace_id, env_id, &archived_work.id, false, None)
            .await?;
        ensure!(
            archived_stopping.state == "stopping",
            "unexpected archived stopping state"
        );
        sqlx::query(
            "UPDATE environment_work \
             SET stop_requested_at = now() - interval '1 hour' \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(&archived_work.id)
        .execute(store.pool())
        .await?;
        sqlx::query(
            "UPDATE environments SET archived_at = now() \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(env_id)
        .execute(store.pool())
        .await?;
        // The reaper skips archived environments, so the expired row survives.
        let reaped_archived = store
            .reap_expired_stopping_work(ma_store::work::DEFAULT_EXPIRED_STOPPING_BATCH)
            .await?;
        ensure!(
            reaped_archived == 0,
            "reaper finalized archived-environment work: {reaped_archived}"
        );

        expect_not_found(
            store
                .poll_environment_work(workspace_id, env_id, Some("worker-z"), 5_000)
                .await,
            "poll archived environment",
        )?;
        expect_not_found(
            store
                .get_environment_work(workspace_id, env_id, &archived_work.id)
                .await,
            "get archived environment work",
        )?;
        expect_not_found(
            store
                .heartbeat_environment_work(
                    workspace_id,
                    env_id,
                    &archived_work.id,
                    None,
                    None,
                    None,
                )
                .await,
            "heartbeat archived environment work",
        )?;
        expect_not_found(
            store
                .stop_environment_work(workspace_id, env_id, &archived_work.id, true, None)
                .await,
            "stop archived environment work",
        )?;
        expect_not_found(
            store
                .ack_environment_work(workspace_id, env_id, &archived_work.id, None)
                .await,
            "ack archived environment work",
        )?;
        expect_not_found(
            store
                .list_environment_work(workspace_id, env_id, None, 10)
                .await,
            "list archived environment work",
        )?;
        expect_not_found(
            store.environment_work_stats(workspace_id, env_id).await,
            "stats archived environment",
        )?;
        let empty_patch = serde_json::Map::new();
        expect_not_found(
            store
                .update_environment_work(workspace_id, env_id, &archived_work.id, &empty_patch)
                .await,
            "update archived environment work",
        )?;

        let archived_state: (String, Option<time::OffsetDateTime>) = sqlx::query_as(
            "SELECT state, stopped_at FROM environment_work \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(&archived_work.id)
        .fetch_one(store.pool())
        .await?;
        ensure!(
            archived_state == ("stopping".to_owned(), None),
            "archived environment finalized expired stopping work: {archived_state:?}"
        );
        Ok(())
    })
    .await;
}

async fn work_state(
    store: &Store,
    workspace_id: &str,
    work_id: &str,
) -> TestResult<(String, bool)> {
    let row: (String, Option<time::OffsetDateTime>) = sqlx::query_as(
        "SELECT state, stopped_at FROM environment_work WHERE workspace_id = $1 AND id = $2",
    )
    .bind(workspace_id)
    .bind(work_id)
    .fetch_one(store.pool())
    .await?;
    Ok((row.0, row.1.is_some()))
}

#[tokio::test]
async fn expired_stopping_work_does_not_block_new_work_before_reaper() {
    with_temp_database("runtide_expired_stopping_nonblocking", |url| async move {
        let store = connect_migrated(&url).await?;
        let seeded = seed_workspace(&store).await?;
        let workspace_id = seeded.workspace_id.as_str();
        let env_id = seeded.env_id.as_str();
        let session_id = create_session(&store, &seeded, &["user.message"]).await?;
        let work = store
            .ensure_harness_work(workspace_id, &session_id, env_id)
            .await?
            .ok_or("expected queued work")?;
        let (claim, _) = store
            .poll_environment_work(workspace_id, env_id, Some("worker-x"), 5_000)
            .await?
            .ok_or("expected work claim")?;
        ensure!(claim.id == work.id, "unexpected claim {:?}", claim.id);
        store
            .ack_environment_work(workspace_id, env_id, &work.id, Some("worker-x"))
            .await?;
        let stopping = store
            .stop_environment_work(workspace_id, env_id, &work.id, false, None)
            .await?;
        ensure!(
            stopping.state == "stopping",
            "unexpected stop: {stopping:?}"
        );

        // While the grace window is still open, stopping work blocks both a
        // tool update and admission of fresh work for the session.
        let access = support::access::SharedAccessFixture::new(workspace_id, "test");
        let blocked_update = store
            .authorized_update_session(
                &access.as_access(),
                &session_id,
                &SessionUpdate {
                    tools: Some(Vec::new()),
                    ..SessionUpdate::default()
                },
            )
            .await;
        ensure!(
            matches!(&blocked_update, Err(StoreError::Invalid(_))),
            "unexpired stopping work must block tool updates: {blocked_update:?}"
        );
        let blocked = store
            .ensure_harness_work(workspace_id, &session_id, env_id)
            .await?;
        ensure!(
            blocked.is_none(),
            "unexpired stopping work must block admission: {blocked:?}"
        );

        // Expire the grace window without running the reaper.
        sqlx::query(
            "UPDATE environment_work \
             SET stop_requested_at = now() - interval '1 hour' \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(&work.id)
        .execute(store.pool())
        .await?;

        store
            .authorized_update_session(
                &access.as_access(),
                &session_id,
                &SessionUpdate {
                    tools: Some(Vec::new()),
                    ..SessionUpdate::default()
                },
            )
            .await
            .expect("expired stopping work must not block session updates");

        let replacement = store
            .ensure_harness_work(workspace_id, &session_id, env_id)
            .await?
            .ok_or("expired stopping work blocked new admission")?;
        ensure!(
            replacement.id != work.id && replacement.state == "queued",
            "expected a fresh queued row, got {replacement:?}"
        );
        let (claim, _) = store
            .poll_environment_work(workspace_id, env_id, Some("worker-y"), 5_000)
            .await?
            .ok_or("expected replacement claim")?;
        ensure!(
            claim.id == replacement.id,
            "poll claimed {}, expected {}",
            claim.id,
            replacement.id
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn reaper_finalizes_across_workspaces_and_respects_batch_limit() {
    with_temp_database("runtide_reaper_batch", |url| async move {
        let store = connect_migrated(&url).await?;
        let seeded_a = seed_workspace(&store).await?;
        let seeded_b = seed_workspace(&store).await?;
        let session_a1 = create_session(&store, &seeded_a, &["user.message"]).await?;
        let session_a2 = create_session(&store, &seeded_a, &["user.message"]).await?;
        let session_b1 = create_session(&store, &seeded_b, &["user.message"]).await?;

        let mut expired: Vec<(String, String)> = Vec::new();
        for (seeded, session_id, age) in [
            (&seeded_a, &session_a1, "2 hours"),
            (&seeded_a, &session_a2, "1 hour"),
            (&seeded_b, &session_b1, "2 hours"),
        ] {
            let work = store
                .ensure_harness_work(&seeded.workspace_id, session_id, &seeded.env_id)
                .await?
                .ok_or("expected queued work")?;
            sqlx::query(
                "UPDATE environment_work \
                 SET state = 'stopping', stop_requested_at = now() - $3::interval \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(&seeded.workspace_id)
            .bind(&work.id)
            .bind(age.to_owned())
            .execute(store.pool())
            .await?;
            expired.push((seeded.workspace_id.clone(), work.id));
        }
        let (ws_a, work_a1) = (&expired[0].0, &expired[0].1);
        let work_a2 = &expired[1].1;
        let (ws_b, work_b1) = (&expired[2].0, &expired[2].1);

        let zero = store.reap_expired_stopping_work(0).await;
        ensure!(
            matches!(&zero, Err(StoreError::Invalid(_))),
            "batch_limit 0: {zero:?}"
        );
        let negative = store.reap_expired_stopping_work(-1).await;
        ensure!(
            matches!(&negative, Err(StoreError::Invalid(_))),
            "negative batch_limit: {negative:?}"
        );

        // One row per workspace is finalized per pass: workspace A keeps its
        // older row (work_a1) first and defers work_a2 to the next tick.
        let first = store.reap_expired_stopping_work(1).await?;
        ensure!(
            first == 2,
            "expected one row per workspace on the first pass, got {first}"
        );
        ensure!(
            work_state(&store, ws_a, work_a1).await? == ("stopped".to_owned(), true),
            "oldest workspace A row must finalize first"
        );
        ensure!(
            work_state(&store, ws_a, work_a2).await? == ("stopping".to_owned(), false),
            "batch limit must defer the second workspace A row"
        );
        ensure!(
            work_state(&store, ws_b, work_b1).await? == ("stopped".to_owned(), true),
            "workspace B row must finalize in the same pass"
        );

        let second = store.reap_expired_stopping_work(1).await?;
        ensure!(second == 1, "second pass finalized {second} rows");
        let third = store
            .reap_expired_stopping_work(ma_store::work::DEFAULT_EXPIRED_STOPPING_BATCH)
            .await?;
        ensure!(third == 0, "reaper is not idempotent: {third}");
        for (workspace_id, work_id) in &expired {
            ensure!(
                work_state(&store, workspace_id, work_id).await? == ("stopped".to_owned(), true),
                "work {work_id} was not finalized"
            );
        }
        Ok(())
    })
    .await;
}
