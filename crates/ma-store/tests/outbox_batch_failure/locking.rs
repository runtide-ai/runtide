// SPDX-License-Identifier: Apache-2.0

//! Deterministic `event_outbox` lock-order regressions: batch marking,
//! session deletion, retention tombstones, and restore replay all lock
//! overlapping rows in ascending `id` order without deadlocking.

use std::error::Error;
use std::time::Duration;

use ma_store::Store;
use ma_store::outbox::EventOutboxRow;
use serde_json::json;
use tokio::time::timeout;

use super::TestResult;
use super::connect_migrated;
use super::seed_outbox_rows;
use super::support::db::{unique, with_temp_database};
use super::support::wait::wait_until_ok;

macro_rules! ensure {
    ($condition:expr, $($arg:tt)*) => {
        if !$condition {
            return Err(Box::<dyn Error>::from(format!($($arg)*)));
        }
    };
}

const GATE_KEY: i64 = 778_899;

async fn wait_for_lock_waits(store: &Store, expected: i64) -> TestResult {
    let observed = wait_until_ok(Duration::from_secs(5), || async {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND state = 'active' AND wait_event_type = 'Lock'",
        )
        .fetch_one(store.pool())
        .await?;
        Ok::<bool, sqlx::Error>(waiting >= expected)
    })
    .await?;
    ensure!(
        observed,
        "timed out waiting for {expected} backend lock wait(s)"
    );
    Ok(())
}

fn is_lock_not_available(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Database(database) if database.code().as_deref() == Some("55P03"))
}

async fn assert_row_locked(store: &Store, id: i64) -> TestResult {
    let mut tx = store.pool().begin().await?;
    let result =
        sqlx::query_scalar::<_, i64>("SELECT id FROM event_outbox WHERE id = $1 FOR UPDATE NOWAIT")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await;
    tx.rollback().await?;
    match result {
        Err(error) if is_lock_not_available(&error) => Ok(()),
        Err(error) => Err(format!("row {id} lock probe failed: {error}").into()),
        Ok(other) => Err(format!("row {id} was not locked before waiting: {other:?}").into()),
    }
}

async fn assert_row_unlocked(store: &Store, id: i64) -> TestResult {
    let mut tx = store.pool().begin().await?;
    let result =
        sqlx::query_scalar::<_, i64>("SELECT id FROM event_outbox WHERE id = $1 FOR UPDATE NOWAIT")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await;
    tx.rollback().await?;
    ensure!(
        matches!(result, Ok(Some(found)) if found == id),
        "row {id} should still be unlocked and present: {result:?}"
    );
    Ok(())
}

async fn seed_workspace(store: &Store, workspace_id: &str) -> TestResult<(String, String)> {
    let agent_id = unique("agt");
    let env_id = unique("env");
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
        .bind(workspace_id)
        .execute(store.pool())
        .await?;
    sqlx::query(
        "INSERT INTO agents (id, workspace_id, name, latest_version) VALUES ($1, $2, $3, 1)",
    )
    .bind(&agent_id)
    .bind(workspace_id)
    .bind(&agent_id)
    .execute(store.pool())
    .await?;
    sqlx::query(
        "INSERT INTO agent_versions (agent_id, version, workspace_id, config) \
         VALUES ($1, 1, $2, $3)",
    )
    .bind(&agent_id)
    .bind(workspace_id)
    .bind(json!({
        "name": "agent",
        "tools": [{"type": "agent_toolset_20260401"}],
        "mcp_servers": []
    }))
    .execute(store.pool())
    .await?;
    sqlx::query(
        "INSERT INTO environments (id, workspace_id, name, config) VALUES ($1, $2, $3, $4)",
    )
    .bind(&env_id)
    .bind(workspace_id)
    .bind(&env_id)
    .bind(json!({"type": "self_hosted"}))
    .execute(store.pool())
    .await?;
    Ok((agent_id, env_id))
}

async fn insert_session_row(
    store: &Store,
    workspace_id: &str,
    agent_id: &str,
    env_id: &str,
    session_id: &str,
    status: &str,
) -> TestResult {
    sqlx::query(
        "INSERT INTO sessions \
         (id, workspace_id, environment_id, agent_id, agent_version, agent_snapshot, status) \
         VALUES ($1, $2, $3, $4, 1, $5, $6)",
    )
    .bind(session_id)
    .bind(workspace_id)
    .bind(env_id)
    .bind(agent_id)
    .bind(json!({
        "name": "agent",
        "tools": [{"type": "agent_toolset_20260401"}],
        "mcp_servers": []
    }))
    .bind(status)
    .execute(store.pool())
    .await?;
    Ok(())
}

async fn insert_outbox_row(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
    event_seq: i64,
) -> TestResult<i64> {
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO event_outbox \
         (workspace_id, session_id, event_id, event_seq, event_type) \
         VALUES ($1, $2, $3, $4, $5) RETURNING id",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(unique("evt"))
    .bind(event_seq)
    .bind(format!("test.event_{event_seq}"))
    .fetch_one(store.pool())
    .await?;
    Ok(id)
}

async fn seed_session_with_outbox(
    store: &Store,
    status: &str,
    count: usize,
) -> TestResult<(String, String, Vec<i64>)> {
    let workspace_id = unique("ws_outbox_lock");
    let (agent_id, env_id) = seed_workspace(store, &workspace_id).await?;
    let session_id = unique("sesn");
    insert_session_row(
        store,
        &workspace_id,
        &agent_id,
        &env_id,
        &session_id,
        status,
    )
    .await?;
    let mut ids = Vec::with_capacity(count);
    for index in 0..count {
        let seq = i64::try_from(index)? + 1;
        ids.push(insert_outbox_row(store, &workspace_id, &session_id, seq).await?);
    }
    Ok((workspace_id, session_id, ids))
}

async fn claim_all(
    store: &Store,
    worker_id: &str,
    expected: usize,
) -> TestResult<Vec<EventOutboxRow>> {
    let rows = store
        .claim_event_outbox_batch(worker_id, 10, 5, 3600)
        .await?;
    ensure!(
        rows.len() == expected,
        "expected {expected} claimed rows, got {}",
        rows.len()
    );
    Ok(rows)
}

#[tokio::test]
async fn batch_mark_locks_every_target_row_before_update() -> TestResult {
    with_temp_database("runtide_outbox_mark_prelock", |url| async move {
        let store = connect_migrated(&url).await?;
        let (_workspace_id, ids) = seed_outbox_rows(&store, 3).await?;
        let claimed = claim_all(&store, "worker-prelock", 3).await?;

        sqlx::query(
            "CREATE FUNCTION outbox_block_first_mark() RETURNS trigger \
             LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF NEW.processed_at IS NOT NULL \
                  AND current_setting('runtide.test_mark_gate', true) \
                      IS DISTINCT FROM 'open' THEN \
                 PERFORM set_config('runtide.test_mark_gate', 'open', true); \
                 PERFORM pg_advisory_xact_lock(778899); \
               END IF; \
               RETURN NEW; \
             END \
             $$",
        )
        .execute(store.pool())
        .await?;
        sqlx::query(
            "CREATE TRIGGER outbox_block_first_mark BEFORE UPDATE ON event_outbox \
             FOR EACH ROW EXECUTE FUNCTION outbox_block_first_mark()",
        )
        .execute(store.pool())
        .await?;

        let mut gate = store.pool().acquire().await?;
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(GATE_KEY)
            .execute(&mut *gate)
            .await?;

        let mark_store = store.clone();
        let claimed_for_mark = claimed.clone();
        let handle = tokio::spawn(async move {
            let rows: Vec<&EventOutboxRow> = claimed_for_mark.iter().collect();
            mark_store
                .mark_event_outbox_processed_batch(&rows, "worker-prelock")
                .await
        });

        wait_for_lock_waits(&store, 1).await?;
        // The mark transaction is blocked inside its first row UPDATE; every
        // target row must already be locked by the ordered pre-lock.
        for &id in &ids {
            assert_row_locked(&store, id).await?;
        }

        sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(GATE_KEY)
            .execute(&mut *gate)
            .await?;
        drop(gate);
        let processed = timeout(Duration::from_secs(5), handle)
            .await
            .map_err(|_| "batch mark timed out")??;
        let processed = processed?;
        ensure!(processed == 3, "expected 3 processed rows, got {processed}");
        Ok::<(), Box<dyn Error>>(())
    })
    .await;
    Ok(())
}

#[tokio::test]
async fn batch_mark_locks_target_rows_in_ascending_id_order() -> TestResult {
    with_temp_database("runtide_outbox_mark_order", |url| async move {
        let store = connect_migrated(&url).await?;
        let (_workspace_id, ids) = seed_outbox_rows(&store, 3).await?;
        let claimed = claim_all(&store, "worker-order", 3).await?;

        let mut blocker = store.pool().begin().await?;
        sqlx::query("SELECT id FROM event_outbox WHERE id = $1 FOR UPDATE")
            .bind(ids[1])
            .execute(&mut *blocker)
            .await?;

        let mark_store = store.clone();
        let claimed_for_mark = claimed.clone();
        let handle = tokio::spawn(async move {
            let rows: Vec<&EventOutboxRow> = claimed_for_mark.iter().collect();
            mark_store
                .mark_event_outbox_processed_batch(&rows, "worker-order")
                .await
        });
        wait_for_lock_waits(&store, 1).await?;
        // Ascending order: the lower row is already locked while the mark
        // waits on the blocked middle row and has not reached the higher row.
        assert_row_locked(&store, ids[0]).await?;
        assert_row_unlocked(&store, ids[2]).await?;

        blocker.rollback().await?;
        let processed = timeout(Duration::from_secs(5), handle)
            .await
            .map_err(|_| "batch mark timed out")??;
        let processed = processed?;
        ensure!(processed == 3, "expected 3 processed rows, got {processed}");
        Ok::<(), Box<dyn Error>>(())
    })
    .await;
    Ok(())
}

#[tokio::test]
async fn batch_mark_preserves_claimed_by_and_attempts_fencing() -> TestResult {
    with_temp_database("runtide_outbox_mark_fence", |url| async move {
        let store = connect_migrated(&url).await?;
        let (_workspace_id, ids) = seed_outbox_rows(&store, 4).await?;
        let claimed = claim_all(&store, "worker-a", 4).await?;

        sqlx::query(
            "UPDATE event_outbox SET claimed_by = 'worker-b', claimed_at = now(), \
                    attempts = attempts + 1 WHERE id = $1",
        )
        .bind(ids[0])
        .execute(store.pool())
        .await?;
        sqlx::query("UPDATE event_outbox SET attempts = attempts + 1 WHERE id = $1")
            .bind(ids[1])
            .execute(store.pool())
            .await?;

        let rows: Vec<&EventOutboxRow> = claimed.iter().collect();
        let processed = store
            .mark_event_outbox_processed_batch(&rows, "worker-a")
            .await?;
        ensure!(processed == 2, "expected 2 fenced marks, got {processed}");

        let states: Vec<(i64, bool, Option<String>, i32)> = sqlx::query_as(
            "SELECT id, processed_at IS NOT NULL, claimed_by, attempts \
             FROM event_outbox WHERE id = ANY($1) ORDER BY id ASC",
        )
        .bind(&ids)
        .fetch_all(store.pool())
        .await?;
        let expected = vec![
            (ids[0], false, Some("worker-b".to_owned()), 2),
            (ids[1], false, Some("worker-a".to_owned()), 2),
            (ids[2], true, None, 1),
            (ids[3], true, None, 1),
        ];
        ensure!(
            states == expected,
            "fenced batch mark changed non-matching rows: {states:?}"
        );
        Ok::<(), Box<dyn Error>>(())
    })
    .await;
    Ok(())
}

#[tokio::test]
async fn session_delete_locks_outbox_rows_in_ascending_id_order() -> TestResult {
    with_temp_database("runtide_outbox_delete_order", |url| async move {
        let store = connect_migrated(&url).await?;
        let (workspace_id, session_id, ids) = seed_session_with_outbox(&store, "idle", 4).await?;

        let mut blocker = store.pool().begin().await?;
        sqlx::query("SELECT id FROM event_outbox WHERE id = $1 FOR UPDATE")
            .bind(ids[2])
            .execute(&mut *blocker)
            .await?;

        let delete_store = store.clone();
        let delete_workspace = workspace_id.clone();
        let delete_session = session_id.clone();
        let handle = tokio::spawn(async move {
            let access =
                super::support::access::SharedAccessFixture::new(&delete_workspace, "test");
            delete_store
                .authorized_delete_session(&access.as_access(), &delete_session)
                .await
        });
        wait_for_lock_waits(&store, 1).await?;
        assert_row_locked(&store, ids[0]).await?;
        assert_row_locked(&store, ids[1]).await?;
        assert_row_unlocked(&store, ids[3]).await?;

        blocker.rollback().await?;
        let deleted = timeout(Duration::from_secs(5), handle)
            .await
            .map_err(|_| "session delete timed out")??;
        let deleted = deleted?;
        ensure!(deleted == session_id, "unexpected deleted id {deleted}");

        let remaining: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM event_outbox WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_one(store.pool())
        .await?;
        ensure!(remaining == 0, "session outbox rows remain: {remaining}");
        Ok::<(), Box<dyn Error>>(())
    })
    .await;
    Ok(())
}

#[tokio::test]
async fn session_delete_and_batch_mark_overlap_without_deadlock() -> TestResult {
    with_temp_database("runtide_outbox_delete_mark_overlap", |url| async move {
        let store = connect_migrated(&url).await?;
        let (workspace_id, session_id, ids) = seed_session_with_outbox(&store, "idle", 5).await?;
        let claimed = claim_all(&store, "worker-overlap", 5).await?;

        let mut blocker = store.pool().begin().await?;
        sqlx::query("SELECT id FROM event_outbox WHERE id = $1 FOR UPDATE")
            .bind(ids[2])
            .execute(&mut *blocker)
            .await?;

        let delete_store = store.clone();
        let delete_workspace = workspace_id.clone();
        let delete_session = session_id.clone();
        let delete_handle = tokio::spawn(async move {
            let access =
                super::support::access::SharedAccessFixture::new(&delete_workspace, "test");
            delete_store
                .authorized_delete_session(&access.as_access(), &delete_session)
                .await
        });
        wait_for_lock_waits(&store, 1).await?;

        let mark_store = store.clone();
        let claimed_for_mark = claimed.clone();
        let mark_handle = tokio::spawn(async move {
            let rows: Vec<&EventOutboxRow> = claimed_for_mark.iter().collect();
            mark_store
                .mark_event_outbox_processed_batch(&rows, "worker-overlap")
                .await
        });
        wait_for_lock_waits(&store, 2).await?;
        assert_row_unlocked(&store, ids[4]).await?;

        blocker.rollback().await?;
        let (deleted, processed) = timeout(Duration::from_secs(10), async {
            tokio::join!(delete_handle, mark_handle)
        })
        .await
        .map_err(|_| "session delete and batch mark deadlocked")?;
        let deleted = deleted??;
        let processed = processed??;
        ensure!(deleted == session_id, "unexpected deleted id {deleted}");
        ensure!(
            processed == 0,
            "mark must observe deleted rows as gone, processed {processed}"
        );
        let remaining: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM event_outbox WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_one(store.pool())
        .await?;
        ensure!(remaining == 0, "session outbox rows remain: {remaining}");
        Ok::<(), Box<dyn Error>>(())
    })
    .await;
    Ok(())
}

#[tokio::test]
async fn tombstone_processor_locks_outbox_rows_in_ascending_id_order() -> TestResult {
    with_temp_database("runtide_outbox_tombstone_order", |url| async move {
        let store = connect_migrated(&url).await?;
        let (workspace_id, session_id, ids) =
            seed_session_with_outbox(&store, "terminated", 4).await?;
        sqlx::query(
            "INSERT INTO deletion_tombstones (workspace_id, resource_type, resource_id) \
             VALUES ($1, 'session_events', $2)",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .execute(store.pool())
        .await?;

        let mut blocker = store.pool().begin().await?;
        sqlx::query("SELECT id FROM event_outbox WHERE id = $1 FOR UPDATE")
            .bind(ids[2])
            .execute(&mut *blocker)
            .await?;

        let tombstone_store = store.clone();
        let handle =
            tokio::spawn(async move { tombstone_store.process_deletion_tombstones(10, 5).await });
        wait_for_lock_waits(&store, 1).await?;
        assert_row_locked(&store, ids[0]).await?;
        assert_row_locked(&store, ids[1]).await?;
        assert_row_unlocked(&store, ids[3]).await?;

        blocker.rollback().await?;
        let processed = timeout(Duration::from_secs(5), handle)
            .await
            .map_err(|_| "tombstone processing timed out")??;
        let processed = processed?;
        ensure!(
            processed.completed == 1,
            "unexpected tombstone result: {processed:?}"
        );
        let remaining: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM event_outbox WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_one(store.pool())
        .await?;
        ensure!(remaining == 0, "tombstoned outbox rows remain: {remaining}");
        Ok::<(), Box<dyn Error>>(())
    })
    .await;
    Ok(())
}

#[tokio::test]
async fn replay_deletion_tombstones_locks_outbox_rows_in_ascending_id_order() -> TestResult {
    with_temp_database("runtide_outbox_replay_order", |url| async move {
        let store = connect_migrated(&url).await?;
        let workspace_id = unique("ws_outbox_replay");
        let (agent_id, env_id) = seed_workspace(&store, &workspace_id).await?;
        let session_a = unique("sesn_a");
        let session_b = unique("sesn_b");
        insert_session_row(
            &store,
            &workspace_id,
            &agent_id,
            &env_id,
            &session_a,
            "idle",
        )
        .await?;
        insert_session_row(
            &store,
            &workspace_id,
            &agent_id,
            &env_id,
            &session_b,
            "idle",
        )
        .await?;
        let mut ids = Vec::new();
        for index in 0..6usize {
            let session_id = if index % 2 == 0 {
                session_a.as_str()
            } else {
                session_b.as_str()
            };
            let seq = i64::try_from(index)? + 1;
            ids.push(insert_outbox_row(&store, &workspace_id, session_id, seq).await?);
        }
        sqlx::query(
            "INSERT INTO deletion_tombstones (workspace_id, resource_type, resource_id) \
             VALUES ($1, 'session', $2), ($1, 'session', $3)",
        )
        .bind(&workspace_id)
        .bind(&session_a)
        .bind(&session_b)
        .execute(store.pool())
        .await?;

        let mut blocker = store.pool().begin().await?;
        sqlx::query("SELECT id FROM event_outbox WHERE id = $1 FOR UPDATE")
            .bind(ids[3])
            .execute(&mut *blocker)
            .await?;

        let replay_store = store.clone();
        let handle = tokio::spawn(async move { replay_store.replay_deletion_tombstones().await });
        wait_for_lock_waits(&store, 1).await?;
        for &id in &ids[..3] {
            assert_row_locked(&store, id).await?;
        }
        for &id in &ids[4..] {
            assert_row_unlocked(&store, id).await?;
        }

        blocker.rollback().await?;
        let replay = timeout(Duration::from_secs(5), handle)
            .await
            .map_err(|_| "tombstone replay timed out")??;
        let replay = replay?;
        ensure!(
            replay.sessions_deleted == 2 && replay.tombstones_completed == 2,
            "unexpected replay result: {replay:?}"
        );
        let remaining: i64 =
            sqlx::query_scalar("SELECT count(*) FROM event_outbox WHERE workspace_id = $1")
                .bind(&workspace_id)
                .fetch_one(store.pool())
                .await?;
        ensure!(remaining == 0, "replayed outbox rows remain: {remaining}");
        Ok::<(), Box<dyn Error>>(())
    })
    .await;
    Ok(())
}
