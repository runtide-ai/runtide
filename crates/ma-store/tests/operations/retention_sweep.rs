// SPDX-License-Identifier: Apache-2.0

//! Retention sweep `batch_limit` bounds: non-positive limits are rejected and
//! every class of work in one sweep (event tombstones, session tombstones,
//! audit row deletion) is individually capped at `batch_limit`, processing
//! the oldest rows first until the backlog drains.

use ma_store::Store;
use ma_store::StoreError;

use super::connect_migrated;
use super::create_session;
use super::seed_agent_and_environment;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

async fn archived_session_backdated(
    store: &Store,
    workspace_id: &str,
    agent_id: &str,
    env_id: &str,
    days: i64,
) -> Result<String, String> {
    let session_id = create_session(store, workspace_id, agent_id, env_id).await;
    let access = super::support::access::SharedAccessFixture::new(workspace_id, "test");
    store
        .authorized_archive_session(&access.as_access(), &session_id)
        .await
        .map_err(|error| error.to_string())?;
    sqlx::query(
        "UPDATE sessions SET archived_at = now() - make_interval(days => $3::int) \
         WHERE id = $1 AND workspace_id = $2",
    )
    .bind(&session_id)
    .bind(workspace_id)
    .bind(i32::try_from(days).map_err(|error| error.to_string())?)
    .execute(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    Ok(session_id)
}

async fn pending_tombstones(store: &Store, workspace_id: &str) -> Vec<(String, String)> {
    sqlx::query_as(
        "SELECT resource_type, resource_id FROM deletion_tombstones \
         WHERE workspace_id = $1 AND status = 'pending' ORDER BY id ASC",
    )
    .bind(workspace_id)
    .fetch_all(store.pool())
    .await
    .expect("pending tombstones")
}

#[tokio::test]
async fn retention_sweep_batch_limit_bounds_are_enforced() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_retention_bounds").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;

        for invalid in [0, -1] {
            match store.sweep_retention(invalid).await {
                Err(StoreError::Invalid(message)) => {
                    if !message.contains("batch limit") {
                        return Err(format!("unexpected rejection for {invalid}: {message}"));
                    }
                }
                other => {
                    return Err(format!(
                        "batch limit {invalid} must be rejected, got {other:?}"
                    ));
                }
            }
        }

        let workspace_id = unique("ws_sweep_bounds");
        store
            .bootstrap_workspace(
                &workspace_id,
                &unique("key_sweep_bounds"),
                &workspace_id,
                true,
            )
            .await
            .map_err(|error| error.to_string())?;
        let (agent_id, env_id) = seed_agent_and_environment(&store, &workspace_id).await;
        // Four archived sessions past the default 30/90-day thresholds with
        // distinct ages so the oldest-first order is deterministic.
        let oldest =
            archived_session_backdated(&store, &workspace_id, &agent_id, &env_id, 100).await?;
        let second =
            archived_session_backdated(&store, &workspace_id, &agent_id, &env_id, 99).await?;
        let third =
            archived_session_backdated(&store, &workspace_id, &agent_id, &env_id, 98).await?;
        let fourth =
            archived_session_backdated(&store, &workspace_id, &agent_id, &env_id, 97).await?;

        // One batch of two caps both tombstone classes at two rows and picks
        // the two oldest sessions.
        let first = store
            .sweep_retention(2)
            .await
            .map_err(|error| error.to_string())?;
        if first.event_tombstones != 2
            || first.session_tombstones != 2
            || first.audit_rows_deleted != 0
        {
            return Err(format!(
                "first sweep must cap at the batch limit: {first:?}"
            ));
        }
        let pending = pending_tombstones(&store, &workspace_id).await;
        let event_targets: Vec<&str> = pending
            .iter()
            .filter(|(kind, _)| kind == "session_events")
            .map(|(_, id)| id.as_str())
            .collect();
        if event_targets != [oldest.as_str(), second.as_str()] {
            return Err(format!(
                "bounded sweep must take the oldest sessions first, got {event_targets:?}"
            ));
        }

        // A small batch skips the already-enqueued head and makes progress on
        // the next eligible session instead of repeatedly selecting no-op rows.
        let second_sweep = store
            .sweep_retention(1)
            .await
            .map_err(|error| error.to_string())?;
        if second_sweep.event_tombstones != 1 || second_sweep.session_tombstones != 1 {
            return Err(format!(
                "limit 1 must enqueue the third-oldest session, got {second_sweep:?}"
            ));
        }
        let after_second = pending_tombstones(&store, &workspace_id).await;
        let event_targets: Vec<&str> = after_second
            .iter()
            .filter(|(kind, _)| kind == "session_events")
            .map(|(_, id)| id.as_str())
            .collect();
        if !event_targets.contains(&third.as_str()) {
            return Err(format!(
                "small sweep must reach the third-oldest session, got {event_targets:?}"
            ));
        }
        let widened = store
            .sweep_retention(3)
            .await
            .map_err(|error| error.to_string())?;
        if widened.event_tombstones != 1 || widened.session_tombstones != 1 {
            return Err(format!(
                "next sweep must enqueue the fourth session, got {widened:?}"
            ));
        }
        let after_widened = pending_tombstones(&store, &workspace_id).await;
        if !after_widened
            .iter()
            .any(|(kind, id)| kind == "session_events" && id == &fourth)
        {
            return Err(format!(
                "widened sweep must reach the fourth-oldest session, got {after_widened:?}"
            ));
        }
        let idle = store
            .sweep_retention(100)
            .await
            .map_err(|error| error.to_string())?;
        if !idle.is_empty() {
            return Err(format!(
                "drained workspace must report an empty sweep: {idle:?}"
            ));
        }
        let total: i64 =
            sqlx::query_scalar("SELECT count(*) FROM deletion_tombstones WHERE workspace_id = $1")
                .bind(&workspace_id)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if total != 8 {
            return Err(format!(
                "expected four event + four session tombstones, got {total}"
            ));
        }

        // Audit deletion is bounded by the same limit and deletes oldest
        // first, separate from the tombstone caps in the same sweep.
        for hours in [0_i64, 1, 2] {
            sqlx::query(
                "INSERT INTO audit_log (workspace_id, actor, action, outcome, created_at) \
                 VALUES ($1, 'test', 'legacy.action', 'success', \
                         now() - interval '200 days' - make_interval(hours => $2::int))",
            )
            .bind(&workspace_id)
            .bind(i32::try_from(hours).expect("small hours"))
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        }
        let audit_sweep = store
            .sweep_retention(2)
            .await
            .map_err(|error| error.to_string())?;
        if audit_sweep.audit_rows_deleted != 2 {
            return Err(format!(
                "audit deletion must cap at the batch limit: {audit_sweep:?}"
            ));
        }
        let remaining: Vec<i64> = sqlx::query_scalar(
            "SELECT extract(epoch FROM created_at)::bigint FROM audit_log \
             WHERE workspace_id = $1 AND action = 'legacy.action'",
        )
        .bind(&workspace_id)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if remaining.len() != 1 {
            return Err(format!(
                "expected the newest expired audit row to survive, got {remaining:?}"
            ));
        }
        let newest_survived: bool = sqlx::query_scalar(
            "SELECT created_at > now() - interval '200 days' - interval '30 minutes' \
                    AND created_at < now() - interval '199 days' \
             FROM audit_log WHERE workspace_id = $1 AND action = 'legacy.action'",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if !newest_survived {
            return Err("bounded audit deletion must delete the oldest rows first".to_owned());
        }

        // Deleted-session sentinels are purged in bounded batches after the
        // workspace session_events_days window, oldest first.
        let mut sentinel_sessions = Vec::new();
        for age in [60_i64, 50, 40, 1] {
            let sentinel_session = unique(&format!("sesn_purge_{age}"));
            sqlx::query(
                "INSERT INTO session_deleted_events \
                 (workspace_id, session_id, seq, id, processed_at) \
                 VALUES ($1, $2, 1, $3, now() - make_interval(days => $4::int))",
            )
            .bind(&workspace_id)
            .bind(&sentinel_session)
            .bind(unique("sevt_purge"))
            .bind(i32::try_from(age).map_err(|error| error.to_string())?)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            sentinel_sessions.push(sentinel_session);
        }
        let purge_sweep = store
            .sweep_retention(2)
            .await
            .map_err(|error| error.to_string())?;
        if purge_sweep.session_deleted_events_purged != 2 {
            return Err(format!(
                "sentinel purge must cap at the batch limit: {purge_sweep:?}"
            ));
        }
        let survivors: Vec<String> = sqlx::query_scalar(
            "SELECT session_id FROM session_deleted_events \
             WHERE workspace_id = $1 ORDER BY session_id ASC",
        )
        .bind(&workspace_id)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if survivors.len() != 2
            || !survivors.contains(&sentinel_sessions[2])
            || !survivors.contains(&sentinel_sessions[3])
        {
            return Err(format!(
                "bounded sentinel purge must remove the oldest two first, got {survivors:?}"
            ));
        }
        let second_purge = store
            .sweep_retention(100)
            .await
            .map_err(|error| error.to_string())?;
        if second_purge.session_deleted_events_purged != 1 {
            return Err(format!(
                "second sentinel purge must remove the remaining expired row: {second_purge:?}"
            ));
        }
        let recent_kept: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM session_deleted_events \
             WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(&workspace_id)
        .bind(&sentinel_sessions[3])
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if recent_kept != 1 {
            return Err("recent deleted-session sentinel was purged".to_owned());
        }

        // Expired workspace rate windows are deleted oldest first within the
        // same batch limit, keeping any window newer than one day.
        for (marker, age_hours) in [(1_i32, 72_i32), (2, 48), (3, 1)] {
            sqlx::query(
                "INSERT INTO workspace_rate_windows \
                 (workspace_id, window_start, request_count) \
                 VALUES ($1, now() - make_interval(hours => $2::int), $3)",
            )
            .bind(&workspace_id)
            .bind(age_hours)
            .bind(marker)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        }
        let rate_sweep = store
            .sweep_retention(1)
            .await
            .map_err(|error| error.to_string())?;
        if rate_sweep.rate_windows_deleted != 1 {
            return Err(format!(
                "rate window deletion must cap at the batch limit: {rate_sweep:?}"
            ));
        }
        let remaining_rate: Vec<i32> = sqlx::query_scalar(
            "SELECT request_count FROM workspace_rate_windows \
             WHERE workspace_id = $1 ORDER BY request_count ASC",
        )
        .bind(&workspace_id)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if remaining_rate != [2, 3] {
            return Err(format!(
                "bounded rate window sweep must delete the oldest window first, got {remaining_rate:?}"
            ));
        }
        let second_rate_sweep = store
            .sweep_retention(100)
            .await
            .map_err(|error| error.to_string())?;
        if second_rate_sweep.rate_windows_deleted != 1 {
            return Err(format!(
                "second rate window sweep must remove the remaining expired row: {second_rate_sweep:?}"
            ));
        }
        let remaining_rate: Vec<i32> = sqlx::query_scalar(
            "SELECT request_count FROM workspace_rate_windows \
             WHERE workspace_id = $1 ORDER BY request_count ASC",
        )
        .bind(&workspace_id)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if remaining_rate != [3] {
            return Err(format!(
                "recent rate window must survive the sweep, got {remaining_rate:?}"
            ));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("retention sweep batch limits");
}

#[tokio::test]
async fn replay_deletion_tombstones_removes_sentinels_and_resurrected_sessions() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_replay_sentinel").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_replay_sentinel");
        store
            .bootstrap_workspace(
                &workspace_id,
                &unique("key_replay_sentinel"),
                &workspace_id,
                true,
            )
            .await
            .map_err(|error| error.to_string())?;
        let (agent_id, env_id) = seed_agent_and_environment(&store, &workspace_id).await;
        let session_id = create_session(&store, &workspace_id, &agent_id, &env_id).await;
        let access = super::support::access::SharedAccessFixture::new(&workspace_id, "test");
        store
            .authorized_delete_session(&access.as_access(), &session_id)
            .await
            .map_err(|error| error.to_string())?;
        let before: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM session_deleted_events \
             WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if before != 1 {
            return Err(format!("expected one sentinel before replay, got {before}"));
        }
        // Simulate a snapshot restore that resurrects the deleted session row.
        sqlx::query(
            "INSERT INTO sessions \
             (id, workspace_id, environment_id, agent_id, agent_version, agent_snapshot, status) \
             VALUES ($1, $2, $3, $4, 1, '{}'::jsonb, 'idle')",
        )
        .bind(&session_id)
        .bind(&workspace_id)
        .bind(&env_id)
        .bind(&agent_id)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let replay = store
            .replay_deletion_tombstones()
            .await
            .map_err(|error| error.to_string())?;
        if replay.sessions_deleted != 1 {
            return Err(format!("unexpected replay result: {replay:?}"));
        }
        let state: (bool, i64) = sqlx::query_as(
            "SELECT \
               EXISTS(SELECT 1 FROM sessions WHERE workspace_id = $1 AND id = $2), \
               (SELECT count(*) FROM session_deleted_events \
                WHERE workspace_id = $1 AND session_id = $2)",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if state != (false, 0) {
            return Err(format!(
                "replay must remove resurrected session and sentinel, got {state:?}"
            ));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("replay deletion tombstones sentinel cleanup");
}

#[tokio::test]
async fn empty_workspaces_are_skipped_without_side_effects() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_retention_empty").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let empty_a = unique("ws_retention_empty_a");
        let empty_b = unique("ws_retention_empty_b");
        for workspace_id in [&empty_a, &empty_b] {
            store
                .bootstrap_workspace(
                    workspace_id,
                    &unique("key_retention_empty"),
                    workspace_id,
                    true,
                )
                .await
                .map_err(|error| error.to_string())?;
        }
        // An active session is not retention work and must stay untouched.
        let (agent_id, env_id) = seed_agent_and_environment(&store, &empty_a).await;
        let active = create_session(&store, &empty_a, &agent_id, &env_id).await;
        let workspace_ids = vec![empty_a.clone(), empty_b.clone()];
        let audit_before: i64 =
            sqlx::query_scalar("SELECT count(*) FROM audit_log WHERE workspace_id = ANY($1)")
                .bind(&workspace_ids)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        let tombstones_before: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM deletion_tombstones WHERE workspace_id = ANY($1)",
        )
        .bind(&workspace_ids)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;

        let sweep = store
            .sweep_retention(100)
            .await
            .map_err(|error| error.to_string())?;
        if !sweep.is_empty() {
            return Err(format!(
                "workspaces without eligible work must report an empty sweep: {sweep:?}"
            ));
        }
        let processed = store
            .process_deletion_tombstones(100, 5)
            .await
            .map_err(|error| error.to_string())?;
        if processed.claimed != 0 || processed.completed != 0 || processed.failed != 0 {
            return Err(format!(
                "workspaces without tombstones must claim nothing: {processed:?}"
            ));
        }
        let replay = store
            .replay_deletion_tombstones()
            .await
            .map_err(|error| error.to_string())?;
        let total_workspaces: i64 = sqlx::query_scalar("SELECT count(*) FROM workspaces")
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        if replay.workspaces as i64 != total_workspaces
            || replay.sessions_deleted != 0
            || replay.session_events_deleted != 0
            || replay.tombstones_completed != 0
        {
            return Err(format!(
                "empty replay must inspect all workspaces without changes: {replay:?}"
            ));
        }

        let active_state: (bool, i64) = sqlx::query_as(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE workspace_id = $1 AND id = $2), \
                    (SELECT count(*) FROM session_events \
                     WHERE workspace_id = $1 AND session_id = $2)",
        )
        .bind(&empty_a)
        .bind(&active)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if active_state != (true, 1) {
            return Err(format!("active session was altered: {active_state:?}"));
        }
        let audit_after: i64 =
            sqlx::query_scalar("SELECT count(*) FROM audit_log WHERE workspace_id = ANY($1)")
                .bind(&workspace_ids)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        let tombstones_after: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM deletion_tombstones WHERE workspace_id = ANY($1)",
        )
        .bind(&workspace_ids)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if audit_after != audit_before || tombstones_after != tombstones_before {
            return Err(format!(
                "empty sweep wrote audit/tombstone rows: audit {audit_before}->{audit_after}, \
                 tombstones {tombstones_before}->{tombstones_after}"
            ));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("empty workspaces skip");
}

#[tokio::test]
async fn tombstone_processing_bounds_event_deletes_oldest_first_and_completes() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_tombstone_batch").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_tombstone_batch");
        store
            .bootstrap_workspace(
                &workspace_id,
                &unique("key_tombstone_batch"),
                &workspace_id,
                true,
            )
            .await
            .map_err(|error| error.to_string())?;
        let (agent_id, env_id) = seed_agent_and_environment(&store, &workspace_id).await;
        // 40 days old: exceeds the 30-day event window but not the 90-day
        // metadata window, so only a session_events tombstone is enqueued.
        let session_id =
            archived_session_backdated(&store, &workspace_id, &agent_id, &env_id, 40).await?;
        sqlx::query("DELETE FROM session_events WHERE workspace_id = $1 AND session_id = $2")
            .bind(&workspace_id)
            .bind(&session_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query("DELETE FROM event_outbox WHERE workspace_id = $1 AND session_id = $2")
            .bind(&workspace_id)
            .bind(&session_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        for seq in 1_i64..=6 {
            let event_id = unique(&format!("sevt_batch_{seq}"));
            sqlx::query(
                "INSERT INTO session_events \
                 (workspace_id, session_id, seq, id, type, data) \
                 VALUES ($1, $2, $3, $4, 'user.message', '{}'::jsonb)",
            )
            .bind(&workspace_id)
            .bind(&session_id)
            .bind(seq)
            .bind(&event_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            sqlx::query(
                "INSERT INTO event_outbox \
                 (workspace_id, session_id, event_id, event_seq, event_type) \
                 VALUES ($1, $2, $3, $4, 'user.message')",
            )
            .bind(&workspace_id)
            .bind(&session_id)
            .bind(&event_id)
            .bind(seq)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        }

        let sweep = store
            .sweep_retention(100)
            .await
            .map_err(|error| error.to_string())?;
        if sweep.event_tombstones != 1 || sweep.session_tombstones != 0 {
            return Err(format!("unexpected sweep result: {sweep:?}"));
        }

        // Two processed batches of 2 rows each; oldest sequence/first outbox
        // rows go first and the tombstone stays pending without consuming an
        // attempt while the backlog remains.
        for expected_remaining in [vec![3_i64, 4, 5, 6], vec![5, 6]] {
            let batch = store
                .process_deletion_tombstones(2, 5)
                .await
                .map_err(|error| error.to_string())?;
            if batch.claimed != 1 || batch.completed != 0 || batch.failed != 0 {
                return Err(format!(
                    "partial tombstone batch must claim without completing: {batch:?}"
                ));
            }
            let remaining_events: Vec<i64> = sqlx::query_scalar(
                "SELECT seq FROM session_events \
                 WHERE workspace_id = $1 AND session_id = $2 ORDER BY seq ASC",
            )
            .bind(&workspace_id)
            .bind(&session_id)
            .fetch_all(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            let remaining_outbox: Vec<i64> = sqlx::query_scalar(
                "SELECT event_seq FROM event_outbox \
                 WHERE workspace_id = $1 AND session_id = $2 ORDER BY id ASC",
            )
            .bind(&workspace_id)
            .bind(&session_id)
            .fetch_all(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            if remaining_events != expected_remaining || remaining_outbox != expected_remaining {
                return Err(format!(
                    "bounded delete must remove oldest rows first: events={remaining_events:?} \
                     outbox={remaining_outbox:?}"
                ));
            }
            let state: (String, i32, Option<String>) = sqlx::query_as(
                "SELECT status, attempts, last_error FROM deletion_tombstones \
                 WHERE workspace_id = $1 AND resource_type = 'session_events' \
                   AND resource_id = $2",
            )
            .bind(&workspace_id)
            .bind(&session_id)
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            if state.0 != "pending" || state.1 != 0 || state.2.is_some() {
                return Err(format!(
                    "partially processed tombstone must stay pending: {state:?}"
                ));
            }
        }

        let final_batch = store
            .process_deletion_tombstones(2, 5)
            .await
            .map_err(|error| error.to_string())?;
        if final_batch.claimed != 1 || final_batch.completed != 1 || final_batch.failed != 0 {
            return Err(format!(
                "draining batch must complete the tombstone: {final_batch:?}"
            ));
        }
        let state: (String, i32, Option<String>, bool) = sqlx::query_as(
            "SELECT status, attempts, last_error, completed_at IS NOT NULL \
             FROM deletion_tombstones \
             WHERE workspace_id = $1 AND resource_type = 'session_events' \
               AND resource_id = $2",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if state != ("completed".to_owned(), 1, None, true) {
            return Err(format!("tombstone did not complete cleanly: {state:?}"));
        }
        let leftovers: (i64, i64) = sqlx::query_as(
            "SELECT \
               (SELECT count(*) FROM session_events \
                WHERE workspace_id = $1 AND session_id = $2), \
               (SELECT count(*) FROM event_outbox \
                WHERE workspace_id = $1 AND session_id = $2)",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if leftovers != (0, 0) {
            return Err(format!("tombstone left rows behind: {leftovers:?}"));
        }
        let audits: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM audit_log \
             WHERE workspace_id = $1 AND action = 'session.events.retention_delete' \
               AND outcome = 'success'",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if audits != 1 {
            return Err(format!(
                "expected one completion audit for the tombstone, got {audits}"
            ));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("bounded tombstone event deletion");
}

#[path = "retention_sweep/failure_revival.rs"]
mod failure_revival;

#[path = "retention_sweep/isolation.rs"]
mod isolation;
