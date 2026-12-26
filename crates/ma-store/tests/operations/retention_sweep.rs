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
    let outcome: Result<(), String> = async {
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
        Ok(())
    }
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("retention sweep batch limits");
}

#[tokio::test]
async fn replay_deletion_tombstones_removes_sentinels_and_resurrected_sessions() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_replay_sentinel").await;
    let outcome: Result<(), String> = async {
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
    }
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("replay deletion tombstones sentinel cleanup");
}
