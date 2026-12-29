// SPDX-License-Identifier: Apache-2.0

//! Environment active-state guards folded into work row queries against real
//! Postgres: archived and missing environments map to NotFound for heartbeat,
//! stop, get, update, and stats, while list keeps its environment pre-check
//! and heartbeat keeps environment-first error precedence for invalid TTL.

use ma_store::{Store, StoreError};
use serde_json::{Map, Value};

use super::connect_migrated;
use super::create_session;
use super::seed_agent_and_environment;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

fn metadata_patch(key: &str, value: &str) -> Map<String, Value> {
    let mut patch = Map::new();
    patch.insert(key.to_owned(), Value::String(value.to_owned()));
    patch
}

#[tokio::test]
async fn work_endpoints_preserve_flow_and_reject_archived_environment() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) =
        create_temp_database(&admin, "runtide_work_environment_archived").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_work_env_arch");
        let (workspace, _) = store
            .bootstrap_workspace(
                &workspace_id,
                &unique("key_work_env_arch"),
                &workspace_id,
                true,
            )
            .await
            .map_err(|error| error.to_string())?;
        let workspace_id = workspace.id;
        let (agent_id, env_id) = seed_agent_and_environment(&store, &workspace_id).await;
        let session_id = create_session(&store, &workspace_id, &agent_id, &env_id).await;
        let work = store
            .ensure_harness_work(&workspace_id, &session_id, &env_id)
            .await
            .map_err(|error| error.to_string())?
            .expect("work row");
        assert_eq!(work.state, "queued");

        let fetched = store
            .get_environment_work(&workspace_id, &env_id, &work.id)
            .await
            .map_err(|error| error.to_string())?;
        assert_eq!(fetched.id, work.id);
        let updated = store
            .update_environment_work(
                &workspace_id,
                &env_id,
                &work.id,
                &metadata_patch("note", "v1"),
            )
            .await
            .map_err(|error| error.to_string())?;
        assert_eq!(updated.metadata["note"], "v1");
        let listed = store
            .list_environment_work(&workspace_id, &env_id, None, 10)
            .await
            .map_err(|error| error.to_string())?;
        assert_eq!(listed.len(), 1);
        let stats = store
            .environment_work_stats(&workspace_id, &env_id)
            .await
            .map_err(|error| error.to_string())?;
        assert_eq!((stats.depth, stats.pending), (1, 0));

        let (claimed, _secret) = store
            .poll_environment_work(&workspace_id, &env_id, Some("worker-a"), 5_000)
            .await
            .map_err(|error| error.to_string())?
            .expect("claim");
        assert_eq!(claimed.id, work.id);
        let acked = store
            .ack_environment_work(&workspace_id, &env_id, &work.id, Some("worker-a"))
            .await
            .map_err(|error| error.to_string())?;
        assert_eq!(acked.state, "starting");
        let heartbeat = store
            .heartbeat_environment_work(&workspace_id, &env_id, &work.id, None, None, None)
            .await
            .map_err(|error| error.to_string())?;
        assert_eq!(heartbeat.state, "active");
        assert!(heartbeat.lease_extended);
        let stopping = store
            .stop_environment_work(&workspace_id, &env_id, &work.id, false, None)
            .await
            .map_err(|error| error.to_string())?;
        assert_eq!(stopping.state, "stopping");
        let stopped = store
            .stop_environment_work(&workspace_id, &env_id, &work.id, true, None)
            .await
            .map_err(|error| error.to_string())?;
        assert_eq!(stopped.state, "stopped");

        store
            .archive_environment(&workspace_id, &env_id, "test:archive")
            .await
            .map_err(|error| error.to_string())?;
        let patch = metadata_patch("note", "v2");
        assert!(matches!(
            store
                .get_environment_work(&workspace_id, &env_id, &work.id)
                .await,
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            store
                .update_environment_work(&workspace_id, &env_id, &work.id, &patch)
                .await,
            Err(StoreError::NotFound)
        ));
        // List must keep its environment pre-check: archived is NotFound, not
        // an empty page.
        assert!(matches!(
            store
                .list_environment_work(&workspace_id, &env_id, None, 10)
                .await,
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            store.environment_work_stats(&workspace_id, &env_id).await,
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            store
                .heartbeat_environment_work(&workspace_id, &env_id, &work.id, None, None, None)
                .await,
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            store
                .heartbeat_environment_work(&workspace_id, &env_id, &work.id, None, Some(0), None)
                .await,
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            store
                .stop_environment_work(&workspace_id, &env_id, &work.id, true, None)
                .await,
            Err(StoreError::NotFound)
        ));
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("archived environment work endpoints");
}

#[tokio::test]
async fn work_endpoints_handle_missing_environment_and_missing_work() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) =
        create_temp_database(&admin, "runtide_work_environment_missing").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_work_env_missing");
        let (workspace, _) = store
            .bootstrap_workspace(
                &workspace_id,
                &unique("key_work_env_missing"),
                &workspace_id,
                true,
            )
            .await
            .map_err(|error| error.to_string())?;
        let workspace_id = workspace.id;
        let (agent_id, env_id) = seed_agent_and_environment(&store, &workspace_id).await;
        let session_id = create_session(&store, &workspace_id, &agent_id, &env_id).await;
        let work = store
            .ensure_harness_work(&workspace_id, &session_id, &env_id)
            .await
            .map_err(|error| error.to_string())?
            .expect("work row");

        let (_agent_b, env_no_work) = seed_agent_and_environment(&store, &workspace_id).await;
        let missing_work = "work_missing";
        let patch = metadata_patch("note", "v2");
        assert!(matches!(
            store
                .get_environment_work(&workspace_id, &env_no_work, missing_work)
                .await,
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            store
                .update_environment_work(&workspace_id, &env_no_work, missing_work, &patch)
                .await,
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            store
                .heartbeat_environment_work(
                    &workspace_id,
                    &env_no_work,
                    missing_work,
                    None,
                    None,
                    None,
                )
                .await,
            Err(StoreError::NotFound)
        ));
        // Environment is active, so invalid TTL wins over the missing work row.
        assert!(matches!(
            store
                .heartbeat_environment_work(
                    &workspace_id,
                    &env_no_work,
                    missing_work,
                    None,
                    Some(0),
                    None,
                )
                .await,
            Err(StoreError::Invalid(_))
        ));
        assert!(matches!(
            store
                .stop_environment_work(&workspace_id, &env_no_work, missing_work, false, None)
                .await,
            Err(StoreError::NotFound)
        ));
        assert!(
            store
                .list_environment_work(&workspace_id, &env_no_work, None, 10)
                .await
                .map_err(|error| error.to_string())?
                .is_empty()
        );
        let empty_stats = store
            .environment_work_stats(&workspace_id, &env_no_work)
            .await
            .map_err(|error| error.to_string())?;
        assert_eq!((empty_stats.depth, empty_stats.pending), (0, 0));

        let missing_env = unique("env_missing");
        assert!(matches!(
            store
                .get_environment_work(&workspace_id, &missing_env, &work.id)
                .await,
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            store
                .update_environment_work(&workspace_id, &missing_env, &work.id, &patch)
                .await,
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            store
                .list_environment_work(&workspace_id, &missing_env, None, 10)
                .await,
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            store
                .environment_work_stats(&workspace_id, &missing_env)
                .await,
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            store
                .heartbeat_environment_work(&workspace_id, &missing_env, &work.id, None, None, None)
                .await,
            Err(StoreError::NotFound)
        ));
        // Missing environment still wins over invalid TTL.
        assert!(matches!(
            store
                .heartbeat_environment_work(
                    &workspace_id,
                    &missing_env,
                    &work.id,
                    None,
                    Some(0),
                    None
                )
                .await,
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            store
                .stop_environment_work(&workspace_id, &missing_env, &work.id, true, None)
                .await,
            Err(StoreError::NotFound)
        ));
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("missing environment work endpoints");
}

#[tokio::test]
async fn poll_skips_sessions_locked_by_archive_or_delete_without_deadlock() {
    const RECLAIM_MS: i64 = 3_600_000;
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_work_poll_lock_order").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_work_poll_lock");
        let (workspace, _) = store
            .bootstrap_workspace(
                &workspace_id,
                &unique("key_work_poll_lock"),
                &workspace_id,
                true,
            )
            .await
            .map_err(|error| error.to_string())?;
        let workspace_id = workspace.id;
        let (agent_id, env_id) = seed_agent_and_environment(&store, &workspace_id).await;

        // Archive path: hold the session row lock that the authorized archive
        // gate acquires while poll runs. The locked session's work is earlier
        // in queue order and must be skipped; the later claimable work is still
        // claimed and receives its token.
        let locked_session = create_session(&store, &workspace_id, &agent_id, &env_id).await;
        let locked_work = store
            .ensure_harness_work(&workspace_id, &locked_session, &env_id)
            .await
            .map_err(|error| error.to_string())?
            .expect("locked work row");
        let claimable_session = create_session(&store, &workspace_id, &agent_id, &env_id).await;
        let claimable_work = store
            .ensure_harness_work(&workspace_id, &claimable_session, &env_id)
            .await
            .map_err(|error| error.to_string())?
            .expect("claimable work row");
        for (work_id, created_at) in [
            (&locked_work.id, "2000-01-01T00:00:00Z"),
            (&claimable_work.id, "2000-01-02T00:00:00Z"),
        ] {
            sqlx::query(
                "UPDATE environment_work SET created_at = $3::timestamptz \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(&workspace_id)
            .bind(work_id)
            .bind(created_at)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        }

        let mut archive_gate = store
            .pool()
            .begin()
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query("SELECT id FROM sessions WHERE workspace_id = $1 AND id = $2 FOR UPDATE")
            .bind(&workspace_id)
            .bind(&locked_session)
            .fetch_one(&mut *archive_gate)
            .await
            .map_err(|error| error.to_string())?;

        let claimed = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            store.poll_environment_work(&workspace_id, &env_id, Some("worker-archive"), RECLAIM_MS),
        )
        .await
        .map_err(|_| "poll blocked on a session row locked by archive".to_owned())?
        .map_err(|error| error.to_string())?
        .expect("unlocked session work should still be claimed");
        assert_eq!(claimed.0.id, claimable_work.id);
        assert_ne!(claimed.0.id, locked_work.id);

        let locked_tokens: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM session_tokens \
             WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(&workspace_id)
        .bind(&locked_session)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        assert_eq!(locked_tokens, 0);
        let claimable_tokens: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM session_tokens \
             WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(&workspace_id)
        .bind(&claimable_session)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        assert_eq!(claimable_tokens, 1);

        // Archive's next step locks environment_work after sessions. Poll
        // already skipped the locked row, so no wait cycle forms.
        let stopped = sqlx::query(
            "UPDATE environment_work SET state = 'stopped' \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&workspace_id)
        .bind(&locked_work.id)
        .execute(&mut *archive_gate)
        .await
        .map_err(|error| error.to_string())?;
        assert_eq!(stopped.rows_affected(), 1);
        archive_gate
            .commit()
            .await
            .map_err(|error| error.to_string())?;
        let after_archive = store
            .poll_environment_work(&workspace_id, &env_id, Some("worker-archive"), RECLAIM_MS)
            .await
            .map_err(|error| error.to_string())?;
        assert!(after_archive.is_none());

        // Delete path: hold the session FOR UPDATE, poll, then delete the
        // session (cascading work and tokens). The old work -> session lock
        // order deadlocks here; skipping keeps both sides moving.
        let deleted_session = create_session(&store, &workspace_id, &agent_id, &env_id).await;
        let deleted_work = store
            .ensure_harness_work(&workspace_id, &deleted_session, &env_id)
            .await
            .map_err(|error| error.to_string())?
            .expect("deleted work row");
        let mut delete_gate = store
            .pool()
            .begin()
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query("SELECT id FROM sessions WHERE workspace_id = $1 AND id = $2 FOR UPDATE")
            .bind(&workspace_id)
            .bind(&deleted_session)
            .fetch_one(&mut *delete_gate)
            .await
            .map_err(|error| error.to_string())?;
        let skipped = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            store.poll_environment_work(&workspace_id, &env_id, Some("worker-delete"), RECLAIM_MS),
        )
        .await
        .map_err(|_| "poll blocked on a session row locked by delete".to_owned())?
        .map_err(|error| error.to_string())?;
        assert!(skipped.is_none());

        let removed = sqlx::query("DELETE FROM sessions WHERE workspace_id = $1 AND id = $2")
            .bind(&workspace_id)
            .bind(&deleted_session)
            .execute(&mut *delete_gate)
            .await
            .map_err(|error| error.to_string())?;
        assert_eq!(removed.rows_affected(), 1);
        delete_gate
            .commit()
            .await
            .map_err(|error| error.to_string())?;

        let remaining: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM environment_work \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&workspace_id)
        .bind(&deleted_work.id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        assert_eq!(remaining, 0);
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("poll skips archive/delete locked sessions");
}
