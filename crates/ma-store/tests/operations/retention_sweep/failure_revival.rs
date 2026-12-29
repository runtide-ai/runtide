// SPDX-License-Identifier: Apache-2.0

//! Exhausted deletion tombstones regain a retry budget instead of silently
//! cancelling retention for their resource, while pending tombstones are never
//! reset by a re-enqueue pass.

use super::*;

async fn failing_setup(store: &Store) -> Result<(String, String, String), String> {
    let workspace_id = unique("ws_tombstone_revival");
    store
        .bootstrap_workspace(&workspace_id, &unique("key_revival"), &workspace_id, true)
        .await
        .map_err(|error| error.to_string())?;
    let (agent_id, env_id) = seed_agent_and_environment(store, &workspace_id).await;
    let session_id =
        archived_session_backdated(store, &workspace_id, &agent_id, &env_id, 100).await?;
    let sweep = store
        .sweep_retention(100)
        .await
        .map_err(|error| error.to_string())?;
    if sweep.event_tombstones != 1 || sweep.session_tombstones != 1 {
        return Err(format!("unexpected initial sweep: {sweep:?}"));
    }
    let pending_before: Vec<(String, String, i32, time::OffsetDateTime)> = sqlx::query_as(
        "SELECT resource_type, status, attempts, requested_at FROM deletion_tombstones \
         WHERE workspace_id = $1 ORDER BY resource_type ASC",
    )
    .bind(&workspace_id)
    .fetch_all(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if pending_before
        .iter()
        .any(|(_, status, attempts, _)| status != "pending" || *attempts != 0)
    {
        return Err(format!("unexpected pending tombstones: {pending_before:?}"));
    }
    // A second sweep must leave pending tombstones untouched.
    let idle = store
        .sweep_retention(100)
        .await
        .map_err(|error| error.to_string())?;
    let pending_after: Vec<(String, String, i32, time::OffsetDateTime)> = sqlx::query_as(
        "SELECT resource_type, status, attempts, requested_at FROM deletion_tombstones \
         WHERE workspace_id = $1 ORDER BY resource_type ASC",
    )
    .bind(&workspace_id)
    .fetch_all(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if !idle.is_empty() || pending_after != pending_before {
        return Err(format!(
            "pending tombstones must survive a re-enqueue pass unchanged: sweep={idle:?}"
        ));
    }
    // Make retention ineligible so both tombstones fail and exhaust a
    // max_attempts=1 budget.
    sqlx::query(
        "UPDATE sessions SET archived_at = NULL, status = 'idle' WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    let failed = store
        .process_deletion_tombstones(10, 1)
        .await
        .map_err(|error| error.to_string())?;
    if failed.claimed != 2 || failed.failed != 2 || failed.completed != 0 {
        return Err(format!("expected both tombstones to fail: {failed:?}"));
    }
    let exhausted: Vec<(String, i32, Option<String>)> = sqlx::query_as(
        "SELECT status, attempts, last_error FROM deletion_tombstones \
         WHERE workspace_id = $1 ORDER BY resource_type ASC",
    )
    .bind(&workspace_id)
    .fetch_all(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if exhausted.len() != 2
        || exhausted.iter().any(|(status, attempts, error)| {
            status != "failed" || *attempts != 1 || error.is_none()
        })
    {
        return Err(format!(
            "failed tombstones must record the exhausted attempt: {exhausted:?}"
        ));
    }
    sqlx::query(
        "UPDATE sessions SET archived_at = now() - interval '100 days', status = 'idle' \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    Ok((workspace_id, session_id, agent_id))
}

async fn assert_drained(store: &Store, workspace_id: &str, session_id: &str) -> Result<(), String> {
    let state: (bool, i64) = sqlx::query_as(
        "SELECT EXISTS(SELECT 1 FROM sessions WHERE workspace_id = $1 AND id = $2), \
                (SELECT count(*) FROM session_events WHERE workspace_id = $1 AND session_id = $2)",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if state != (false, 0) {
        return Err(format!("retention did not drain the session: {state:?}"));
    }
    Ok(())
}

#[tokio::test]
async fn exhausted_tombstones_are_revived_by_the_next_sweep() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_tombstone_revive_sweep").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let (workspace_id, session_id, _agent_id) = failing_setup(&store).await?;
        let revived = store
            .sweep_retention(100)
            .await
            .map_err(|error| error.to_string())?;
        if revived.event_tombstones != 1 || revived.session_tombstones != 1 {
            return Err(format!(
                "sweep must re-queue exhausted tombstones: {revived:?}"
            ));
        }
        let processed = store
            .process_deletion_tombstones(10, 1)
            .await
            .map_err(|error| error.to_string())?;
        if processed.claimed != 2 || processed.completed != 2 || processed.failed != 0 {
            return Err(format!("revived tombstones must complete: {processed:?}"));
        }
        assert_drained(&store, &workspace_id, &session_id).await
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("exhausted tombstone sweep revival");
}

#[tokio::test]
async fn exhausted_tombstones_are_revived_by_direct_processing() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) =
        create_temp_database(&admin, "runtide_tombstone_revive_direct").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let (workspace_id, session_id, _agent_id) = failing_setup(&store).await?;
        let processed = store
            .process_deletion_tombstones(10, 1)
            .await
            .map_err(|error| error.to_string())?;
        if processed.claimed != 2 || processed.completed != 2 || processed.failed != 0 {
            return Err(format!(
                "direct processing must revive exhausted tombstones: {processed:?}"
            ));
        }
        assert_drained(&store, &workspace_id, &session_id).await
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("exhausted tombstone direct revival");
}
