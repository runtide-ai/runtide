// SPDX-License-Identifier: Apache-2.0

//! Fixed-window rate limiter rollover: rejections are scoped to the current
//! 60-second window, and the durable window rows roll over when the aligned
//! window timestamp moves on. The rollover is forced deterministically by
//! backdating the stored window timestamps in the database instead of
//! sleeping.

use ma_store::Store;
use ma_store::usage::{RateLimitDecision, WorkspaceLimitsUpdate};

use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

async fn window_rows(store: &Store, workspace_id: &str) -> Vec<(i64, i32)> {
    sqlx::query_as(
        "SELECT extract(epoch FROM now() - window_start)::bigint, request_count \
         FROM workspace_rate_windows WHERE workspace_id = $1 ORDER BY window_start ASC",
    )
    .bind(workspace_id)
    .fetch_all(store.pool())
    .await
    .expect("read rate window rows")
}

#[tokio::test]
async fn rate_limit_window_rolls_over_after_db_timestamp_backdate() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_rate_window").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_rate_window");
        store
            .bootstrap_workspace(
                &workspace_id,
                &unique("key_rate_window"),
                &workspace_id,
                true,
            )
            .await
            .map_err(|error| error.to_string())?;

        // Without a configured limit nothing is counted or stored.
        if store
            .check_rate_limit(&workspace_id)
            .await
            .map_err(|error| error.to_string())?
            != RateLimitDecision::unlimited()
        {
            return Err("unconfigured workspace must be unlimited".to_owned());
        }
        if !window_rows(&store, &workspace_id).await.is_empty() {
            return Err("unlimited checks must not write window rows".to_owned());
        }

        store
            .set_workspace_limits(
                &workspace_id,
                WorkspaceLimitsUpdate {
                    requests_per_minute: Some(2),
                    ..Default::default()
                },
                "test",
            )
            .await
            .map_err(|error| error.to_string())?;

        for expected_count in [1, 2] {
            let decision = store
                .check_rate_limit(&workspace_id)
                .await
                .map_err(|error| error.to_string())?;
            if !decision.allowed || decision.request_count != Some(expected_count) {
                return Err(format!("unexpected rate decision: {decision:?}"));
            }
        }
        let rejected = store
            .check_rate_limit(&workspace_id)
            .await
            .map_err(|error| error.to_string())?;
        if rejected.allowed
            || rejected.request_count != Some(3)
            || !rejected
                .retry_after_seconds
                .is_some_and(|seconds| (1..=60).contains(&seconds))
        {
            return Err(format!("expected rate rejection: {rejected:?}"));
        }
        let stale = window_rows(&store, &workspace_id).await;
        if stale.len() != 1 || stale[0].1 != 3 {
            return Err(format!("expected one full window row, got {stale:?}"));
        }

        // Move the database clock forward past the window without sleeping:
        // backdating the stored window start makes the next aligned window a
        // fresh bucket, so the limiter allows requests again.
        sqlx::query(
            "UPDATE workspace_rate_windows \
             SET window_start = window_start - interval '2 minutes' \
             WHERE workspace_id = $1",
        )
        .bind(&workspace_id)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let rolled = store
            .check_rate_limit(&workspace_id)
            .await
            .map_err(|error| error.to_string())?;
        if !rolled.allowed
            || rolled.request_count != Some(1)
            || rolled.retry_after_seconds.is_some()
        {
            return Err(format!("rollover must reset the count: {rolled:?}"));
        }

        // The rolled-over bucket coexists with the aged one; counts stay
        // per-window and the total never double counts the old bucket.
        let rows = window_rows(&store, &workspace_id).await;
        if rows.len() != 2 || rows.iter().map(|(_, count)| count).sum::<i32>() != 4 {
            return Err(format!(
                "expected aged and fresh window rows totalling 4 requests, got {rows:?}"
            ));
        }
        if rows[0].0 <= 110 {
            return Err(format!(
                "aged window row must still sit ~2 minutes behind the fresh bucket: {rows:?}"
            ));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("rate window rollover");
}
