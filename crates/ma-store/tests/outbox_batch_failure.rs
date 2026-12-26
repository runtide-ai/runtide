// SPDX-License-Identifier: Apache-2.0

//! Focused regression tests for outbox batch marking: a failed batch mark must
//! fall back to per-row marks without burning retry attempts on rows whose
//! individual marks succeed, and processed rows must emit exactly one
//! notification. Each test runs against a fresh temporary database.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use std::error::Error;
use std::time::Duration;

use ma_store::Store;
use ma_store::outbox::OUTBOX_NOTIFICATION_CHANNEL;
use serde_json::Value;
use sqlx::postgres::PgListener;
use time::OffsetDateTime;
use tokio::time::timeout;

#[path = "../../../tests/support/mod.rs"]
mod support;

#[path = "outbox_batch_failure/locking.rs"]
mod locking;

use support::db::{unique, with_temp_database};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

macro_rules! ensure {
    ($condition:expr, $($arg:tt)*) => {
        if !$condition {
            return Err(Box::<dyn Error>::from(format!($($arg)*)));
        }
    };
}

async fn connect_migrated(url: &str) -> TestResult<Store> {
    Ok(support::db::connect_migrated(url).await?)
}

async fn seed_outbox_rows(store: &Store, count: usize) -> TestResult<(String, Vec<i64>)> {
    let workspace_id = unique("ws_outbox_batch");
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
        .bind(&workspace_id)
        .execute(store.pool())
        .await?;
    let mut ids = Vec::with_capacity(count);
    for index in 0..count {
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO event_outbox \
             (workspace_id, session_id, event_id, event_seq, event_type) \
             VALUES ($1, $2, $3, $4, $5) RETURNING id",
        )
        .bind(&workspace_id)
        .bind(unique("sesn"))
        .bind(unique("evt"))
        .bind(i64::try_from(index)? + 1)
        .bind(format!("test.event_{index}"))
        .fetch_one(store.pool())
        .await?;
        ids.push(id);
    }
    Ok((workspace_id, ids))
}

async fn collect_notifications(
    listener: &mut PgListener,
    expected: usize,
) -> TestResult<Vec<Value>> {
    let mut payloads = Vec::with_capacity(expected);
    for _ in 0..expected {
        let notification = timeout(Duration::from_secs(2), listener.recv())
            .await
            .map_err(|_| "timed out waiting for outbox notification")??;
        payloads.push(serde_json::from_str::<Value>(notification.payload())?);
    }
    Ok(payloads)
}

async fn assert_no_notification(listener: &mut PgListener) -> TestResult {
    match timeout(Duration::from_millis(300), listener.recv()).await {
        Err(_) => Ok(()),
        Ok(Ok(notification)) => Err(format!(
            "unexpected extra outbox notification: {}",
            notification.payload()
        )
        .into()),
        Ok(Err(error)) => Err(format!("outbox listener error: {error}").into()),
    }
}

async fn row_state(
    store: &Store,
    id: i64,
) -> TestResult<(
    Option<OffsetDateTime>,
    Option<String>,
    Option<OffsetDateTime>,
    Option<String>,
    i32,
    bool,
)> {
    let row = sqlx::query_as(
        "SELECT processed_at, claimed_by, claimed_at, last_error, attempts, \
                available_at > now() \
         FROM event_outbox WHERE id = $1",
    )
    .bind(id)
    .fetch_one(store.pool())
    .await?;
    Ok(row)
}

#[tokio::test]
async fn batch_mark_failure_falls_back_per_row_without_burning_attempts() {
    with_temp_database("runtide_outbox_fallback", |url| async move {
        let store = connect_migrated(&url).await?;
        let (workspace_id, ids) = seed_outbox_rows(&store, 3).await?;
        let target_id = ids[1];

        let mut listener = PgListener::connect(&url).await?;
        listener.listen(OUTBOX_NOTIFICATION_CHANNEL).await?;

        // Fail only the processed-mark update for one row so the batch UPDATE
        // aborts while the per-row fallback marks for other rows can succeed
        // and failure recording for the target row still works.
        sqlx::query(&format!(
            "CREATE FUNCTION outbox_fail_mark_test() RETURNS trigger \
             LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF NEW.id = {target_id} AND NEW.processed_at IS NOT NULL THEN \
                 RAISE EXCEPTION 'forced mark failure for outbox row %', NEW.id; \
               END IF; \
               RETURN NEW; \
             END \
             $$"
        ))
        .execute(store.pool())
        .await?;
        sqlx::query(
            "CREATE TRIGGER outbox_fail_mark_test \
             BEFORE UPDATE ON event_outbox \
             FOR EACH ROW EXECUTE FUNCTION outbox_fail_mark_test()",
        )
        .execute(store.pool())
        .await?;

        let result = store
            .process_event_outbox_batch("worker-fallback", 10)
            .await?;
        ensure!(
            result.claimed == 3 && result.processed == 2 && result.failed == 1,
            "unexpected batch result: {result:?}"
        );

        for successful_id in [ids[0], ids[2]] {
            let (processed_at, claimed_by, claimed_at, last_error, attempts, _) =
                row_state(&store, successful_id).await?;
            ensure!(
                processed_at.is_some(),
                "row {successful_id} was not marked processed"
            );
            ensure!(
                claimed_by.is_none() && claimed_at.is_none(),
                "row {successful_id} claim was not released"
            );
            ensure!(
                last_error.is_none(),
                "successful row {successful_id} recorded a failure: {last_error:?}"
            );
            ensure!(
                attempts == 1,
                "successful row {successful_id} burned attempts: {attempts}"
            );
        }

        let (processed_at, claimed_by, claimed_at, last_error, attempts, backed_off) =
            row_state(&store, target_id).await?;
        ensure!(
            processed_at.is_none(),
            "triggered row must remain unprocessed"
        );
        ensure!(
            claimed_by.is_none() && claimed_at.is_none(),
            "failed row claim was not released"
        );
        ensure!(
            attempts == 1,
            "failed row attempts changed unexpectedly: {attempts}"
        );
        ensure!(backed_off, "failed row was not scheduled for retry backoff");
        let message = last_error.ok_or("failed row is missing last_error")?;
        ensure!(
            message.contains("forced mark failure"),
            "unexpected failure message: {message}"
        );

        let payloads = collect_notifications(&mut listener, 2).await?;
        let mut notified_ids: Vec<i64> = payloads
            .iter()
            .map(|payload| {
                payload["outbox_id"]
                    .as_i64()
                    .ok_or_else(|| "notification missing outbox_id".to_owned())
            })
            .collect::<Result<_, _>>()?;
        notified_ids.sort_unstable();
        let mut expected_ids = vec![ids[0], ids[2]];
        expected_ids.sort_unstable();
        ensure!(
            notified_ids == expected_ids,
            "expected notifications for {expected_ids:?}, got {notified_ids:?}"
        );
        for payload in &payloads {
            ensure!(
                payload["workspace_id"].as_str() == Some(workspace_id.as_str()),
                "notification workspace mismatch: {payload}"
            );
            ensure!(
                payload["event_id"].is_string() && payload["event_type"].is_string(),
                "notification payload missing contract fields: {payload}"
            );
        }
        assert_no_notification(&mut listener).await?;

        sqlx::query("DROP TRIGGER outbox_fail_mark_test ON event_outbox")
            .execute(store.pool())
            .await?;
        sqlx::query("DROP FUNCTION outbox_fail_mark_test()")
            .execute(store.pool())
            .await?;
        sqlx::query("DELETE FROM event_outbox WHERE workspace_id = $1")
            .bind(&workspace_id)
            .execute(store.pool())
            .await?;
        sqlx::query("DELETE FROM workspaces WHERE id = $1")
            .bind(&workspace_id)
            .execute(store.pool())
            .await?;
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn batch_processing_notifies_each_processed_row_once() {
    with_temp_database("runtide_outbox_notify_once", |url| async move {
        let store = connect_migrated(&url).await?;
        let (workspace_id, ids) = seed_outbox_rows(&store, 3).await?;

        let mut listener = PgListener::connect(&url).await?;
        listener.listen(OUTBOX_NOTIFICATION_CHANNEL).await?;

        let result = store.process_event_outbox_batch("worker-batch", 10).await?;
        ensure!(
            result.claimed == 3 && result.processed == 3 && result.failed == 0,
            "unexpected batch result: {result:?}"
        );
        for &id in &ids {
            let (processed_at, claimed_by, claimed_at, last_error, attempts, _) =
                row_state(&store, id).await?;
            ensure!(processed_at.is_some(), "row {id} was not processed");
            ensure!(
                claimed_by.is_none() && claimed_at.is_none(),
                "row {id} claim was not released"
            );
            ensure!(last_error.is_none(), "row {id} recorded last_error");
            ensure!(attempts == 1, "row {id} attempts {attempts} != 1");
        }

        let payloads = collect_notifications(&mut listener, 3).await?;
        let mut notified_ids: Vec<i64> = payloads
            .iter()
            .map(|payload| {
                payload["outbox_id"]
                    .as_i64()
                    .ok_or_else(|| "notification missing outbox_id".to_owned())
            })
            .collect::<Result<_, _>>()?;
        notified_ids.sort_unstable();
        let mut expected_ids = ids.clone();
        expected_ids.sort_unstable();
        ensure!(
            notified_ids == expected_ids,
            "expected notifications for {expected_ids:?}, got {notified_ids:?}"
        );
        for payload in &payloads {
            ensure!(
                payload["workspace_id"].as_str() == Some(workspace_id.as_str()),
                "notification workspace mismatch: {payload}"
            );
            ensure!(
                payload["event_seq"].as_i64().is_some(),
                "notification payload missing event_seq: {payload}"
            );
        }
        assert_no_notification(&mut listener).await?;

        let again = store.process_event_outbox_batch("worker-batch", 10).await?;
        ensure!(
            again.claimed == 0 && again.processed == 0 && again.failed == 0,
            "processed rows were claimed again: {again:?}"
        );
        assert_no_notification(&mut listener).await?;

        sqlx::query("DELETE FROM event_outbox WHERE workspace_id = $1")
            .bind(&workspace_id)
            .execute(store.pool())
            .await?;
        sqlx::query("DELETE FROM workspaces WHERE id = $1")
            .bind(&workspace_id)
            .execute(store.pool())
            .await?;
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn claim_reclaims_expired_claims_and_stops_at_max_attempts() {
    with_temp_database("runtide_outbox_lease", |url| async move {
        let store = connect_migrated(&url).await?;
        let (workspace_id, ids) = seed_outbox_rows(&store, 1).await?;
        let id = ids[0];

        let first = store
            .claim_event_outbox_batch("worker-1", 10, 3, 3600)
            .await?;
        ensure!(first.len() == 1, "fresh row must be claimed: {first:?}");
        ensure!(first[0].attempts == 1, "claim must count the attempt");

        // A live claim lease blocks every other worker.
        let blocked = store
            .claim_event_outbox_batch("worker-2", 10, 3, 3600)
            .await?;
        ensure!(
            blocked.is_empty(),
            "live claim must block other workers: {blocked:?}"
        );

        // Backdating the claim timestamp past the lease makes the row
        // reclaimable and counts a new attempt.
        sqlx::query(
            "UPDATE event_outbox SET claimed_at = now() - interval '2 hours' WHERE id = $1",
        )
        .bind(id)
        .execute(store.pool())
        .await?;
        let second = store
            .claim_event_outbox_batch("worker-2", 10, 3, 3600)
            .await?;
        ensure!(
            second.len() == 1,
            "expired lease must be reclaimable: {second:?}"
        );
        ensure!(second[0].attempts == 2, "reclaim must count a new attempt");

        // The displaced worker can neither mark nor fail the row any more.
        let stale_mark = store
            .mark_event_outbox_processed(&first[0], "worker-1")
            .await?;
        ensure!(!stale_mark, "displaced claim must not mark processed");
        let stale_fail = store
            .fail_event_outbox_row(id, "worker-1", "stale", 0)
            .await?;
        ensure!(!stale_fail, "displaced claim must not record failures");

        // The new holder fails the row with no backoff; attempts stay at 2.
        let failed = store
            .fail_event_outbox_row(id, "worker-2", "boom", 0)
            .await?;
        ensure!(failed, "current claim must record the failure");
        let (_processed, claimed_by, _claimed_at, last_error, attempts, _ahead) =
            row_state(&store, id).await?;
        ensure!(claimed_by.is_none(), "failure must release the claim");
        ensure!(
            last_error.as_deref() == Some("boom"),
            "failure must persist last_error"
        );
        ensure!(attempts == 2, "failure alone must not burn another attempt");

        // Third claim reaches max_attempts; from then on even an expired
        // lease is never reclaimable at that cap...
        let third = store
            .claim_event_outbox_batch("worker-3", 10, 3, 3600)
            .await?;
        ensure!(
            third.len() == 1 && third[0].attempts == 3,
            "third claim: {third:?}"
        );
        sqlx::query(
            "UPDATE event_outbox SET claimed_at = now() - interval '2 hours' WHERE id = $1",
        )
        .bind(id)
        .execute(store.pool())
        .await?;
        let exhausted = store
            .claim_event_outbox_batch("worker-4", 10, 3, 3600)
            .await?;
        ensure!(
            exhausted.is_empty(),
            "rows at max_attempts must not be reclaimed: {exhausted:?}"
        );
        // ...while a higher cap still admits the (unprocessed) row.
        let widened = store
            .claim_event_outbox_batch("worker-4", 10, 4, 3600)
            .await?;
        ensure!(
            widened.len() == 1 && widened[0].attempts == 4,
            "higher cap must reclaim: {widened:?}"
        );

        let pending: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM event_outbox WHERE workspace_id = $1 AND processed_at IS NULL",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await?;
        ensure!(
            pending == 1,
            "row must stay unprocessed through the retry churn"
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn failure_backoff_gates_the_next_claim_until_available_at_passes() {
    with_temp_database("runtide_outbox_backoff", |url| async move {
        let store = connect_migrated(&url).await?;
        let (_workspace_id, ids) = seed_outbox_rows(&store, 1).await?;
        let id = ids[0];

        let claimed = store.claim_event_outbox_batch("worker-1", 10, 5, 3600).await?;
        ensure!(claimed.len() == 1, "fresh row must be claimed");
        ensure!(
            store.fail_event_outbox_row(id, "worker-1", "nope", -1).await.is_err(),
            "negative retry delay must be rejected"
        );
        ensure!(
            store.fail_event_outbox_row(id, "worker-1", "transient", 600).await?,
            "valid failure must be recorded"
        );

        // The backoff hides the row from every claimant until it matures.
        let (_processed, claimed_by, _claimed_at, _last_error, _attempts, ahead) =
            row_state(&store, id).await?;
        ensure!(claimed_by.is_none(), "failure must release the claim");
        ensure!(ahead, "backoff must move available_at into the future");
        let early = store.claim_event_outbox_batch("worker-2", 10, 5, 3600).await?;
        ensure!(early.is_empty(), "backed-off row must not be claimable: {early:?}");

        // Backdating available_at stands in for the backoff maturing.
        sqlx::query("UPDATE event_outbox SET available_at = available_at - interval '20 minutes' WHERE id = $1")
            .bind(id)
            .execute(store.pool())
            .await?;
        let late = store.claim_event_outbox_batch("worker-2", 10, 5, 3600).await?;
        ensure!(late.len() == 1 && late[0].attempts == 2, "matured row must be claimable: {late:?}");
        let processed = store.mark_event_outbox_processed(&late[0], "worker-2").await?;
        ensure!(processed, "matured claim must mark processed");
        Ok(())
    })
    .await;
}
