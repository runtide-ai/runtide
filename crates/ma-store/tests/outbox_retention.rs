// SPDX-License-Identifier: Apache-2.0

//! Outbox, retention, deletion tombstone, and background RLS role tests.
//! Database tests require `MA_DATABASE_URL` and create fresh temporary
//! databases.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use ma_store::Store;
use ma_store::identity::hash_secret;
use ma_store::kms::LocalKms;
use ma_store::outbox::{DEFAULT_OUTBOX_CLAIM_LEASE_SECONDS, DEFAULT_OUTBOX_MAX_ATTEMPTS};
use ma_store::sessions::{AgentSelection, NewSession, NewSessionEvent};
use serde_json::json;

#[path = "../../../tests/support/mod.rs"]
mod support;

use support::access::SharedAccessFixture;
use support::db::{create_temp_database, database_url, drop_temp_database, unique};
use support::rls;

async fn connect_migrated(url: &str) -> Result<Store, String> {
    support::db::connect_migrated(url)
        .await
        .map_err(|error| error.to_string())
}

async fn seed_workspace(store: &Store, workspace_id: &str) -> (String, String) {
    let agent_id = unique("agt");
    let env_id = unique("env");
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
        .bind(workspace_id)
        .execute(store.pool())
        .await
        .expect("seed workspace");
    sqlx::query(
        "INSERT INTO agents (id, workspace_id, name, latest_version) VALUES ($1, $2, $3, 1)",
    )
    .bind(&agent_id)
    .bind(workspace_id)
    .bind(&agent_id)
    .execute(store.pool())
    .await
    .expect("seed agent");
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
    .await
    .expect("seed agent version");
    sqlx::query(
        "INSERT INTO environments (id, workspace_id, name, config) VALUES ($1, $2, $3, $4)",
    )
    .bind(&env_id)
    .bind(workspace_id)
    .bind(&env_id)
    .bind(json!({"type": "self_hosted"}))
    .execute(store.pool())
    .await
    .expect("seed environment");
    (agent_id, env_id)
}

fn session_input(
    workspace_id: &str,
    agent_id: &str,
    env_id: &str,
    event_types: &[&str],
) -> NewSession {
    let initial_events = event_types
        .iter()
        .map(|event_type| {
            let id = unique("sevt");
            NewSessionEvent {
                payload: json!({"type": event_type, "id": id}),
                id,
                event_type: (*event_type).to_owned(),
                thread_id: None,
                outcome: None,
            }
        })
        .collect();
    NewSession {
        id: unique("sesn"),
        primary_thread_id: unique("thrd"),
        workspace_id: workspace_id.to_owned(),
        agent: AgentSelection {
            id: agent_id.to_owned(),
            version: None,
            overrides: None,
        },
        environment_id: env_id.to_owned(),
        deployment_id: None,
        title: None,
        metadata: json!({}),
        vault_ids: Vec::new(),
        resources: Vec::new(),
        initial_events,
    }
}

async fn create_session(
    store: &Store,
    workspace_id: &str,
    agent_id: &str,
    env_id: &str,
    event_types: &[&str],
) -> String {
    let input = session_input(workspace_id, agent_id, env_id, event_types);
    let session_id = input.id.clone();
    store
        .create_session(&input, &LocalKms::new("p6-outbox-retention-test"), "test")
        .await
        .expect("create session");
    session_id
}

async fn outbox_count(store: &Store, workspace_id: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM event_outbox WHERE workspace_id = $1")
        .bind(workspace_id)
        .fetch_one(store.pool())
        .await
        .expect("count outbox")
}

#[tokio::test]
async fn event_outbox_rows_are_written_atomically_and_processed() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_outbox").await;
    let outcome = support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_outbox");
        let (agent_id, env_id) = seed_workspace(&store, &workspace_id).await;
        let session_id =
            create_session(&store, &workspace_id, &agent_id, &env_id, &["user.message"]).await;

        let event_rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT id, seq FROM session_events WHERE workspace_id = $1 AND session_id = $2 \
             ORDER BY seq ASC",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let outbox_rows: Vec<(String, i64, String, Option<time::OffsetDateTime>, i32)> =
            sqlx::query_as(
                "SELECT event_id, event_seq, event_type, processed_at, attempts \
                 FROM event_outbox WHERE workspace_id = $1 AND session_id = $2 ORDER BY id ASC",
            )
            .bind(&workspace_id)
            .bind(&session_id)
            .fetch_all(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        if event_rows.len() != 1 || outbox_rows.len() != 1 {
            return Err(format!(
                "expected one event and outbox row, got events={} outbox={}",
                event_rows.len(),
                outbox_rows.len()
            ));
        }
        if outbox_rows[0].0 != event_rows[0].0
            || outbox_rows[0].1 != event_rows[0].1
            || outbox_rows[0].2 != "user.message"
            || outbox_rows[0].3.is_some()
            || outbox_rows[0].4 != 0
        {
            return Err(format!("unexpected outbox row: {:?}", outbox_rows[0]));
        }

        // Status transitions also enqueue outbox rows in their own transaction.
        store
            .set_session_status(&workspace_id, &session_id, "running", None, "test")
            .await
            .map_err(|error| error.to_string())?;
        store
            .set_session_status(&workspace_id, &session_id, "terminated", None, "test")
            .await
            .map_err(|error| error.to_string())?;
        let status_outbox: Vec<(String, i64)> = sqlx::query_as(
            "SELECT event_id, event_seq FROM event_outbox \
             WHERE workspace_id = $1 AND session_id = $2 \
               AND event_type LIKE 'session.status_%' ORDER BY id ASC",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let status_events: Vec<(String, i64)> = sqlx::query_as(
            "SELECT id, seq FROM session_events \
             WHERE workspace_id = $1 AND session_id = $2 AND type LIKE 'session.status_%' \
             ORDER BY seq ASC",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if status_outbox != status_events || status_outbox.len() != 2 {
            return Err(format!(
                "status outbox rows {status_outbox:?} do not match events {status_events:?}"
            ));
        }

        let batch = store
            .process_event_outbox_batch("worker-1", 10)
            .await
            .map_err(|error| error.to_string())?;
        if batch.claimed != 3 || batch.processed != 3 || batch.failed != 0 {
            return Err(format!("unexpected outbox batch: {batch:?}"));
        }
        let processed: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM event_outbox \
             WHERE workspace_id = $1 AND processed_at IS NOT NULL AND attempts = 1 \
               AND last_error IS NULL",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if processed != 3 {
            return Err(format!("expected 3 processed rows, got {processed}"));
        }
        let again = store
            .process_event_outbox_batch("worker-1", 10)
            .await
            .map_err(|error| error.to_string())?;
        if again.claimed != 0 {
            return Err(format!("processed rows were claimed again: {again:?}"));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("outbox atomic creation and processing");
}

#[tokio::test]
async fn outbox_batches_are_bounded_fenced_and_cleaned_up() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_outbox_batch").await;
    let outcome = support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_outbox_batch");
        let (agent_id, env_id) = seed_workspace(&store, &workspace_id).await;
        create_session(
            &store,
            &workspace_id,
            &agent_id,
            &env_id,
            &[
                "user.message",
                "user.message",
                "user.message",
                "user.message",
            ],
        )
        .await;
        if outbox_count(&store, &workspace_id).await != 4 {
            return Err("expected four outbox rows".to_owned());
        }

        let first = store
            .process_event_outbox_batch("worker-bounded", 2)
            .await
            .map_err(|error| error.to_string())?;
        if first.claimed != 2 || first.processed != 2 {
            return Err(format!("bounded batch mismatch: {first:?}"));
        }
        let pending: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM event_outbox WHERE workspace_id = $1 AND processed_at IS NULL",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if pending != 2 {
            return Err(format!("expected 2 pending rows, got {pending}"));
        }
        let second = store
            .process_event_outbox_batch("worker-bounded", 10)
            .await
            .map_err(|error| error.to_string())?;
        if second.claimed != 2 || second.processed != 2 {
            return Err(format!("second batch mismatch: {second:?}"));
        }

        // Fenced claim/mark and failure backoff.
        let workspace_b = unique("ws_outbox_fence");
        let (agent_b, env_b) = seed_workspace(&store, &workspace_b).await;
        create_session(&store, &workspace_b, &agent_b, &env_b, &["user.message"]).await;
        let claimed = store
            .claim_event_outbox_batch(
                "worker-a",
                10,
                DEFAULT_OUTBOX_MAX_ATTEMPTS,
                DEFAULT_OUTBOX_CLAIM_LEASE_SECONDS,
            )
            .await
            .map_err(|error| error.to_string())?;
        if claimed.len() != 1 || claimed[0].attempts != 1 {
            return Err(format!("expected one claimed row: {claimed:?}"));
        }
        if store
            .mark_event_outbox_processed(&claimed[0], "worker-b")
            .await
            .map_err(|error| error.to_string())?
        {
            return Err("wrong worker must not mark processed".to_owned());
        }
        if !store
            .mark_event_outbox_processed(&claimed[0], "worker-a")
            .await
            .map_err(|error| error.to_string())?
        {
            return Err("claiming worker must mark processed".to_owned());
        }

        let workspace_c = unique("ws_outbox_fail");
        let (agent_c, env_c) = seed_workspace(&store, &workspace_c).await;
        create_session(&store, &workspace_c, &agent_c, &env_c, &["user.message"]).await;
        let failing = store
            .claim_event_outbox_batch(
                "worker-a",
                10,
                DEFAULT_OUTBOX_MAX_ATTEMPTS,
                DEFAULT_OUTBOX_CLAIM_LEASE_SECONDS,
            )
            .await
            .map_err(|error| error.to_string())?;
        let row = failing.first().ok_or_else(|| "no row to fail".to_owned())?;
        if store
            .fail_event_outbox_row(row.id, "worker-b", "boom", 30)
            .await
            .map_err(|error| error.to_string())?
        {
            return Err("wrong worker must not record failure".to_owned());
        }
        if !store
            .fail_event_outbox_row(row.id, "worker-a", "boom", 30)
            .await
            .map_err(|error| error.to_string())?
        {
            return Err("claiming worker must record failure".to_owned());
        }
        let failure: (i32, Option<String>, Option<String>, bool) = sqlx::query_as(
            "SELECT attempts, last_error, claimed_by, available_at > now() \
             FROM event_outbox WHERE id = $1",
        )
        .bind(row.id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if failure != (1, Some("boom".to_owned()), None, true) {
            return Err(format!("unexpected failure state: {failure:?}"));
        }
        let claimed_early = store
            .claim_event_outbox_batch(
                "worker-a",
                10,
                DEFAULT_OUTBOX_MAX_ATTEMPTS,
                DEFAULT_OUTBOX_CLAIM_LEASE_SECONDS,
            )
            .await
            .map_err(|error| error.to_string())?;
        if !claimed_early.is_empty() {
            return Err("backed-off row must not be claimed before available_at".to_owned());
        }
        sqlx::query(
            "UPDATE event_outbox SET available_at = now() - interval '1 second' WHERE id = $1",
        )
        .bind(row.id)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let reclaimed = store
            .claim_event_outbox_batch(
                "worker-a",
                10,
                DEFAULT_OUTBOX_MAX_ATTEMPTS,
                DEFAULT_OUTBOX_CLAIM_LEASE_SECONDS,
            )
            .await
            .map_err(|error| error.to_string())?;
        if reclaimed.len() != 1 || reclaimed[0].attempts != 2 {
            return Err(format!("expected reclaimed row attempts=2: {reclaimed:?}"));
        }

        // Cleanup removes only old processed rows.
        sqlx::query(
            "UPDATE event_outbox SET processed_at = now() - interval '10 days' \
             WHERE workspace_id = $1 AND processed_at IS NOT NULL",
        )
        .bind(&workspace_id)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let deleted = store
            .cleanup_processed_event_outbox(24 * 7, 10)
            .await
            .map_err(|error| error.to_string())?;
        if deleted != 4 {
            return Err(format!("expected 4 cleaned rows, got {deleted}"));
        }
        let remaining: i64 =
            sqlx::query_scalar("SELECT count(*) FROM event_outbox WHERE workspace_id = $1")
                .bind(&workspace_id)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if remaining != 0 {
            return Err("processed rows were not cleaned up".to_owned());
        }
        if !matches!(
            store.process_event_outbox_batch("worker-a", 0).await,
            Err(ma_store::StoreError::Invalid(_))
        ) {
            return Err("zero batch limit must be rejected".to_owned());
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("bounded fenced outbox batches and cleanup");
}

#[tokio::test]
async fn retention_sweep_and_tombstones_respect_policy_and_active_sessions() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_retention").await;
    let outcome = support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_retention");
        let (agent_id, env_id) = seed_workspace(&store, &workspace_id).await;

        let terminated = create_session(
            &store,
            &workspace_id,
            &agent_id,
            &env_id,
            &["user.message"],
        )
        .await;
        store
            .set_session_status(&workspace_id, &terminated, "running", None, "test")
            .await
            .map_err(|error| error.to_string())?;
        store
            .set_session_status(&workspace_id, &terminated, "terminated", None, "test")
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query(
            "UPDATE sessions SET updated_at = now() - interval '40 days' \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&workspace_id)
        .bind(&terminated)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;

        let archived =
            create_session(&store, &workspace_id, &agent_id, &env_id, &["user.message"]).await;
        SharedAccessFixture::archive_session(&store, &workspace_id, &archived)
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query(
            "UPDATE sessions SET archived_at = now() - interval '100 days' \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&workspace_id)
        .bind(&archived)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;

        let active =
            create_session(&store, &workspace_id, &agent_id, &env_id, &["user.message"]).await;

        sqlx::query(
            "INSERT INTO audit_log (workspace_id, actor, action, outcome, created_at) \
             VALUES ($1, 'test', 'legacy.action', 'success', now() - interval '200 days')",
        )
        .bind(&workspace_id)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;

        let sweep = store
            .sweep_retention(100)
            .await
            .map_err(|error| error.to_string())?;
        if sweep.event_tombstones != 2 || sweep.session_tombstones != 1 || sweep.audit_rows_deleted != 1
        {
            return Err(format!("unexpected sweep result: {sweep:?}"));
        }
        let audit_delete_logged: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM audit_log \
             WHERE workspace_id = $1 AND action = 'audit.retention_delete' AND outcome = 'success'",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if audit_delete_logged != 1 {
            return Err(format!(
                "expected audit deletion audit record, got {audit_delete_logged}"
            ));
        }

        let tombstones: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT resource_type, resource_id, status FROM deletion_tombstones \
             WHERE workspace_id = $1 ORDER BY id ASC",
        )
        .bind(&workspace_id)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if tombstones.len() != 3
            || tombstones.iter().any(|(_, _, status)| status != "pending")
            || !tombstones
                .iter()
                .any(|(kind, id, _)| kind == "session" && id == &archived)
            || !tombstones
                .iter()
                .any(|(kind, id, _)| kind == "session_events" && id == &terminated)
        {
            return Err(format!("unexpected tombstones: {tombstones:?}"));
        }

        let processed = store
            .process_deletion_tombstones(100, 5)
            .await
            .map_err(|error| error.to_string())?;
        if processed.claimed != 3 || processed.completed != 3 || processed.failed != 0 {
            return Err(format!("unexpected tombstone result: {processed:?}"));
        }
        let archived_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE workspace_id = $1 AND id = $2)",
        )
        .bind(&workspace_id)
        .bind(&archived)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if archived_exists {
            return Err("archived session metadata was not deleted".to_owned());
        }
        let terminated_events: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM session_events WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(&workspace_id)
        .bind(&terminated)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if terminated_events != 0 {
            return Err("terminated session events were not deleted".to_owned());
        }
        let terminated_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE workspace_id = $1 AND id = $2)",
        )
        .bind(&workspace_id)
        .bind(&terminated)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if !terminated_exists {
            return Err("terminated session metadata must remain until metadata retention".to_owned());
        }
        let active_events: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM session_events WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(&workspace_id)
        .bind(&active)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if active_events != 1 {
            return Err("active session events must not be deleted".to_owned());
        }
        let active_outbox: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM event_outbox WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(&workspace_id)
        .bind(&active)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if active_outbox != 1 {
            return Err("active session outbox rows must remain".to_owned());
        }
        let retention_audits: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM audit_log \
             WHERE workspace_id = $1 AND action IN ('session.events.retention_delete', \
                                                     'session.retention_delete') \
               AND outcome = 'success'",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if retention_audits != 3 {
            return Err(format!("expected 3 retention audit rows, got {retention_audits}"));
        }

        // After metadata retention elapses the terminated session is removed.
        sqlx::query(
            "UPDATE sessions SET updated_at = now() - interval '100 days' \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&workspace_id)
        .bind(&terminated)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let second = store
            .sweep_retention(100)
            .await
            .map_err(|error| error.to_string())?;
        if second.session_tombstones != 1 || second.event_tombstones != 0 {
            return Err(format!("unexpected second sweep: {second:?}"));
        }
        let processed = store
            .process_deletion_tombstones(100, 5)
            .await
            .map_err(|error| error.to_string())?;
        if processed.completed != 1 {
            return Err(format!("expected session deletion, got {processed:?}"));
        }
        let active_intact: (bool, i64) = sqlx::query_as(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE workspace_id = $1 AND id = $2), \
                    (SELECT count(*) FROM session_events WHERE workspace_id = $1 AND session_id = $2)",
        )
        .bind(&workspace_id)
        .bind(&active)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if active_intact != (true, 1) {
            return Err(format!("active session was altered: {active_intact:?}"));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("retention sweep and tombstone processing");
}

#[tokio::test]
async fn workspace_retention_overrides_apply_and_invalid_values_fall_back() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_retention_override").await;
    let outcome = support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_override");
        let (agent_id, env_id) = seed_workspace(&store, &workspace_id).await;
        sqlx::query("UPDATE workspaces SET retention_overrides = $2 WHERE id = $1")
            .bind(&workspace_id)
            .bind(json!({
                "session_metadata_days": 5,
                "session_events_days": 5,
                "audit_log_days": 2
            }))
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        let archived =
            create_session(&store, &workspace_id, &agent_id, &env_id, &["user.message"]).await;
        SharedAccessFixture::archive_session(&store, &workspace_id, &archived)
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query(
            "UPDATE sessions SET archived_at = now() - interval '6 days' \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&workspace_id)
        .bind(&archived)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        for (action, age_days) in [("old_audit", 3), ("recent_audit", 1)] {
            sqlx::query(&format!(
                "INSERT INTO audit_log (workspace_id, actor, action, outcome, created_at) \
                 VALUES ($1, 'test', '{action}', 'success', now() - interval '{age_days} days')"
            ))
            .bind(&workspace_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        }
        let sweep = store
            .sweep_retention(100)
            .await
            .map_err(|error| error.to_string())?;
        if sweep.event_tombstones != 1
            || sweep.session_tombstones != 1
            || sweep.audit_rows_deleted != 1
        {
            return Err(format!("unexpected override sweep: {sweep:?}"));
        }
        let recent_kept: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM audit_log WHERE workspace_id = $1 AND action = 'recent_audit'",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if recent_kept != 1 {
            return Err("recent audit row was deleted by override".to_owned());
        }
        let processed = store
            .process_deletion_tombstones(100, 5)
            .await
            .map_err(|error| error.to_string())?;
        if processed.completed != 2 {
            return Err(format!("unexpected tombstone processing: {processed:?}"));
        }
        let archived_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE workspace_id = $1 AND id = $2)",
        )
        .bind(&workspace_id)
        .bind(&archived)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if archived_exists {
            return Err("override retention did not delete archived session".to_owned());
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("workspace retention overrides");
}

#[tokio::test]
async fn explicit_delete_records_tombstone_and_replay_removes_restored_rows() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_tombstone").await;
    let outcome = support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_delete");
        let (agent_id, env_id) = seed_workspace(&store, &workspace_id).await;
        let session_id =
            create_session(&store, &workspace_id, &agent_id, &env_id, &["user.message"]).await;
        let deleted = SharedAccessFixture::delete_session(&store, &workspace_id, &session_id)
            .await
            .map_err(|error| error.to_string())?;
        if deleted != session_id {
            return Err("delete_session returned wrong id".to_owned());
        }
        let tombstone: (String, String, i32, bool) = sqlx::query_as(
            "SELECT resource_type, status, attempts, completed_at IS NOT NULL \
             FROM deletion_tombstones \
             WHERE workspace_id = $1 AND resource_type = 'session' AND resource_id = $2",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if tombstone != ("session".to_owned(), "completed".to_owned(), 0, true) {
            return Err(format!("unexpected delete tombstone: {tombstone:?}"));
        }
        let leftover: (bool, i64, i64, i64) = sqlx::query_as(
            "SELECT \
               EXISTS(SELECT 1 FROM sessions WHERE workspace_id = $1 AND id = $2), \
               (SELECT count(*) FROM session_events WHERE workspace_id = $1 AND session_id = $2), \
               (SELECT count(*) FROM event_outbox WHERE workspace_id = $1 AND session_id = $2), \
               (SELECT count(*) FROM audit_log WHERE workspace_id = $1 AND action = 'session.delete')",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if leftover != (false, 0, 0, 1) {
            return Err(format!("unexpected explicit delete state: {leftover:?}"));
        }

        // Simulate a restore where tombstoned rows reappear from a snapshot.
        let restored_session =
            create_session(&store, &workspace_id, &agent_id, &env_id, &["user.message"]).await;
        let restored_events_session = create_session(
            &store,
            &workspace_id,
            &agent_id,
            &env_id,
            &["user.message", "user.message"],
        )
        .await;
        sqlx::query(
            "INSERT INTO deletion_tombstones \
             (workspace_id, resource_type, resource_id, status, completed_at) \
             VALUES ($1, 'session', $2, 'completed', now()), \
                    ($1, 'session_events', $3, 'pending', NULL)",
        )
        .bind(&workspace_id)
        .bind(&restored_session)
        .bind(&restored_events_session)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let replay = store
            .replay_deletion_tombstones()
            .await
            .map_err(|error| error.to_string())?;
        if replay.sessions_deleted != 1
            || replay.session_events_deleted != 2
            || replay.tombstones_completed != 1
        {
            return Err(format!("unexpected replay result: {replay:?}"));
        }
        let restored_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE workspace_id = $1 AND id = $2)",
        )
        .bind(&workspace_id)
        .bind(&restored_session)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if restored_exists {
            return Err("replayed session tombstone did not delete restored session".to_owned());
        }
        let events_session_events: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM session_events WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(&workspace_id)
        .bind(&restored_events_session)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let events_session_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE workspace_id = $1 AND id = $2)",
        )
        .bind(&workspace_id)
        .bind(&restored_events_session)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if events_session_events != 0 || !events_session_exists {
            return Err("replayed event tombstone must delete events but keep session".to_owned());
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("explicit delete tombstone and replay");
}

#[tokio::test]
async fn tombstone_processor_retries_failures_and_refuses_active_sessions() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_tombstone_retry").await;
    let outcome = support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_tombstone_retry");
        let (agent_id, env_id) = seed_workspace(&store, &workspace_id).await;
        let active =
            create_session(&store, &workspace_id, &agent_id, &env_id, &["user.message"]).await;
        sqlx::query(
            "INSERT INTO deletion_tombstones (workspace_id, resource_type, resource_id) \
             VALUES ($1, 'session', $2), ($1, 'bogus_resource', 'missing')",
        )
        .bind(&workspace_id)
        .bind(&active)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let first = store
            .process_deletion_tombstones(10, 2)
            .await
            .map_err(|error| error.to_string())?;
        if first.claimed != 2 || first.completed != 0 || first.failed != 2 {
            return Err(format!("expected two failures, got {first:?}"));
        }
        let active_intact: (bool, i64) = sqlx::query_as(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE workspace_id = $1 AND id = $2), \
                    (SELECT count(*) FROM session_events WHERE workspace_id = $1 AND session_id = $2)",
        )
        .bind(&workspace_id)
        .bind(&active)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if active_intact != (true, 1) {
            return Err("active session was deleted by tombstone processor".to_owned());
        }
        let failed: Vec<(String, String, i32, Option<String>)> = sqlx::query_as(
            "SELECT resource_type, status, attempts, last_error FROM deletion_tombstones \
             WHERE workspace_id = $1 ORDER BY id ASC",
        )
        .bind(&workspace_id)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if failed.len() != 2
            || failed.iter().any(|(_, status, attempts, _)| status != "failed" || *attempts != 1)
            || !failed
                .iter()
                .any(|(_, _, _, error)| error.as_deref().unwrap_or("").contains("active"))
            || !failed
                .iter()
                .any(|(_, _, _, error)| error.as_deref().unwrap_or("").contains("unsupported"))
        {
            return Err(format!("unexpected failed tombstones: {failed:?}"));
        }
        let failures_audited: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM audit_log \
             WHERE workspace_id = $1 AND action = 'retention.tombstone_failed' \
               AND outcome = 'failure'",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if failures_audited != 2 {
            return Err(format!(
                "expected two failure audit rows, got {failures_audited}"
            ));
        }
        let second = store
            .process_deletion_tombstones(10, 2)
            .await
            .map_err(|error| error.to_string())?;
        if second.claimed != 2 || second.failed != 2 {
            return Err(format!("expected second retry attempt: {second:?}"));
        }
        let retried = store
            .process_deletion_tombstones(10, 2)
            .await
            .map_err(|error| error.to_string())?;
        if retried.claimed != 2 || retried.failed != 2 {
            return Err(format!("exhausted tombstones must retry: {retried:?}"));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("tombstone retries and active-session protection");
}

#[tokio::test]
async fn background_bypassrls_role_operates_without_workspace_context() {
    let base_url = database_url();
    let base_admin = Store::connect(&base_url).await.expect("base admin connect");
    rls::require_role_capability(&base_admin).await;
    rls::require_createdb(&base_admin).await;
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_p6_background").await;
    let (app_role, app_password) = rls::role_identity("runtide_app");
    let (background_role, background_password) = rls::role_identity("runtide_bg");
    let outcome = support::db::guard::<(), String, _>(async {
        let temp_admin = connect_migrated(&fresh_url).await?;
        rls::create_role(
            &temp_admin,
            &app_role,
            &app_password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        rls::create_role(
            &temp_admin,
            &background_role,
            &background_password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE BYPASSRLS",
        )
        .await?;

        let workspace_id = unique("ws_background");
        let (agent_id, env_id) = seed_workspace(&temp_admin, &workspace_id).await;
        let session_id = create_session(&temp_admin, &workspace_id, &agent_id, &env_id, &[]).await;
        temp_admin
            .set_session_status(&workspace_id, &session_id, "running", None, "test")
            .await
            .map_err(|error| error.to_string())?;

        // Seed a session token/claim directly so the definer auth helper can
        // be verified under the non-superuser RLS application role.
        let work_id = unique("work");
        let token_id = unique("stok");
        let token = format!("ma_st_test_{}", uuid::Uuid::now_v7().simple());
        sqlx::query(
            "INSERT INTO environment_work \
             (id, workspace_id, environment_id, data_type, data_id, state, \
              claim_generation, claim_worker_id, claimed_at, acknowledged_at, \
              started_at, latest_heartbeat_at, heartbeat_ttl_seconds) \
             VALUES ($1, $2, $3, 'session', $4, 'active', 1, 'worker', \
                     now(), now(), now(), now(), 90)",
        )
        .bind(&work_id)
        .bind(&workspace_id)
        .bind(&env_id)
        .bind(&session_id)
        .execute(temp_admin.pool())
        .await
        .map_err(|error| error.to_string())?;
        sqlx::query(
            "INSERT INTO session_tokens \
             (id, workspace_id, session_id, work_id, claim_generation, token_hash) \
             VALUES ($1, $2, $3, $4, 1, $5)",
        )
        .bind(&token_id)
        .bind(&workspace_id)
        .bind(&session_id)
        .bind(&work_id)
        .bind(hash_secret(&token))
        .execute(temp_admin.pool())
        .await
        .map_err(|error| error.to_string())?;

        let app_store =
            rls::connect_role(&rls::role_url(&fresh_url, &app_role, &app_password)?).await?;
        let background_store = rls::connect_role(&rls::role_url(
            &fresh_url,
            &background_role,
            &background_password,
        )?)
        .await?;

        // Without context the app role sees no workspace rows.
        let app_visible: i64 = sqlx::query_scalar("SELECT count(*) FROM sessions")
            .fetch_one(app_store.pool())
            .await
            .map_err(|error| error.to_string())?;
        if app_visible != 0 {
            return Err(format!(
                "app role saw {app_visible} sessions without context"
            ));
        }
        // The definer-backed session token lookup works before context exists.
        let auth = app_store
            .authenticate_session_token(&token)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "session token auth returned no row under RLS role".to_owned())?;
        if auth.workspace_id != workspace_id || auth.session_id != session_id {
            return Err("session token auth returned wrong workspace/session".to_owned());
        }
        // The background bypassrls role needs no task-local workspace context.
        let background_visible: i64 =
            sqlx::query_scalar("SELECT count(*) FROM sessions WHERE workspace_id = $1")
                .bind(&workspace_id)
                .fetch_one(background_store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if background_visible != 1 {
            return Err(format!(
                "background role saw {background_visible} sessions without context"
            ));
        }
        let batch = background_store
            .process_event_outbox_batch("background-worker", 10)
            .await
            .map_err(|error| error.to_string())?;
        if batch.processed != 1 {
            return Err(format!("background outbox processing failed: {batch:?}"));
        }
        let sweep = background_store
            .sweep_retention(10)
            .await
            .map_err(|error| error.to_string())?;
        let _ = sweep;
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    rls::drop_role(&base_admin, &app_role).await;
    rls::drop_role(&base_admin, &background_role).await;
    outcome.expect("background bypassrls role");
}
