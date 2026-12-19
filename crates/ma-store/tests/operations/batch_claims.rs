// SPDX-License-Identifier: Apache-2.0

//! Batched harness run claiming: workspace scoping, per-claim limits, the batch
//! cap, and the open tool-call states listed for cross-run recovery.

use ma_store::Store;
use ma_store::harness::CLAIM_BATCH_MAX;

use super::connect_migrated;
use super::create_session;
use super::seed_agent_and_environment;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

/// Bootstraps a uniquely named workspace and returns its id.
async fn bootstrap_workspace(store: &Store, label: &str) -> Result<String, String> {
    let workspace_id = unique(label);
    store
        .bootstrap_workspace(&workspace_id, &unique("key_batch"), &workspace_id, true)
        .await
        .map_err(|error| error.to_string())?;
    Ok(workspace_id)
}

/// Creates a session whose initial user message queues a harness run.
async fn create_run_session(store: &Store, workspace_id: &str) -> String {
    let (agent_id, env_id) = seed_agent_and_environment(store, workspace_id).await;
    create_session(store, workspace_id, &agent_id, &env_id).await
}

#[tokio::test]
async fn claim_harness_runs_batch_scopes_workspaces_and_enforces_limit_and_cap() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_batch_claims").await;
    let outcome: Result<(), String> = async {
        let store = connect_migrated(&fresh_url).await?;
        let ws_a = bootstrap_workspace(&store, "ws_batch_a").await?;
        let ws_b = bootstrap_workspace(&store, "ws_batch_b").await?;
        for _ in 0..3 {
            create_run_session(&store, &ws_a).await;
        }
        create_run_session(&store, &ws_b).await;

        let first = store
            .claim_harness_runs_batch(Some(&ws_a), "owner-a", 30, 2)
            .await
            .map_err(|error| error.to_string())?;
        if first.len() != 2 {
            return Err(format!(
                "workspace A must yield two runs, got {}",
                first.len()
            ));
        }
        for claimed in &first {
            if claimed.run.workspace_id != ws_a {
                return Err(format!(
                    "claim leaked a foreign workspace run: {}",
                    claimed.run.workspace_id
                ));
            }
            if claimed.run.state != "running" {
                return Err(format!(
                    "claimed run must be running: {}",
                    claimed.run.state
                ));
            }
            if claimed.run.runnable {
                return Err("claimed run must clear its runnable flag".to_owned());
            }
            if claimed.run.lease_owner.as_deref() != Some("owner-a") {
                return Err("claimed run must record the lease owner".to_owned());
            }
            if claimed.lease.owner_id != "owner-a"
                || claimed.lease.epoch < 1
                || claimed.lease.epoch != claimed.run.lease_epoch
            {
                return Err(format!(
                    "lease handle does not fence the run: {:?}",
                    claimed.lease
                ));
            }
        }

        // The third workspace A run is claimed next, then the scoped queue is
        // empty without reaching into workspace B.
        let second = store
            .claim_harness_runs_batch(Some(&ws_a), "owner-a", 30, 10)
            .await
            .map_err(|error| error.to_string())?;
        if second.len() != 1 || second[0].run.workspace_id != ws_a {
            return Err(format!(
                "workspace A must yield exactly one more run: {second:?}"
            ));
        }
        let drained = store
            .claim_harness_runs_batch(Some(&ws_a), "owner-a", 30, 10)
            .await
            .map_err(|error| error.to_string())?;
        if !drained.is_empty() {
            return Err(format!(
                "a scoped claim must not leak other workspaces, got {} run(s)",
                drained.len()
            ));
        }
        let from_b = store
            .claim_harness_runs_batch(Some(&ws_b), "owner-b", 30, 5)
            .await
            .map_err(|error| error.to_string())?;
        if from_b.len() != 1 || from_b[0].run.workspace_id != ws_b {
            return Err(format!(
                "workspace B must yield exactly its own run: {from_b:?}"
            ));
        }

        // A background (unscoped) claim drains every workspace; a scoped claim
        // still sees none of it.
        let late_session = create_run_session(&store, &ws_a).await;
        let still_empty = store
            .claim_harness_runs_batch(Some(&ws_b), "owner-b", 30, 5)
            .await
            .map_err(|error| error.to_string())?;
        if !still_empty.is_empty() {
            return Err("workspace B must not see the new workspace A run".to_owned());
        }
        let global = store
            .claim_harness_runs_batch(None, "owner-bg", 30, 1)
            .await
            .map_err(|error| error.to_string())?;
        if global.len() != 1 || global[0].run.session_id != late_session {
            return Err(format!(
                "the background claim must take the only unleased run, got {global:?}"
            ));
        }

        // One claim never returns more than `CLAIM_BATCH_MAX`, however large the
        // request is; the remainder waits for the next claim.
        let ws_c = bootstrap_workspace(&store, "ws_batch_c").await?;
        for _ in 0..(CLAIM_BATCH_MAX + 1) {
            create_run_session(&store, &ws_c).await;
        }
        let capped = store
            .claim_harness_runs_batch(Some(&ws_c), "cap-owner", 30, 100)
            .await
            .map_err(|error| error.to_string())?;
        let cap = usize::try_from(CLAIM_BATCH_MAX).unwrap_or(usize::MAX);
        if capped.len() != cap {
            return Err(format!(
                "one claim must stop at the batch cap of {cap}, got {}",
                capped.len()
            ));
        }
        let overflow = store
            .claim_harness_runs_batch(Some(&ws_c), "cap-owner", 30, 100)
            .await
            .map_err(|error| error.to_string())?;
        if overflow.len() != 1 {
            return Err(format!(
                "the run beyond the batch cap must be claimed next, got {}",
                overflow.len()
            ));
        }
        Ok(())
    }
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("batched harness run claims");
}

#[tokio::test]
async fn list_session_tool_calls_uses_schema_open_states() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_tool_calls").await;
    let outcome: Result<(), String> = async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = bootstrap_workspace(&store, "ws_tool_states").await?;
        let session_id = create_run_session(&store, &workspace_id).await;
        let (run_id, thread_id): (String, String) = sqlx::query_as(
            "SELECT id, thread_id FROM harness_runs \
             WHERE workspace_id = $1 AND session_id = $2 LIMIT 1",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| format!("find the queued harness run: {error}"))?;

        for state in [
            "pending_confirmation",
            "dispatched",
            "waiting_custom_result",
            "completed",
            "cancelled",
            "unknown",
        ] {
            sqlx::query(
                "INSERT INTO harness_tool_calls \
                 (tool_use_id, workspace_id, session_id, thread_id, run_id, family, name, state) \
                 VALUES ($1, $2, $3, $4, $5, 'builtin', 'bash', $6)",
            )
            .bind(unique("toolu"))
            .bind(&workspace_id)
            .bind(&session_id)
            .bind(&thread_id)
            .bind(&run_id)
            .bind(state)
            .execute(store.pool())
            .await
            .map_err(|error| format!("seed a {state} tool call: {error}"))?;
        }

        let open = store
            .list_session_tool_calls(&workspace_id, &session_id)
            .await
            .map_err(|error| error.to_string())?;
        let mut states = open.iter().map(|row| row.state.clone()).collect::<Vec<_>>();
        states.sort();
        let mut expected = vec![
            "dispatched".to_owned(),
            "pending_confirmation".to_owned(),
            "waiting_custom_result".to_owned(),
        ];
        expected.sort();
        if states != expected {
            return Err(format!(
                "recovery must list only the open tool-call states, got {states:?}"
            ));
        }
        if open.iter().any(|row| {
            row.workspace_id != workspace_id
                || row.session_id != session_id
                || row.run_id != run_id
                || row.family != "builtin"
        }) {
            return Err("listed tool calls must belong to the session's run".to_owned());
        }
        Ok(())
    }
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("open tool-call listing");
}
