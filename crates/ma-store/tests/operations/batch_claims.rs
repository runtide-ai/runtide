// SPDX-License-Identifier: Apache-2.0

//! Batched harness run claiming: workspace scoping, per-claim limits, the batch
//! cap, and the open tool-call states listed for cross-run recovery.

use std::collections::{HashMap, HashSet};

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
    let outcome = crate::support::db::guard::<(), String, _>(async {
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
        let (agent_c, env_c) = seed_agent_and_environment(&store, &ws_c).await;
        for _ in 0..(CLAIM_BATCH_MAX + 1) {
            create_session(&store, &ws_c, &agent_c, &env_c).await;
        }
        let capped = store
            .claim_harness_runs_batch(Some(&ws_c), "cap-owner", 30, CLAIM_BATCH_MAX + 10)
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
            .claim_harness_runs_batch(Some(&ws_c), "cap-owner", 30, CLAIM_BATCH_MAX + 10)
            .await
            .map_err(|error| error.to_string())?;
        if overflow.len() != 1 {
            return Err(format!(
                "the run beyond the batch cap must be claimed next, got {}",
                overflow.len()
            ));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("batched harness run claims");
}

#[tokio::test]
async fn list_session_tool_calls_uses_schema_open_states() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_tool_calls").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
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
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("open tool-call listing");
}

#[tokio::test]
async fn claim_harness_runs_batch_interleaves_workspaces_fairly() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_fair_claims").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let mut workspaces = Vec::new();
        for label in ["ws_fair_a", "ws_fair_b", "ws_fair_c"] {
            let workspace = bootstrap_workspace(&store, label).await?;
            for _ in 0..4 {
                create_run_session(&store, &workspace).await;
            }
            workspaces.push(workspace);
        }

        let claimed = store
            .claim_harness_runs_batch(None, "fair-owner", 30, 6)
            .await
            .map_err(|error| error.to_string())?;
        if claimed.len() != 6 {
            return Err(format!(
                "fair claim must fill a batch of 6, got {}",
                claimed.len()
            ));
        }
        let mut seen = HashSet::new();
        let mut counts: HashMap<&str, usize> = HashMap::new();
        for claimed_run in &claimed {
            if !seen.insert(claimed_run.run.id.clone()) {
                return Err(format!("duplicate claimed run {}", claimed_run.run.id));
            }
            if claimed_run.run.state != "running"
                || claimed_run.run.runnable
                || claimed_run.run.lease_owner.as_deref() != Some("fair-owner")
                || claimed_run.lease.epoch != claimed_run.run.lease_epoch
            {
                return Err(format!(
                    "claim mutated lease/state incorrectly: {:?}",
                    claimed_run.run
                ));
            }
            *counts
                .entry(claimed_run.run.workspace_id.as_str())
                .or_default() += 1;
        }
        for workspace in &workspaces {
            if counts.get(workspace.as_str()).copied() != Some(2) {
                return Err(format!(
                    "three equal backlogs must each get 2 of 6 runs, got {counts:?}"
                ));
            }
        }
        for chunk in claimed.chunks(workspaces.len()) {
            let round: HashSet<&str> = chunk
                .iter()
                .map(|claimed_run| claimed_run.run.workspace_id.as_str())
                .collect();
            if round.len() != workspaces.len() {
                return Err(format!(
                    "each round-robin turn must contain every workspace once, got {:?}",
                    chunk
                        .iter()
                        .map(|claimed_run| claimed_run.run.workspace_id.as_str())
                        .collect::<Vec<_>>()
                ));
            }
        }

        loop {
            let remainder = store
                .claim_harness_runs_batch(None, "drain-owner", 30, 32)
                .await
                .map_err(|error| error.to_string())?;
            if remainder.is_empty() {
                break;
            }
        }

        let hot = bootstrap_workspace(&store, "ws_fair_hot").await?;
        let cold = bootstrap_workspace(&store, "ws_fair_cold").await?;
        for _ in 0..8 {
            create_run_session(&store, &hot).await;
        }
        create_run_session(&store, &cold).await;
        let mixed = store
            .claim_harness_runs_batch(None, "mixed-owner", 30, 4)
            .await
            .map_err(|error| error.to_string())?;
        if mixed.len() != 4 {
            return Err(format!(
                "mixed claim must fill a batch of 4, got {}",
                mixed.len()
            ));
        }
        let first_round: HashSet<&str> = mixed[..2]
            .iter()
            .map(|claimed_run| claimed_run.run.workspace_id.as_str())
            .collect();
        if first_round != HashSet::from([hot.as_str(), cold.as_str()]) {
            return Err(format!(
                "the cold workspace must enter the first round, got {:?}",
                mixed
                    .iter()
                    .map(|claimed_run| claimed_run.run.workspace_id.as_str())
                    .collect::<Vec<_>>()
            ));
        }
        let hot_count = mixed
            .iter()
            .filter(|claimed_run| claimed_run.run.workspace_id == hot)
            .count();
        let cold_count = mixed
            .iter()
            .filter(|claimed_run| claimed_run.run.workspace_id == cold)
            .count();
        if hot_count != 3 || cold_count != 1 {
            return Err(format!(
                "an 8-run backlog must not monopolize a 4-run batch with a 1-run workspace: \
                 hot={hot_count} cold={cold_count}"
            ));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("fair batched harness run claims");
}

#[tokio::test]
async fn fair_claim_migration_adds_matching_partial_indexes() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_claim_indexes").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let indexes: Vec<(String, bool, bool, Vec<String>, String)> = sqlx::query_as(
            "SELECT c.relname, i.indisvalid, i.indisready, \
                    ARRAY( \
                        SELECT a.attname \
                        FROM unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) \
                        JOIN pg_attribute a \
                          ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
                        ORDER BY k.ord \
                    ) AS columns, \
                    COALESCE(pg_get_expr(i.indpred, i.indrelid), '') AS predicate \
             FROM pg_index i \
             JOIN pg_class c ON c.oid = i.indexrelid \
             JOIN pg_class t ON t.oid = i.indrelid \
             WHERE t.relname = 'harness_runs' \
               AND c.relname IN ( \
                   'harness_runs_claim_runnable_idx', \
                   'harness_runs_claim_expired_lease_idx' \
               ) \
             ORDER BY c.relname",
        )
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if indexes.len() != 2 {
            return Err(format!(
                "fresh migration must create both claim indexes: {indexes:?}"
            ));
        }
        for (name, valid, ready, columns, predicate) in &indexes {
            if !valid || !ready {
                return Err(format!("index {name} is not valid and ready"));
            }
            if !predicate.contains("state") || !predicate.contains("completed") {
                return Err(format!(
                    "index {name} must be partial on open states: {predicate}"
                ));
            }
            match name.as_str() {
                "harness_runs_claim_runnable_idx" => {
                    let expected = vec![
                        "workspace_id".to_owned(),
                        "created_at".to_owned(),
                        "id".to_owned(),
                    ];
                    if columns != &expected {
                        return Err(format!(
                            "unexpected runnable claim index columns: {columns:?}"
                        ));
                    }
                    if !predicate.contains("runnable = true")
                        || predicate.contains("lease_expires_at")
                    {
                        return Err(format!(
                            "unexpected runnable claim index predicate: {predicate}"
                        ));
                    }
                }
                "harness_runs_claim_expired_lease_idx" => {
                    let expected = vec![
                        "workspace_id".to_owned(),
                        "lease_expires_at".to_owned(),
                        "created_at".to_owned(),
                        "id".to_owned(),
                    ];
                    if columns != &expected {
                        return Err(format!(
                            "unexpected expired-lease claim index columns: {columns:?}"
                        ));
                    }
                    if !predicate.contains("runnable = false")
                        || !predicate.contains("lease_expires_at IS NOT NULL")
                    {
                        return Err(format!(
                            "unexpected expired-lease claim index predicate: {predicate}"
                        ));
                    }
                }
                other => return Err(format!("unexpected claim index {other}")),
            }
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("claim partial indexes");
}

#[tokio::test]
async fn claim_harness_runs_batch_skips_locked_rows_and_reclaims_expired_leases() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_claim_locks").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = bootstrap_workspace(&store, "ws_claim_locks").await?;
        for _ in 0..3 {
            create_run_session(&store, &workspace).await;
        }

        let mut blocker = store
            .pool()
            .begin()
            .await
            .map_err(|error| error.to_string())?;
        let locked_id: String = sqlx::query_scalar(
            "SELECT id FROM harness_runs \
             WHERE workspace_id = $1 \
               AND state NOT IN ('completed', 'cancelled', 'failed') \
             ORDER BY created_at, id \
             LIMIT 1 FOR UPDATE",
        )
        .bind(&workspace)
        .fetch_one(&mut *blocker)
        .await
        .map_err(|error| format!("lock oldest run: {error}"))?;

        let skipped = store
            .claim_harness_runs_batch(Some(&workspace), "skip-owner", 30, 10)
            .await
            .map_err(|error| error.to_string())?;
        if skipped.len() != 2 {
            return Err(format!(
                "claim must skip the locked run and take the other two, got {}",
                skipped.len()
            ));
        }
        let skipped_ids: HashSet<&str> = skipped
            .iter()
            .map(|claimed_run| claimed_run.run.id.as_str())
            .collect();
        if skipped_ids.len() != 2 || skipped_ids.contains(locked_id.as_str()) {
            return Err(format!(
                "claim returned a locked or duplicate row: {skipped_ids:?}"
            ));
        }
        blocker
            .rollback()
            .await
            .map_err(|error| format!("release blocker: {error}"))?;

        let late = store
            .claim_harness_runs_batch(Some(&workspace), "late-owner", 30, 10)
            .await
            .map_err(|error| error.to_string())?;
        if late.len() != 1 || late[0].run.id != locked_id {
            return Err(format!(
                "the previously locked run must claim once released, got {late:?}"
            ));
        }

        let expired = &skipped[0];
        sqlx::query(
            "UPDATE harness_runs SET lease_expires_at = now() - interval '1 second' WHERE id = $1",
        )
        .bind(&expired.run.id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("expire lease: {error}"))?;
        let reclaimed = store
            .claim_harness_runs_batch(Some(&workspace), "reclaim-owner", 30, 10)
            .await
            .map_err(|error| error.to_string())?;
        if reclaimed.len() != 1 {
            return Err(format!(
                "only the lease-expired run is claimable, got {}",
                reclaimed.len()
            ));
        }
        let reclaimed = &reclaimed[0];
        if reclaimed.run.id != expired.run.id
            || reclaimed.run.state != "running"
            || reclaimed.run.runnable
            || reclaimed.run.lease_owner.as_deref() != Some("reclaim-owner")
            || reclaimed.run.lease_epoch != expired.run.lease_epoch + 1
            || reclaimed.lease.owner_id != "reclaim-owner"
            || reclaimed.lease.epoch != reclaimed.run.lease_epoch
        {
            return Err(format!(
                "expired lease reclaim must rotate the fencing epoch in place: {:?}",
                reclaimed.run
            ));
        }
        let empty = store
            .claim_harness_runs_batch(Some(&workspace), "empty-owner", 30, 10)
            .await
            .map_err(|error| error.to_string())?;
        if !empty.is_empty() {
            return Err(format!(
                "live leases must not be claimable again, got {} run(s)",
                empty.len()
            ));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("claim locking and lease reclaim");
}

#[tokio::test]
async fn concurrent_claim_batches_never_dispatch_the_same_run_twice() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_claim_race").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = bootstrap_workspace(&store, "ws_claim_race").await?;
        for _ in 0..8 {
            create_run_session(&store, &workspace).await;
        }
        let all_ids: Vec<String> =
            sqlx::query_scalar("SELECT id FROM harness_runs WHERE workspace_id = $1 ORDER BY id")
                .bind(&workspace)
                .fetch_all(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if all_ids.len() != 8 {
            return Err(format!("expected 8 queued runs, got {}", all_ids.len()));
        }

        let (first, second) = tokio::join!(
            store.claim_harness_runs_batch(Some(&workspace), "conc-a", 30, 5),
            store.claim_harness_runs_batch(Some(&workspace), "conc-b", 30, 5),
        );
        let first = first.map_err(|error| error.to_string())?;
        let second = second.map_err(|error| error.to_string())?;
        let mut seen = HashSet::new();
        for claimed_run in first.iter().chain(second.iter()) {
            if !seen.insert(claimed_run.run.id.clone()) {
                return Err(format!(
                    "concurrent claims dispatched {} twice",
                    claimed_run.run.id
                ));
            }
            if claimed_run.run.lease_epoch != 1
                || claimed_run.run.state != "running"
                || claimed_run.run.runnable
            {
                return Err(format!(
                    "concurrent claim produced an unexpected run state: {:?}",
                    claimed_run.run
                ));
            }
        }
        if seen.len() != all_ids.len() || all_ids.iter().any(|id| !seen.contains(id)) {
            return Err(format!(
                "two concurrent claims must cover every queued run exactly once: \
                 claimed={} total={}",
                seen.len(),
                all_ids.len()
            ));
        }
        let owners: Vec<(String, Option<String>, i64)> = sqlx::query_as(
            "SELECT id, lease_owner, lease_epoch FROM harness_runs WHERE workspace_id = $1",
        )
        .bind(&workspace)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        for (id, owner, epoch) in owners {
            if !seen.contains(&id) || owner.is_none() || epoch != 1 {
                return Err(format!(
                    "run {id} has inconsistent lease state after concurrent claims: \
                     owner={owner:?} epoch={epoch}"
                ));
            }
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("concurrent claim batches");
}
