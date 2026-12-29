// SPDX-License-Identifier: Apache-2.0

//! Retention cleanup index definitions and real-data query plans: the worker,
//! terminal work, and terminal-work-driven token cuts use their matching
//! indexes without sequential scans or sorts, stay within the batch limit,
//! and do not fall back to scanning all work when tokens are already cleared.

use ma_store::Store;
use serde_json::Value;

use super::connect_migrated;
use super::create_session;
use super::seed_agent_and_environment;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

const WORKSPACE_ID: &str = "ws_plan";
const PLAN_BATCH_LIMIT: i64 = 100;

const WORKER_CLEANUP_SQL: &str = "EXPLAIN (ANALYZE, FORMAT JSON) \
    WITH expired AS ( \
      SELECT workspace_id, environment_id, worker_id \
      FROM environment_work_workers \
      WHERE workspace_id = 'ws_plan' \
        AND last_polled_at < now() - (7::double precision * interval '1 day') \
      ORDER BY last_polled_at ASC, environment_id ASC, worker_id ASC \
      LIMIT 100 \
      FOR UPDATE SKIP LOCKED \
    ) \
    DELETE FROM environment_work_workers AS target \
    USING expired \
    WHERE target.workspace_id = 'ws_plan' \
      AND target.environment_id = expired.environment_id \
      AND target.worker_id = expired.worker_id";

const TERMINAL_WORK_CLEANUP_SQL: &str = "EXPLAIN (ANALYZE, FORMAT JSON) \
    WITH expired AS ( \
      SELECT id FROM environment_work \
      WHERE workspace_id = 'ws_plan' AND state = 'stopped' \
        AND COALESCE(stopped_at, updated_at) \
            < now() - (30::double precision * interval '1 day') \
      ORDER BY COALESCE(stopped_at, updated_at) ASC, id ASC \
      LIMIT 100 \
      FOR UPDATE SKIP LOCKED \
    ) \
    DELETE FROM environment_work AS target \
    USING expired \
    WHERE target.workspace_id = 'ws_plan' AND target.id = expired.id";

const TERMINAL_TOKEN_CLEANUP_SQL: &str = "EXPLAIN (ANALYZE, FORMAT JSON) \
    WITH terminal_work AS ( \
      SELECT w0.id, COALESCE(w0.stopped_at, w0.updated_at) AS terminal_at \
      FROM environment_work w0 \
      WHERE w0.workspace_id = 'ws_plan' AND w0.state = 'stopped' \
        AND COALESCE(w0.stopped_at, w0.updated_at) \
            < now() - (7::double precision * interval '1 day') \
        AND EXISTS ( \
          SELECT 1 FROM session_tokens t \
          WHERE t.workspace_id = 'ws_plan' AND t.work_id = w0.id \
            AND (t.revoked_at IS NULL \
                 OR t.revoked_at < now() - (7::double precision * interval '1 day')) \
        ) \
      ORDER BY COALESCE(w0.stopped_at, w0.updated_at) ASC, w0.id ASC \
      LIMIT 100 \
    ), expired AS ( \
      SELECT t.id FROM terminal_work w \
      CROSS JOIN LATERAL ( \
        SELECT t.id FROM session_tokens t \
        WHERE t.workspace_id = 'ws_plan' AND t.work_id = w.id \
          AND (t.revoked_at IS NULL \
               OR t.revoked_at < now() - (7::double precision * interval '1 day')) \
        LIMIT 100 \
        FOR UPDATE OF t SKIP LOCKED \
      ) t \
      ORDER BY w.terminal_at ASC, w.id ASC \
      LIMIT 100 \
    ) \
    DELETE FROM session_tokens AS target \
    USING expired \
    WHERE target.workspace_id = 'ws_plan' AND target.id = expired.id";

async fn seed_plan_data(store: &Store) -> Result<(), String> {
    store
        .bootstrap_workspace(WORKSPACE_ID, &unique("key_work_plan"), WORKSPACE_ID, true)
        .await
        .map_err(|error| error.to_string())?;
    let (agent_id, env_id) = seed_agent_and_environment(store, WORKSPACE_ID).await;
    let session_id = create_session(store, WORKSPACE_ID, &agent_id, &env_id).await;
    sqlx::query("DELETE FROM environment_work WHERE workspace_id = $1")
        .bind(WORKSPACE_ID)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;

    // 150 older terminal works carry 50k eligible tokens; 50k newer terminal
    // works have no tokens, and 50k workers are idle past the worker window.
    sqlx::query(
        "INSERT INTO environment_work \
         (id, workspace_id, environment_id, data_type, data_id, state, \
          stopped_at, updated_at) \
         SELECT 'work_tok_' || g, $1, $2, 'session', $3, 'stopped', \
                now() - interval '45 days' + g * interval '1 second', \
                now() - interval '45 days' + g * interval '1 second' \
         FROM generate_series(1, 150) g",
    )
    .bind(WORKSPACE_ID)
    .bind(&env_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    sqlx::query(
        "INSERT INTO environment_work \
         (id, workspace_id, environment_id, data_type, data_id, state, \
          stopped_at, updated_at) \
         SELECT 'work_notok_' || g, $1, $2, 'session', $3, 'stopped', \
                now() - interval '40 days' + g * interval '1 second', \
                now() - interval '40 days' + g * interval '1 second' \
         FROM generate_series(1, 50000::int) g",
    )
    .bind(WORKSPACE_ID)
    .bind(&env_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    sqlx::query(
        "INSERT INTO session_tokens \
         (id, workspace_id, session_id, work_id, claim_generation, \
          token_hash, revoked_at, created_at) \
         SELECT 'tok_' || g, $1, $2, 'work_tok_' || (g % 150 + 1), 1, \
                convert_to('hash_tok_' || g, 'UTF8'), \
                now() - interval '10 days', now() - interval '12 days' \
         FROM generate_series(1, 50000::int) g",
    )
    .bind(WORKSPACE_ID)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    sqlx::query(
        "INSERT INTO environment_work_workers \
         (workspace_id, environment_id, worker_id, last_polled_at) \
         SELECT $1, $2, 'worker_' || g, \
                now() - (8 + (g % 20)) * interval '1 day' \
         FROM generate_series(1, 50000::int) g",
    )
    .bind(WORKSPACE_ID)
    .bind(&env_id)
    .execute(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    for table in [
        "environment_work",
        "session_tokens",
        "environment_work_workers",
    ] {
        sqlx::query(&format!("ANALYZE {table}"))
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

async fn explain_plan(store: &Store, statement: &str) -> Result<Value, String> {
    let mut tx = store
        .pool()
        .begin()
        .await
        .map_err(|error| error.to_string())?;
    let plan: Value = sqlx::query_scalar(statement)
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| error.to_string())?;
    tx.rollback().await.map_err(|error| error.to_string())?;
    Ok(plan)
}

fn plan_nodes(plan: &Value) -> Result<Vec<&Value>, String> {
    let root = plan
        .as_array()
        .and_then(|entries| entries.first())
        .and_then(|entry| entry.get("Plan"))
        .ok_or_else(|| format!("unexpected EXPLAIN JSON shape: {plan}"))?;
    fn collect<'a>(node: &'a Value, nodes: &mut Vec<&'a Value>) {
        nodes.push(node);
        if let Some(children) = node.get("Plans").and_then(Value::as_array) {
            for child in children {
                collect(child, nodes);
            }
        }
    }
    let mut nodes = Vec::new();
    collect(root, &mut nodes);
    Ok(nodes)
}

fn node_text<'a>(node: &'a Value, key: &str) -> &'a str {
    node.get(key).and_then(Value::as_str).unwrap_or("")
}

fn node_rows(node: &Value) -> f64 {
    node.get("Actual Rows")
        .and_then(Value::as_f64)
        .unwrap_or(0.0)
}

fn node_loops(node: &Value) -> f64 {
    node.get("Actual Loops")
        .and_then(Value::as_f64)
        .unwrap_or(0.0)
}

fn assert_clean_plan(label: &str, plan: &Value, expected_indexes: &[&str]) -> Result<(), String> {
    let nodes = plan_nodes(plan)?;
    let rendered = plan.to_string();
    for index in expected_indexes {
        if !rendered.contains(index) {
            return Err(format!(
                "{label} cleanup did not use expected index {index}:\n{rendered}"
            ));
        }
    }
    for node in &nodes {
        let node_type = node_text(node, "Node Type");
        if node_type.contains("Seq Scan") || node_type.contains("Sort") {
            return Err(format!(
                "{label} cleanup has disallowed {node_type} node:\n{rendered}"
            ));
        }
        if node_type == "Limit" && node_rows(node) > PLAN_BATCH_LIMIT as f64 {
            return Err(format!(
                "{label} cleanup limit returned more than {PLAN_BATCH_LIMIT} rows:\n{rendered}"
            ));
        }
    }
    let top_rows = node_rows(nodes[0]);
    if top_rows > PLAN_BATCH_LIMIT as f64 {
        return Err(format!(
            "{label} cleanup top-level rows {top_rows} exceed {PLAN_BATCH_LIMIT}:\n{rendered}"
        ));
    }
    Ok(())
}

fn assert_steady_token_plan(plan: &Value) -> Result<(), String> {
    let nodes = plan_nodes(plan)?;
    let rendered = plan.to_string();
    let top_rows = node_rows(nodes[0]);
    if top_rows > PLAN_BATCH_LIMIT as f64 {
        return Err(format!(
            "steady token cleanup rows {top_rows} exceed {PLAN_BATCH_LIMIT}:\n{rendered}"
        ));
    }
    for node in &nodes {
        let node_type = node_text(node, "Node Type");
        let relation = node_text(node, "Relation Name");
        let executed = node_loops(node) > 0.0;
        if relation == "environment_work" && executed {
            return Err(format!(
                "steady token cleanup scanned terminal work:\n{rendered}"
            ));
        }
        if node_type.contains("Sort") && executed && node_rows(node) > 0.0 {
            return Err(format!("steady token cleanup executed a sort:\n{rendered}"));
        }
        if relation == "session_tokens" && executed && node_rows(node) > 0.0 {
            return Err(format!(
                "steady token cleanup scanned tokens after drain:\n{rendered}"
            ));
        }
    }
    Ok(())
}

#[tokio::test]
async fn work_retention_cuts_use_matching_indexes_without_seq_scan_or_sort() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_work_retention_plan").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let definitions: Vec<(String, String)> = sqlx::query_as(
            "SELECT indexname, indexdef FROM pg_indexes \
             WHERE schemaname = current_schema() \
               AND indexname IN ( \
                 'environment_work_workers_retention_idx', \
                 'environment_work_stopped_retention_idx' \
               ) \
             ORDER BY indexname",
        )
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if definitions.len() != 2 {
            return Err(format!("missing retention indexes: {definitions:?}"));
        }
        for (name, definition) in &definitions {
            match name.as_str() {
                "environment_work_workers_retention_idx" => {
                    if !definition
                        .contains("(workspace_id, last_polled_at, environment_id, worker_id)")
                    {
                        return Err(format!("unexpected worker index: {definition}"));
                    }
                }
                "environment_work_stopped_retention_idx" => {
                    if !definition.contains("COALESCE(stopped_at, updated_at)")
                        || !definition.contains("state = 'stopped'")
                    {
                        return Err(format!("unexpected stopped work index: {definition}"));
                    }
                }
                other => return Err(format!("unexpected index {other}")),
            }
        }

        seed_plan_data(&store).await?;
        let workers = explain_plan(&store, WORKER_CLEANUP_SQL).await?;
        assert_clean_plan(
            "worker",
            &workers,
            &["environment_work_workers_retention_idx"],
        )?;
        let terminal_work = explain_plan(&store, TERMINAL_WORK_CLEANUP_SQL).await?;
        assert_clean_plan(
            "terminal work",
            &terminal_work,
            &["environment_work_stopped_retention_idx"],
        )?;
        let terminal_tokens = explain_plan(&store, TERMINAL_TOKEN_CLEANUP_SQL).await?;
        assert_clean_plan(
            "terminal tokens",
            &terminal_tokens,
            &[
                "environment_work_stopped_retention_idx",
                "session_tokens_work_idx",
            ],
        )?;

        // Clear eligible tokens and re-analyze: the steady-state cleanup must
        // stay idle without scanning the 50k terminal work rows.
        sqlx::query("DELETE FROM session_tokens WHERE workspace_id = $1")
            .bind(WORKSPACE_ID)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query("ANALYZE session_tokens")
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        let steady_tokens = explain_plan(&store, TERMINAL_TOKEN_CLEANUP_SQL).await?;
        assert_steady_token_plan(&steady_tokens)?;
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("work retention index and plan checks");
}
