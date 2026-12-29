// SPDX-License-Identifier: Apache-2.0

//! Migration 0080 legacy `coordinator` rewrite checks.
//! Requires `MA_DATABASE_URL`.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use ma_store::Store;
use serde_json::{Value, json};

use super::support::db::{apply_migration, apply_migrations_through, unique, with_temp_database};

const LEGACY_MULTIAGENT: &str = r#"{"type":"coordinator","agents":["agt_child"]}"#;

fn disabled_multiagent() -> Value {
    json!({
        "type": "multiagent_20261001",
        "subagents": {"type": "disabled"},
        "workflows": {"type": "disabled"},
        "advisor": {"type": "disabled"},
    })
}

fn session_snapshot(multiagent: Value) -> Value {
    json!({
        "name": "Legacy agent",
        "model": "claude-sonnet-4-5",
        "system": "You are helpful.",
        "multiagent": multiagent,
    })
}

async fn insert_rows(store: &Store, workspace_id: &str) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
        .bind(workspace_id)
        .execute(store.pool())
        .await?;
    sqlx::query(
        "INSERT INTO environments (id, workspace_id, name, description, config) \
         VALUES ($1, $2, 'env', '', '{\"type\":\"self_hosted\"}'::jsonb)",
    )
    .bind(format!("{workspace_id}_env"))
    .bind(workspace_id)
    .execute(store.pool())
    .await?;
    for (agent_id, config) in [
        (
            format!("{workspace_id}_legacy"),
            json!({"name": "Legacy", "model": "claude-sonnet-4-5", "multiagent": serde_json::from_str::<Value>(LEGACY_MULTIAGENT).unwrap()}),
        ),
        (
            format!("{workspace_id}_current"),
            json!({"name": "Current", "model": "claude-sonnet-4-5", "multiagent": disabled_multiagent()}),
        ),
    ] {
        sqlx::query(
            "INSERT INTO agents (id, workspace_id, name, latest_version) VALUES ($1, $2, $1, 1)",
        )
        .bind(&agent_id)
        .bind(workspace_id)
        .execute(store.pool())
        .await?;
        sqlx::query(
            "INSERT INTO agent_versions (agent_id, version, workspace_id, config) \
             VALUES ($1, 1, $2, $3)",
        )
        .bind(&agent_id)
        .bind(workspace_id)
        .bind(&config)
        .execute(store.pool())
        .await?;
    }
    let legacy_agent = format!("{workspace_id}_legacy");
    let current_agent = format!("{workspace_id}_current");
    let environment_id = format!("{workspace_id}_env");
    for (session_id, agent_id, snapshot) in [
        (
            format!("{workspace_id}_legacy_session"),
            &legacy_agent,
            session_snapshot(serde_json::from_str::<Value>(LEGACY_MULTIAGENT).unwrap()),
        ),
        (
            format!("{workspace_id}_current_session"),
            &current_agent,
            session_snapshot(disabled_multiagent()),
        ),
        (
            format!("{workspace_id}_plain_session"),
            &current_agent,
            json!({"name": "Plain", "model": "claude-sonnet-4-5"}),
        ),
    ] {
        sqlx::query(
            "INSERT INTO sessions \
             (id, workspace_id, environment_id, agent_id, agent_version, agent_snapshot) \
             VALUES ($1, $2, $3, $4, 1, $5)",
        )
        .bind(&session_id)
        .bind(workspace_id)
        .bind(&environment_id)
        .bind(agent_id)
        .bind(&snapshot)
        .execute(store.pool())
        .await?;
    }
    Ok(())
}

async fn agent_config(store: &Store, agent_id: &str) -> Value {
    sqlx::query_scalar::<_, Value>(
        "SELECT config FROM agent_versions WHERE agent_id = $1 AND version = 1",
    )
    .bind(agent_id)
    .fetch_one(store.pool())
    .await
    .unwrap()
}

async fn session_snapshot_row(store: &Store, session_id: &str) -> Value {
    sqlx::query_scalar::<_, Value>("SELECT agent_snapshot FROM sessions WHERE id = $1")
        .bind(session_id)
        .fetch_one(store.pool())
        .await
        .unwrap()
}

#[tokio::test]
async fn migration_0080_rewrites_legacy_coordinator_rows() {
    with_temp_database("runtide_0080_cleanup", |url| async move {
        let store = Store::connect(&url)
            .await
            .map_err(|error| error.to_string())?;
        apply_migrations_through(&store, 79).await?;

        let workspace_id = unique("ws_coord");
        insert_rows(&store, &workspace_id)
            .await
            .map_err(|error| error.to_string())?;

        apply_migration(&store, 80).await?;

        let legacy_config = agent_config(&store, &format!("{workspace_id}_legacy")).await;
        assert_eq!(legacy_config["multiagent"], disabled_multiagent());
        assert_eq!(legacy_config["model"], "claude-sonnet-4-5");
        assert_eq!(legacy_config["name"], "Legacy");

        let legacy_snapshot =
            session_snapshot_row(&store, &format!("{workspace_id}_legacy_session")).await;
        assert_eq!(legacy_snapshot["multiagent"], disabled_multiagent());
        assert_eq!(legacy_snapshot["system"], "You are helpful.");

        let current_config = agent_config(&store, &format!("{workspace_id}_current")).await;
        assert_eq!(current_config["multiagent"], disabled_multiagent());
        let current_snapshot =
            session_snapshot_row(&store, &format!("{workspace_id}_current_session")).await;
        assert_eq!(current_snapshot["multiagent"], disabled_multiagent());
        let plain_snapshot =
            session_snapshot_row(&store, &format!("{workspace_id}_plain_session")).await;
        assert!(plain_snapshot.get("multiagent").is_none());
        Ok::<(), String>(())
    })
    .await;
}
