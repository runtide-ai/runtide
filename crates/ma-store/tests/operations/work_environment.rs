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
    let outcome: Result<(), String> = async {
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
    }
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
    let outcome: Result<(), String> = async {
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
    }
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("missing environment work endpoints");
}
