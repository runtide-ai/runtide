// SPDX-License-Identifier: Apache-2.0

//! Store consistency, locking, mount, and notification checks against Postgres.
//! `MA_DATABASE_URL` is required; CI sets it.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use std::time::Duration;

use ma_store::SessionPreview;
use ma_store::Store;
use ma_store::StoreError;
use ma_store::environments::EnvironmentUpdate;
use ma_store::kms::LocalKms;
use ma_store::sessions::{AgentSelection, NewSession, SessionResourceInput, SessionUpdate};
use serde_json::{Value, json};
use tokio::sync::broadcast;

#[path = "../../../tests/support/mod.rs"]
mod support;

fn shared_access(workspace_id: &str) -> support::access::SharedAccessFixture {
    support::access::SharedAccessFixture::new(workspace_id, "test")
}

#[path = "store_consistency/multiagent_bulk_dispatch.rs"]
mod multiagent_bulk_dispatch;
#[path = "store_consistency/multiagent_roster.rs"]
mod multiagent_roster;
#[path = "store_consistency/session_active.rs"]
mod session_active;
#[path = "store_consistency/session_lifecycle.rs"]
mod session_lifecycle;
#[path = "store_consistency/thread_cascade.rs"]
mod thread_cascade;

#[path = "store_consistency/session_deleted.rs"]
mod session_deleted;

#[path = "store_consistency/session_updates.rs"]
mod session_updates;

#[path = "store_consistency/mcp_tool_state.rs"]
mod mcp_tool_state;

#[path = "store_consistency/skills.rs"]
mod skills;

#[path = "store_consistency/memory_concurrency.rs"]
mod memory_concurrency;

fn database_url() -> String {
    std::env::var("MA_DATABASE_URL")
        .expect("MA_DATABASE_URL must be set for database integration tests")
}

fn unique(prefix: &str) -> String {
    format!("{prefix}_{}", uuid::Uuid::now_v7().simple())
}

fn kms() -> LocalKms {
    LocalKms::new("store-consistency-test-secret")
}

async fn setup() -> Store {
    let store = Store::connect(&database_url()).await.expect("connect");
    store.migrate().await.expect("migrate");
    store
}

async fn seed_workspace(
    store: &Store,
    workspace_id: &str,
    agent_id: &str,
    env_id: &str,
    agent_config: &Value,
) {
    let mut tx = store.pool().begin().await.expect("begin seed");
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $2)")
        .bind(workspace_id)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .expect("insert workspace");
    sqlx::query(
        "INSERT INTO agents (id, workspace_id, name, latest_version) VALUES ($1, $2, $3, 1)",
    )
    .bind(agent_id)
    .bind(workspace_id)
    .bind(agent_id)
    .execute(&mut *tx)
    .await
    .expect("insert agent");
    sqlx::query(
        "INSERT INTO agent_versions (agent_id, version, workspace_id, config) \
         VALUES ($1, 1, $2, $3)",
    )
    .bind(agent_id)
    .bind(workspace_id)
    .bind(agent_config)
    .execute(&mut *tx)
    .await
    .expect("insert agent version");
    sqlx::query(
        "INSERT INTO environments (id, workspace_id, name, config) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(env_id)
    .bind(workspace_id)
    .bind(env_id)
    .bind(json!({"type": "self_hosted"}))
    .execute(&mut *tx)
    .await
    .expect("insert environment");
    tx.commit().await.expect("commit seed");
}

async fn insert_environment(store: &Store, workspace_id: &str, env_id: &str) {
    sqlx::query(
        "INSERT INTO environments (id, workspace_id, name, config) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(env_id)
    .bind(workspace_id)
    .bind(env_id)
    .bind(json!({"type": "self_hosted"}))
    .execute(store.pool())
    .await
    .expect("insert environment");
}

fn new_session_input(
    workspace_id: &str,
    agent_id: &str,
    env_id: &str,
    resources: Vec<SessionResourceInput>,
) -> NewSession {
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
        resources,
        initial_events: Vec::new(),
    }
}

fn default_agent_config() -> Value {
    json!({
        "name": "agent",
        "tools": [{"type": "agent_toolset_20260401"}],
        "mcp_servers": []
    })
}

async fn recv_preview(receiver: &mut broadcast::Receiver<SessionPreview>) -> SessionPreview {
    tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .expect("preview timeout")
        .expect("preview channel closed")
}

#[tokio::test]
async fn create_session_and_environment_delete_never_leak_database_errors() {
    let store = setup().await;
    let workspace_id = unique("ws");
    let agent_id = unique("agt");
    let initial_env = unique("env");
    seed_workspace(
        &store,
        &workspace_id,
        &agent_id,
        &initial_env,
        &default_agent_config(),
    )
    .await;
    let kms = kms();

    for _ in 0..8 {
        let env_id = unique("env");
        insert_environment(&store, &workspace_id, &env_id).await;
        let input = new_session_input(&workspace_id, &agent_id, &env_id, Vec::new());
        let (created, deleted) = tokio::join!(
            store.create_session(&input, &kms, "test"),
            store.delete_environment(&workspace_id, &env_id, "test"),
        );
        match (created, deleted) {
            (Ok(session), Err(StoreError::Conflict(message))) => {
                assert_eq!(session.environment_id, env_id);
                assert!(message.contains("referenced"), "{message}");
            }
            (Err(StoreError::NotFound), Ok(id)) => {
                assert_eq!(id, env_id);
            }
            other => panic!("unexpected delete/create race outcome: {other:?}"),
        }
    }
}

#[tokio::test]
async fn environment_archive_and_delete_respect_session_references() {
    let store = setup().await;
    let workspace_id = unique("ws");
    let agent_id = unique("agt");
    let env_id = unique("env");
    seed_workspace(
        &store,
        &workspace_id,
        &agent_id,
        &env_id,
        &default_agent_config(),
    )
    .await;
    let kms = kms();
    let input = new_session_input(&workspace_id, &agent_id, &env_id, Vec::new());
    let session = store
        .create_session(&input, &kms, "test")
        .await
        .expect("create session");

    let error = store
        .delete_environment(&workspace_id, &env_id, "test")
        .await
        .expect_err("referenced environment must not delete");
    assert!(matches!(error, StoreError::Conflict(_)), "{error:?}");

    let archived = store
        .archive_environment(&workspace_id, &env_id, "test")
        .await
        .expect("archive environment");
    assert!(archived.archived_at.is_some());
    let blocked = store
        .create_session(
            &new_session_input(&workspace_id, &agent_id, &env_id, Vec::new()),
            &kms,
            "test",
        )
        .await
        .expect_err("archived environment must reject new sessions");
    assert!(matches!(blocked, StoreError::Invalid(_)), "{blocked:?}");

    let access = shared_access(&workspace_id);
    store
        .authorized_delete_session(&access.as_access(), &session.id)
        .await
        .expect("delete session");
    let deleted = store
        .delete_environment(&workspace_id, &env_id, "test")
        .await
        .expect("delete unreferenced environment");
    assert_eq!(deleted, env_id);
}

#[tokio::test]
async fn environment_delete_rejects_referencing_deployment() {
    let store = setup().await;
    let workspace_id = unique("ws");
    let agent_id = unique("agt");
    let env_id = unique("env");
    seed_workspace(
        &store,
        &workspace_id,
        &agent_id,
        &env_id,
        &default_agent_config(),
    )
    .await;
    let deployment_id = unique("depl");
    sqlx::query(
        "INSERT INTO deployments \
         (id, workspace_id, name, agent_id, agent_version, environment_id, initial_events) \
         VALUES ($1, $2, 'scheduled', $3, 1, $4, '[]'::jsonb)",
    )
    .bind(&deployment_id)
    .bind(&workspace_id)
    .bind(&agent_id)
    .bind(&env_id)
    .execute(store.pool())
    .await
    .expect("insert deployment");

    let error = store
        .delete_environment(&workspace_id, &env_id, "test")
        .await
        .expect_err("referenced environment must not delete");
    match error {
        StoreError::Conflict(message) => {
            assert!(message.contains("deployments"), "{message}");
        }
        other => panic!("expected conflict, got {other:?}"),
    }

    sqlx::query("DELETE FROM deployments WHERE workspace_id = $1 AND id = $2")
        .bind(&workspace_id)
        .bind(&deployment_id)
        .execute(store.pool())
        .await
        .expect("delete deployment");
    let deleted = store
        .delete_environment(&workspace_id, &env_id, "test")
        .await
        .expect("delete unreferenced environment");
    assert_eq!(deleted, env_id);
}

#[tokio::test]
async fn update_environment_metadata_preserves_empty_strings_and_deletes_nulls() {
    let store = setup().await;
    let workspace_id = unique("ws");
    let agent_id = unique("agt");
    let env_id = unique("env");
    seed_workspace(
        &store,
        &workspace_id,
        &agent_id,
        &env_id,
        &default_agent_config(),
    )
    .await;
    let patch: serde_json::Map<String, Value> = json!({
        "keep": "",
        "drop": null,
        "added": ""
    })
    .as_object()
    .cloned()
    .expect("patch object");
    let row = store
        .update_environment(
            &workspace_id,
            &env_id,
            EnvironmentUpdate {
                metadata: Some(Some(patch)),
                ..EnvironmentUpdate::default()
            },
            "test",
        )
        .await
        .expect("update environment");
    assert_eq!(row.metadata, json!({"keep": "", "added": ""}));
}

#[tokio::test]
async fn update_session_revalidates_merged_mcp_references_inside_transaction() {
    let store = setup().await;
    let workspace_id = unique("ws");
    let agent_id = unique("agt");
    let env_id = unique("env");
    let agent_config = json!({
        "name": "agent",
        "tools": [{"type": "mcp_toolset", "mcp_server_name": "docs"}],
        "mcp_servers": [{
            "type": "url",
            "name": "docs",
            "url": "https://mcp.example.com"
        }]
    });
    seed_workspace(&store, &workspace_id, &agent_id, &env_id, &agent_config).await;
    let kms = kms();
    let input = new_session_input(&workspace_id, &agent_id, &env_id, Vec::new());
    let session = store
        .create_session(&input, &kms, "test")
        .await
        .expect("create session");

    let access = shared_access(&workspace_id);
    let drop_servers = store
        .authorized_update_session(
            &access.as_access(),
            &session.id,
            &SessionUpdate {
                mcp_servers: Some(Vec::new()),
                ..SessionUpdate::default()
            },
        )
        .await
        .expect_err("merged toolset must still reference a declared server");
    assert!(
        matches!(drop_servers, StoreError::Invalid(_)),
        "{drop_servers:?}"
    );

    let unreferenced = store
        .authorized_update_session(
            &access.as_access(),
            &session.id,
            &SessionUpdate {
                tools: Some(vec![json!({"type": "agent_toolset_20260401"})]),
                mcp_servers: Some(vec![json!({
                    "type": "url",
                    "name": "docs",
                    "url": "https://mcp.example.com"
                })]),
                ..SessionUpdate::default()
            },
        )
        .await
        .expect_err("unreferenced server must be rejected");
    assert!(
        matches!(unreferenced, StoreError::Invalid(_)),
        "{unreferenced:?}"
    );

    let updated = store
        .authorized_update_session(
            &access.as_access(),
            &session.id,
            &SessionUpdate {
                tools: Some(vec![json!({"type": "agent_toolset_20260401"})]),
                mcp_servers: Some(Vec::new()),
                ..SessionUpdate::default()
            },
        )
        .await
        .expect("valid merged configuration");
    assert_eq!(updated.agent_snapshot["mcp_servers"], json!([]));
    let thread = store
        .get_session_thread(&workspace_id, &session.id, &input.primary_thread_id)
        .await
        .expect("thread");
    assert_eq!(thread.agent_snapshot["mcp_servers"], json!([]));
}

#[tokio::test]
async fn dot_named_resources_get_valid_generated_mount_paths() {
    let store = setup().await;
    let workspace_id = unique("ws");
    let agent_id = unique("agt");
    let env_id = unique("env");
    seed_workspace(
        &store,
        &workspace_id,
        &agent_id,
        &env_id,
        &default_agent_config(),
    )
    .await;
    let memory_store_id = unique("mst");
    sqlx::query("INSERT INTO memory_stores (id, workspace_id, name) VALUES ($1, $2, $3)")
        .bind(&memory_store_id)
        .bind(&workspace_id)
        .bind("..")
        .execute(store.pool())
        .await
        .expect("insert memory store");
    let input = new_session_input(
        &workspace_id,
        &agent_id,
        &env_id,
        vec![
            SessionResourceInput {
                kind: "memory_store".to_owned(),
                memory_store_id: Some(memory_store_id),
                ..SessionResourceInput::default()
            },
            SessionResourceInput {
                kind: "github_repository".to_owned(),
                url: Some("https://github.com/acme/..git".to_owned()),
                authorization_token: Some("ghp_test".to_owned()),
                ..SessionResourceInput::default()
            },
        ],
    );
    let session = store
        .create_session(&input, &kms(), "test")
        .await
        .expect("create session");
    let resources = store
        .list_all_session_resources(&workspace_id, &session.id)
        .await
        .expect("list resources");
    let memory = resources
        .iter()
        .find(|resource| resource.kind == "memory_store")
        .expect("memory resource");
    assert_eq!(memory.mount_path, "/mnt/memory/store");
    let github = resources
        .iter()
        .find(|resource| resource.kind == "github_repository")
        .expect("github resource");
    assert_eq!(github.mount_path, "/workspace/store");
}

#[tokio::test]
async fn session_resource_mutations_reject_active_work_states_and_running() {
    let store = setup().await;
    let workspace_id = unique("ws");
    let agent_id = unique("agt");
    let env_id = unique("env");
    seed_workspace(
        &store,
        &workspace_id,
        &agent_id,
        &env_id,
        &default_agent_config(),
    )
    .await;
    let file_id = unique("file");
    store
        .create_file(
            &file_id,
            &workspace_id,
            "doc.txt",
            "text/plain",
            3,
            "abc",
            &format!("{workspace_id}/abc/{file_id}"),
            "test",
        )
        .await
        .expect("create file");
    let input = new_session_input(
        &workspace_id,
        &agent_id,
        &env_id,
        vec![
            SessionResourceInput {
                kind: "file".to_owned(),
                file_id: Some(file_id.clone()),
                mount_path: Some("/uploads/a.txt".to_owned()),
                ..SessionResourceInput::default()
            },
            SessionResourceInput {
                kind: "github_repository".to_owned(),
                url: Some("https://github.com/acme/widgets.git".to_owned()),
                authorization_token: Some("ghp_test".to_owned()),
                mount_path: Some("/workspace/widgets".to_owned()),
                ..SessionResourceInput::default()
            },
        ],
    );
    let kms = kms();
    let session = store
        .create_session(&input, &kms, "test")
        .await
        .expect("create session");
    let resources = store
        .list_all_session_resources(&workspace_id, &session.id)
        .await
        .expect("list resources");
    let file_resource = resources
        .iter()
        .find(|resource| resource.kind == "file")
        .expect("file resource");
    let github_resource = resources
        .iter()
        .find(|resource| resource.kind == "github_repository")
        .expect("github resource");

    let work_id = unique("work");
    sqlx::query(
        "INSERT INTO environment_work \
         (id, workspace_id, environment_id, data_type, data_id, state) \
         VALUES ($1, $2, $3, 'session', $4, 'queued')",
    )
    .bind(&work_id)
    .bind(&workspace_id)
    .bind(&env_id)
    .bind(&session.id)
    .execute(store.pool())
    .await
    .expect("insert work");

    let access = shared_access(&workspace_id);
    for (index, state) in ["queued", "starting", "active", "stopping"]
        .into_iter()
        .enumerate()
    {
        if index > 0 {
            sqlx::query(
                "UPDATE environment_work SET state = $1 \
                 WHERE workspace_id = $2 AND id = $3",
            )
            .bind(state)
            .bind(&workspace_id)
            .bind(&work_id)
            .execute(store.pool())
            .await
            .expect("advance work state");
        }
        let add = store
            .authorized_add_session_resource(
                &access.as_access(),
                &session.id,
                &SessionResourceInput {
                    kind: "file".to_owned(),
                    file_id: Some(file_id.clone()),
                    mount_path: Some("/uploads/b.txt".to_owned()),
                    ..SessionResourceInput::default()
                },
                &kms,
            )
            .await;
        assert!(
            matches!(add, Err(StoreError::Invalid(_))),
            "add must reject state {state}: {add:?}"
        );
        let update = store
            .authorized_update_session_resource_token(
                &access.as_access(),
                &session.id,
                &github_resource.id,
                "ghp_rotated",
                &kms,
            )
            .await;
        assert!(
            matches!(update, Err(StoreError::Invalid(_))),
            "token update must reject state {state}: {update:?}"
        );
        let delete = store
            .authorized_delete_session_resource(&access.as_access(), &session.id, &file_resource.id)
            .await;
        assert!(
            matches!(delete, Err(StoreError::Invalid(_))),
            "delete must reject state {state}: {delete:?}"
        );
    }

    sqlx::query(
        "UPDATE environment_work SET state = 'stopped' \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&work_id)
    .execute(store.pool())
    .await
    .expect("stop work");
    let added = store
        .authorized_add_session_resource(
            &access.as_access(),
            &session.id,
            &SessionResourceInput {
                kind: "file".to_owned(),
                file_id: Some(file_id.clone()),
                mount_path: Some("/uploads/b.txt".to_owned()),
                ..SessionResourceInput::default()
            },
            &kms,
        )
        .await
        .expect("add after work stopped");
    store
        .authorized_update_session_resource_token(
            &access.as_access(),
            &session.id,
            &github_resource.id,
            "ghp_rotated",
            &kms,
        )
        .await
        .expect("rotate token after work stopped");
    store
        .authorized_delete_session_resource(&access.as_access(), &session.id, &added.id)
        .await
        .expect("delete after work stopped");

    store
        .set_session_status(&workspace_id, &session.id, "running", None, "test")
        .await
        .expect("set running");
    let rejected = store
        .authorized_add_session_resource(
            &access.as_access(),
            &session.id,
            &SessionResourceInput {
                kind: "file".to_owned(),
                file_id: Some(file_id.clone()),
                mount_path: Some("/uploads/c.txt".to_owned()),
                ..SessionResourceInput::default()
            },
            &kms,
        )
        .await;
    assert!(
        matches!(rejected, Err(StoreError::Invalid(_))),
        "running session resource mutation must fail invalid: {rejected:?}"
    );
}

#[tokio::test]
async fn set_session_status_emits_canonical_rescheduled_event() {
    let store = setup().await;
    let workspace_id = unique("ws");
    let agent_id = unique("agt");
    let env_id = unique("env");
    seed_workspace(
        &store,
        &workspace_id,
        &agent_id,
        &env_id,
        &default_agent_config(),
    )
    .await;
    let input = new_session_input(&workspace_id, &agent_id, &env_id, Vec::new());
    let session = store
        .create_session(&input, &kms(), "test")
        .await
        .expect("create session");
    store
        .set_session_status(&workspace_id, &session.id, "running", None, "test")
        .await
        .expect("running");
    store
        .set_session_status(&workspace_id, &session.id, "rescheduling", None, "test")
        .await
        .expect("rescheduling");
    let events: Vec<(String, Value)> = sqlx::query_as(
        "SELECT type, data FROM session_events WHERE session_id = $1 ORDER BY seq ASC",
    )
    .bind(&session.id)
    .fetch_all(store.pool())
    .await
    .expect("list events");
    let last = events.last().expect("rescheduled event");
    assert_eq!(last.0, "session.status_rescheduled");
    assert_eq!(last.1["type"], "session.status_rescheduled");
    assert!(
        !events
            .iter()
            .any(|(event_type, _)| event_type == "session.status_rescheduling")
    );
}

#[tokio::test]
async fn preview_notifications_are_local_and_lossy() {
    let url = database_url();
    let store_a = Store::connect(&url).await.expect("connect a");
    store_a.migrate().await.expect("migrate");
    let store_b = Store::connect(&url).await.expect("connect b");
    let mut receiver_a = store_a
        .subscribe_session_previews()
        .await
        .expect("subscribe a");
    let mut receiver_b = store_b
        .subscribe_session_previews()
        .await
        .expect("subscribe b");

    let preview = SessionPreview {
        session_id: unique("sesn_local"),
        thread_id: Some(unique("thrd")),
        event: "event_delta".to_owned(),
        data: json!({"type": "event_delta", "event_id": "sevt_local"}),
    };

    store_a.publish_session_preview(preview.clone()).await;
    let received = recv_preview(&mut receiver_a).await;
    assert_eq!(received.session_id, preview.session_id);
    assert_eq!(received.data, preview.data);

    let cross =
        tokio::time::timeout(Duration::from_millis(200), recv_preview(&mut receiver_b)).await;
    assert!(
        cross.is_err(),
        "preview frames are local to the publishing server instance"
    );
}
