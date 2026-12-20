// SPDX-License-Identifier: Apache-2.0

//! ADR 0045 Phase 1: roster validation, version pinning, deterministic
//! resolution, and session snapshot resolution.

use std::sync::{Arc, Mutex};

use ma_store::Store;
use ma_store::StoreError;
use ma_store::agents::AgentUpdate;
use ma_store::sessions::AgentSelection;
use serde_json::{Value, json};

use super::{default_agent_config, kms, new_session_input, seed_workspace, setup, unique};

async fn seed_base(store: &Store) -> (String, String) {
    let workspace_id = unique("ws_multiagent");
    let seed_agent = unique("agt_seed");
    let env_id = unique("env_multiagent");
    seed_workspace(
        store,
        &workspace_id,
        &seed_agent,
        &env_id,
        &default_agent_config(),
    )
    .await;
    (workspace_id, env_id)
}

fn agent_config(name: &str, system: &str) -> Value {
    json!({
        "name": name,
        "description": format!("{name} description"),
        "model": {"id": "claude-sonnet-4-6"},
        "system": system,
        "tools": [{"type": "agent_toolset_20260401"}],
        "mcp_servers": [],
        "skills": []
    })
}

async fn insert_raw_agent(
    store: &Store,
    workspace_id: &str,
    agent_id: &str,
    config: &Value,
    harness_id: &str,
    harness_version: i32,
) {
    let mut tx = store.pool().begin().await.expect("begin");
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
        "INSERT INTO agent_versions \
         (agent_id, version, workspace_id, config, harness_id, harness_version) \
         VALUES ($1, 1, $2, $3, $4, $5)",
    )
    .bind(agent_id)
    .bind(workspace_id)
    .bind(config)
    .bind(harness_id)
    .bind(harness_version)
    .execute(&mut *tx)
    .await
    .expect("insert agent version");
    tx.commit().await.expect("commit");
}

#[tokio::test]
async fn roster_resolution_pins_versions_and_freezes_self() {
    let store = setup().await;
    let (workspace_id, _env_id) = seed_base(&store).await;
    let member = unique("agt_member");
    store
        .create_agent(
            &member,
            &workspace_id,
            &agent_config("Researcher", "researcher v1"),
            "test",
        )
        .await
        .expect("create member");
    let updated_member = store
        .update_agent(
            &workspace_id,
            &member,
            None,
            AgentUpdate {
                system: Some(Some("researcher v2".to_owned())),
                ..AgentUpdate::default()
            },
            "test",
        )
        .await
        .expect("update member");
    assert_eq!(updated_member.version, 2);

    let coordinator = unique("agt_coord");
    let mut coordinator_config = agent_config("Coordinator", "coordinator v1");
    coordinator_config["multiagent"] = json!({
        "type": "coordinator",
        "agents": [member.clone(), {"type": "self"}]
    });
    let created = store
        .create_agent(&coordinator, &workspace_id, &coordinator_config, "test")
        .await
        .expect("create coordinator");
    let resolved = created.config["multiagent"].clone();
    assert_eq!(resolved["type"], "coordinator");
    assert_eq!(
        resolved["agents"],
        json!([
            {"type": "agent", "id": member, "version": 2},
            {"type": "agent", "id": coordinator, "version": 1}
        ])
    );

    let frozen = store
        .update_agent(
            &workspace_id,
            &coordinator,
            None,
            AgentUpdate {
                system: Some(Some("coordinator v2".to_owned())),
                ..AgentUpdate::default()
            },
            "test",
        )
        .await
        .expect("update coordinator without multiagent");
    assert_eq!(frozen.version, 2);
    assert_eq!(frozen.config["multiagent"], resolved);

    let rer_resolved = store
        .update_agent(
            &workspace_id,
            &coordinator,
            None,
            AgentUpdate {
                multiagent: Some(Some(json!({
                    "type": "coordinator",
                    "agents": [member.clone(), {"type": "self"}]
                }))),
                ..AgentUpdate::default()
            },
            "test",
        )
        .await
        .expect("update coordinator roster");
    assert_eq!(rer_resolved.version, 3);
    assert_eq!(
        rer_resolved.config["multiagent"]["agents"],
        json!([
            {"type": "agent", "id": member, "version": 2},
            {"type": "agent", "id": coordinator, "version": 3}
        ])
    );

    let pinned = store
        .update_agent(
            &workspace_id,
            &coordinator,
            None,
            AgentUpdate {
                multiagent: Some(Some(json!({
                    "type": "coordinator",
                    "agents": [{"type": "agent", "id": member, "version": 1}]
                }))),
                ..AgentUpdate::default()
            },
            "test",
        )
        .await
        .expect("explicit version pin");
    assert_eq!(
        pinned.config["multiagent"]["agents"],
        json!([{"type": "agent", "id": member, "version": 1}])
    );
}

#[tokio::test]
async fn roster_rejects_missing_archived_nested_duplicate_and_unknown_version() {
    let store = setup().await;
    let (workspace_id, _env_id) = seed_base(&store).await;
    let member = unique("agt_member");
    store
        .create_agent(
            &member,
            &workspace_id,
            &agent_config("Member", "member"),
            "test",
        )
        .await
        .expect("create member");
    let missing = unique("agt_missing");
    let coordinator = unique("agt_coord");
    let mut config = agent_config("Coordinator", "coordinator");

    config["multiagent"] = json!({"type": "coordinator", "agents": [missing.clone()]});
    assert!(matches!(
        store
            .create_agent(&coordinator, &workspace_id, &config, "test")
            .await,
        Err(StoreError::Invalid(_))
    ));
    config["multiagent"] =
        json!({"type": "coordinator", "agents": [member.clone(), member.clone()]});
    assert!(matches!(
        store
            .create_agent(&coordinator, &workspace_id, &config, "test")
            .await,
        Err(StoreError::Invalid(_))
    ));
    config["multiagent"] = json!({
        "type": "coordinator",
        "agents": [{"type": "agent", "id": member, "version": 99}]
    });
    assert!(matches!(
        store
            .create_agent(&coordinator, &workspace_id, &config, "test")
            .await,
        Err(StoreError::Invalid(_))
    ));
    config["multiagent"] = json!({"type": "coordinator", "agents": [{"type": "self"}]});
    let nested = store
        .create_agent(&coordinator, &workspace_id, &config, "test")
        .await
        .expect("create nested coordinator");
    assert_eq!(nested.config["multiagent"]["agents"][0]["id"], coordinator);

    let outer = unique("agt_outer");
    let mut outer_config = agent_config("Outer", "outer");
    outer_config["multiagent"] = json!({"type": "coordinator", "agents": [coordinator.clone()]});
    assert!(matches!(
        store
            .create_agent(&outer, &workspace_id, &outer_config, "test")
            .await,
        Err(StoreError::Invalid(_))
    ));

    let archived = unique("agt_archived");
    store
        .create_agent(
            &archived,
            &workspace_id,
            &agent_config("Archived", "archived"),
            "test",
        )
        .await
        .expect("create archived member");
    store
        .archive_agent(&workspace_id, &archived, "test")
        .await
        .expect("archive member");
    outer_config["multiagent"] = json!({"type": "coordinator", "agents": [archived]});
    assert!(matches!(
        store
            .create_agent(&outer, &workspace_id, &outer_config, "test")
            .await,
        Err(StoreError::Invalid(_))
    ));
}

#[tokio::test]
async fn concurrent_cross_referencing_updates_do_not_deadlock() {
    let store = setup().await;
    let (workspace_id, _env_id) = seed_base(&store).await;
    for _ in 0..8 {
        let first = unique("agt_x");
        let second = unique("agt_y");
        let config = agent_config("Cross", "cross");
        store
            .create_agent(&first, &workspace_id, &config, "test")
            .await
            .expect("create first");
        store
            .create_agent(&second, &workspace_id, &config, "test")
            .await
            .expect("create second");
        let first_update = store.update_agent(
            &workspace_id,
            &first,
            None,
            AgentUpdate {
                multiagent: Some(Some(json!({
                    "type": "coordinator",
                    "agents": [second.clone()]
                }))),
                ..AgentUpdate::default()
            },
            "test",
        );
        let second_update = store.update_agent(
            &workspace_id,
            &second,
            None,
            AgentUpdate {
                multiagent: Some(Some(json!({
                    "type": "coordinator",
                    "agents": [first.clone()]
                }))),
                ..AgentUpdate::default()
            },
            "test",
        );
        let (left, right) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(first_update, second_update)
        })
        .await
        .expect("cross-referencing updates deadlocked");
        let successes = usize::from(left.is_ok()) + usize::from(right.is_ok());
        assert_eq!(successes, 1, "left={left:?} right={right:?}");
        for error in [left.err(), right.err()].into_iter().flatten() {
            assert!(matches!(error, StoreError::Invalid(_)), "{error:?}");
        }
    }
}

#[tokio::test]
async fn session_snapshot_resolves_full_definitions_and_fails_closed() {
    let store = setup().await;
    let (workspace_id, env_id) = seed_base(&store).await;
    let member = unique("agt_member");
    let member_config = json!({
        "name": "Researcher",
        "description": "Research subagent",
        "model": {"id": "claude-sonnet-4-6"},
        "system": "researcher v1",
        "tools": [{"type": "agent_toolset_20260401"}],
        "mcp_servers": [],
        "skills": [{"type": "custom", "skill_id": "skill_shared", "version": "1"}],
        "metadata": {"internal": "hidden"}
    });
    store
        .create_agent(&member, &workspace_id, &member_config, "test")
        .await
        .expect("create member");
    let coordinator = unique("agt_coord");
    let mut coordinator_config = agent_config("Coordinator", "coordinator");
    coordinator_config["skills"] =
        json!([{"type": "custom", "skill_id": "skill_shared", "version": "1"}]);
    coordinator_config["multiagent"] = json!({
        "type": "coordinator",
        "agents": [member.clone(), {"type": "self"}]
    });
    store
        .create_agent(&coordinator, &workspace_id, &coordinator_config, "test")
        .await
        .expect("create coordinator");

    let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
    let capture = Arc::clone(&captured);
    let mut input = new_session_input(&workspace_id, &coordinator, &env_id, Vec::new());
    input.agent = AgentSelection {
        id: coordinator.clone(),
        version: None,
        overrides: Some(json!({"system": "coordinator override"})),
    };
    let session = store
        .create_session_with_admission(
            &input,
            &kms(),
            "test",
            move |harness_id, harness_version, snapshot: &Value| {
                assert_eq!(harness_id, "native");
                assert_eq!(harness_version, 1);
                capture.lock().expect("capture lock").push(snapshot.clone());
                Ok(())
            },
        )
        .await
        .expect("create multiagent session");

    let snapshots = captured.lock().expect("capture lock").clone();
    assert_eq!(snapshots.len(), 3);
    let snapshot = &session.agent_snapshot;
    let roster = snapshot["multiagent"]["agents"]
        .as_array()
        .expect("full roster");
    assert_eq!(roster.len(), 2);
    assert_eq!(roster[0]["type"], "agent");
    assert_eq!(roster[0]["id"], member);
    assert_eq!(roster[0]["version"], 1);
    assert_eq!(roster[0]["name"], "Researcher");
    assert_eq!(roster[0]["description"], "Research subagent");
    assert_eq!(roster[0]["system"], "researcher v1");
    assert!(roster[0].get("multiagent").is_none());
    assert!(roster[0].get("metadata").is_none());
    assert_eq!(roster[1]["id"], coordinator);
    assert_eq!(roster[1]["version"], 1);
    assert_eq!(roster[1]["system"], "coordinator override");
    assert!(roster[1].get("multiagent").is_none());

    let thread = store
        .get_session_thread(&workspace_id, &session.id, &input.primary_thread_id)
        .await
        .expect("primary thread");
    assert_eq!(thread.agent_snapshot, *snapshot);

    // Legacy unresolved roster snapshots stay readable but never execute.
    let legacy = unique("agt_legacy");
    let mut legacy_config = agent_config("Legacy", "legacy");
    legacy_config["multiagent"] = json!({"type": "coordinator", "agents": [member.clone()]});
    insert_raw_agent(&store, &workspace_id, &legacy, &legacy_config, "native", 1).await;
    let legacy_config_read = store
        .get_agent(&workspace_id, &legacy)
        .await
        .expect("legacy readable");
    assert_eq!(legacy_config_read.config["multiagent"]["agents"][0], member);
    let mut legacy_session = new_session_input(&workspace_id, &legacy, &env_id, Vec::new());
    legacy_session.agent = AgentSelection {
        id: legacy.clone(),
        version: None,
        overrides: None,
    };
    assert!(matches!(
        store.create_session(&legacy_session, &kms(), "test").await,
        Err(StoreError::Invalid(_))
    ));
    assert!(matches!(
        store.get_session(&workspace_id, &legacy_session.id).await,
        Err(StoreError::NotFound)
    ));

    // Mixed-harness rosters fail closed at session creation.
    let mixed_member = unique("agt_mixed");
    store
        .create_agent(
            &mixed_member,
            &workspace_id,
            &agent_config("Mixed", "mixed"),
            "test",
        )
        .await
        .expect("create mixed member");
    store
        .set_agent_harness(&workspace_id, &mixed_member, "echo", 1, "test", |_| Ok(()))
        .await
        .expect("pin mixed harness");
    let mixed_coordinator = unique("agt_mixed_coord");
    let mut mixed_config = agent_config("MixedCoord", "mixed coord");
    mixed_config["multiagent"] = json!({
        "type": "coordinator",
        "agents": [mixed_member]
    });
    store
        .create_agent(&mixed_coordinator, &workspace_id, &mixed_config, "test")
        .await
        .expect("create mixed coordinator");
    let mut mixed_session =
        new_session_input(&workspace_id, &mixed_coordinator, &env_id, Vec::new());
    mixed_session.agent = AgentSelection {
        id: mixed_coordinator,
        version: None,
        overrides: None,
    };
    assert!(matches!(
        store.create_session(&mixed_session, &kms(), "test").await,
        Err(StoreError::Invalid(_))
    ));

    // Archived roster members fail closed at session creation.
    let archived_member = unique("agt_member_arch");
    store
        .create_agent(
            &archived_member,
            &workspace_id,
            &agent_config("ArchivedMember", "arch"),
            "test",
        )
        .await
        .expect("create archived member");
    let archived_coordinator = unique("agt_arch_coord");
    let mut archived_config = agent_config("ArchCoord", "arch coord");
    archived_config["multiagent"] = json!({
        "type": "coordinator",
        "agents": [archived_member.clone()]
    });
    store
        .create_agent(
            &archived_coordinator,
            &workspace_id,
            &archived_config,
            "test",
        )
        .await
        .expect("create coordinator referencing member");
    store
        .archive_agent(&workspace_id, &archived_member, "test")
        .await
        .expect("archive member");
    let mut archived_session =
        new_session_input(&workspace_id, &archived_coordinator, &env_id, Vec::new());
    archived_session.agent = AgentSelection {
        id: archived_coordinator,
        version: None,
        overrides: None,
    };
    assert!(matches!(
        store
            .create_session(&archived_session, &kms(), "test")
            .await,
        Err(StoreError::Invalid(_))
    ));
}
