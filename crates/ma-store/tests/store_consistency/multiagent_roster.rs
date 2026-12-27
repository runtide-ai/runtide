// SPDX-License-Identifier: Apache-2.0

//! `multiagent_20261001` roster validation, layered merge, version pinning, deterministic
//! locking, session snapshot resolution, and legacy coordinator fail-closed coverage (ADR 0072).

use std::sync::{Arc, Mutex};

use ma_store::Store;
use ma_store::StoreError;
use ma_store::agents::AgentUpdate;
use ma_store::harness::{
    ChildThreadDispatch, HarnessCommit, HarnessToolCallWrite, MultiagentQuota,
};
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

fn multiagent_20261001(predefined: Value) -> Value {
    json!({
        "type": "multiagent_20261001",
        "subagents": {
            "type": "enabled",
            "inline_agents": {"type": "enabled"},
            "predefined_agents": predefined
        },
        "workflows": {"type": "disabled"}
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
async fn roster_resolution_pins_versions_freezes_self_and_merges_updates() {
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
    coordinator_config["multiagent"] =
        multiagent_20261001(json!([member.clone(), {"type": "self"}]));
    let created = store
        .create_agent(&coordinator, &workspace_id, &coordinator_config, "test")
        .await
        .expect("create coordinator");
    let resolved = created.config["multiagent"].clone();
    assert_eq!(
        resolved,
        json!({
            "type": "multiagent_20261001",
            "subagents": {
                "type": "enabled",
                "inline_agents": {"type": "enabled"},
                "predefined_agents": [
                    {"type": "agent", "id": member, "version": 2},
                    {"type": "agent", "id": coordinator, "version": 1}
                ]
            },
            "workflows": {"type": "disabled"},
            "advisor": {"type": "disabled"}
        })
    );

    // Omitting multiagent preserves the resolved block including frozen self version 1.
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

    // Layered merge: disabling inline_agents while omitting workflows & predefined_agents
    // preserves disabled workflows and the stored predefined roster.
    let merged = store
        .update_agent(
            &workspace_id,
            &coordinator,
            None,
            AgentUpdate {
                multiagent: Some(Some(json!({
                    "type": "multiagent_20261001",
                    "subagents": {
                        "type": "enabled",
                        "inline_agents": {"type": "disabled"}
                    }
                }))),
                ..AgentUpdate::default()
            },
            "test",
        )
        .await
        .expect("layered merge");
    assert_eq!(merged.version, 3);
    assert_eq!(
        merged.config["multiagent"]["subagents"]["inline_agents"],
        json!({"type": "disabled"})
    );
    assert_eq!(
        merged.config["multiagent"]["subagents"]["predefined_agents"],
        resolved["subagents"]["predefined_agents"]
    );

    // Re-supplying predefined_agents re-resolves self to new version 4.
    let rer_resolved = store
        .update_agent(
            &workspace_id,
            &coordinator,
            None,
            AgentUpdate {
                multiagent: Some(Some(json!({
                    "type": "multiagent_20261001",
                    "subagents": {
                        "type": "enabled",
                        "predefined_agents": [member.clone(), {"type": "self"}]
                    }
                }))),
                ..AgentUpdate::default()
            },
            "test",
        )
        .await
        .expect("update coordinator roster");
    assert_eq!(rer_resolved.version, 4);
    assert_eq!(
        rer_resolved.config["multiagent"]["subagents"]["predefined_agents"],
        json!([
            {"type": "agent", "id": member, "version": 2},
            {"type": "agent", "id": coordinator, "version": 4}
        ])
    );

    // Explicit version pin + multiagent: null clear.
    let pinned = store
        .update_agent(
            &workspace_id,
            &coordinator,
            None,
            AgentUpdate {
                multiagent: Some(Some(json!({
                    "type": "multiagent_20261001",
                    "subagents": {
                        "type": "enabled",
                        "predefined_agents": [{"type": "agent", "id": member, "version": 1}]
                    }
                }))),
                ..AgentUpdate::default()
            },
            "test",
        )
        .await
        .expect("explicit version pin");
    assert_eq!(
        pinned.config["multiagent"]["subagents"]["predefined_agents"],
        json!([{"type": "agent", "id": member, "version": 1}])
    );

    let cleared = store
        .update_agent(
            &workspace_id,
            &coordinator,
            None,
            AgentUpdate {
                multiagent: Some(None),
                ..AgentUpdate::default()
            },
            "test",
        )
        .await
        .expect("clear multiagent to null");
    assert!(cleared.config["multiagent"].is_null());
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

    config["multiagent"] = multiagent_20261001(json!([missing.clone()]));
    assert!(matches!(
        store
            .create_agent(&coordinator, &workspace_id, &config, "test")
            .await,
        Err(StoreError::Invalid(_))
    ));
    config["multiagent"] = multiagent_20261001(json!([member.clone(), member.clone()]));
    assert!(matches!(
        store
            .create_agent(&coordinator, &workspace_id, &config, "test")
            .await,
        Err(StoreError::Invalid(_))
    ));
    config["multiagent"] =
        multiagent_20261001(json!([{"type": "agent", "id": member, "version": 99}]));
    assert!(matches!(
        store
            .create_agent(&coordinator, &workspace_id, &config, "test")
            .await,
        Err(StoreError::Invalid(_))
    ));
    config["multiagent"] = multiagent_20261001(json!([{"type": "self"}]));
    let nested = store
        .create_agent(&coordinator, &workspace_id, &config, "test")
        .await
        .expect("create nested coordinator");
    assert_eq!(
        nested.config["multiagent"]["subagents"]["predefined_agents"][0]["id"],
        coordinator
    );

    let outer = unique("agt_outer");
    let mut outer_config = agent_config("Outer", "outer");
    outer_config["multiagent"] = multiagent_20261001(json!([coordinator.clone()]));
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
    outer_config["multiagent"] = multiagent_20261001(json!([archived]));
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
                multiagent: Some(Some(multiagent_20261001(json!([second.clone()])))),
                ..AgentUpdate::default()
            },
            "test",
        );
        let second_update = store.update_agent(
            &workspace_id,
            &second,
            None,
            AgentUpdate {
                multiagent: Some(Some(multiagent_20261001(json!([first.clone()])))),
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
async fn session_snapshot_resolves_full_definitions_and_legacy_coordinator_fails_closed() {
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
    coordinator_config["multiagent"] =
        multiagent_20261001(json!([member.clone(), {"type": "self"}]));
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
    let roster = snapshot["multiagent"]["subagents"]["predefined_agents"]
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
    assert!(thread.workflow_run_id.is_none());

    // Historical legacy coordinator rows stay readable on GET, fail closed on session creation,
    // fail closed on non-multiagent update (when validate_harness enforces ResolvedAgentMultiagent),
    // and succeed once replaced with multiagent_20261001 or null.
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
    let omit_multiagent_err = store
        .update_agent_with_harness_check(
            &workspace_id,
            &legacy,
            None,
            AgentUpdate {
                name: Some("Renamed Legacy".to_owned()),
                ..AgentUpdate::default()
            },
            "test",
            |_, _, cfg| {
                ma_domain::multiagent::ResolvedAgentMultiagent::from_json(&cfg["multiagent"])
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            },
        )
        .await;
    assert!(matches!(omit_multiagent_err, Err(StoreError::Invalid(_))));
    let replaced = store
        .update_agent(
            &workspace_id,
            &legacy,
            None,
            AgentUpdate {
                name: Some("Migrated Legacy".to_owned()),
                multiagent: Some(Some(multiagent_20261001(json!([member.clone()])))),
                ..AgentUpdate::default()
            },
            "test",
        )
        .await
        .expect("replacing legacy coordinator with multiagent_20261001 must succeed");
    assert_eq!(replaced.config["multiagent"]["type"], "multiagent_20261001");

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
    mixed_config["multiagent"] = multiagent_20261001(json!([mixed_member]));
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
    archived_config["multiagent"] = multiagent_20261001(json!([archived_member.clone()]));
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

#[tokio::test]
async fn dispatch_invariants_fail_closed_on_missing_quota_tool_call_event_and_budget_reached() {
    let store = setup().await;
    let (workspace_id, env_id) = seed_base(&store).await;
    let lead = unique("agt_lead_disp");
    let mut lead_cfg = agent_config("Lead", "lead");
    lead_cfg["multiagent"] = json!({
        "type": "multiagent_20261001",
        "subagents": {"type": "enabled", "inline_agents": {"type": "enabled"}, "predefined_agents": []},
        "workflows": {"type": "disabled"}
    });
    store
        .create_agent(&lead, &workspace_id, &lead_cfg, "test")
        .await
        .expect("lead");
    let mut input = new_session_input(&workspace_id, &lead, &env_id, Vec::new());
    input
        .initial_events
        .push(ma_store::sessions::NewSessionEvent {
            id: unique("sevt_init"),
            event_type: "user.message".to_owned(),
            payload: json!({"type": "user.message", "content": [{"type": "text", "text": "go"}]}),
            thread_id: None,
            outcome: None,
        });
    input.agent = AgentSelection {
        id: lead,
        version: None,
        overrides: None,
    };
    let session = store
        .create_session(&input, &kms(), "test")
        .await
        .expect("session");
    let claimed = store
        .claim_harness_run(Some(&workspace_id), "owner", 60)
        .await
        .expect("claim")
        .expect("claimed primary");
    let child_snap = json!({
        "type": "inline",
        "name": "Helper",
        "description": null,
        "model": {"id": "claude-sonnet-4-6"},
        "system": "help",
        "tools": [],
        "mcp_servers": [],
        "skills": [],
        "execution_identity": {"type": "service_account"}
    });
    let quota = MultiagentQuota {
        max_concurrent_threads: 4,
        max_threads_per_session: 10,
    };
    let make_spawn = |child_id: &str, call_id: &str, ev_id: &str| ChildThreadDispatch::Spawn {
        child_thread_id: child_id.to_owned(),
        spawn_tool_use_id: call_id.to_owned(),
        agent_snapshot: child_snap.clone(),
        input_event_id: ev_id.to_owned(),
    };
    let make_call = |child_id: &str, call_id: &str| HarnessToolCallWrite {
        tool_use_id: call_id.to_owned(),
        name: "spawn_inline_agent".to_owned(),
        family: "subagent".to_owned(),
        state: "waiting_thread".to_owned(),
        work_id: None,
        claim_generation: None,
        result_event_id: None,
        mcp_snapshot_sha256: None,
        child_thread_id: Some(child_id.to_owned()),
    };

    // 1. Missing spawn_quota fails closed.
    let err = store
        .commit_harness(
            &claimed.lease,
            HarnessCommit {
                spawns: vec![make_spawn("thr_c1", "sevt_call1", "sevt_in1")],
                tool_calls: vec![make_call("thr_c1", "sevt_call1")],
                ..HarnessCommit::default()
            },
        )
        .await
        .expect_err("missing spawn_quota must fail");
    assert!(matches!(err, StoreError::Invalid(_)), "{err:?}");

    // 2. Missing matching waiting_thread subagent tool call fails closed.
    let err = store
        .commit_harness(
            &claimed.lease,
            HarnessCommit {
                spawns: vec![make_spawn("thr_c1", "sevt_call1", "sevt_in1")],
                spawn_quota: Some(quota),
                ..HarnessCommit::default()
            },
        )
        .await
        .expect_err("missing tool call must fail");
    assert!(matches!(err, StoreError::Invalid(_)), "{err:?}");

    // 3. Missing input_event_id in commit.events fails closed and rolls back child thread.
    let err = store
        .commit_harness(
            &claimed.lease,
            HarnessCommit {
                spawns: vec![make_spawn("thr_c1", "sevt_call1", "sevt_missing_in")],
                tool_calls: vec![make_call("thr_c1", "sevt_call1")],
                spawn_quota: Some(quota),
                ..HarnessCommit::default()
            },
        )
        .await
        .expect_err("missing input event must fail");
    assert!(matches!(err, StoreError::Invalid(_)), "{err:?}");
    assert!(
        store
            .get_session_thread(&workspace_id, &session.id, "thr_c1")
            .await
            .is_err(),
        "failed commit must roll back child thread row"
    );

    // 4. Resume on an idle child with stop_reason budget_reached fails closed with Conflict.
    let budget_tid = unique("thr_budget");
    sqlx::query(
        "INSERT INTO session_threads \
         (id, workspace_id, session_id, parent_thread_id, workflow_run_id, spawn_tool_use_id, \
          spawn_seq, status, stop_reason, agent_snapshot, active_seconds, harness_id, harness_version) \
         VALUES ($1, $2, $3, $4, NULL, 'sevt_orig', 1, 'idle', \
                 '{\"type\":\"budget_reached\"}'::jsonb, $5, 0, 'native', 1)",
    )
    .bind(&budget_tid)
    .bind(&workspace_id)
    .bind(&session.id)
    .bind(&input.primary_thread_id)
    .bind(&child_snap)
    .execute(store.pool())
    .await
    .expect("seed budget_reached idle child");
    let err = store
        .commit_harness(
            &claimed.lease,
            HarnessCommit {
                spawns: vec![ChildThreadDispatch::Resume {
                    child_thread_id: budget_tid.clone(),
                    dispatch_tool_use_id: "sevt_res1".to_owned(),
                    input_event_id: "sevt_in_res".to_owned(),
                }],
                tool_calls: vec![make_call(&budget_tid, "sevt_res1")],
                spawn_quota: Some(quota),
                ..HarnessCommit::default()
            },
        )
        .await
        .expect_err("budget_reached idle child must not resume");
    assert!(matches!(err, StoreError::Conflict(_)), "{err:?}");
}
