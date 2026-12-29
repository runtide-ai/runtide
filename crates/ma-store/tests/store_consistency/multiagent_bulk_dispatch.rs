// SPDX-License-Identifier: Apache-2.0

//! Bulk multiagent child dispatch: one commit spawning several children keeps
//! dispatch order in `spawn_seq` and creates one queued run per child.

use ma_store::harness::{
    ChildThreadDispatch, HarnessCommit, HarnessToolCallWrite, MultiagentQuota,
};
use ma_store::sessions::{AgentSelection, NewSessionEvent};
use serde_json::{Value, json};

use super::{kms, new_session_input, seed_workspace, setup, unique};

fn lead_config() -> Value {
    json!({
        "name": "Lead",
        "tools": [{"type": "agent_toolset_20260401"}],
        "mcp_servers": [],
        "multiagent": {
            "type": "multiagent_20261001",
            "subagents": {
                "type": "enabled",
                "inline_agents": {"type": "enabled"},
                "predefined_agents": []
            },
            "workflows": {"type": "disabled"},
            "advisor": {"type": "disabled"}
        }
    })
}

#[tokio::test]
async fn multi_child_spawn_commit_preserves_order_and_queues_runs() {
    let store = setup().await;
    let workspace_id = unique("ws_bulk_dispatch");
    let agent_id = unique("agt_bulk_lead");
    let env_id = unique("env_bulk_dispatch");
    seed_workspace(&store, &workspace_id, &agent_id, &env_id, &lead_config()).await;
    let mut input = new_session_input(&workspace_id, &agent_id, &env_id, Vec::new());
    input.agent = AgentSelection {
        id: agent_id.clone(),
        version: None,
        overrides: None,
    };
    let event_id = unique("sevt_init");
    input.initial_events = vec![NewSessionEvent {
        id: event_id.clone(),
        event_type: "user.message".to_owned(),
        payload: json!({
            "type": "user.message",
            "id": event_id,
            "content": [{"type": "text", "text": "go"}]
        }),
        thread_id: None,
        outcome: None,
    }];
    let session_id = input.id.clone();
    store
        .create_session(&input, &kms(), "test")
        .await
        .expect("create session");
    let claimed = store
        .claim_harness_run(Some(&workspace_id), "owner", 60)
        .await
        .expect("claim")
        .expect("claimed primary");
    let child_snapshot = json!({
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
    let children = [
        unique("thr_bulk_a"),
        unique("thr_bulk_b"),
        unique("thr_bulk_c"),
    ];
    let mut events = Vec::new();
    let mut spawns = Vec::new();
    let mut tool_calls = Vec::new();
    for (index, child_id) in children.iter().enumerate() {
        let call_id = unique(&format!("sevt_call_{index}"));
        let input_event_id = unique(&format!("sevt_in_{index}"));
        events.push(NewSessionEvent {
            id: input_event_id.clone(),
            event_type: "user.tool_result".to_owned(),
            payload: json!({"type": "user.tool_result", "tool_use_id": call_id}),
            thread_id: Some(child_id.clone()),
            outcome: None,
        });
        spawns.push(ChildThreadDispatch::Spawn {
            child_thread_id: child_id.clone(),
            spawn_tool_use_id: call_id.clone(),
            agent_snapshot: child_snapshot.clone(),
            input_event_id,
        });
        tool_calls.push(HarnessToolCallWrite {
            tool_use_id: call_id,
            name: "spawn_inline_agent".to_owned(),
            family: "subagent".to_owned(),
            state: "waiting_thread".to_owned(),
            work_id: None,
            claim_generation: None,
            result_event_id: None,
            mcp_snapshot_sha256: None,
            child_thread_id: Some(child_id.clone()),
        });
    }
    store
        .commit_harness(
            &claimed.lease,
            HarnessCommit {
                events,
                spawns,
                spawn_quota: Some(MultiagentQuota {
                    max_concurrent_threads: 4,
                    max_threads_per_session: 10,
                }),
                tool_calls,
                ..HarnessCommit::default()
            },
        )
        .await
        .expect("bulk spawn commit");
    let threads: Vec<(String, i64)> = sqlx::query_as(
        "SELECT id, spawn_seq FROM session_threads \
         WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NOT NULL \
         ORDER BY spawn_seq ASC",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_all(store.pool())
    .await
    .expect("child threads");
    let expected_threads: Vec<(String, i64)> = children.iter().cloned().zip(1..=3).collect();
    assert_eq!(threads, expected_threads);
    let runs: Vec<(String, String)> = sqlx::query_as(
        "SELECT thread_id, state FROM harness_runs \
         WHERE workspace_id = $1 AND session_id = $2 AND thread_id = ANY($3) \
           AND state = 'queued' ORDER BY thread_id",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&children)
    .fetch_all(store.pool())
    .await
    .expect("child runs");
    let mut expected = children.to_vec();
    expected.sort();
    let run_threads: Vec<String> = runs.into_iter().map(|(thread, _)| thread).collect();
    assert_eq!(run_threads, expected);
}
