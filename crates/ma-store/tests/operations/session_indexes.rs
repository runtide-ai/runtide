// SPDX-License-Identifier: Apache-2.0

//! Authorized session list filter indexes and pages, plus the partial
//! allow-confirmation event expression index.

use ma_store::Store;
use ma_store::agents::AgentUpdate;
use ma_store::kms::LocalKms;
use ma_store::sessions::{
    AgentSelection, NewSession, NewSessionEvent, SessionFilters, SessionResourceInput,
};
use serde_json::json;

use crate::connect_migrated;
use crate::seed_agent_and_environment;
use crate::support::access::SharedAccessFixture;
use crate::support::db::{create_temp_database, database_url, drop_temp_database, unique};

async fn insert_agent(store: &Store, workspace_id: &str, agent_id: &str) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO agents (id, workspace_id, name, latest_version) VALUES ($1, $2, $3, 1)",
    )
    .bind(agent_id)
    .bind(workspace_id)
    .bind(agent_id)
    .execute(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    sqlx::query(
        "INSERT INTO agent_versions (agent_id, version, workspace_id, config) \
         VALUES ($1, 1, $2, $3)",
    )
    .bind(agent_id)
    .bind(workspace_id)
    .bind(json!({
        "name": agent_id,
        "model": {"id": "mock-model"},
        "tools": [],
        "mcp_servers": []
    }))
    .execute(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    Ok(())
}

async fn create_session(
    store: &Store,
    workspace_id: &str,
    agent_id: &str,
    env_id: &str,
    memory_store_id: Option<&str>,
) -> Result<String, String> {
    let event_id = unique("sevt");
    let resources = memory_store_id
        .map(|store_id| {
            vec![SessionResourceInput {
                kind: "memory_store".to_owned(),
                memory_store_id: Some(store_id.to_owned()),
                ..SessionResourceInput::default()
            }]
        })
        .unwrap_or_default();
    let input = NewSession {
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
        initial_events: vec![NewSessionEvent {
            payload: json!({
                "type": "user.message",
                "id": event_id,
                "content": [{"type": "text", "text": "hello"}]
            }),
            id: event_id,
            event_type: "user.message".to_owned(),
            thread_id: None,
            outcome: None,
        }],
    };
    let session_id = input.id.clone();
    store
        .create_session(&input, &LocalKms::new("p6-session-indexes-test"), "test")
        .await
        .map_err(|error| error.to_string())?;
    Ok(session_id)
}

async fn list_ids(
    store: &Store,
    workspace_id: &str,
    filters: SessionFilters,
    limit: i64,
) -> Result<Vec<String>, String> {
    let access = SharedAccessFixture::new(workspace_id, "test");
    let rows = store
        .authorized_list_sessions(&access.as_access(), &filters, limit, None)
        .await
        .map_err(|error| error.to_string())?;
    Ok(rows.into_iter().map(|row| row.id).collect())
}

fn asc(order: &str) -> SessionFilters {
    SessionFilters {
        order: order.to_owned(),
        ..SessionFilters::default()
    }
}

#[tokio::test]
async fn allow_confirmation_lookup_uses_partial_expression_index() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_allow_index").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let mut tx = store.pool().begin().await.map_err(|e| e.to_string())?;
        sqlx::query("SET LOCAL enable_seqscan = off")
            .execute(&mut *tx)
            .await
            .map_err(|error| error.to_string())?;
        let plan: Vec<String> = sqlx::query_scalar(
            "EXPLAIN (FORMAT TEXT) SELECT EXISTS( \
               SELECT 1 FROM session_events \
               WHERE workspace_id = $1 AND session_id = $2 \
                 AND type = 'user.tool_confirmation' \
                 AND data->>'tool_use_id' = $3 \
                 AND data->>'result' = 'allow')",
        )
        .bind("ws_explain")
        .bind("sesn_explain")
        .bind("sevt_call")
        .fetch_all(&mut *tx)
        .await
        .map_err(|error| error.to_string())?;
        tx.rollback().await.map_err(|error| error.to_string())?;
        let plan = plan.join("\n");
        if !plan.contains("session_events_allow_confirmation_idx") {
            return Err(format!(
                "allow-confirmation lookup must use the partial expression index, plan: {plan}"
            ));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("allow confirmation index plan");
}

#[tokio::test]
async fn authorized_session_filters_return_matching_pages() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_session_filters").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_filters");
        store
            .bootstrap_workspace(&workspace_id, &unique("key_filters"), &workspace_id, true)
            .await
            .map_err(|error| error.to_string())?;
        let (agent_a, env_id) = seed_agent_and_environment(&store, &workspace_id).await;
        let agent_b = unique("agt_filters_b");
        insert_agent(&store, &workspace_id, &agent_b).await?;
        let memory_store_id = unique("mst_filters");
        sqlx::query("INSERT INTO memory_stores (id, workspace_id, name) VALUES ($1, $2, $3)")
            .bind(&memory_store_id)
            .bind(&workspace_id)
            .bind("filter store")
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        let deployment_id = unique("dep_filters");
        sqlx::query(
            "INSERT INTO deployments \
             (id, workspace_id, name, agent_id, agent_version, environment_id, initial_events) \
             VALUES ($1, $2, $3, $4, 1, $5, '[]'::jsonb)",
        )
        .bind(&deployment_id)
        .bind(&workspace_id)
        .bind("filter deployment")
        .bind(&agent_a)
        .bind(&env_id)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;

        let s1 = create_session(
            &store,
            &workspace_id,
            &agent_a,
            &env_id,
            Some(&memory_store_id),
        )
        .await?;
        let s2 = create_session(&store, &workspace_id, &agent_b, &env_id, None).await?;
        store
            .update_agent(
                &workspace_id,
                &agent_a,
                None,
                AgentUpdate {
                    system: Some(Some("version two".to_owned())),
                    ..AgentUpdate::default()
                },
                "test",
            )
            .await
            .map_err(|error| error.to_string())?;
        let s3 = create_session(&store, &workspace_id, &agent_a, &env_id, None).await?;
        let s4 = create_session(
            &store,
            &workspace_id,
            &agent_a,
            &env_id,
            Some(&memory_store_id),
        )
        .await?;
        let s5 = create_session(&store, &workspace_id, &agent_b, &env_id, None).await?;

        for (session_id, status) in [(&s1, "running"), (&s3, "running"), (&s2, "terminated")] {
            store
                .set_session_status(&workspace_id, session_id, status, None, "test")
                .await
                .map_err(|error| error.to_string())?;
        }
        for session_id in [&s2, &s3, &s5] {
            sqlx::query(
                "UPDATE sessions SET deployment_id = $3 \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(&workspace_id)
            .bind(session_id)
            .bind(&deployment_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        }
        let access = SharedAccessFixture::new(&workspace_id, "test");
        store
            .authorized_archive_session(&access.as_access(), &s4)
            .await
            .map_err(|error| error.to_string())?;

        let mut agent_a_ids = vec![s1.clone(), s3.clone(), s4.clone()];
        agent_a_ids.sort();
        let mut by_agent = asc("asc");
        by_agent.agent_id = Some(agent_a.clone());
        by_agent.include_archived = true;
        if list_ids(&store, &workspace_id, by_agent, 10).await? != agent_a_ids {
            return Err("agent_id asc filter mismatch".to_owned());
        }
        let mut by_agent_desc = asc("desc");
        by_agent_desc.agent_id = Some(agent_a.clone());
        by_agent_desc.include_archived = true;
        let mut reversed = agent_a_ids.clone();
        reversed.reverse();
        if list_ids(&store, &workspace_id, by_agent_desc, 10).await? != reversed {
            return Err("agent_id desc filter mismatch".to_owned());
        }
        let mut page = asc("asc");
        page.agent_id = Some(agent_a.clone());
        page.include_archived = true;
        let first_page = list_ids(&store, &workspace_id, page.clone(), 2).await?;
        if first_page != agent_a_ids[..2] {
            return Err(format!("first page mismatch: {first_page:?}"));
        }
        page.after_id = first_page.last().cloned();
        let second_page = list_ids(&store, &workspace_id, page, 2).await?;
        if second_page != agent_a_ids[2..] {
            return Err(format!("second page mismatch: {second_page:?}"));
        }

        let mut by_agent_version = asc("asc");
        by_agent_version.agent_id = Some(agent_a.clone());
        by_agent_version.agent_version = Some(2);
        by_agent_version.include_archived = true;
        let mut expected_version_two = vec![s3.clone(), s4.clone()];
        expected_version_two.sort();
        if list_ids(&store, &workspace_id, by_agent_version, 10).await? != expected_version_two {
            return Err("agent_id + agent_version filter mismatch".to_owned());
        }

        let mut by_version = asc("asc");
        by_version.agent_version = Some(1);
        let mut expected_version_one = vec![s1.clone(), s2.clone(), s5.clone()];
        expected_version_one.sort();
        if list_ids(&store, &workspace_id, by_version, 10).await? != expected_version_one {
            return Err("agent_version filter mismatch".to_owned());
        }

        let mut by_deployment = asc("asc");
        by_deployment.deployment_id = Some(deployment_id.clone());
        let mut expected_deployment = vec![s2.clone(), s3.clone(), s5.clone()];
        expected_deployment.sort();
        if list_ids(&store, &workspace_id, by_deployment, 10).await? != expected_deployment {
            return Err("deployment filter mismatch".to_owned());
        }

        let mut by_status = asc("asc");
        by_status.statuses = vec!["running".to_owned()];
        let mut expected_running = vec![s1.clone(), s3.clone()];
        expected_running.sort();
        if list_ids(&store, &workspace_id, by_status, 10).await? != expected_running {
            return Err("status filter mismatch".to_owned());
        }

        let mut by_memory = asc("asc");
        by_memory.memory_store_id = Some(memory_store_id.clone());
        by_memory.include_archived = true;
        let mut expected_memory = vec![s1.clone(), s4.clone()];
        expected_memory.sort();
        if list_ids(&store, &workspace_id, by_memory, 10).await? != expected_memory {
            return Err("memory_store_id filter mismatch".to_owned());
        }
        let mut visible_memory = asc("asc");
        visible_memory.memory_store_id = Some(memory_store_id);
        if list_ids(&store, &workspace_id, visible_memory, 10).await? != vec![s1.clone()] {
            return Err("archived session leaked into memory filter".to_owned());
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("authorized session filter pages");
}
