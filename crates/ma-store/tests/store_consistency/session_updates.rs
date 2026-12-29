// SPDX-License-Identifier: Apache-2.0

//! Atomic `session.updated` emission on session configuration changes: changed
//! fields only, no event for no-op or rejected updates, outbox mirroring, and
//! workspace isolation.

use std::collections::BTreeSet;
use std::time::Duration;

use ma_store::Store;
use ma_store::StoreError;
use ma_store::sessions::SessionUpdate;
use serde_json::{Value, json};

use super::{default_agent_config, kms, new_session_input, seed_workspace, setup, unique};

async fn session_with(
    store: &Store,
    title: Option<&str>,
    metadata: Value,
) -> (String, String, String) {
    let workspace_id = unique("ws_update");
    let agent_id = unique("agt_update");
    let env_id = unique("env_update");
    seed_workspace(
        store,
        &workspace_id,
        &agent_id,
        &env_id,
        &default_agent_config(),
    )
    .await;
    let mut input = new_session_input(&workspace_id, &agent_id, &env_id, Vec::new());
    input.title = title.map(str::to_owned);
    input.metadata = metadata;
    let session_id = input.id.clone();
    let thread_id = input.primary_thread_id.clone();
    store
        .create_session(&input, &kms(), "test")
        .await
        .expect("create session");
    (workspace_id, session_id, thread_id)
}

async fn session_updated_events(store: &Store, workspace_id: &str, session_id: &str) -> Vec<Value> {
    store
        .list_session_events(
            workspace_id,
            session_id,
            None,
            None,
            "asc",
            &["session.updated".to_owned()],
            None,
            None,
            None,
            None,
            100,
        )
        .await
        .expect("list events")
        .into_iter()
        .map(|row| row.data)
        .collect()
}

fn keys(value: &Value) -> BTreeSet<String> {
    value
        .as_object()
        .expect("event object")
        .keys()
        .cloned()
        .collect()
}

fn expected_keys(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

#[tokio::test]
async fn session_update_emits_only_changed_fields_and_noops_emit_nothing() {
    let store = setup().await;
    let (workspace_id, session_id, thread_id) =
        session_with(&store, Some("initial"), json!({"keep": "1"})).await;

    // Empty bodies, identical title values, identical metadata patches, and
    // identical tool lists are no-ops and emit no event.
    let access = super::shared_access(&workspace_id);
    for update in [
        SessionUpdate::default(),
        SessionUpdate {
            title: Some(Some("initial".to_owned())),
            ..SessionUpdate::default()
        },
        SessionUpdate {
            metadata: Some(Some(
                json!({"keep": "1"}).as_object().cloned().expect("patch"),
            )),
            ..SessionUpdate::default()
        },
        SessionUpdate {
            tools: Some(vec![json!({"type": "agent_toolset_20260401"})]),
            ..SessionUpdate::default()
        },
    ] {
        store
            .authorized_update_session(&access.as_access(), &session_id, &update)
            .await
            .expect("no-op update");
    }
    assert!(
        session_updated_events(&store, &workspace_id, &session_id)
            .await
            .is_empty(),
        "no-op updates must not append session.updated"
    );

    // Title + metadata + tools all change in one update: all three fields are
    // carried, `agent` is the full materialized snapshot, and the event is
    // mirrored to the outbox in the same transaction.
    let updated = store
        .authorized_update_session(
            &access.as_access(),
            &session_id,
            &SessionUpdate {
                title: Some(Some("renamed".to_owned())),
                metadata: Some(Some(
                    json!({"keep": "2", "added": "x"})
                        .as_object()
                        .cloned()
                        .expect("patch"),
                )),
                tools: Some(Vec::new()),
                mcp_servers: None,
            },
        )
        .await
        .expect("update");
    let events = session_updated_events(&store, &workspace_id, &session_id).await;
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(
        keys(event),
        expected_keys(&["type", "id", "processed_at", "title", "metadata", "agent"])
    );
    assert_eq!(event["type"], "session.updated");
    assert!(event["id"].as_str().expect("id").starts_with("sevt_"));
    assert!(event["processed_at"].as_str().is_some());
    assert_eq!(event["title"], "renamed");
    assert_eq!(event["metadata"], json!({"keep": "2", "added": "x"}));
    assert_eq!(event["agent"], updated.agent_snapshot);
    assert_eq!(event["agent"]["tools"], json!([]));
    assert_eq!(event["agent"]["id"], updated.agent_id);
    assert!(event["agent"].get("multiagent").is_some());

    // The same update repeated is a no-op now.
    store
        .authorized_update_session(
            &access.as_access(),
            &session_id,
            &SessionUpdate {
                title: Some(Some("renamed".to_owned())),
                metadata: Some(Some(
                    json!({"keep": "2", "added": "x"})
                        .as_object()
                        .cloned()
                        .expect("patch"),
                )),
                tools: Some(Vec::new()),
                mcp_servers: None,
            },
        )
        .await
        .expect("repeated update");
    assert_eq!(
        session_updated_events(&store, &workspace_id, &session_id)
            .await
            .len(),
        1
    );

    // Clearing metadata to empty emits an event without a `metadata` field.
    let cleared = store
        .authorized_update_session(
            &access.as_access(),
            &session_id,
            &SessionUpdate {
                metadata: Some(None),
                ..SessionUpdate::default()
            },
        )
        .await
        .expect("clear metadata");
    assert_eq!(cleared.metadata, json!({}));
    let events = session_updated_events(&store, &workspace_id, &session_id).await;
    assert_eq!(events.len(), 2);
    assert_eq!(
        keys(&events[1]),
        expected_keys(&["type", "id", "processed_at"])
    );

    // Clearing the title carries `title: null`.
    let cleared = store
        .authorized_update_session(
            &access.as_access(),
            &session_id,
            &SessionUpdate {
                title: Some(None),
                ..SessionUpdate::default()
            },
        )
        .await
        .expect("clear title");
    assert!(cleared.title.is_none());
    let events = session_updated_events(&store, &workspace_id, &session_id).await;
    assert_eq!(events.len(), 3);
    assert_eq!(
        keys(&events[2]),
        expected_keys(&["type", "id", "processed_at", "title"])
    );
    assert!(events[2]["title"].is_null());

    // Changing agent tools carries only the full agent snapshot alongside the
    // common envelope.
    let updated = store
        .authorized_update_session(
            &access.as_access(),
            &session_id,
            &SessionUpdate {
                tools: Some(vec![json!({"type": "agent_toolset_20260401"})]),
                ..SessionUpdate::default()
            },
        )
        .await
        .expect("restore tools");
    let events = session_updated_events(&store, &workspace_id, &session_id).await;
    assert_eq!(events.len(), 4);
    assert_eq!(
        keys(&events[3]),
        expected_keys(&["type", "id", "processed_at", "agent"])
    );
    assert_eq!(events[3]["agent"], updated.agent_snapshot);

    // Every event has a distinct id and is visible on the primary thread view.
    let ids: BTreeSet<&str> = events
        .iter()
        .map(|event| event["id"].as_str().expect("event id"))
        .collect();
    assert_eq!(ids.len(), events.len());
    let thread_events = store
        .list_session_events(
            &workspace_id,
            &session_id,
            Some(&thread_id),
            None,
            "asc",
            &["session.updated".to_owned()],
            None,
            None,
            None,
            None,
            100,
        )
        .await
        .expect("primary thread events");
    assert_eq!(thread_events.len(), 4);

    let outbox: Vec<(String, String)> = sqlx::query_as(
        "SELECT event_id, event_type FROM event_outbox \
         WHERE workspace_id = $1 AND session_id = $2 ORDER BY event_seq ASC",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_all(store.pool())
    .await
    .expect("outbox rows");
    assert_eq!(outbox.len(), 4);
    assert!(
        outbox
            .iter()
            .all(|(event_id, event_type)| event_type == "session.updated"
                && ids.contains(event_id.as_str()))
    );
}

#[tokio::test]
async fn rejected_session_updates_emit_no_event_and_stay_workspace_scoped() {
    let store = setup().await;
    let (workspace_id, session_id, _thread_id) =
        session_with(&store, Some("initial"), json!({})).await;

    let access = super::shared_access(&workspace_id);
    // Invalid metadata (more than 16 pairs) is rejected before any write.
    let too_many: serde_json::Map<String, Value> = (0..17)
        .map(|index| (format!("k{index}"), Value::String("v".to_owned())))
        .collect();
    let invalid = store
        .authorized_update_session(
            &access.as_access(),
            &session_id,
            &SessionUpdate {
                metadata: Some(Some(too_many)),
                ..SessionUpdate::default()
            },
        )
        .await
        .expect_err("metadata limit");
    assert!(matches!(invalid, StoreError::Invalid(_)));
    assert!(
        session_updated_events(&store, &workspace_id, &session_id)
            .await
            .is_empty()
    );

    // Invalid merged MCP references roll back without an event.
    let invalid = store
        .authorized_update_session(
            &access.as_access(),
            &session_id,
            &SessionUpdate {
                tools: Some(vec![json!({
                    "type": "mcp_toolset",
                    "mcp_server_name": "missing"
                })]),
                ..SessionUpdate::default()
            },
        )
        .await
        .expect_err("mcp validation");
    assert!(matches!(invalid, StoreError::Invalid(_)));
    assert!(
        session_updated_events(&store, &workspace_id, &session_id)
            .await
            .is_empty()
    );

    // Agent configuration cannot change while the session is running.
    sqlx::query("UPDATE sessions SET status = 'running' WHERE workspace_id = $1 AND id = $2")
        .bind(&workspace_id)
        .bind(&session_id)
        .execute(store.pool())
        .await
        .expect("force running");
    let busy = store
        .authorized_update_session(
            &access.as_access(),
            &session_id,
            &SessionUpdate {
                tools: Some(Vec::new()),
                ..SessionUpdate::default()
            },
        )
        .await
        .expect_err("running update rejected");
    assert!(matches!(busy, StoreError::Invalid(_)));
    sqlx::query("UPDATE sessions SET status = 'idle' WHERE workspace_id = $1 AND id = $2")
        .bind(&workspace_id)
        .bind(&session_id)
        .execute(store.pool())
        .await
        .expect("force idle");
    assert!(
        session_updated_events(&store, &workspace_id, &session_id)
            .await
            .is_empty()
    );

    // Archived sessions reject updates and emit nothing.
    store
        .authorized_archive_session(&access.as_access(), &session_id)
        .await
        .expect("archive");
    let archived = store
        .authorized_update_session(
            &access.as_access(),
            &session_id,
            &SessionUpdate {
                title: Some(Some("must-not-stick".to_owned())),
                ..SessionUpdate::default()
            },
        )
        .await
        .expect_err("archived update rejected");
    assert!(matches!(archived, StoreError::Conflict(_)));
    assert!(
        session_updated_events(&store, &workspace_id, &session_id)
            .await
            .is_empty()
    );

    // A workspace-scoped update from another tenant is indistinguishable from
    // a missing session and cannot read or append to this session's log.
    let other_workspace = unique("ws_other");
    let other_agent = unique("agt_other");
    let other_env = unique("env_other");
    seed_workspace(
        &store,
        &other_workspace,
        &other_agent,
        &other_env,
        &default_agent_config(),
    )
    .await;
    let other_access = super::shared_access(&other_workspace);
    let missing = store
        .authorized_update_session(
            &other_access.as_access(),
            &session_id,
            &SessionUpdate {
                title: Some(Some("cross-workspace".to_owned())),
                ..SessionUpdate::default()
            },
        )
        .await
        .expect_err("cross-workspace update");
    assert!(matches!(missing, StoreError::NotFound));
    let hidden = store
        .list_session_events(
            &other_workspace,
            &session_id,
            None,
            None,
            "asc",
            &[],
            None,
            None,
            None,
            None,
            10,
        )
        .await
        .expect_err("cross-workspace event read");
    assert!(matches!(hidden, StoreError::NotFound));
}

#[tokio::test]
async fn session_update_notifies_listeners_with_session_payload() {
    let store = setup().await;
    let (workspace_id, session_id, _thread_id) =
        session_with(&store, Some("initial"), json!({})).await;
    let mut notices = store
        .subscribe_session_events()
        .await
        .expect("subscribe session events");
    let access = super::shared_access(&workspace_id);
    store
        .authorized_update_session(
            &access.as_access(),
            &session_id,
            &SessionUpdate {
                title: Some(Some("changed".to_owned())),
                ..SessionUpdate::default()
            },
        )
        .await
        .expect("update session");
    let notice = loop {
        let received = tokio::time::timeout(Duration::from_secs(5), notices.recv())
            .await
            .expect("session notification timeout")
            .expect("session notification channel");
        if received.session_id == session_id {
            break received;
        }
    };
    assert_eq!(notice.workspace_id.as_deref(), Some(workspace_id.as_str()));
    assert_eq!(notice.session_id, session_id);
    assert_eq!(notice.max_seq, None);
}
