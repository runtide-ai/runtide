// SPDX-License-Identifier: Apache-2.0

//! Deferred MCP tool state persistence: upsert revisions, compaction clearing,
//! session agent-reset deletion, and thread cascade behavior.

use ma_store::StoreError;
use ma_store::harness::{HarnessCommit, HarnessMcpToolStateWrite};
use ma_store::sessions::SessionUpdate;
use serde_json::{Value, json};

use super::session_lifecycle::claimable_session;
use super::setup;

fn state_write(fingerprint: &str, active_tools: Value) -> HarnessMcpToolStateWrite {
    HarnessMcpToolStateWrite {
        mode: "deferred".to_owned(),
        server_modes: json!({"docs": "deferred"}),
        deferred_summary: "Deferred MCP servers:\n- docs (2 tools)".to_owned(),
        active_tools,
        baseline_fingerprint: fingerprint.to_owned(),
    }
}

#[tokio::test]
async fn mcp_tool_state_upsert_clear_reset_and_cascade() {
    let store = setup().await;
    let (workspace_id, session_id, _env_id) = claimable_session(&store).await;
    let claimed = store
        .claim_harness_run(Some(&workspace_id), "mcp-state-owner", 60)
        .await
        .expect("claim")
        .expect("queued run");
    let thread_id = claimed.lease.thread_id.clone();

    assert!(
        store
            .get_harness_mcp_tool_state(&workspace_id, &session_id, &thread_id)
            .await
            .expect("get empty")
            .is_none()
    );

    let first = store
        .upsert_harness_mcp_tool_state(
            &workspace_id,
            &session_id,
            &thread_id,
            &state_write("fp-1", json!(["docs_search"])),
        )
        .await
        .expect("insert state");
    assert_eq!(first.revision, 1);
    assert_eq!(first.mode, "deferred");
    assert_eq!(first.server_modes, json!({"docs": "deferred"}));
    assert_eq!(first.active_tools, json!(["docs_search"]));
    assert_eq!(first.baseline_fingerprint, "fp-1");

    let second = store
        .upsert_harness_mcp_tool_state(
            &workspace_id,
            &session_id,
            &thread_id,
            &state_write("fp-2", json!(["docs_search", "docs_fetch"])),
        )
        .await
        .expect("update state");
    assert_eq!(second.revision, 2);
    assert_eq!(second.baseline_fingerprint, "fp-2");
    assert_eq!(second.active_tools, json!(["docs_search", "docs_fetch"]));
    assert_eq!(
        store
            .get_harness_mcp_tool_state(&workspace_id, &session_id, &thread_id)
            .await
            .expect("get")
            .expect("row")
            .revision,
        2
    );

    // Compaction clearing updates the existing row in place without changing
    // the frozen mode, classification, summary, or fingerprint.
    store
        .with_workspace_context(&workspace_id, async {
            store
                .commit_harness(
                    &claimed.lease,
                    HarnessCommit {
                        clear_mcp_active_tools: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("clear active tools");
        })
        .await;
    let cleared = store
        .get_harness_mcp_tool_state(&workspace_id, &session_id, &thread_id)
        .await
        .expect("get cleared")
        .expect("row");
    assert_eq!(cleared.revision, 3);
    assert_eq!(cleared.active_tools, json!([]));
    assert_eq!(cleared.baseline_fingerprint, "fp-2");
    assert_eq!(cleared.server_modes, json!({"docs": "deferred"}));

    // A commit can atomically upsert a fresh state row.
    store
        .with_workspace_context(&workspace_id, async {
            store
                .commit_harness(
                    &claimed.lease,
                    HarnessCommit {
                        mcp_tool_state: Some(state_write("fp-3", json!(["docs_fetch"]))),
                        ..Default::default()
                    },
                )
                .await
                .expect("upsert state in commit");
        })
        .await;
    let upserted = store
        .get_harness_mcp_tool_state(&workspace_id, &session_id, &thread_id)
        .await
        .expect("get upserted")
        .expect("row");
    assert_eq!(upserted.revision, 4);
    assert_eq!(upserted.baseline_fingerprint, "fp-3");
    assert_eq!(upserted.active_tools, json!(["docs_fetch"]));

    // Stop the queued session work item so agent configuration updates are
    // allowed while testing session.updated reset behavior.
    sqlx::query(
        "UPDATE environment_work SET state = 'stopped' \
         WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .expect("stop queued session work");

    let access = super::shared_access(&workspace_id);
    // Title-only and metadata-only updates do not reset MCP state.
    store
        .authorized_update_session(
            &access.as_access(),
            &session_id,
            &SessionUpdate {
                title: Some(Some("renamed".to_owned())),
                ..SessionUpdate::default()
            },
        )
        .await
        .expect("title update");
    store
        .authorized_update_session(
            &access.as_access(),
            &session_id,
            &SessionUpdate {
                metadata: Some(Some(
                    json!({"keep": "1"}).as_object().cloned().expect("patch"),
                )),
                ..SessionUpdate::default()
            },
        )
        .await
        .expect("metadata update");
    assert!(
        store
            .get_harness_mcp_tool_state(&workspace_id, &session_id, &thread_id)
            .await
            .expect("get after metadata")
            .is_some()
    );

    // An actual agent tools change deletes the session's state rows in the
    // same transaction, while a repeated no-op tools update does not.
    let cleared_tools = SessionUpdate {
        tools: Some(Vec::new()),
        ..SessionUpdate::default()
    };
    store
        .authorized_update_session(&access.as_access(), &session_id, &cleared_tools)
        .await
        .expect("agent change");
    assert!(
        store
            .get_harness_mcp_tool_state(&workspace_id, &session_id, &thread_id)
            .await
            .expect("get after agent change")
            .is_none()
    );
    store
        .upsert_harness_mcp_tool_state(
            &workspace_id,
            &session_id,
            &thread_id,
            &state_write("fp-4", json!(["docs_search"])),
        )
        .await
        .expect("reinsert state");
    store
        .authorized_update_session(&access.as_access(), &session_id, &cleared_tools)
        .await
        .expect("no-op agent update");
    assert!(
        store
            .get_harness_mcp_tool_state(&workspace_id, &session_id, &thread_id)
            .await
            .expect("get after no-op")
            .is_some()
    );

    // Workspace scoping hides the row from other workspaces.
    assert!(
        store
            .get_harness_mcp_tool_state("ws_other", &session_id, &thread_id)
            .await
            .expect("foreign get")
            .is_none()
    );
    let error = store
        .upsert_harness_mcp_tool_state(
            "ws_other",
            &session_id,
            &thread_id,
            &state_write("fp-foreign", json!([])),
        )
        .await
        .expect_err("foreign workspace write must fail");
    assert!(
        matches!(error, StoreError::Database(_) | StoreError::Invalid(_)),
        "{error:?}"
    );

    // Deleting the session thread cascades the state row.
    sqlx::query(
        "DELETE FROM session_threads WHERE workspace_id = $1 AND session_id = $2 AND id = $3",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&thread_id)
    .execute(store.pool())
    .await
    .expect("delete thread");
    assert!(
        store
            .get_harness_mcp_tool_state(&workspace_id, &session_id, &thread_id)
            .await
            .expect("get after cascade")
            .is_none()
    );
}
