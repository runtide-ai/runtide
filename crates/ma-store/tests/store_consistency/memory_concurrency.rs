// SPDX-License-Identifier: Apache-2.0

//! Database-level memory write contracts: SHA-256 precondition CAS admits
//! exactly one concurrent updater, precondition-drifted replays of an
//! already-applied write stay idempotent (no version churn), and concurrent
//! creates for one path admit exactly one winner.

use ma_store::Store;
use ma_store::StoreError;

use super::default_agent_config;
use super::seed_workspace;
use super::setup;
use super::unique;

async fn seeded_memory(store: &Store, path: &str, content: &str) -> (String, String, String) {
    let workspace_id = unique("ws_memcas");
    let agent_id = unique("agt_memcas");
    let env_id = unique("env_memcas");
    seed_workspace(
        store,
        &workspace_id,
        &agent_id,
        &env_id,
        &default_agent_config(),
    )
    .await;
    let store_id = unique("memstore_memcas");
    store
        .create_memory_store(
            &store_id,
            &workspace_id,
            "cas store",
            "",
            &serde_json::json!({}),
            "test",
        )
        .await
        .expect("create memory store");
    let memory = store
        .create_memory(
            &unique("mem_memcas"),
            &unique("mver_memcas"),
            &workspace_id,
            &store_id,
            path,
            content,
            "test",
            None,
        )
        .await
        .expect("create memory");
    (workspace_id, store_id, memory.id)
}

async fn version_count(store: &Store, memory_id: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM memory_versions WHERE memory_id = $1")
        .bind(memory_id)
        .fetch_one(store.pool())
        .await
        .expect("version rows")
}

#[tokio::test]
async fn concurrent_precondition_updates_admit_exactly_one_winner() {
    let store = setup().await;
    let (workspace_id, store_id, memory_id) = seeded_memory(&store, "notes/cas.md", "v1").await;
    let current = store
        .get_memory(&workspace_id, &store_id, &memory_id)
        .await
        .expect("memory");
    assert_eq!(current.version, 1);

    // Every task preconditions on the same observed SHA with different
    // target content; row locking plus the precondition must serialize them
    // into one winner and N-1 precondition failures.
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..4 {
        let store = store.clone();
        let workspace_id = workspace_id.clone();
        let store_id = store_id.clone();
        let memory_id = memory_id.clone();
        let precondition = current.content_sha256.clone();
        tasks.spawn(async move {
            let result = store
                .update_memory(
                    &workspace_id,
                    &store_id,
                    &memory_id,
                    &unique(&format!("mver_cas_{index}")),
                    Some(format!("contender-{index}")),
                    None,
                    Some(precondition),
                    "test",
                    None,
                )
                .await;
            (index, result.is_ok(), result.err())
        });
    }
    let mut winners = Vec::new();
    let mut failures = Vec::new();
    while let Some(joined) = tasks.join_next().await {
        let (index, ok, error) = joined.expect("join");
        match (ok, error) {
            (true, _) => winners.push(index),
            (false, Some(StoreError::MemoryPreconditionFailed)) => failures.push(index),
            (false, Some(other)) => {
                panic!("loser task {index} failed with unexpected error: {other:?}");
            }
            (false, None) => panic!("loser task {index} reported failure without an error"),
        }
    }
    assert_eq!(
        winners.len(),
        1,
        "exactly one CAS winner expected: {winners:?}"
    );
    assert_eq!(failures.len(), 3);

    let after = store
        .get_memory(&workspace_id, &store_id, &memory_id)
        .await
        .expect("memory after race");
    assert_eq!(after.version, 2, "only the winner may bump the version");
    assert_eq!(after.content, format!("contender-{}", winners[0]));
    assert_eq!(version_count(&store, &memory_id).await, 2);
}

#[tokio::test]
async fn drifted_precondition_replay_of_applied_write_is_idempotent() {
    let store = setup().await;
    let (workspace_id, store_id, memory_id) = seeded_memory(&store, "notes/replay.md", "v1").await;
    let original = store
        .get_memory(&workspace_id, &store_id, &memory_id)
        .await
        .expect("memory");

    let update = store
        .update_memory(
            &workspace_id,
            &store_id,
            &memory_id,
            &unique("mver_v2"),
            Some("v2".to_owned()),
            None,
            Some(original.content_sha256.clone()),
            "test",
            None,
        )
        .await
        .expect("first update");
    assert_eq!(update.version, 2);

    // Retrying the same write with the stale precondition must succeed as a
    // no-op (content and path already match) without bumping versions.
    let replay = store
        .update_memory(
            &workspace_id,
            &store_id,
            &memory_id,
            &unique("mver_replay"),
            Some("v2".to_owned()),
            None,
            Some(original.content_sha256.clone()),
            "test",
            None,
        )
        .await
        .expect("replayed update");
    assert_eq!(replay.version, 2);
    assert_eq!(replay.memory_version_id, update.memory_version_id);
    assert_eq!(version_count(&store, &memory_id).await, 2);

    // The same stale precondition with real changes is a hard failure.
    let conflicting = store
        .update_memory(
            &workspace_id,
            &store_id,
            &memory_id,
            &unique("mver_conflict"),
            Some("v3".to_owned()),
            None,
            Some(original.content_sha256),
            "test",
            None,
        )
        .await;
    assert!(
        matches!(conflicting, Err(StoreError::MemoryPreconditionFailed)),
        "stale precondition with changed content must fail, got {conflicting:?}"
    );
    assert_eq!(version_count(&store, &memory_id).await, 2);
}

#[tokio::test]
async fn concurrent_creates_for_one_path_admit_exactly_one_winner() {
    let store = setup().await;
    let (workspace_id, store_id, _memory_id) = seeded_memory(&store, "notes/anchor.md", "a").await;

    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..5 {
        let store = store.clone();
        let workspace_id = workspace_id.clone();
        let store_id = store_id.clone();
        tasks.spawn(async move {
            let result = store
                .create_memory(
                    &unique(&format!("mem_dup_{index}")),
                    &unique(&format!("mver_dup_{index}")),
                    &workspace_id,
                    &store_id,
                    "notes/dup.md",
                    &format!("body-{index}"),
                    "test",
                    None,
                )
                .await;
            (index, result)
        });
    }
    let mut winners = 0usize;
    let mut conflicts = 0usize;
    while let Some(joined) = tasks.join_next().await {
        let (_index, result) = joined.expect("join");
        match result {
            Ok(_) => winners += 1,
            Err(StoreError::MemoryPathConflict) => conflicts += 1,
            Err(other) => panic!("unexpected create failure: {other:?}"),
        }
    }
    assert_eq!(winners, 1);
    assert_eq!(conflicts, 4);
    let memories = store
        .list_memories(&workspace_id, &store_id, Some("notes/dup.md"), None, 10)
        .await
        .expect("list");
    assert_eq!(memories.len(), 1);
    // A rejected create must not leave an orphan version row behind.
    let versions: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM memory_versions mv \
         JOIN memories m ON m.id = mv.memory_id \
         WHERE mv.memory_store_id = $1 AND m.path = 'notes/dup.md'",
    )
    .bind(&store_id)
    .fetch_one(store.pool())
    .await
    .expect("version rows");
    assert_eq!(versions, 1);
}
