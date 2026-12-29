// SPDX-License-Identifier: Apache-2.0

//! Memory write-back conflict scoping and deleted mount-root recovery tests.

use super::*;

#[tokio::test]
async fn sync_memory_conflict_is_scoped_to_path_visible_and_retried_without_overwriting() {
    let root = std::env::temp_dir().join(format!(
        "ma-worker-sync-conflict-{}",
        uuid::Uuid::now_v7().simple()
    ));
    let sandbox = LocalSandbox::create(root, LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    sandbox
        .write_file("mnt/memory/notes/a.md", b"local-change")
        .await
        .expect("write a");
    sandbox
        .write_file("mnt/memory/notes/b.md", b"local-new")
        .await
        .expect("write b");
    let conflict =
        json!({"error": {"type": "memory_precondition_failed_error", "message": "conflict"}});
    let (base_url, seen, server) = start_memory_server(vec![
        (409, conflict.clone()),
        (
            200,
            json!({"id": "mem_a", "path": "/a.md", "content": "server-moved"}),
        ),
        (200, json!({"id": "mem_b"})),
        (409, conflict),
        (
            200,
            json!({"id": "mem_a", "path": "/a.md", "content": "server-moved"}),
        ),
        (
            200,
            json!({"id": "mem_a", "path": "/a.md", "content": "local-change"}),
        ),
    ])
    .await;
    let client = WorkerClient::new(&base_url).expect("client");
    let work = test_work_item();
    let mut hydrated = memory_mount(
        "mnt/memory/notes",
        BTreeMap::from([(
            "a.md".to_owned(),
            MemoryBaseline {
                memory_id: "mem_a".to_owned(),
                sha256: sha256_hex("server"),
            },
        )]),
    );
    let first = hydrated
        .sync_memory(&client, &work, &sandbox, None, false)
        .await;
    let first_error = first.expect_err("conflict must fail the sync");
    assert!(first_error.contains("conflict on a.md"), "{first_error}");
    let mount = &hydrated.memory_mounts[0];
    assert_eq!(
        mount.baselines["a.md"].sha256,
        sha256_hex("server"),
        "server content was not overwritten"
    );
    assert_eq!(mount.baselines["b.md"].memory_id, "mem_b");
    assert_eq!(
        tokio::fs::read_to_string(sandbox.workdir().join("mnt/memory/notes/a.md"))
            .await
            .expect("local preserved"),
        "local-change"
    );
    let requests = seen.lock().expect("seen lock").clone();
    assert_eq!(requests.len(), 3, "{requests:?}");
    assert_eq!(requests[0].path, "/v1/memory_stores/store_1/memories/mem_a");
    assert_eq!(requests[1].path, "/v1/memory_stores/store_1/memories/mem_a");
    assert_eq!(requests[2].method, "POST");
    assert_eq!(requests[2].path, "/v1/memory_stores/store_1/memories");
    assert_eq!(requests[2].body["path"], "/b.md");

    let final_sync = hydrated
        .sync_memory(&client, &work, &sandbox, None, true)
        .await;
    let final_error = final_sync.expect_err("final sync must still report the blocked path");
    assert!(final_error.contains("conflict on a.md"), "{final_error}");
    assert_eq!(seen.lock().expect("seen lock").len(), 5);

    let retried = hydrated
        .sync_memory(&client, &work, &sandbox, None, true)
        .await;
    retried.expect("conflicting path retries and applies when the server accepts");
    let mount = &hydrated.memory_mounts[0];
    assert_eq!(mount.baselines["a.md"].sha256, sha256_hex("local-change"));
    assert_eq!(seen.lock().expect("seen lock").len(), 6);
    server.abort();
    let _ = sandbox.cleanup().await;
}

#[tokio::test]
async fn sync_memory_recreates_deleted_mount_root_and_propagates_deletion() {
    let root = std::env::temp_dir().join(format!(
        "ma-worker-sync-deleted-root-{}",
        uuid::Uuid::now_v7().simple()
    ));
    let sandbox = LocalSandbox::create(root, LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    sandbox
        .ensure_mount_root("mnt/memory/notes")
        .await
        .expect("mount root");
    tokio::fs::remove_dir_all(sandbox.workdir().join("mnt/memory/notes"))
        .await
        .expect("delete mount root");
    let (base_url, seen, server) =
        start_memory_server(vec![(200, Value::Null), (200, json!({"id": "mem_new"}))]).await;
    let client = WorkerClient::new(&base_url).expect("client");
    let work = test_work_item();
    let mut hydrated = memory_mount(
        "mnt/memory/notes",
        BTreeMap::from([(
            "a.md".to_owned(),
            MemoryBaseline {
                memory_id: "mem_a".to_owned(),
                sha256: sha256_hex("old"),
            },
        )]),
    );
    hydrated
        .sync_memory(&client, &work, &sandbox, None, false)
        .await
        .expect("deleted root recreates and deletes stale server entries");
    assert!(
        sandbox.workdir().join("mnt/memory/notes").is_dir(),
        "mount root must be recreated"
    );
    let requests = seen.lock().expect("seen lock").clone();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert_eq!(requests[0].method, "DELETE");
    assert_eq!(requests[0].path, "/v1/memory_stores/store_1/memories/mem_a");
    assert!(hydrated.memory_mounts[0].baselines.is_empty());

    sandbox
        .write_file("mnt/memory/notes/b.md", b"fresh")
        .await
        .expect("write new memory");
    hydrated
        .sync_memory(&client, &work, &sandbox, None, true)
        .await
        .expect("new file under recreated root syncs");
    let requests = seen.lock().expect("seen lock").clone();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(requests[1].method, "POST");
    assert_eq!(requests[1].body["path"], "/b.md");
    assert_eq!(
        hydrated.memory_mounts[0].baselines["b.md"].memory_id,
        "mem_new"
    );
    server.abort();
    let _ = sandbox.cleanup().await;
}
