// SPDX-License-Identifier: Apache-2.0

//! Worker memory tests: writeback, update/delete, conflict handling, and final sync.

use super::support::*;

#[tokio::test]
async fn worker_writes_memory_changes_back_after_tool_call() {
    let server = setup().await;
    let (status, store) = send(
        &server.router,
        "POST",
        "/v1/memory_stores",
        Auth::ApiKey(&server.admin_key),
        Some(json!({"name": "notes"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{store}");
    let memory_store_id = store["id"].as_str().expect("store id").to_owned();
    let agent_id = create_agent(
        &server.router,
        &server.admin_key,
        json!([{"type": "agent_toolset_20260401"}]),
        json!([]),
    )
    .await;
    let env_id = create_environment(&server.router, &server.admin_key).await;
    let env_key = create_env_key(&server.router, &server.admin_key, &env_id).await;
    let session_id = create_session(
        &server.router,
        &server.admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "resources": [{
                "type": "memory_store",
                "memory_store_id": memory_store_id,
                "access": "read_write"
            }],
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "write memory"}]}]
        }),
    )
    .await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "bash".to_owned(),
            input: json!({"command": "mkdir -p mnt/memory/notes && printf 'from-worker\\n' > mnt/memory/notes/new.md"}),
        },
        MockReply::Text("done".to_owned()),
    ]);
    let runtime = harness_runtime(&server.store, &route);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let config = worker_config(&server, &env_id, &env_key);
    let worker = Worker::new(config).expect("worker");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker_task = tokio::spawn(async move {
        worker.run(shutdown_rx).await.expect("worker run");
    });
    let _ = wait_for_event(
        &server.router,
        &server.admin_key,
        &session_id,
        "user.tool_result",
    )
    .await;
    let (status, listing) = send(
        &server.router,
        "GET",
        &format!("/v1/memory_stores/{memory_store_id}/memories?view=full"),
        Auth::ApiKey(&server.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listing}");
    let data = listing["data"].as_array().expect("memories");
    assert_eq!(data.len(), 1, "{listing}");
    assert_eq!(data[0]["path"], "/new.md");
    assert_eq!(data[0]["content"], "from-worker\n");
    stop_worker(shutdown_tx, worker_task).await;
    server.stop().await;
}

#[tokio::test]
async fn worker_updates_and_deletes_memories_after_tool_call() {
    let server = setup().await;
    let (status, store) = send(
        &server.router,
        "POST",
        "/v1/memory_stores",
        Auth::ApiKey(&server.admin_key),
        Some(json!({"name": "notes"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{store}");
    let memory_store_id = store["id"].as_str().expect("store id").to_owned();
    for (path, content) in [("/old.md", "old\n"), ("/gone.md", "gone\n")] {
        let (status, memory) = send(
            &server.router,
            "POST",
            &format!("/v1/memory_stores/{memory_store_id}/memories"),
            Auth::ApiKey(&server.admin_key),
            Some(json!({"path": path, "content": content})),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{memory}");
    }
    let agent_id = create_agent(
        &server.router,
        &server.admin_key,
        json!([{"type": "agent_toolset_20260401"}]),
        json!([]),
    )
    .await;
    let env_id = create_environment(&server.router, &server.admin_key).await;
    let env_key = create_env_key(&server.router, &server.admin_key, &env_id).await;
    let session_id = create_session(
        &server.router,
        &server.admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "resources": [{
                "type": "memory_store",
                "memory_store_id": memory_store_id,
                "access": "read_write"
            }],
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "edit memory"}]}]
        }),
    )
    .await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "bash".to_owned(),
            input: json!({"command": "printf 'new\\n' > mnt/memory/notes/old.md && rm mnt/memory/notes/gone.md"}),
        },
        MockReply::Text("done".to_owned()),
    ]);
    let runtime = harness_runtime(&server.store, &route);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let config = worker_config(&server, &env_id, &env_key);
    let worker = Worker::new(config).expect("worker");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker_task = tokio::spawn(async move {
        worker.run(shutdown_rx).await.expect("worker run");
    });
    let _ = wait_for_event(
        &server.router,
        &server.admin_key,
        &session_id,
        "user.tool_result",
    )
    .await;
    let (status, listing) = send(
        &server.router,
        "GET",
        &format!("/v1/memory_stores/{memory_store_id}/memories?view=full"),
        Auth::ApiKey(&server.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listing}");
    let data = listing["data"].as_array().expect("memories");
    assert_eq!(data.len(), 1, "{listing}");
    assert_eq!(data[0]["path"], "/old.md");
    assert_eq!(data[0]["content"], "new\n");
    stop_worker(shutdown_tx, worker_task).await;
    server.stop().await;
}

#[tokio::test]
async fn worker_memory_sync_conflict_surfaces_on_tool_result_without_overwrite() {
    let server = setup().await;
    let (status, store) = send(
        &server.router,
        "POST",
        "/v1/memory_stores",
        Auth::ApiKey(&server.admin_key),
        Some(json!({"name": "notes"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{store}");
    let memory_store_id = store["id"].as_str().expect("store id").to_owned();
    let (status, memory) = send(
        &server.router,
        "POST",
        &format!("/v1/memory_stores/{memory_store_id}/memories"),
        Auth::ApiKey(&server.admin_key),
        Some(json!({"path": "/a.md", "content": "server-old\n"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memory}");
    let memory_id = memory["id"].as_str().expect("memory id").to_owned();
    let initial_sha = memory["content_sha256"]
        .as_str()
        .expect("content sha")
        .to_owned();
    let agent_id = create_agent(
        &server.router,
        &server.admin_key,
        json!([{"type": "agent_toolset_20260401"}]),
        json!([]),
    )
    .await;
    let env_id = create_environment(&server.router, &server.admin_key).await;
    let env_key = create_env_key(&server.router, &server.admin_key, &env_id).await;
    let session_id = create_session(
        &server.router,
        &server.admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "resources": [{
                "type": "memory_store",
                "memory_store_id": memory_store_id,
                "access": "read_write"
            }],
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "conflict"}]}]
        }),
    )
    .await;
    let route = MockRoute::new(vec![MockReply::Tool {
        name: "bash".to_owned(),
        input: json!({
            "command": "printf 'local-change\\n' > mnt/memory/notes/a.md && while [ ! -f mnt/conflict-signal ]; do sleep 0.05; done"
        }),
    }]);
    let runtime = harness_runtime(&server.store, &route);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let config = worker_config(&server, &env_id, &env_key);
    let work_root = config.work_root.clone();
    let worker = Worker::new(config).expect("worker");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker_task = tokio::spawn(async move {
        worker.run(shutdown_rx).await.expect("worker run");
    });
    let workdir =
        wait_for_workdir_with_file_content(&work_root, "mnt/memory/notes/a.md", "local-change\n")
            .await;
    let (status, updated) = send(
        &server.router,
        "POST",
        &format!("/v1/memory_stores/{memory_store_id}/memories/{memory_id}"),
        Auth::ApiKey(&server.admin_key),
        Some(json!({
            "content": "server-new\n",
            "precondition": {
                "type": "content_sha256",
                "content_sha256": initial_sha,
            }
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    tokio::fs::write(workdir.join("mnt/conflict-signal"), b"go")
        .await
        .expect("write conflict signal");
    let result = wait_for_event(
        &server.router,
        &server.admin_key,
        &session_id,
        "user.tool_result",
    )
    .await;
    assert_eq!(result["is_error"], true, "{result}");
    let text = result["content"][0]["text"].as_str().unwrap_or_default();
    assert!(text.contains("Memory sync failed"), "{result}");
    assert!(text.contains("memory conflict"), "{result}");
    let (status, listing) = send(
        &server.router,
        "GET",
        &format!("/v1/memory_stores/{memory_store_id}/memories?view=full"),
        Auth::ApiKey(&server.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listing}");
    let data = listing["data"].as_array().expect("memories");
    assert_eq!(data.len(), 1, "{listing}");
    assert_eq!(data[0]["content"], "server-new\n");
    stop_worker(shutdown_tx, worker_task).await;
    assert_no_workdirs(&work_root);
    server.stop().await;
}

#[tokio::test]
async fn worker_final_syncs_memory_on_clean_stop() {
    let server = setup().await;
    let (status, store) = send(
        &server.router,
        "POST",
        "/v1/memory_stores",
        Auth::ApiKey(&server.admin_key),
        Some(json!({"name": "notes"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{store}");
    let memory_store_id = store["id"].as_str().expect("store id").to_owned();
    let (status, memory) = send(
        &server.router,
        "POST",
        &format!("/v1/memory_stores/{memory_store_id}/memories"),
        Auth::ApiKey(&server.admin_key),
        Some(json!({"path": "/a.md", "content": "initial\n"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memory}");
    let agent_id = create_agent(
        &server.router,
        &server.admin_key,
        json!([{"type": "agent_toolset_20260401"}]),
        json!([]),
    )
    .await;
    let env_id = create_environment(&server.router, &server.admin_key).await;
    let env_key = create_env_key(&server.router, &server.admin_key, &env_id).await;
    let _session_id = create_session(
        &server.router,
        &server.admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "resources": [{
                "type": "memory_store",
                "memory_store_id": memory_store_id,
                "access": "read_write"
            }],
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "stop"}]}]
        }),
    )
    .await;
    let (status, works) = send(
        &server.router,
        "GET",
        &format!("/v1/environments/{env_id}/work"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{works}");
    let work_id = works["data"][0]["id"].as_str().expect("work id").to_owned();
    let route = MockRoute::new(vec![MockReply::Tool {
        name: "bash".to_owned(),
        input: json!({"command": "touch started && sleep 30", "timeout_ms": 60_000}),
    }]);
    let runtime = harness_runtime(&server.store, &route);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let config = worker_config(&server, &env_id, &env_key);
    let work_root = config.work_root.clone();
    let worker = Worker::new(config).expect("worker");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker_task = tokio::spawn(async move {
        worker.run(shutdown_rx).await.expect("worker run");
    });
    let workdir = wait_for_workdir_with_file_content(&work_root, "started", "").await;
    tokio::fs::write(workdir.join("mnt/memory/notes/a.md"), b"final-sync\n")
        .await
        .expect("write local memory change");
    let (status, stopped) = send(
        &server.router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/stop"),
        Auth::Bearer(&env_key),
        Some(json!({"force": false})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    wait_for_memory_content(&server, &memory_store_id, "/a.md", "final-sync\n").await;
    stop_worker(shutdown_tx, worker_task).await;
    assert_no_workdirs(&work_root);
    server.stop().await;
}
