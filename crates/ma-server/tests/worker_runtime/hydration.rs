// SPDX-License-Identifier: Apache-2.0

//! Worker hydration tests: files, skills, memory stores, hydration failure cleanup, and shared work roots.

use super::support::*;

#[tokio::test]
async fn worker_hydrates_files_custom_skills_and_memory_stores() {
    let server = setup().await;
    let skill_id = upload_skill(&server.router, &server.admin_key, "demo-skill").await;
    let file_id = upload_file(
        &server.router,
        &server.admin_key,
        "attached.txt",
        b"file-content\n",
    )
    .await;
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
        Some(json!({"path": "/a.md", "content": "memory-content\n"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memory}");
    let agent_id = create_agent(
        &server.router,
        &server.admin_key,
        json!([{"type": "agent_toolset_20260401"}]),
        json!([{"type": "custom", "skill_id": skill_id, "version": "1"}]),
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
            "resources": [
                {"type": "file", "file_id": file_id, "mount_path": "/uploads/attached.txt"},
                {"type": "memory_store", "memory_store_id": memory_store_id, "access": "read_only"}
            ],
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "read hydrated files"}]}],
        }),
    )
    .await;
    let command = "cat uploads/attached.txt; printf '\\n---\\n'; cat mnt/memory/notes/a.md; printf '\\n---\\n'; cat skills/demo-skill/SKILL.md";
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "bash".to_owned(),
            input: json!({"command": command}),
        },
        MockReply::Text("hydrated".to_owned()),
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
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server.router, &server.admin_key, &session_id).await;
    let canonical_result = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("canonical result");
    let text = canonical_result["content"][0]["text"]
        .as_str()
        .expect("text");
    assert!(text.contains("file-content"), "{text}");
    assert!(text.contains("memory-content"), "{text}");
    assert!(text.contains("# Demo Skill"), "{text}");
    assert!(text.contains("skill-body"), "{text}");
    stop_worker(shutdown_tx, worker_task).await;
    server.stop().await;
}

#[tokio::test]
async fn worker_hydration_failure_cleans_up_sandbox() {
    let server = setup().await;
    let file_id = upload_file(
        &server.router,
        &server.admin_key,
        "vanishing.txt",
        b"gone\n",
    )
    .await;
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
            "resources": [
                {"type": "file", "file_id": file_id, "mount_path": "/uploads/vanishing.txt"}
            ],
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "read"}]}],
        }),
    )
    .await;
    server
        .store
        .delete_file(&server.workspace_id, &file_id, "test")
        .await
        .expect("delete file");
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
    let config = worker_config(&server, &env_id, &env_key);
    let work_root = config.work_root.clone();
    let worker = Worker::new(config).expect("worker");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker_task = tokio::spawn(async move {
        worker.run(shutdown_rx).await.expect("worker run");
    });
    wait_for_work_claimed(&server.store, &server.workspace_id, &env_id, &work_id).await;
    wait_for_no_workdirs(&work_root).await;
    stop_worker(shutdown_tx, worker_task).await;
    assert_no_workdirs(&work_root);
    server.stop().await;
}

#[tokio::test]
async fn workers_sharing_work_root_do_not_clobber_each_others_sandboxes() {
    let server_a = setup().await;
    let server_b = setup().await;
    let shared_root =
        std::env::temp_dir().join(format!("runtide-p4b-shared-{}", new_id(IdPrefix::Event)));
    let foreign = shared_root.join("foreign-claim");
    std::fs::create_dir_all(&foreign).expect("foreign dir");
    std::fs::write(foreign.join("foreign.txt"), b"keep").expect("foreign file");
    let (shutdown_a, task_a) =
        spawn_sleeping_bash_worker(&server_a, &shared_root, "marker-a").await;
    let (shutdown_b, task_b) =
        spawn_sleeping_bash_worker(&server_b, &shared_root, "marker-b").await;
    wait_for_workdir_file(&shared_root, "marker-a").await;
    wait_for_workdir_file(&shared_root, "marker-b").await;
    assert!(foreign.join("foreign.txt").exists());
    stop_worker(shutdown_a, task_a).await;
    wait_for_workdir_file_absent(&shared_root, "marker-a").await;
    assert!(
        has_workdir_file(&shared_root, "marker-b"),
        "stopping one worker must not remove another worker's active sandbox"
    );
    assert!(foreign.join("foreign.txt").exists());
    stop_worker(shutdown_b, task_b).await;
    wait_for_workdir_file_absent(&shared_root, "marker-b").await;
    assert!(foreign.join("foreign.txt").exists());
    let _ = tokio::fs::remove_dir_all(&shared_root).await;
    server_a.stop().await;
    server_b.stop().await;
}
