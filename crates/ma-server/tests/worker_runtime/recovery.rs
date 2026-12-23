// SPDX-License-Identifier: Apache-2.0

//! Worker recovery tests: crashed worker lease recovery and sandbox preservation.

use super::support::*;

#[tokio::test]
async fn crashed_worker_lease_recovery_preserves_old_sandbox_and_completes_unknown_result() {
    let server = setup().await;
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
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "crash-recover"}]}],
        }),
    )
    .await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "bash".to_owned(),
            input: json!({
                "command": "printf 'from-crashed-worker' > crashed-marker.txt; touch crash-started; exec sleep 30",
                "timeout_ms": 60_000
            }),
        },
        MockReply::Text("recovered after crash".to_owned()),
    ]);
    let runtime = harness_runtime(&server.store, &route);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("dispatch")
    );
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
    let shared_root =
        std::env::temp_dir().join(format!("runtide-p4b-crash-{}", new_id(IdPrefix::Event)));

    // Run the first worker on an isolated runtime so dropping/shutting down the
    // runtime aborts the worker and its heartbeat task without graceful cleanup.
    let mut config1 = worker_config(&server, &env_id, &env_key);
    config1.work_root = shared_root.clone();
    config1.heartbeat_ttl_seconds = 2;
    config1.heartbeat_interval_seconds = 1;
    let crash_runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("crash runtime");
    let (shutdown1_tx, shutdown1_rx) = watch::channel(false);
    let worker1 = Worker::new(config1).expect("worker1");
    crash_runtime.spawn(async move {
        let _ = worker1.run(shutdown1_rx).await;
    });
    wait_for_workdir_file(&shared_root, "crash-started").await;
    let old_dirs = workdirs(&shared_root);
    assert_eq!(old_dirs.len(), 1, "{old_dirs:?}");
    let old_dir = old_dirs[0].clone();
    assert_eq!(
        std::fs::read_to_string(old_dir.join("crashed-marker.txt")).expect("old marker"),
        "from-crashed-worker"
    );
    let crashed_work = server
        .store
        .get_environment_work(&server.workspace_id, &env_id, &work_id)
        .await
        .expect("crashed work");
    assert_eq!(crashed_work.state, "active");
    let crashed_generation = crashed_work.claim_generation;
    crash_runtime.shutdown_background();
    drop(shutdown1_tx);

    // Simulate lease expiry for the crashed worker.
    sqlx::query(
        "UPDATE environment_work \
         SET claimed_at = now() - interval '30 seconds', \
             latest_heartbeat_at = now() - interval '30 seconds', \
             heartbeat_ttl_seconds = 1 \
         WHERE workspace_id = $1 AND environment_id = $2 AND id = $3",
    )
    .bind(&server.workspace_id)
    .bind(&env_id)
    .bind(&work_id)
    .execute(server.store.pool())
    .await
    .expect("expire worker lease");

    let mut config2 = worker_config(&server, &env_id, &env_key);
    config2.work_root = shared_root.clone();
    config2.heartbeat_ttl_seconds = 10;
    config2.heartbeat_interval_seconds = 1;
    config2.poll_block_ms = 100;
    let worker2 = Worker::new(config2).expect("worker2");
    let (shutdown2_tx, shutdown2_rx) = watch::channel(false);
    let worker2_task = tokio::spawn(async move {
        worker2.run(shutdown2_rx).await.expect("worker2 run");
    });

    let new_dir = test_support::wait::wait_for_value(Duration::from_secs(6), || async {
        workdirs(&shared_root)
            .into_iter()
            .find(|dir| *dir != old_dir && dir.join(".tmp").join(".runtide-hydrated").exists())
    })
    .await;
    let new_dir = match new_dir {
        Some(dir) => dir,
        None => panic!(
            "second worker did not reclaim into a fresh sandbox: {:?}",
            workdirs(&shared_root)
        ),
    };
    assert_ne!(new_dir, old_dir);
    assert!(
        !new_dir.join("crash-started").exists(),
        "a reclaimed work item must not re-execute an unsettled tool call"
    );
    assert!(
        !new_dir.join("crashed-marker.txt").exists(),
        "a fresh reclaimed sandbox must not inherit the crashed sandbox marker"
    );
    let reclaimed = server
        .store
        .get_environment_work(&server.workspace_id, &env_id, &work_id)
        .await
        .expect("reclaimed work");
    assert!(
        reclaimed.claim_generation > crashed_generation,
        "reclaim must advance claim generation: crashed={crashed_generation}, reclaimed={}",
        reclaimed.claim_generation
    );
    assert!(old_dir.exists());
    assert_eq!(
        std::fs::read_to_string(old_dir.join("crashed-marker.txt")).expect("old marker"),
        "from-crashed-worker"
    );

    assert!(
        runtime
            .reap_expired_worker_runs(Some(&server.workspace_id))
            .await
            .expect("reap")
            > 0
    );
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("recovery run")
    );
    let listing = events(&server.router, &server.admin_key, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("unknown tool result");
    assert_eq!(result["is_error"], true);
    assert_eq!(
        result["content"][0]["text"],
        "Tool outcome unknown: operation may have committed; another attempt requires explicit authorization."
    );
    assert!(listing.iter().any(|event| event["type"] == "agent.message"
        && event["content"][0]["text"] == "recovered after crash"));
    assert!(
        !listing
            .iter()
            .any(|event| event["type"] == "user.tool_result"),
        "crashed or replayed tool must not post a result: {listing:?}"
    );
    let idle = listing
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("idle");
    assert_eq!(idle["stop_reason"], json!({"type": "end_turn"}));

    stop_worker(shutdown2_tx, worker2_task).await;
    assert!(
        old_dir.exists(),
        "crashed worker sandbox must not be deleted by the second worker"
    );
    assert_eq!(
        std::fs::read_to_string(old_dir.join("crashed-marker.txt")).expect("old marker"),
        "from-crashed-worker"
    );
    assert!(
        !new_dir.exists(),
        "second worker should clean up its own sandbox on graceful stop"
    );
    let _ = server
        .store
        .stop_environment_work(&server.workspace_id, &env_id, &work_id, true, None)
        .await;
    let _ = tokio::fs::remove_dir_all(&shared_root).await;
    server.stop().await;
}
