// SPDX-License-Identifier: Apache-2.0

//! Worker tool execution tests: bash, empty output, ask confirmation, replay, stop handling, and deterministic tool results.

use super::support::*;

#[tokio::test]
async fn harness_and_worker_run_bash_tool_end_to_end() {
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
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "run a command"}]}],
        }),
    )
    .await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "bash".to_owned(),
            input: json!({"command": "printf 'worker-said-hi'"}),
        },
        MockReply::Text("all done".to_owned()),
    ]);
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
    let result_event = wait_for_event(
        &server.router,
        &server.admin_key,
        &session_id,
        "user.tool_result",
    )
    .await;
    assert!(result_event["tool_use_id"].as_str().is_some());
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
    assert_eq!(canonical_result["content"][0]["text"], "worker-said-hi");
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "agent.message"
                && event["content"][0]["text"] == "all done")
    );
    let idle = listing
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("idle");
    assert_eq!(idle["stop_reason"], json!({"type": "end_turn"}));
    stop_worker(shutdown_tx, worker_task).await;
    assert_no_workdirs(&work_root);
    server.stop().await;
}

#[tokio::test]
async fn worker_stops_running_tool_when_server_requests_stop_and_cleans_up() {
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
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "sleep"}]}],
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
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "bash".to_owned(),
            input: json!({"command": "touch started; sleep 30", "timeout_ms": 60_000}),
        },
        MockReply::Text("should not run".to_owned()),
    ]);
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
    wait_for_work_state(
        &server.store,
        &server.workspace_id,
        &env_id,
        &work_id,
        "active",
    )
    .await;
    wait_for_workdir_file(&work_root, "started").await;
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
    wait_for_work_state(
        &server.store,
        &server.workspace_id,
        &env_id,
        &work_id,
        "stopped",
    )
    .await;
    let listing = events(&server.router, &server.admin_key, &session_id).await;
    assert!(
        !listing
            .iter()
            .any(|event| event["type"] == "user.tool_result"),
        "cancelled tool must not post a result: {listing:?}"
    );
    stop_worker(shutdown_tx, worker_task).await;
    assert_no_workdirs(&work_root);
    server.stop().await;
}

#[tokio::test]
async fn worker_handles_empty_tool_output() {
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
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "quiet command"}]}],
        }),
    )
    .await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "bash".to_owned(),
            input: json!({"command": "true"}),
        },
        MockReply::Text("quiet done".to_owned()),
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
    let canonical = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("agent.tool_result");
    assert_eq!(canonical["content"][0]["text"], "(no output)");
    assert_eq!(canonical["is_error"], false);
    assert!(listing.iter().any(
        |event| event["type"] == "agent.message" && event["content"][0]["text"] == "quiet done"
    ));
    stop_worker(shutdown_tx, worker_task).await;
    server.stop().await;
}

#[tokio::test]
async fn worker_waits_for_confirmation_before_executing_ask_tool() {
    let server = setup().await;
    let agent_id = create_agent(
        &server.router,
        &server.admin_key,
        json!([{
            "type": "agent_toolset_20260401",
            "configs": [{"name": "bash", "permission_policy": {"type": "always_ask"}}]
        }]),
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
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "ask first"}]}],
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
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "bash".to_owned(),
            input: json!({"command": "printf 'confirmed'"}),
        },
        MockReply::Text("finished".to_owned()),
    ]);
    let runtime = harness_runtime(&server.store, &route);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server.router, &server.admin_key, &session_id).await;
    let tool = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_use")
        .expect("tool use");
    assert_eq!(tool["evaluated_permission"], "ask");
    let tool_id = tool["id"].as_str().expect("tool id").to_owned();
    let config = worker_config(&server, &env_id, &env_key);
    let worker = Worker::new(config).expect("worker");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker_task = tokio::spawn(async move {
        worker.run(shutdown_rx).await.expect("worker run");
    });
    wait_for_work_state(
        &server.store,
        &server.workspace_id,
        &env_id,
        &work_id,
        "active",
    )
    .await;
    // An unconfirmed ask tool must not run; poll for the forbidden event
    // across the settle window it would have used to execute.
    let executed = test_support::wait::wait_until(Duration::from_millis(400), || async {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM session_events \
             WHERE workspace_id = $1 AND session_id = $2 AND type = 'user.tool_result'",
        )
        .bind(&server.workspace_id)
        .bind(&session_id)
        .fetch_one(server.store.pool())
        .await
        .expect("tool result count");
        count > 0
    })
    .await;
    if executed {
        let listing = events(&server.router, &server.admin_key, &session_id).await;
        panic!("ask tool must not execute before confirmation: {listing:?}");
    }
    let work = server
        .store
        .get_environment_work(&server.workspace_id, &env_id, &work_id)
        .await
        .expect("work");
    assert_eq!(
        work.state, "active",
        "worker must not fail on unconfirmed ask tool"
    );
    let (status, _) = send(
        &server.router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&server.admin_key),
        Some(json!({"events": [{"type": "user.tool_confirmation", "tool_use_id": tool_id, "result": "allow"}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    // The worker sees user.tool_confirmation on its SSE stream and may post
    // the result before the harness materializes confirmation into a
    // dispatched tool call; the server must accept that ordered race.
    let result = wait_for_event(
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
    assert_eq!(result["tool_use_id"].as_str(), Some(tool_id.as_str()));
    let finished = test_support::wait::wait_for_value(Duration::from_secs(5), || async {
        let _ = runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run");
        events(&server.router, &server.admin_key, &session_id)
            .await
            .into_iter()
            .find(|event| {
                event["type"] == "agent.message" && event["content"][0]["text"] == "finished"
            })
    })
    .await;
    let listing = events(&server.router, &server.admin_key, &session_id).await;
    assert!(finished.is_some(), "final turn did not finish: {listing:?}");
    let canonical = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("canonical result");
    assert_eq!(canonical["content"][0]["text"], "confirmed");
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "agent.message"
                && event["content"][0]["text"] == "finished")
    );
    stop_worker(shutdown_tx, worker_task).await;
    server.stop().await;
}

#[tokio::test]
async fn worker_replay_does_not_reexecute_settled_historical_tools() {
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
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "historical"}]}],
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
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "bash".to_owned(),
            input: json!({"command": "printf X > replay-proof"}),
        },
        MockReply::Text("already done".to_owned()),
    ]);
    let runtime = harness_runtime(&server.store, &route);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server.router, &server.admin_key, &session_id).await;
    let tool_id = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_use")
        .expect("tool")["id"]
        .as_str()
        .expect("id")
        .to_owned();
    let event_id = new_id(IdPrefix::Event);
    let accepted = server
        .store
        .append_events(
            &server.workspace_id,
            &session_id,
            &[NewSessionEvent {
                id: event_id.clone(),
                event_type: "user.tool_result".to_owned(),
                payload: json!({
                    "type": "user.tool_result",
                    "id": event_id,
                    "tool_use_id": tool_id,
                    "content": [{"type": "text", "text": "already"}],
                    "is_error": false
                }),
                thread_id: None,
                outcome: None,
            }],
            None,
            None,
            "test",
        )
        .await
        .expect("append result");
    assert_eq!(accepted.len(), 1);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server.router, &server.admin_key, &session_id).await;
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "agent.tool_result"
                && event["content"][0]["text"] == "already")
    );
    let mut config = worker_config(&server, &env_id, &env_key);
    config.keep_workdirs = true;
    let work_root = config.work_root.clone();
    let worker = Worker::new(config).expect("worker");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker_task = tokio::spawn(async move {
        worker.run(shutdown_rx).await.expect("worker run");
    });
    wait_for_work_state(
        &server.store,
        &server.workspace_id,
        &env_id,
        &work_id,
        "active",
    )
    .await;
    // A settled historical tool result must not be posted a second time while
    // the worker runs; poll the result count across the settle window.
    let reposted = test_support::wait::wait_until(Duration::from_millis(500), || async {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM session_events \
             WHERE workspace_id = $1 AND session_id = $2 AND type = 'user.tool_result'",
        )
        .bind(&server.workspace_id)
        .bind(&session_id)
        .fetch_one(server.store.pool())
        .await
        .expect("tool result count");
        count != 1
    })
    .await;
    if reposted {
        let listing = events(&server.router, &server.admin_key, &session_id).await;
        panic!("historical tool result must not be re-posted: {listing:?}");
    }
    let work = server
        .store
        .get_environment_work(&server.workspace_id, &env_id, &work_id)
        .await
        .expect("work");
    assert_eq!(work.state, "active");
    stop_worker(shutdown_tx, worker_task).await;
    let dirs = workdirs(&work_root);
    assert!(!dirs.is_empty(), "keep_workdirs should preserve sandbox");
    assert!(
        dirs.iter().all(|dir| !dir.join("replay-proof").exists()),
        "historical tool was re-executed"
    );
    let _ = tokio::fs::remove_dir_all(&work_root).await;
    server.stop().await;
}

#[tokio::test]
async fn repeated_deterministic_tool_result_event_id_is_idempotent() {
    let server = setup().await;
    let agent_id = create_agent(
        &server.router,
        &server.admin_key,
        json!([{"type": "agent_toolset_20260401"}]),
        json!([]),
    )
    .await;
    let env_id = create_environment(&server.router, &server.admin_key).await;
    let session_id = create_session(
        &server.router,
        &server.admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
        }),
    )
    .await;
    let event_id = "sevt_retry_idempotent_0000000001";
    let body = json!({
        "events": [{
            "type": "user.tool_result",
            "id": event_id,
            "tool_use_id": "sevt_tool_use_1",
            "content": [{"type": "text", "text": "result"}],
            "is_error": false
        }]
    });
    for attempt in 0..2 {
        let (status, response) = send(
            &server.router,
            "POST",
            &format!("/v1/sessions/{session_id}/events"),
            Auth::ApiKey(&server.admin_key),
            Some(body.clone()),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "attempt {attempt}: {response}");
    }
    let listing = events(&server.router, &server.admin_key, &session_id).await;
    let matches: Vec<_> = listing
        .iter()
        .filter(|event| event["type"] == "user.tool_result" && event["id"] == event_id)
        .collect();
    assert_eq!(
        matches.len(),
        1,
        "retried deterministic tool_result id must not duplicate events: {listing:?}"
    );
    server.stop().await;
}
