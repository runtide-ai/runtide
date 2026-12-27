// SPDX-License-Identifier: Apache-2.0

//! End-to-end multiagent execution with the reference worker: child built-in tools,
//! per-thread ask scheduling, and shared session work lifetime (ADR 0045).

use std::collections::HashMap;

use super::support::*;

#[derive(Debug, Clone)]
enum KeyedReply {
    Text(String),
    Tools(Vec<(String, String, Value)>),
}

#[derive(Debug)]
struct KeyedRoute {
    queues: Mutex<HashMap<String, VecDeque<KeyedReply>>>,
    requests: Mutex<Vec<(String, ModelRequest)>>,
}

impl KeyedRoute {
    fn new(scripts: Vec<(&str, Vec<KeyedReply>)>) -> Arc<Self> {
        let mut queues = HashMap::new();
        for (system, replies) in scripts {
            queues.insert(system.to_owned(), replies.into());
        }
        Arc::new(Self {
            queues: Mutex::new(queues),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn request_count(&self, system: &str) -> usize {
        self.requests
            .lock()
            .expect("requests lock")
            .iter()
            .filter(|(entry, _)| entry == system)
            .count()
    }
}

#[async_trait]
impl ModelProviderRoute for KeyedRoute {
    fn provider_id(&self) -> &str {
        "keyed"
    }

    fn route(&self) -> &str {
        "keyed://multiagent-worker"
    }

    fn wire_model(&self) -> &str {
        "keyed-model"
    }

    async fn stream(&self, request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        self.requests
            .lock()
            .expect("requests lock")
            .push((request.system.clone(), (*request).clone()));
        let reply = self
            .queues
            .lock()
            .expect("queues lock")
            .iter_mut()
            .find(|(prefix, _)| request.system.starts_with(prefix.as_str()))
            .and_then(|(_, queue)| queue.pop_front())
            .ok_or_else(|| ProviderFailure {
                message: format!("no scripted reply for system {:?}", request.system),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            })?;
        let mut events: Vec<Result<StreamEvent, ProviderFailure>> = Vec::new();
        match reply {
            KeyedReply::Text(text) => {
                events.push(Ok(StreamEvent::TextStart(TextStartEvent {
                    id: "text_1".to_owned(),
                    native: None,
                })));
                events.push(Ok(StreamEvent::TextDelta(TextDeltaEvent {
                    id: "text_1".to_owned(),
                    text,
                    native: None,
                })));
                events.push(Ok(StreamEvent::TextEnd(TextEndEvent {
                    id: "text_1".to_owned(),
                    text: None,
                    native: None,
                })));
                events.push(finish_event(FinishReason::Stop));
            }
            KeyedReply::Tools(calls) => {
                for (id, name, input) in calls {
                    events.push(Ok(StreamEvent::ToolCall(ToolCallEvent {
                        id,
                        name,
                        namespace: None,
                        input,
                        provider_executed: None,
                        native: None,
                    })));
                }
                events.push(finish_event(FinishReason::ToolCalls));
            }
        }
        Ok(EventStream::new(tokio_stream::iter(events)))
    }
}

struct KeyedResolver(Arc<KeyedRoute>);

impl ModelRouteResolver for KeyedResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

async fn create_named_agent(
    server: &TestServer,
    name: &str,
    system: &str,
    tools: Value,
    multiagent: Option<Value>,
) -> String {
    let mut body = json!({
        "name": name,
        "model": "claude-sonnet-4-6",
        "system": system,
        "tools": tools,
    });
    if let Some(roster) = multiagent {
        body["multiagent"] = roster;
    }
    let (status, agent) = send(
        &server.router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&server.admin_key),
        Some(body),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

async fn threads(server: &TestServer, session_id: &str) -> Vec<Value> {
    let (status, listing) = send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads"),
        Auth::ApiKey(&server.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listing}");
    listing["data"].as_array().expect("threads").clone()
}

async fn thread_events(server: &TestServer, session_id: &str, thread_id: &str) -> Vec<Value> {
    let (status, listing) = send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads/{thread_id}/events"),
        Auth::ApiKey(&server.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listing}");
    listing["data"].as_array().expect("events").clone()
}

async fn wait_for_event<F>(server: &TestServer, session_id: &str, predicate: F) -> Value
where
    F: Fn(&Value) -> bool + Send + Sync + 'static,
{
    let observed = test_support::wait::wait_for_value(Duration::from_secs(10), || async {
        events(&server.router, &server.admin_key, session_id)
            .await
            .into_iter()
            .find(|event| predicate(event))
    })
    .await;
    if let Some(event) = observed {
        return event;
    }
    let listing = events(&server.router, &server.admin_key, session_id).await;
    panic!("timed out waiting for event: {listing:?}")
}

#[tokio::test]
async fn reference_worker_runs_child_builtins_without_head_of_line_blocking() {
    let server = setup().await;
    let ask_tools = json!([{
        "type": "agent_toolset_20260401",
        "default_config": {"enabled": true, "permission_policy": {"type": "always_ask"}}
    }]);
    let allow_tools = json!([{
        "type": "agent_toolset_20260401",
        "default_config": {"enabled": true, "permission_policy": {"type": "always_allow"}}
    }]);
    let ask_agent = create_named_agent(&server, "AskSub", "SYS_WORKER_ASK", ask_tools, None).await;
    let allow_agent =
        create_named_agent(&server, "AllowSub", "SYS_WORKER_ALLOW", allow_tools, None).await;
    let coordinator = create_named_agent(
        &server,
        "WorkerCoord",
        "SYS_WORKER_COORD",
        json!([]),
        Some(json!({
            "type": "multiagent_20261001",
            "subagents": {"type": "enabled", "predefined_agents": [ask_agent, allow_agent]},
            "workflows": {"type": "disabled"}
        })),
    )
    .await;
    let env_id = create_environment(&server.router, &server.admin_key).await;
    let env_key = create_env_key(&server.router, &server.admin_key, &env_id).await;
    let session_id = create_session(
        &server.router,
        &server.admin_key,
        json!({
            "agent": coordinator,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "run children"}]}]
        }),
    )
    .await;
    let route = KeyedRoute::new(vec![
        (
            "SYS_WORKER_COORD",
            vec![
                KeyedReply::Tools(vec![
                    (
                        "del_ask".to_owned(),
                        "send_to_agent".to_owned(),
                        json!({"agent_id": ask_agent, "message": "ask child"}),
                    ),
                    (
                        "del_allow".to_owned(),
                        "send_to_agent".to_owned(),
                        json!({"agent_id": allow_agent, "message": "allow child"}),
                    ),
                ]),
                KeyedReply::Text("coordinator done".to_owned()),
            ],
        ),
        (
            "SYS_WORKER_ASK",
            vec![
                KeyedReply::Tools(vec![(
                    "ask_bash".to_owned(),
                    "bash".to_owned(),
                    json!({"command": "printf ask > ask-marker.txt"}),
                )]),
                KeyedReply::Text("ask child done".to_owned()),
            ],
        ),
        (
            "SYS_WORKER_ALLOW",
            vec![
                KeyedReply::Tools(vec![(
                    "allow_bash".to_owned(),
                    "bash".to_owned(),
                    json!({"command": "printf allow > allow-marker.txt"}),
                )]),
                KeyedReply::Text("allow child done".to_owned()),
            ],
        ),
    ]);
    let runtime = HarnessRuntime::new(
        server.store.clone(),
        Arc::new(KeyedResolver(route.clone())),
        "worker-multiagent-runtime".to_owned(),
        30,
        3,
        10,
    );
    let config = worker_config(&server, &env_id, &env_key);
    let work_root = config.work_root.clone();
    let worker = Worker::new(config).expect("worker");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker_task = tokio::spawn(async move {
        worker.run(shutdown_rx).await.expect("worker run");
    });

    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("parent")
    );
    for _ in 0..2 {
        assert!(
            runtime
                .run_once(Some(&server.workspace_id))
                .await
                .expect("child")
        );
    }
    let allow_use = wait_for_event(&server, &session_id, |event| {
        event["type"] == "agent.tool_use"
            && event["name"] == "bash"
            && event["input"]["command"]
                .as_str()
                .is_some_and(|command| command.contains("allow-marker"))
    })
    .await;
    let ask_use = wait_for_event(&server, &session_id, |event| {
        event["type"] == "agent.tool_use"
            && event["name"] == "bash"
            && event["input"]["command"]
                .as_str()
                .is_some_and(|command| command.contains("ask-marker"))
    })
    .await;
    let allow_use_id = allow_use["id"].as_str().expect("allow id").to_owned();
    let ask_use_id = ask_use["id"].as_str().expect("ask id").to_owned();
    let allow_thread_id = allow_use["session_thread_id"]
        .as_str()
        .expect("allow thread projection")
        .to_owned();
    let ask_thread_id = ask_use["session_thread_id"]
        .as_str()
        .expect("ask thread projection")
        .to_owned();

    // Child B's always_allow call executes while Child A's always_ask call awaits approval.
    let allow_result = wait_for_event(&server, &session_id, move |event| {
        event["type"] == "user.tool_result" && event["tool_use_id"] == allow_use_id
    })
    .await;
    assert_eq!(allow_result["session_thread_id"], allow_thread_id);
    wait_for_workdir_file(&work_root, "allow-marker.txt").await;
    assert!(
        !has_workdir_file(&work_root, "ask-marker.txt"),
        "unconfirmed ask call must not execute"
    );
    for _ in 0..4 {
        let _ = runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("settle allow child");
    }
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
    let work_state = works["data"][0]["state"]
        .as_str()
        .expect("work state")
        .to_owned();
    assert!(
        matches!(work_state.as_str(), "queued" | "starting" | "active"),
        "shared session work must stay live while another thread needs it: {work_state}"
    );
    let before_confirm = threads(&server, &session_id).await;
    assert_eq!(before_confirm.len(), 3);
    let ask_thread = before_confirm
        .iter()
        .find(|thread| thread["id"] == ask_thread_id)
        .expect("ask thread");
    assert_eq!(ask_thread["status"], "idle");
    let (parent_state, ask_run_state): (String, String) = sqlx::query_as(
        "SELECT \
           (SELECT state FROM harness_runs WHERE session_id = $1 \
              AND thread_id = (SELECT id FROM session_threads WHERE session_id = $1 \
                AND parent_thread_id IS NULL) \
              AND state NOT IN ('completed','cancelled','failed') LIMIT 1), \
           (SELECT state FROM harness_runs WHERE session_id = $1 AND thread_id = $2 \
              AND state NOT IN ('completed','cancelled','failed') LIMIT 1)",
    )
    .bind(&session_id)
    .bind(&ask_thread_id)
    .fetch_one(server.store.pool())
    .await
    .expect("run states");
    assert_eq!(parent_state, "waiting_thread");
    assert_eq!(ask_run_state, "waiting_confirmation");
    assert!(
        !has_workdir_file(&work_root, "ask-marker.txt"),
        "ask child did not execute before confirmation"
    );

    // Approve Child A without session_thread_id; the primary stream routes it to the child.
    let (status, confirmed) = send(
        &server.router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&server.admin_key),
        Some(json!({"events": [{
            "type": "user.tool_confirmation",
            "tool_use_id": ask_use_id,
            "result": "allow"
        }]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{confirmed}");
    assert_eq!(confirmed["data"][0]["session_thread_id"], ask_thread_id);
    let ask_result_id = ask_use_id.clone();
    let ask_result = wait_for_event(&server, &session_id, move |event| {
        event["type"] == "user.tool_result" && event["tool_use_id"] == ask_result_id
    })
    .await;
    assert_eq!(ask_result["session_thread_id"], ask_thread_id);
    wait_for_workdir_file(&work_root, "ask-marker.txt").await;

    for _ in 0..8 {
        if !runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("finish multiagent")
        {
            break;
        }
    }
    let final_events = events(&server.router, &server.admin_key, &session_id).await;
    assert!(final_events.iter().any(|event| {
        event["type"] == "agent.message" && event["content"][0]["text"] == "coordinator done"
    }));
    for thread in threads(&server, &session_id).await {
        assert_eq!(thread["status"], "idle", "{thread}");
    }
    let ask_events = thread_events(&server, &session_id, &ask_thread_id).await;
    let own_ask = ask_events
        .iter()
        .find(|event| event["id"] == ask_use_id)
        .expect("child own ask tool_use");
    assert!(own_ask.get("session_thread_id").is_none());
    assert_eq!(route.request_count("SYS_WORKER_ASK"), 2);
    assert_eq!(route.request_count("SYS_WORKER_ALLOW"), 2);
    assert_eq!(route.request_count("SYS_WORKER_COORD"), 2);

    stop_worker(shutdown_tx, worker_task).await;
    assert_no_workdirs(&work_root);
    server.stop().await;
}

#[tokio::test]
async fn reference_worker_hydrates_custom_skill_and_runs_inline_child_builtin() {
    let server = setup().await;
    let skill_id = upload_skill(&server.router, &server.admin_key, "inline-skill").await;
    let env_id = create_environment(&server.router, &server.admin_key).await;
    let env_key = create_env_key(&server.router, &server.admin_key, &env_id).await;

    let (status, lead) = send(
        &server.router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&server.admin_key),
        Some(json!({
            "name": "InlineSkillLead",
            "model": "claude-sonnet-4-6",
            "system": "SYS_INLINE_LEAD",
            "tools": [{
                "type": "agent_toolset_20260401",
                "default_config": {"enabled": true, "permission_policy": {"type": "always_allow"}}
            }],
            "skills": [{"type": "custom", "skill_id": skill_id, "version": "1"}],
            "multiagent": {
                "type": "multiagent_20261001",
                "subagents": {"type": "enabled", "inline_agents": {"type": "enabled"}},
                "workflows": {"type": "disabled"}
            }
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{lead}");
    let lead_id = lead["id"].as_str().expect("lead id").to_owned();

    let (status, session) = send(
        &server.router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&server.admin_key),
        Some(json!({
            "agent": lead_id,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "check skill"}]}]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();

    let route = KeyedRoute::new(vec![
        (
            "SYS_INLINE_LEAD",
            vec![
                KeyedReply::Tools(vec![(
                    "call_inline".to_owned(),
                    "spawn_inline_agent".to_owned(),
                    json!({
                        "name": "SkillReader",
                        "system": "SYS_INLINE_READER",
                        "message": "read the hydrated skill"
                    }),
                )]),
                KeyedReply::Text("inline skill verified".to_owned()),
            ],
        ),
        (
            "SYS_INLINE_READER",
            vec![
                KeyedReply::Tools(vec![(
                    "call_bash".to_owned(),
                    "bash".to_owned(),
                    json!({"command": "cat skills/inline-skill/SKILL.md"}),
                )]),
                KeyedReply::Text("read skill ok".to_owned()),
            ],
        ),
    ]);
    let runtime = HarnessRuntime::new(
        server.store.clone(),
        Arc::new(KeyedResolver(Arc::clone(&route))),
        "worker-inline-test".to_owned(),
        30,
        3,
        10,
    );
    let config = worker_config(&server, &env_id, &env_key);
    let work_root = config.work_root.clone();
    let worker = Worker::new(config).expect("worker");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker_task = tokio::spawn(async move {
        worker.run(shutdown_rx).await.expect("worker run");
    });

    // 1) Primary spawns inline child -> 2) Inline child emits bash tool_use -> worker hydrates
    // custom skill and executes bash -> 3) Inline child finishes -> 4) Primary finishes.
    for _ in 0..2 {
        assert!(
            runtime
                .run_once(Some(&server.workspace_id))
                .await
                .expect("dispatch")
        );
    }
    let tool_result = wait_for_event(&server, &session_id, |event| {
        event["type"] == "user.tool_result"
            && event["content"]
                .as_array()
                .and_then(|arr| arr.first())
                .and_then(|c| c["text"].as_str())
                .is_some_and(|t| t.contains("skill-body"))
    })
    .await;
    let inline_tid = tool_result["session_thread_id"]
        .as_str()
        .expect("inline child thread id")
        .to_owned();

    for _ in 0..6 {
        if !runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("finish")
        {
            break;
        }
    }
    let all_threads = threads(&server, &session_id).await;
    let inline_thread = all_threads
        .iter()
        .find(|t| t["id"] == inline_tid)
        .expect("inline thread");
    assert_eq!(inline_thread["agent"]["type"], "inline");
    assert_eq!(inline_thread["status"], "idle");
    let final_events = events(&server.router, &server.admin_key, &session_id).await;
    assert!(final_events.iter().any(|event| {
        event["type"] == "agent.message" && event["content"][0]["text"] == "inline skill verified"
    }));

    stop_worker(shutdown_tx, worker_task).await;
    assert_no_workdirs(&work_root);
    server.stop().await;
}
