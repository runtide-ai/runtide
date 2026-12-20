// SPDX-License-Identifier: Apache-2.0

//! End-to-end native harness coverage for server-executed web tools:
//! tool definitions, allow/ask/deny policy, event ordering, secret redaction,
//! recovery after lease loss, and isolation from worker tool dispatch.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use ma_harness::model::ToolEntry;
use ma_server::config::WebConfig;
use ma_server::harness::HarnessRuntime;
use ma_server::harness::web_runtime::WebRuntime;
use secrecy::SecretString;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::common::Auth;
use super::{
    ScriptedReply, ScriptedRoute, create_agent, create_environment, create_session, events, send,
    setup,
};

fn web_config(search_endpoint: Option<String>, search_key: Option<&str>) -> WebConfig {
    WebConfig {
        allowed_hosts: Vec::new(),
        timeout_seconds: 5,
        fetch_max_bytes: 64 * 1024,
        fetch_max_redirects: 2,
        search_endpoint,
        search_api_key: search_key.map(SecretString::from),
    }
}

fn web_runtime(config: WebConfig) -> Arc<WebRuntime> {
    Arc::new(WebRuntime::new(config, false).expect("web runtime"))
}

async fn create_agent_with_tools(router: &Router, key: &str, tools: Value) -> String {
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(key),
        Some(json!({
            "name": "web-agent",
            "model": "claude-sonnet-4-6",
            "tools": tools,
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

async fn post_events(router: &Router, key: &str, session_id: &str, event: Value) {
    let (status, response) = send(
        router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(key),
        Some(json!({"events": [event]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{response}");
}

async fn spawn_router(router: Router) -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (addr, task)
}

async fn spawn_fetch_server(body: &'static str) -> (SocketAddr, Arc<AtomicUsize>, JoinHandle<()>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let state = calls.clone();
    let router = Router::new().route(
        "/page",
        get(move || {
            let state = state.clone();
            async move {
                state.fetch_add(1, Ordering::SeqCst);
                (
                    [(
                        axum::http::header::CONTENT_TYPE,
                        "text/plain; charset=utf-8",
                    )],
                    body,
                )
            }
        }),
    );
    let (addr, task) = spawn_router(router).await;
    (addr, calls, task)
}

#[derive(Clone)]
struct SearchMockState {
    authorization: Arc<Mutex<Option<String>>>,
    calls: Arc<AtomicUsize>,
}

async fn spawn_search_server() -> (SocketAddr, SearchMockState, JoinHandle<()>) {
    let state = SearchMockState {
        authorization: Arc::new(Mutex::new(None)),
        calls: Arc::new(AtomicUsize::new(0)),
    };
    let handler_state = state.clone();
    let router = Router::new()
        .route(
            "/search",
            post(
                |State(state): State<SearchMockState>, headers: HeaderMap| async move {
                    state.calls.fetch_add(1, Ordering::SeqCst);
                    *state.authorization.lock().expect("auth lock") = headers
                        .get("authorization")
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned);
                    (
                        StatusCode::OK,
                        json!({
                            "results": [{
                                "title": "Rust Docs",
                                "url": "https://example.com/rust",
                                "content": "Rust language documentation"
                            }]
                        })
                        .to_string(),
                    )
                },
            ),
        )
        .with_state(handler_state);
    let (addr, task) = spawn_router(router).await;
    (addr, state, task)
}

async fn spawn_hanging_fetch_server() -> (SocketAddr, oneshot::Receiver<()>, JoinHandle<()>) {
    let (started_tx, started_rx) = oneshot::channel();
    let sender = Arc::new(Mutex::new(Some(started_tx)));
    let router = Router::new().route(
        "/hang",
        get(move || {
            let sender = sender.clone();
            async move {
                if let Some(sender) = sender.lock().expect("sender lock").take() {
                    let _ = sender.send(());
                }
                std::future::pending::<()>().await;
                "never"
            }
        }),
    );
    let (addr, task) = spawn_router(router).await;
    (addr, started_rx, task)
}

fn runtime_with_web(
    store: &ma_store::Store,
    route: &Arc<ScriptedRoute>,
    owner: &str,
    web: Arc<WebRuntime>,
) -> HarnessRuntime {
    HarnessRuntime::new(
        store.clone(),
        Arc::new(super::ScriptedResolver(route.clone())),
        owner.to_owned(),
        30,
        3,
        10,
    )
    .with_web(web)
}

async fn all_events(router: &Router, key: &str, session_id: &str) -> Vec<Value> {
    events(router, key, session_id).await
}

async fn session_work_states(
    store: &ma_store::Store,
    workspace_id: &str,
    session_id: &str,
) -> Vec<String> {
    sqlx::query_scalar::<_, String>(
        "SELECT state FROM environment_work \
         WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2 \
         ORDER BY created_at ASC",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_all(store.pool())
    .await
    .expect("work states")
}

async fn tool_call_family(
    store: &ma_store::Store,
    workspace_id: &str,
    session_id: &str,
) -> Vec<(String, String, Option<String>)> {
    sqlx::query_as(
        "SELECT family, state, work_id FROM harness_tool_calls \
         WHERE workspace_id = $1 AND session_id = $2 ORDER BY created_at ASC",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_all(store.pool())
    .await
    .expect("tool call rows")
}

fn event_types(events: &[Value]) -> Vec<String> {
    events
        .iter()
        .map(|event| event["type"].as_str().expect("event type").to_owned())
        .collect()
}

#[tokio::test]
async fn web_fetch_allow_runs_on_server_without_worker_work() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let (addr, calls, server_task) = spawn_fetch_server("web body").await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Tool {
                name: "web_fetch".to_owned(),
                input: json!({"url": format!("http://{addr}/page")}),
            },
            ScriptedReply::Text("done".to_owned()),
        ],
        None,
    );
    let runtime = runtime_with_web(
        &store,
        &route,
        "owner-fetch",
        web_runtime(web_config(None, None)),
    );
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let listing = all_events(&router, &admin_key, &session_id).await;
    assert_eq!(
        event_types(&listing),
        vec![
            "user.message",
            "session.status_running",
            "span.model_request_start",
            "agent.tool_use",
            "span.model_request_end",
            "agent.tool_result",
            "span.model_request_start",
            "agent.message",
            "span.model_request_end",
            "session.status_idle",
        ]
    );
    let tool_use = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_use")
        .expect("tool use");
    assert_eq!(tool_use["name"], "web_fetch");
    assert_eq!(tool_use["evaluated_permission"], "allow");
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("tool result");
    assert_eq!(result["is_error"], false, "{result}");
    let text = result["content"][0]["text"].as_str().expect("text");
    assert!(text.contains("Status: 200"), "{text}");
    assert!(text.contains("web body"), "{text}");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        session_work_states(&store, &workspace_id, &session_id).await,
        vec!["queued".to_owned()]
    );
    assert_eq!(
        tool_call_family(&store, &workspace_id, &session_id).await,
        vec![("web".to_owned(), "completed".to_owned(), None)]
    );
    let requests = route.requests();
    assert_eq!(requests.len(), 2);
    let names: Vec<&str> = requests[0]
        .tools
        .iter()
        .map(|entry| match entry {
            ToolEntry::Tool(definition) => definition.name.as_str(),
        })
        .collect();
    assert!(names.contains(&"web_fetch"), "{names:?}");
    assert!(names.contains(&"web_search"), "{names:?}");
    let second_request = serde_json::to_string(&requests[1].messages).expect("messages");
    assert!(second_request.contains("web body"), "{second_request}");
    server_task.abort();
}

#[tokio::test]
async fn web_search_allow_returns_search_blocks_and_never_leaks_key() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let (addr, search_state, server_task) = spawn_search_server().await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Tool {
                name: "web_search".to_owned(),
                input: json!({"query": "rust"}),
            },
            ScriptedReply::Text("found".to_owned()),
        ],
        None,
    );
    let runtime = runtime_with_web(
        &store,
        &route,
        "owner-search",
        web_runtime(web_config(
            Some(format!("http://{addr}/search")),
            Some("search-api-secret"),
        )),
    );
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let listing = all_events(&router, &admin_key, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("tool result");
    assert_eq!(result["is_error"], false, "{result}");
    assert_eq!(result["content"][0]["type"], "search_result");
    assert_eq!(result["content"][0]["source"], "https://example.com/rust");
    assert_eq!(result["content"][0]["title"], "Rust Docs");
    let serialized = serde_json::to_string(&listing).expect("events json");
    assert!(!serialized.contains("search-api-secret"), "{serialized}");
    assert_eq!(
        search_state
            .authorization
            .lock()
            .expect("auth lock")
            .as_deref(),
        Some("Bearer search-api-secret")
    );
    assert_eq!(search_state.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        session_work_states(&store, &workspace_id, &session_id).await,
        vec!["queued".to_owned()]
    );
    assert_eq!(
        tool_call_family(&store, &workspace_id, &session_id).await,
        vec![("web".to_owned(), "completed".to_owned(), None)]
    );
    let requests = route.requests();
    assert_eq!(requests.len(), 2);
    let second_request = serde_json::to_string(&requests[1].messages).expect("messages");
    assert!(second_request.contains("Rust Docs"), "{second_request}");
    server_task.abort();
}

#[tokio::test]
async fn web_search_without_backend_fails_closed_with_typed_error() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Tool {
                name: "web_search".to_owned(),
                input: json!({"query": "anything"}),
            },
            ScriptedReply::Text("handled".to_owned()),
        ],
        None,
    );
    let runtime = runtime_with_web(
        &store,
        &route,
        "owner-unconfigured",
        web_runtime(web_config(None, None)),
    );
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let listing = all_events(&router, &admin_key, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("tool result");
    assert_eq!(result["is_error"], true, "{result}");
    let text = result["content"][0]["text"].as_str().expect("text");
    assert!(text.contains("web_search_error: unavailable"), "{text}");
    assert!(text.contains("not configured"), "{text}");
    assert!(
        listing.iter().any(|event| {
            event["type"] == "agent.message" && event["content"][0]["text"] == "handled"
        }),
        "{listing:?}"
    );
}

#[tokio::test]
async fn web_tools_honor_always_ask_deny_and_enablement_overrides() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let (addr, calls, server_task) = spawn_fetch_server("confirmed body").await;
    let agent_id = create_agent_with_tools(
        &router,
        &admin_key,
        json!([{
            "type": "agent_toolset_20260401",
            "configs": [
                {"name": "web_fetch", "permission_policy": {"type": "always_ask"}},
                {"name": "web_search", "enabled": false}
            ]
        }]),
    )
    .await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Tool {
                name: "web_fetch".to_owned(),
                input: json!({"url": format!("http://{addr}/page")}),
            },
            ScriptedReply::Text("after confirm".to_owned()),
        ],
        None,
    );
    let runtime = runtime_with_web(
        &store,
        &route,
        "owner-ask",
        web_runtime(web_config(None, None)),
    );
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = all_events(&router, &admin_key, &session_id).await;
    let tool_use_id = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_use")
        .and_then(|event| event["id"].as_str())
        .expect("tool use id")
        .to_owned();
    assert!(
        !listing
            .iter()
            .any(|event| event["type"] == "agent.tool_result"),
        "ask must wait for confirmation: {listing:?}"
    );
    assert_eq!(
        tool_call_family(&store, &workspace_id, &session_id).await,
        vec![("web".to_owned(), "pending_confirmation".to_owned(), None)]
    );
    assert_eq!(
        listing
            .iter()
            .rev()
            .find(|event| event["type"] == "session.status_idle")
            .expect("idle")["stop_reason"]["type"],
        "requires_action"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    post_events(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.tool_confirmation", "tool_use_id": tool_use_id, "result": "allow"}),
    )
    .await;
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = all_events(&router, &admin_key, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("tool result");
    assert_eq!(result["is_error"], false, "{result}");
    assert!(
        result["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("confirmed body"))
    );
    assert!(listing.iter().any(|event| {
        event["type"] == "agent.message" && event["content"][0]["text"] == "after confirm"
    }));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        tool_call_family(&store, &workspace_id, &session_id).await,
        vec![("web".to_owned(), "completed".to_owned(), None)]
    );

    // Denied confirmations settle with the caller's message and never execute.
    let deny_session = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let deny_route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &deny_session,
        vec![
            ScriptedReply::Tool {
                name: "web_fetch".to_owned(),
                input: json!({"url": format!("http://{addr}/page")}),
            },
            ScriptedReply::Text("denied handled".to_owned()),
        ],
        None,
    );
    let deny_runtime = runtime_with_web(
        &store,
        &deny_route,
        "owner-deny",
        web_runtime(web_config(None, None)),
    );
    assert!(
        deny_runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("run")
    );
    let deny_listing = all_events(&router, &admin_key, &deny_session).await;
    let deny_id = deny_listing
        .iter()
        .find(|event| event["type"] == "agent.tool_use")
        .and_then(|event| event["id"].as_str())
        .expect("tool use id")
        .to_owned();
    post_events(
        &router,
        &admin_key,
        &deny_session,
        json!({
            "type": "user.tool_confirmation",
            "tool_use_id": deny_id,
            "result": "deny",
            "deny_message": "no web access"
        }),
    )
    .await;
    assert!(
        deny_runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("run")
    );
    let deny_listing = all_events(&router, &admin_key, &deny_session).await;
    let denied = deny_listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("denied result");
    assert_eq!(denied["is_error"], true, "{denied}");
    assert_eq!(denied["content"][0]["text"], "no web access");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Disabled web_search is denied without invoking any backend.
    let disabled_agent = create_agent_with_tools(
        &router,
        &admin_key,
        json!([{
            "type": "agent_toolset_20260401",
            "configs": [{"name": "web_search", "enabled": false}]
        }]),
    )
    .await;
    let disabled_session = create_session(&router, &admin_key, &disabled_agent, &env_id).await;
    let disabled_route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &disabled_session,
        vec![
            ScriptedReply::Tool {
                name: "web_search".to_owned(),
                input: json!({"query": "blocked"}),
            },
            ScriptedReply::Text("disabled handled".to_owned()),
        ],
        None,
    );
    let disabled_runtime = runtime_with_web(
        &store,
        &disabled_route,
        "owner-disabled",
        web_runtime(web_config(Some(format!("http://{addr}/search")), None)),
    );
    assert!(
        disabled_runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("run")
    );
    let disabled_listing = all_events(&router, &admin_key, &disabled_session).await;
    let disabled_result = disabled_listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("disabled result");
    assert_eq!(disabled_result["is_error"], true);
    assert!(
        disabled_result["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("not enabled"))
    );
    assert!(disabled_listing.iter().any(|event| {
        event["type"] == "agent.message" && event["content"][0]["text"] == "disabled handled"
    }));
    server_task.abort();
}

#[tokio::test]
async fn web_call_lease_loss_recovers_as_unknown_outcome() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let (addr, started, server_task) = spawn_hanging_fetch_server().await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Tool {
                name: "web_fetch".to_owned(),
                input: json!({"url": format!("http://{addr}/hang")}),
            },
            ScriptedReply::Text("recovered".to_owned()),
        ],
        None,
    );
    let first_runtime = HarnessRuntime::new(
        store.clone(),
        Arc::new(super::ScriptedResolver(route.clone())),
        "owner-loss".to_owned(),
        2,
        3,
        10,
    )
    .with_web(web_runtime(web_config(None, None)));
    let workspace = workspace_id.clone();
    let run_task = tokio::spawn(async move { first_runtime.run_once(Some(&workspace)).await });
    tokio::time::timeout(Duration::from_secs(5), started)
        .await
        .expect("server should receive fetch request")
        .expect("started signal");
    sqlx::query(
        "UPDATE harness_runs SET lease_expires_at = now() - interval '1 second' \
         WHERE workspace_id = $1 AND lease_owner = 'owner-loss'",
    )
    .bind(&workspace_id)
    .execute(store.pool())
    .await
    .expect("expire lease");
    let outcome = tokio::time::timeout(Duration::from_secs(5), run_task)
        .await
        .expect("run should end after lease loss")
        .expect("join");
    assert!(outcome.expect("run result"));

    let listing = all_events(&router, &admin_key, &session_id).await;
    assert!(
        !listing
            .iter()
            .any(|event| event["type"] == "agent.tool_result"),
        "lost lease must not commit a web result: {listing:?}"
    );
    assert_eq!(
        tool_call_family(&store, &workspace_id, &session_id).await,
        vec![("web".to_owned(), "dispatched".to_owned(), None)]
    );

    let recovery_route = route.clone();
    let recovery_runtime = runtime_with_web(
        &store,
        &recovery_route,
        "owner-recover",
        web_runtime(web_config(None, None)),
    );
    assert!(
        recovery_runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("recover")
    );
    let listing = all_events(&router, &admin_key, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("recovered result");
    assert_eq!(result["is_error"], true, "{result}");
    assert!(
        result["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("Tool outcome unknown"))
    );
    assert!(listing.iter().any(|event| {
        event["type"] == "agent.message" && event["content"][0]["text"] == "recovered"
    }));
    assert_eq!(
        tool_call_family(&store, &workspace_id, &session_id).await,
        vec![("web".to_owned(), "completed".to_owned(), None)]
    );
    server_task.abort();
}

#[tokio::test]
async fn web_tool_interrupt_marks_open_call_interrupted() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let (addr, started, server_task) = spawn_hanging_fetch_server().await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::Tool {
            name: "web_fetch".to_owned(),
            input: json!({"url": format!("http://{addr}/hang")}),
        }],
        None,
    );
    let runtime = runtime_with_web(
        &store,
        &route,
        "owner-interrupt",
        web_runtime(web_config(None, None)),
    );
    let workspace = workspace_id.clone();
    let run_task = tokio::spawn(async move { runtime.run_once(Some(&workspace)).await });
    tokio::time::timeout(Duration::from_secs(5), started)
        .await
        .expect("server should receive fetch request")
        .expect("started signal");
    post_events(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.interrupt"}),
    )
    .await;
    let outcome = tokio::time::timeout(Duration::from_secs(5), run_task)
        .await
        .expect("run should stop after interrupt")
        .expect("join");
    assert!(outcome.expect("run result"));
    let listing = all_events(&router, &admin_key, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("interrupted result");
    assert_eq!(result["is_error"], true, "{result}");
    assert!(
        result["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("interrupted"))
    );
    assert_eq!(
        listing
            .iter()
            .rev()
            .find(|event| event["type"] == "session.status_idle")
            .expect("idle")["stop_reason"]["type"],
        "end_turn"
    );
    server_task.abort();
}
