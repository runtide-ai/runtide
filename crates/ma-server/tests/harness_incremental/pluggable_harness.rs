// SPDX-License-Identifier: Apache-2.0

//! Integration tests for ADR 0036 pluggable `HarnessDriver` admission,
//! control-plane authoritative `ToolCatalog` gating, RBAC/isolation, atomic
//! concurrent binding, and execution-time fail-closed rejection.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use ma_api::ids::{IdPrefix, new_id};
use ma_harness::driver::{
    AttemptStartOutcome, DriverAttemptRef, DriverAttemptStart, DriverError, DriverStepInput,
    DriverStepOutcome, DriverStepOutput, HarnessCapabilities, HarnessDescriptor, HarnessDriver,
    HarnessHost, HarnessLane,
};
use ma_harness::model::{
    AssistantContentPart, AssistantMessage, FinishDetails, FinishReason, ModelUsage as Usage,
    TextPart, ToolCallPart,
};
use ma_harness::provider::{ModelOutput, extract_model_output};
use ma_harness::registry::HarnessRegistry;
use ma_server::harness::HarnessRuntime;
use serde_json::json;

use super::common::{self, Auth, SetupOptions};
use super::{
    ScriptedResolver, ScriptedRoute, create_agent, create_environment, create_session, events, send,
};

fn attempt_start(
    provider_id: &str,
    wire_model: &str,
    message_count: usize,
    tool_count: usize,
) -> DriverAttemptStart {
    DriverAttemptStart {
        provider_id: provider_id.to_owned(),
        wire_model: wire_model.to_owned(),
        system_prompt: String::new(),
        message_count,
        tool_count,
        tools_sha256: ma_harness::manifest::tools_sha256(&[]),
    }
}

fn completed_step(attempt: DriverAttemptRef, output: ModelOutput) -> DriverStepOutcome {
    DriverStepOutcome::Completed(Box::new(DriverStepOutput {
        attempt,
        output,
        thinking_event_id: None,
        thinking_blocks: Vec::new(),
        message_event_id: None,
        invalid_tool_inputs: HashMap::new(),
    }))
}

struct EchoPluggableDriver {
    allow_confirmation: bool,
}

#[async_trait::async_trait]
impl HarnessDriver for EchoPluggableDriver {
    fn descriptor(&self) -> HarnessDescriptor {
        HarnessDescriptor {
            id: "echo".to_owned(),
            version: 1,
            lane: HarnessLane::ServerLoop,
            description: "Synthetic pluggable driver for integration tests".to_owned(),
            capabilities: HarnessCapabilities {
                tool_confirmation: self.allow_confirmation,
                subagents: false,
                ..HarnessCapabilities::native_v1()
            },
        }
    }

    fn id(&self) -> &str {
        "echo"
    }

    fn version(&self) -> i32 {
        1
    }

    async fn execute_step(
        &self,
        host: &dyn HarnessHost,
        input: &DriverStepInput,
    ) -> Result<DriverStepOutcome, DriverError> {
        let start = attempt_start("echo", "echo-v1", input.events.len(), 0);
        let attempt = match host.begin_attempt(start).await? {
            AttemptStartOutcome::Started(attempt) => attempt,
            AttemptStartOutcome::Interrupted => {
                return Ok(DriverStepOutcome::InterruptedBeforeAttempt);
            }
        };
        let message = AssistantMessage::new(vec![AssistantContentPart::Text(TextPart::new(
            "hello from echo@1",
        ))]);
        let output = extract_model_output(
            message,
            Some(Usage {
                input_tokens: Some(4),
                output_tokens: Some(3),
                ..Default::default()
            }),
            FinishDetails::new(FinishReason::Stop),
        );
        Ok(completed_step(attempt, output))
    }
}

struct ToolCallingDriver;

#[async_trait::async_trait]
impl HarnessDriver for ToolCallingDriver {
    fn descriptor(&self) -> HarnessDescriptor {
        HarnessDescriptor {
            id: "tool-driver".to_owned(),
            version: 1,
            lane: HarnessLane::ServerLoop,
            description: "Driver emitting built-in tool calls without owning ToolCatalog"
                .to_owned(),
            capabilities: HarnessCapabilities::native_v1(),
        }
    }

    fn id(&self) -> &str {
        "tool-driver"
    }

    fn version(&self) -> i32 {
        1
    }

    async fn execute_step(
        &self,
        host: &dyn HarnessHost,
        input: &DriverStepInput,
    ) -> Result<DriverStepOutcome, DriverError> {
        let start = attempt_start("tool-driver", "tool-v1", input.events.len(), 2);
        let attempt = match host.begin_attempt(start).await? {
            AttemptStartOutcome::Started(attempt) => attempt,
            AttemptStartOutcome::Interrupted => {
                return Ok(DriverStepOutcome::InterruptedBeforeAttempt);
            }
        };
        let message = AssistantMessage::new(vec![
            AssistantContentPart::ToolCall(ToolCallPart::new(
                "call_bash",
                "bash",
                json!({"command": "echo hi"}),
            )),
            AssistantContentPart::ToolCall(ToolCallPart::new(
                "call_write",
                "write",
                json!({"path": "x.txt", "content": "nope"}),
            )),
        ]);
        let output = extract_model_output(
            message,
            Some(Usage {
                input_tokens: Some(5),
                output_tokens: Some(5),
                ..Default::default()
            }),
            FinishDetails::new(FinishReason::ToolCalls),
        );
        Ok(completed_step(attempt, output))
    }
}

struct StallingDriver;

#[async_trait::async_trait]
impl HarnessDriver for StallingDriver {
    fn descriptor(&self) -> HarnessDescriptor {
        HarnessDescriptor {
            id: "stalling".to_owned(),
            version: 1,
            lane: HarnessLane::ServerLoop,
            description: "Driver that never finishes a step".to_owned(),
            capabilities: HarnessCapabilities::native_v1(),
        }
    }

    fn id(&self) -> &str {
        "stalling"
    }

    fn version(&self) -> i32 {
        1
    }

    async fn execute_step(
        &self,
        _host: &dyn HarnessHost,
        _input: &DriverStepInput,
    ) -> Result<DriverStepOutcome, DriverError> {
        std::future::pending::<()>().await;
        Ok(DriverStepOutcome::InterruptedBeforeAttempt)
    }
}

#[tokio::test]
async fn pluggable_harness_driver_admin_binding_and_capability_admission() {
    let ctx = common::TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let mut registry = HarnessRegistry::new();
    registry
        .register(Arc::new(EchoPluggableDriver {
            allow_confirmation: false,
        }))
        .expect("register echo driver");
    let registry = Arc::new(registry);
    let mut state = ctx.state();
    state.harnesses = Arc::clone(&registry);
    let router = ma_server::build_router(state);
    let admin_key = ctx.admin_key.clone();
    let workspace_id = ctx.workspace_id.clone();

    // 1. Admin lists registered harnesses including echo@1.
    let (status, listed) = send(
        &router,
        "GET",
        "/v1/runtide/admin/harnesses",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let ids: Vec<&str> = listed["data"]
        .as_array()
        .expect("data")
        .iter()
        .filter_map(|item| item["id"].as_str())
        .collect();
    assert!(ids.contains(&"native") && ids.contains(&"echo"), "{listed}");

    // 2. Fail-closed capability admission: an agent requiring `always_ask` cannot bind echo@1.
    let (status, ask_agent) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "name": "ask-agent",
            "model": "claude-sonnet-4-6",
            "tools": [{
                "type": "agent_toolset_20260401",
                "default_config": {"permission_policy": {"type": "always_ask"}}
            }]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ask_agent}");
    let ask_agent_id = ask_agent["id"].as_str().expect("ask agent id");
    let (status, rejected) = send(
        &router,
        "PUT",
        &format!("/v1/runtide/admin/agents/{ask_agent_id}/harness"),
        Auth::ApiKey(&admin_key),
        Some(json!({"harness_id": "echo", "harness_version": 1})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");

    // 3. Set workspace default harness to echo@1; incompatible `POST /v1/agents` fails closed.
    let (status, ws_harness) = send(
        &router,
        "PUT",
        "/v1/runtide/admin/workspaces/harness",
        Auth::ApiKey(&admin_key),
        Some(json!({"harness_id": "echo", "harness_version": 1})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ws_harness}");
    assert_eq!(ws_harness["harness_id"], "echo");

    let (status, rejected_create) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "name": "incompatible-inherited",
            "model": "claude-sonnet-4-6",
            "tools": [{
                "type": "agent_toolset_20260401",
                "configs": [{"name": "bash", "permission_policy": {"type": "always_ask"}}]
            }]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected_create}");

    // 4. Compatible new agent inherits echo@1; incompatible update is rejected, valid update keeps echo@1.
    let agent_id = create_agent(&router, &admin_key).await;
    let (status, rejected_update) = send(
        &router,
        "POST",
        &format!("/v1/agents/{agent_id}"),
        Auth::ApiKey(&admin_key),
        Some(json!({
            "version": 1,
            "tools": [{
                "type": "agent_toolset_20260401",
                "configs": [{"name": "bash", "permission_policy": {"type": "always_ask"}}]
            }]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected_update}");

    let (status, updated_agent) = send(
        &router,
        "POST",
        &format!("/v1/agents/{agent_id}"),
        Auth::ApiKey(&admin_key),
        Some(json!({"version": 1, "description": "preserve harness"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated_agent}");
    let (status, binding) = send(
        &router,
        "GET",
        &format!("/v1/runtide/admin/agents/{agent_id}/harness"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{binding}");
    assert_eq!(binding["harness_id"], "echo");
    assert_eq!(binding["agent_version"], 2);

    // 5. Session pins echo@1 and HarnessRuntime dispatches to EchoPluggableDriver end-to-end.
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = ScriptedRoute::new(&ctx.store, &workspace_id, &session_id, vec![], None);
    let runtime = HarnessRuntime::new(
        ctx.store.clone(),
        Arc::new(ScriptedResolver(route)),
        "pluggable-owner".to_owned(),
        30,
        3,
        10,
    )
    .with_registry(registry);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    assert!(
        listing.iter().any(|event| event["type"] == "agent.message"
            && event["content"][0]["text"] == "hello from echo@1"),
        "{listing:?}"
    );
}

#[tokio::test]
async fn pluggable_harness_admin_routes_enforce_rbac_and_workspace_isolation() {
    let ctx = common::TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let router = ma_server::build_router(ctx.state());
    let admin_key = ctx.admin_key.clone();
    let agent_id = create_agent(&router, &admin_key).await;

    // Issue a non-admin (developer) API key in the same workspace.
    let (status, dev_key_body) = send(
        &router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(&admin_key),
        Some(json!({"name": "dev-key", "scopes": ["workspace_read", "workspace_write"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{dev_key_body}");
    let dev_key = dev_key_body["key"].as_str().expect("dev key");

    for (method, path, body) in [
        ("GET", "/v1/runtide/admin/harnesses".to_owned(), None),
        (
            "GET",
            "/v1/runtide/admin/workspaces/harness".to_owned(),
            None,
        ),
        (
            "PUT",
            "/v1/runtide/admin/workspaces/harness".to_owned(),
            Some(json!({"harness_id": "native", "harness_version": 1})),
        ),
        (
            "GET",
            format!("/v1/runtide/admin/agents/{agent_id}/harness"),
            None,
        ),
        (
            "PUT",
            format!("/v1/runtide/admin/agents/{agent_id}/harness"),
            Some(json!({"harness_id": "native", "harness_version": 1})),
        ),
    ] {
        let (status, denied) = send(&router, method, &path, Auth::ApiKey(dev_key), body, &[]).await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "{method} {path} must reject non-admin: {denied}"
        );
    }

    // Cross-workspace admin receives 404 for another workspace's agent harness routes.
    let (_other_ws, other_key) = ctx
        .store
        .bootstrap_workspace(
            &new_id(IdPrefix::Workspace),
            &new_id(IdPrefix::ApiKey),
            "other-harness-ws",
            true,
        )
        .await
        .expect("other workspace");
    let other_admin = other_key.key;
    for (method, body) in [
        ("GET", None),
        (
            "PUT",
            Some(json!({"harness_id": "native", "harness_version": 1})),
        ),
    ] {
        let (status, not_found) = send(
            &router,
            method,
            &format!("/v1/runtide/admin/agents/{agent_id}/harness"),
            Auth::ApiKey(&other_admin),
            body,
            &[],
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "cross-workspace {method} must return 404: {not_found}"
        );
    }
}

#[tokio::test]
async fn pluggable_harness_control_plane_enforces_authoritative_tool_policy_and_timeout() {
    let ctx = common::TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let mut registry = HarnessRegistry::new();
    registry
        .register(Arc::new(ToolCallingDriver))
        .expect("register tool-driver");
    registry
        .register(Arc::new(StallingDriver))
        .expect("register stalling");
    let registry = Arc::new(registry);
    let mut state = ctx.state();
    state.harnesses = Arc::clone(&registry);
    let router = ma_server::build_router(state);
    let admin_key = ctx.admin_key.clone();
    let workspace_id = ctx.workspace_id.clone();

    // Create an agent where `bash` requires `always_ask` and `write` is disabled.
    let (status, agent) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "name": "policy-agent",
            "model": "claude-sonnet-4-6",
            "tools": [{
                "type": "agent_toolset_20260401",
                "configs": [
                    {"name": "bash", "permission_policy": {"type": "always_ask"}},
                    {"name": "write", "enabled": false}
                ]
            }]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = agent["id"].as_str().expect("agent id");
    let (status, bound) = send(
        &router,
        "PUT",
        &format!("/v1/runtide/admin/agents/{agent_id}/harness"),
        Auth::ApiKey(&admin_key),
        Some(json!({"harness_id": "tool-driver", "harness_version": 1})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{bound}");

    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, agent_id, &env_id).await;
    let route = ScriptedRoute::new(&ctx.store, &workspace_id, &session_id, vec![], None);
    let runtime = HarnessRuntime::new(
        ctx.store.clone(),
        Arc::new(ScriptedResolver(route)),
        "policy-owner".to_owned(),
        30,
        1,
        5,
    )
    .with_registry(Arc::clone(&registry));
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let listing = events(&router, &admin_key, &session_id).await;
    let bash_use = listing
        .iter()
        .find(|ev| ev["type"] == "agent.tool_use" && ev["name"] == "bash")
        .expect("bash tool_use");
    assert_eq!(bash_use["evaluated_permission"], "ask", "{bash_use}");
    let write_use = listing
        .iter()
        .find(|ev| ev["type"] == "agent.tool_use" && ev["name"] == "write")
        .expect("write tool_use");
    assert_eq!(write_use["evaluated_permission"], "deny", "{write_use}");
    let write_result = listing
        .iter()
        .find(|ev| ev["type"] == "agent.tool_result" && ev["tool_use_id"] == write_use["id"])
        .expect("denied write tool_result");
    assert_eq!(write_result["is_error"], true, "{write_result}");
    let idle = listing
        .iter()
        .rfind(|ev| ev["type"] == "session.status_idle")
        .expect("idle requires_action");
    assert_eq!(idle["stop_reason"]["type"], "requires_action", "{idle}");

    // Outer timeout guard terminates a stalling custom driver without hanging the task.
    let stall_agent = create_agent(&router, &admin_key).await;
    let (status, stall_bound) = send(
        &router,
        "PUT",
        &format!("/v1/runtide/admin/agents/{stall_agent}/harness"),
        Auth::ApiKey(&admin_key),
        Some(json!({"harness_id": "stalling", "harness_version": 1})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stall_bound}");
    let stall_session = create_session(&router, &admin_key, &stall_agent, &env_id).await;
    let stall_route = ScriptedRoute::new(&ctx.store, &workspace_id, &stall_session, vec![], None);
    let fast_runtime = HarnessRuntime::new(
        ctx.store.clone(),
        Arc::new(ScriptedResolver(stall_route)),
        "timeout-owner".to_owned(),
        30,
        1,
        1,
    )
    .with_model_timeout(Duration::from_millis(50))
    .with_registry(registry);
    assert!(
        fast_runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("timeout run")
    );
    let stall_events = events(&router, &admin_key, &stall_session).await;
    assert!(
        stall_events.iter().any(|ev| ev["type"] == "session.error"
            && ev["error"]["message"]
                .as_str()
                .is_some_and(|msg| msg.contains("timed out"))),
        "{stall_events:?}"
    );
    assert!(
        stall_events
            .iter()
            .any(|ev| ev["type"] == "session.status_terminated"),
        "{stall_events:?}"
    );
}

#[tokio::test]
async fn pluggable_harness_execution_rejects_multiagent_and_unsupported_capabilities() {
    let ctx = common::TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let mut allow_registry = HarnessRegistry::new();
    allow_registry
        .register(Arc::new(EchoPluggableDriver {
            allow_confirmation: true,
        }))
        .expect("register echo allow");
    let allow_registry = Arc::new(allow_registry);
    let mut state = ctx.state();
    state.harnesses = Arc::clone(&allow_registry);
    let router = ma_server::build_router(state);
    let admin_key = ctx.admin_key.clone();
    let workspace_id = ctx.workspace_id.clone();
    let env_id = create_environment(&router, &admin_key).await;
    // Agent CRUD stores resolved `multiagent` metadata; session creation fails closed for
    // drivers that declare `subagents == false`.
    let (status, multi_agent) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "name": "multi-agent",
            "model": "claude-sonnet-4-6",
            "multiagent": {"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [{"type": "self"}]}, "workflows": {"type": "disabled"}}
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{multi_agent}");
    let multi_id = multi_agent["id"].as_str().expect("multi agent id");
    let (status, bound) = send(
        &router,
        "PUT",
        &format!("/v1/runtide/admin/agents/{multi_id}/harness"),
        Auth::ApiKey(&admin_key),
        Some(json!({"harness_id": "echo", "harness_version": 1})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{bound}");
    let (status, rejected) = send(
        &router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "agent": multi_id,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "run"}]}],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    assert!(
        rejected["error"]["message"]
            .as_str()
            .is_some_and(|msg| msg.contains("multiagent/subagent")),
        "{rejected}"
    );

    // Execution-time capability rejection: session created when echo@1 allowed confirmation,
    // then executed by a runtime whose echo@1 has `tool_confirmation: false`.
    let (status, ask_agent) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "name": "exec-ask-agent",
            "model": "claude-sonnet-4-6",
            "tools": [{
                "type": "agent_toolset_20260401",
                "configs": [{"name": "bash", "permission_policy": {"type": "always_ask"}}]
            }]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ask_agent}");
    let ask_id = ask_agent["id"].as_str().expect("ask id");
    let (status, bound) = send(
        &router,
        "PUT",
        &format!("/v1/runtide/admin/agents/{ask_id}/harness"),
        Auth::ApiKey(&admin_key),
        Some(json!({"harness_id": "echo", "harness_version": 1})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{bound}");
    let ask_session = create_session(&router, &admin_key, ask_id, &env_id).await;

    let mut restricted_registry = HarnessRegistry::new();
    restricted_registry
        .register(Arc::new(EchoPluggableDriver {
            allow_confirmation: false,
        }))
        .expect("register restricted echo");
    let route2 = ScriptedRoute::new(&ctx.store, &workspace_id, &ask_session, vec![], None);
    let restricted_runtime = HarnessRuntime::new(
        ctx.store.clone(),
        Arc::new(ScriptedResolver(route2)),
        "restricted-owner".to_owned(),
        30,
        1,
        5,
    )
    .with_registry(Arc::new(restricted_registry));
    assert!(
        restricted_runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("restricted run")
    );
    let ask_events = events(&router, &admin_key, &ask_session).await;
    assert!(
        ask_events.iter().any(|ev| ev["type"] == "session.error"
            && ev["error"]["message"]
                .as_str()
                .is_some_and(|msg| msg.contains("tool confirmation"))),
        "{ask_events:?}"
    );
    assert!(
        ask_events
            .iter()
            .any(|ev| ev["type"] == "session.status_terminated"),
        "{ask_events:?}"
    );
}

#[tokio::test]
async fn pluggable_harness_concurrent_agent_update_and_harness_binding_is_atomic() {
    let ctx = common::TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let mut registry = HarnessRegistry::new();
    registry
        .register(Arc::new(EchoPluggableDriver {
            allow_confirmation: false,
        }))
        .expect("register echo");
    let mut state = ctx.state();
    state.harnesses = Arc::new(registry);
    let router = ma_server::build_router(state);
    let admin_key = ctx.admin_key.clone();
    let agent_id = create_agent(&router, &admin_key).await;

    let router_a = router.clone();
    let router_b = router.clone();
    let key_a = admin_key.clone();
    let key_b = admin_key.clone();
    let path_update = format!("/v1/agents/{agent_id}");
    let path_bind = format!("/v1/runtide/admin/agents/{agent_id}/harness");

    let ((update_status, update_body), (bind_status, bind_body)) = tokio::join!(
        send(
            &router_a,
            "POST",
            &path_update,
            Auth::ApiKey(&key_a),
            Some(json!({
                "version": 1,
                "tools": [{
                    "type": "agent_toolset_20260401",
                    "configs": [{"name": "bash", "permission_policy": {"type": "always_ask"}}]
                }]
            })),
            &[],
        ),
        send(
            &router_b,
            "PUT",
            &path_bind,
            Auth::ApiKey(&key_b),
            Some(json!({"harness_id": "echo", "harness_version": 1})),
            &[],
        ),
    );

    // At most one of the two conflicting mutations can commit; the second MUST fail closed.
    assert!(
        !(update_status == StatusCode::OK && bind_status == StatusCode::OK),
        "TOCTOU violated: both update ({update_body}) and bind ({bind_body}) succeeded"
    );

    let (status, latest_binding) = send(
        &router,
        "GET",
        &path_bind,
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{latest_binding}");
    let (status, latest_agent) = send(
        &router,
        "GET",
        &path_update,
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{latest_agent}");

    let has_ask = latest_agent["tools"].to_string().contains("\"always_ask\"");
    assert!(
        !(latest_binding["harness_id"] == "echo" && has_ask),
        "latest version must never combine echo@1 with always_ask: binding={latest_binding}, agent={latest_agent}"
    );
}
