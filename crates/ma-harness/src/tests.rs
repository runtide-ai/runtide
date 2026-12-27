// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};

use crate::context::AttemptState;
use crate::events;
use crate::model::{
    AssistantContentPart, AssistantMessage, FinishDetails, FinishEvent, FinishReason, Message,
    ModelEventStream, ModelStreamEvent, ModelUsage, ReasoningPart, TextDeltaEvent, TextEndEvent,
    TextStartEvent, ToolEntry,
};
use crate::policy::{EvaluatedPermission, ToolCatalog};
use crate::provider::{
    CacheBreakpoints, ModelProviderRoute, ModelRequest, ProviderFailure, extract_model_output,
};
use crate::retry::{
    ErrorClass, ProviderErrorKind, classify_failure, official_error_type, retry_delay,
    retry_delay_with_entropy,
};
use crate::{HarnessError, StoredEvent};

use self::context_helpers::{derive_model_context, derive_model_context_with_mcp};

mod budget;
mod cache;
mod collisions;
mod compaction;
mod compaction_anchor;
mod compaction_driver;
mod compaction_guard;
mod content;
mod context_compaction;
mod context_helpers;
#[cfg(feature = "local-runner")]
mod local_runner;
#[cfg(feature = "local-runner")]
mod local_runner_host;
mod loop_guard;
#[cfg(feature = "mcp")]
mod mcp;
#[cfg(feature = "mcp")]
mod mcp_classification;
#[cfg(feature = "mcp")]
mod mcp_discovery;
mod mcp_exposure;
mod mcp_meta;
mod multiagent;
#[cfg(feature = "local-runner")]
mod native_failures;
#[cfg(feature = "local-runner")]
mod native_retry;
#[cfg(feature = "local-runner")]
mod native_streaming;
#[cfg(feature = "mcp")]
mod outbound;
mod outcome;
mod policy_effective;
mod skills;
mod support;
mod thinking;
mod truncation;
mod web;

fn event(seq: i64, id: &str, event_type: &str, data: Value) -> StoredEvent {
    StoredEvent {
        seq,
        id: id.to_owned(),
        thread_id: None,
        event_type: event_type.to_owned(),
        data,
    }
}

#[test]
fn event_builders_emit_canonical_fields() {
    let ts = "2026-01-02T03:04:05.678Z";
    let idle = events::status_idle(events::stop_reason("end_turn"), ts);
    assert_eq!(idle.event_type, "session.status_idle");
    assert_eq!(idle.payload["type"], "session.status_idle");
    assert_eq!(idle.payload["processed_at"], ts);
    assert_eq!(idle.payload["stop_reason"], json!({"type": "end_turn"}));

    let error = events::session_error("model_rate_limited_error", "slow down", "retrying", ts);
    assert_eq!(error.payload["type"], "session.error");
    assert_eq!(
        error.payload["error"]["retry_status"],
        json!({"type": "retrying"})
    );

    let tool = events::agent_tool_use("bash", &json!({"command": "echo hi"}), Some("ask"), ts);
    assert_eq!(tool.payload["evaluated_permission"], "ask");
    let result = events::agent_tool_result("tool_1", "failed", true, ts);
    assert_eq!(result.payload["is_error"], true);
    assert_eq!(result.payload["tool_use_id"], "tool_1");
    assert_eq!(result.payload["content"][0]["text"], "failed");

    let end = events::model_request_end("req_1", false, &json!({"input_tokens": 1}), ts);
    assert_eq!(end.payload["is_error"], false);
    assert_eq!(end.payload["model_request_start_id"], "req_1");
    assert_eq!(end.payload["model_usage"]["input_tokens"], 1);
}

#[test]
fn policy_evaluates_toolset_defaults_overrides_and_custom_tools() {
    let snapshot = json!({
        "tools": [
            {
                "type": "agent_toolset_20260401",
                "default_config": {
                    "enabled": true,
                    "permission_policy": {"type": "always_allow"}
                },
                "configs": [
                    {"name": "bash", "permission_policy": {"type": "always_ask"}},
                    {"name": "read", "enabled": false}
                ]
            },
            {
                "type": "custom",
                "name": "lookup",
                "description": "lookup",
                "input_schema": {"type": "object"}
            }
        ]
    });
    let catalog = ToolCatalog::from_snapshot(&snapshot);
    assert_eq!(catalog.permission("bash"), EvaluatedPermission::Ask);
    assert_eq!(catalog.permission("write"), EvaluatedPermission::Allow);
    assert_eq!(catalog.permission("read"), EvaluatedPermission::Deny);
    assert_eq!(catalog.permission("not_a_tool"), EvaluatedPermission::Deny);
    assert!(catalog.is_custom("lookup"));
    assert!(!catalog.is_custom("bash"));
    assert!(catalog.tools.iter().any(|tool| tool.name() == "lookup"));
    assert!(!catalog.tools.iter().any(|tool| tool.name() == "read"));

    let defaults_off = json!({
        "tools": [{
            "type": "agent_toolset_20260401",
            "default_config": {"enabled": false, "permission_policy": {"type": "always_allow"}},
            "configs": [{"name": "bash", "enabled": true, "permission_policy": {"type": "always_ask"}}]
        }]
    });
    let catalog = ToolCatalog::from_snapshot(&defaults_off);
    assert_eq!(catalog.permission("bash"), EvaluatedPermission::Ask);
    assert_eq!(catalog.permission("read"), EvaluatedPermission::Deny);
    assert!(catalog.tools.iter().any(|tool| tool.name() == "bash"));
    assert!(!catalog.tools.iter().any(|tool| tool.name() == "read"));
}

#[test]
fn context_derivation_orders_tool_batch_results_and_steering() {
    let events = vec![
        event(
            1,
            "u1",
            "user.message",
            json!({"type": "user.message", "content": [{"type": "text", "text": "hello"}]}),
        ),
        event(
            2,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            3,
            "m1",
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": "calling"}]}),
        ),
        event(
            4,
            "t1",
            "agent.tool_use",
            json!({"type": "agent.tool_use", "name": "bash", "input": {"command": "echo hi"}}),
        ),
        event(
            5,
            "e1",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s1", "is_error": false}),
        ),
        event(
            6,
            "u2",
            "user.message",
            json!({"type": "user.message", "content": [{"type": "text", "text": "steer"}]}),
        ),
        event(
            7,
            "r1",
            "agent.tool_result",
            json!({"type": "agent.tool_result", "tool_use_id": "t1", "content": [{"type": "text", "text": "ok"}], "is_error": false}),
        ),
    ];
    let snapshot = json!({"system": "be helpful", "tools": [{"type": "agent_toolset_20260401"}]});
    let context = derive_model_context(
        &events,
        &snapshot,
        "thread_1",
        &HashMap::new(),
        "mock",
        "model",
    )
    .expect("context");
    assert_eq!(context.system, "be helpful");
    assert_eq!(context.messages.len(), 4);
    assert!(matches!(context.messages[0], Message::User(_)));
    assert!(matches!(context.messages[1], Message::Assistant(_)));
    assert!(matches!(context.messages[2], Message::Tool(_)));
    assert!(matches!(context.messages[3], Message::User(_)));
    let Message::Assistant(assistant) = &context.messages[1] else {
        panic!("expected assistant");
    };
    assert!(matches!(
        &assistant.content[0],
        AssistantContentPart::Text(text) if text.text == "calling"
    ));
    assert!(matches!(
        &assistant.content[1],
        AssistantContentPart::ToolCall(call) if call.id == "t1" && call.name == "bash"
    ));
    let Message::Tool(tool) = &context.messages[2] else {
        panic!("expected tool");
    };
    assert_eq!(tool.content[0].id, "t1");
    assert_eq!(tool.content[0].name, "bash");
    let steering = serde_json::to_value(&context.messages[3]).expect("steering json");
    assert_eq!(steering["content"][0]["text"], "steer");
}

#[test]
fn context_derivation_replays_reasoning_only_for_matching_route() {
    let events = vec![
        event(
            1,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            2,
            "m1",
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": "answer"}]}),
        ),
        event(
            3,
            "e1",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s1", "is_error": false}),
        ),
    ];
    let message = AssistantMessage::new(vec![AssistantContentPart::Reasoning(ReasoningPart::new(
        "hidden",
    ))]);
    let mut attempts = HashMap::new();
    attempts.insert(
        "s1".to_owned(),
        AttemptState {
            provider_id: "mock".to_owned(),
            wire_model: "model".to_owned(),
            message: Some(message),
            manifest: None,
        },
    );
    let snapshot = json!({"system": "", "tools": []});
    let context = derive_model_context(&events, &snapshot, "thread_1", &attempts, "mock", "model")
        .expect("context");
    let value = serde_json::to_value(&context.messages[0]).expect("message");
    assert_eq!(value["content"][0]["type"], "reasoning");
    assert_eq!(value["content"][0]["text"], "hidden");
    let other = derive_model_context(&events, &snapshot, "thread_1", &attempts, "other", "model")
        .expect("context");
    let other_value = serde_json::to_value(&other.messages[0]).expect("message");
    assert_eq!(other_value["content"].as_array().expect("content").len(), 1);
    assert_eq!(other_value["content"][0]["type"], "text");
}

#[test]
fn context_derivation_rejects_missing_tool_result() {
    let events = vec![
        event(
            1,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            2,
            "t1",
            "agent.tool_use",
            json!({"type": "agent.tool_use", "name": "bash", "input": {}}),
        ),
        event(
            3,
            "e1",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s1", "is_error": false}),
        ),
    ];
    let error = derive_model_context(
        &events,
        &json!({"system": "", "tools": []}),
        "thread_1",
        &HashMap::new(),
        "mock",
        "model",
    )
    .expect_err("missing result");
    assert!(matches!(error, HarnessError::MissingToolResult(id) if id == "t1"));
}

#[test]
fn interrupted_span_projects_no_partial_assistant_message() {
    let events = vec![
        event(
            1,
            "u1",
            "user.message",
            json!({"type": "user.message", "content": [{"type": "text", "text": "hello"}]}),
        ),
        event(
            2,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            3,
            "e1",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s1", "is_error": true}),
        ),
        event(
            4,
            "idle",
            "session.status_idle",
            json!({"type": "session.status_idle", "stop_reason": {"type": "end_turn"}}),
        ),
        event(
            5,
            "u2",
            "user.message",
            json!({"type": "user.message", "content": [{"type": "text", "text": "next question"}]}),
        ),
    ];
    let mut attempts = HashMap::new();
    attempts.insert(
        "s1".to_owned(),
        AttemptState {
            provider_id: "mock".to_owned(),
            wire_model: "model".to_owned(),
            message: None,
            manifest: None,
        },
    );
    let snapshot = json!({"system": "be helpful", "tools": []});
    let context = derive_model_context(&events, &snapshot, "thread_1", &attempts, "mock", "model")
        .expect("context");
    assert_eq!(
        context.messages.len(),
        2,
        "the aborted span contributes no message"
    );
    assert!(
        context
            .messages
            .iter()
            .all(|message| matches!(message, Message::User(_))),
        "an interrupted attempt must not synthesize a partial assistant turn: {:?}",
        context.messages
    );
    let next_turn = serde_json::to_value(&context.messages[1]).expect("next turn json");
    assert_eq!(next_turn["content"][0]["text"], "next question");
}

#[test]
fn retry_classification_and_backoff_are_bounded() {
    let rate_limit = ProviderFailure {
        message: "slow down".to_owned(),
        retryable: true,
        retry_after: Some(Duration::from_secs(10)),
        error_type: official_error_type(ProviderErrorKind::RateLimit).to_owned(),
        context_overflow: false,
    };
    assert!(matches!(
        classify_failure(&rate_limit),
        ErrorClass::Retryable {
            retry_after: Some(_)
        }
    ));
    assert_eq!(
        official_error_type(ProviderErrorKind::RateLimit),
        "model_rate_limited_error"
    );
    assert_eq!(
        official_error_type(ProviderErrorKind::QuotaExceeded),
        "billing_error"
    );
    let assert_jittered = |actual: Duration, base: Duration| {
        assert!(
            actual >= base && actual <= base + base / 4,
            "{actual:?} must stay within +25% of {base:?}"
        );
    };
    assert_jittered(
        retry_delay(1, Some(Duration::from_secs(10))),
        Duration::from_secs(10),
    );
    assert_eq!(
        retry_delay(1, Some(Duration::from_secs(90))),
        Duration::from_secs(30),
        "jitter never exceeds the Retry-After cap"
    );
    assert_jittered(retry_delay(1, None), Duration::from_millis(250));
    assert_jittered(retry_delay(2, None), Duration::from_millis(500));
    assert_eq!(
        retry_delay(10, None),
        Duration::from_secs(2),
        "jitter never exceeds the exponential backoff cap"
    );
    assert_eq!(
        retry_delay_with_entropy(1, None, 0),
        Duration::from_millis(250),
        "injected zero entropy yields the base delay"
    );
    assert_eq!(
        retry_delay_with_entropy(1, Some(Duration::from_secs(30)), u64::MAX),
        Duration::from_secs(30),
        "a capped base delay leaves no jitter headroom"
    );
    let upper = retry_delay_with_entropy(1, None, u64::MAX);
    assert!(upper >= Duration::from_millis(250) && upper <= Duration::from_micros(312_500));

    let auth = ProviderFailure {
        message: "bad key".to_owned(),
        retryable: false,
        retry_after: None,
        error_type: official_error_type(ProviderErrorKind::Authentication).to_owned(),
        context_overflow: false,
    };
    assert_eq!(classify_failure(&auth), ErrorClass::Terminal);
    assert_eq!(
        official_error_type(ProviderErrorKind::Authentication),
        "model_request_failed_error"
    );
}

struct InMemoryProvider;

#[async_trait]
impl ModelProviderRoute for InMemoryProvider {
    fn provider_id(&self) -> &str {
        "memory"
    }

    fn route(&self) -> &str {
        "memory://test"
    }

    fn wire_model(&self) -> &str {
        "memory-model"
    }

    async fn stream(
        &self,
        request: Arc<ModelRequest>,
    ) -> Result<ModelEventStream, ProviderFailure> {
        assert_eq!(request.system, "sys");
        assert_eq!(request.messages.len(), 1);
        let events = vec![
            Ok(ModelStreamEvent::TextStart(TextStartEvent {
                id: "t1".to_owned(),
                native: None,
            })),
            Ok(ModelStreamEvent::TextDelta(TextDeltaEvent {
                id: "t1".to_owned(),
                text: "hello".to_owned(),
                native: None,
            })),
            Ok(ModelStreamEvent::TextEnd(TextEndEvent {
                id: "t1".to_owned(),
                text: None,
                native: None,
            })),
            Ok(ModelStreamEvent::Finish(FinishEvent {
                finish: FinishDetails::new(FinishReason::Stop),
                usage: Some(ModelUsage {
                    input_tokens: Some(2),
                    output_tokens: Some(1),
                    ..Default::default()
                }),
                message: None,
                native: None,
            })),
        ];
        Ok(ModelEventStream::new(stream::iter(events)))
    }
}

#[test]
fn mcp_toolset_registers_composed_names_and_permissions() {
    let snapshot = json!({
        "tools": [{
            "type": "mcp_toolset",
            "mcp_server_name": "docs",
            "default_config": {
                "enabled": true,
                "permission_policy": {"type": "always_ask"}
            },
            "configs": [
                {"name": "search", "permission_policy": {"type": "always_allow"}},
                {"name": "hidden", "enabled": false}
            ]
        }]
    });
    let mut catalog = ToolCatalog::from_snapshot(&snapshot);
    catalog
        .register_mcp_tools(
            "docs",
            &[
                crate::mcp_types::McpDiscoveredTool {
                    name: "search".to_owned(),
                    description: "Search docs".to_owned(),
                    input_schema: json!({"type": "object"}),
                },
                crate::mcp_types::McpDiscoveredTool {
                    name: "navigate".to_owned(),
                    description: "Navigate docs".to_owned(),
                    input_schema: json!({"type": "object"}),
                },
                crate::mcp_types::McpDiscoveredTool {
                    name: "hidden".to_owned(),
                    description: "Hidden".to_owned(),
                    input_schema: json!({"type": "object"}),
                },
            ],
        )
        .expect("register");
    assert_eq!(
        catalog.permission("docs_search"),
        EvaluatedPermission::Allow
    );
    assert_eq!(
        catalog.permission("docs_navigate"),
        EvaluatedPermission::Ask
    );
    assert_eq!(catalog.permission("docs_hidden"), EvaluatedPermission::Deny);
    assert_eq!(
        catalog
            .mcp_binding("docs_search")
            .map(|binding| binding.tool_name.as_str()),
        Some("search")
    );
    assert!(
        catalog
            .tools
            .iter()
            .any(|tool| tool.name() == "docs_search")
    );
}

#[test]
fn mcp_disabled_tool_skips_name_collision() {
    let snapshot = json!({
        "tools": [
            {"type": "custom", "name": "docs_search", "description": "Custom collision"},
            {
                "type": "mcp_toolset",
                "mcp_server_name": "docs",
                "default_config": {"enabled": false},
                "configs": [{"name": "search", "enabled": false}]
            }
        ]
    });
    let mut catalog = ToolCatalog::from_snapshot(&snapshot);
    catalog
        .register_mcp_tools(
            "docs",
            &[crate::mcp_types::McpDiscoveredTool {
                name: "search".to_owned(),
                description: "Search docs".to_owned(),
                input_schema: json!({"type": "object"}),
            }],
        )
        .expect("disabled tool must be skipped before collision checks");
    assert!(catalog.is_custom("docs_search"));
    assert!(catalog.mcp_binding("docs_search").is_none());

    let mut enabled_snapshot = snapshot;
    enabled_snapshot["tools"][1]["configs"][0]["enabled"] = json!(true);
    let mut catalog = ToolCatalog::from_snapshot(&enabled_snapshot);
    let error = catalog
        .register_mcp_tools(
            "docs",
            &[crate::mcp_types::McpDiscoveredTool {
                name: "search".to_owned(),
                description: "Search docs".to_owned(),
                input_schema: json!({"type": "object"}),
            }],
        )
        .expect_err("enabled tool collision must still fail");
    assert!(error.to_string().contains("collision"));
}

#[test]
fn mcp_toolset_activation_ignores_disabled_toolsets() {
    use crate::policy::active_mcp_server_names;

    let servers = json!([
        {"type": "url", "name": "docs", "url": "https://docs.example.com/mcp"},
        {"type": "url", "name": "other", "url": "https://other.example.com/mcp"}
    ]);
    let snapshot = json!({
        "mcp_servers": servers,
        "tools": [
            {
                "type": "mcp_toolset",
                "mcp_server_name": "docs",
                "default_config": {"enabled": false},
                "configs": [{"name": "search", "enabled": false}]
            },
            {
                "type": "mcp_toolset",
                "mcp_server_name": "other",
                "default_config": {"enabled": false},
                "configs": [{"name": "fetch", "enabled": true}]
            }
        ]
    });
    assert_eq!(active_mcp_server_names(&snapshot), vec!["other".to_owned()]);

    let snapshot = json!({
        "mcp_servers": [{"type": "url", "name": "docs", "url": "https://docs.example.com/mcp"}],
        "tools": [{
            "type": "mcp_toolset",
            "mcp_server_name": "docs",
            "default_config": {"enabled": false},
            "configs": []
        }]
    });
    assert!(active_mcp_server_names(&snapshot).is_empty());
}

#[tokio::test]
async fn provider_port_accepts_an_in_memory_test_double() {
    let provider: Arc<dyn ModelProviderRoute> = Arc::new(InMemoryProvider);
    assert_eq!(provider.provider_id(), "memory");
    let request = ModelRequest {
        system: "sys".to_owned(),
        messages: vec![Message::user("hi")],
        tools: Vec::new(),
        max_tokens: None,
        session_id: None,
        cache: CacheBreakpoints::default(),
    };
    let stream = provider.stream(Arc::new(request)).await.expect("stream");
    let response = stream.collect_response().await.expect("response");
    let output = extract_model_output(response.message, response.usage, response.finish);
    assert_eq!(output.texts, vec!["hello".to_owned()]);
    assert!(output.tool_calls.is_empty());
    assert_eq!(output.usage.expect("usage").input_tokens, Some(2));
}

#[test]
fn mcp_events_round_trip_into_model_context() {
    let ts = "2026-01-02T03:04:05.678Z";
    let use_event =
        events::agent_mcp_tool_use("search", "docs", &json!({"q": "x"}), Some("allow"), ts);
    assert_eq!(use_event.payload["mcp_server_name"], "docs");
    assert_eq!(use_event.payload["name"], "search");
    let tool_use_id = use_event.id.clone();
    let result_event = events::agent_mcp_tool_result(
        &tool_use_id,
        &json!([{"type": "text", "text": "found"}]),
        false,
        ts,
    );
    assert_eq!(result_event.payload["mcp_tool_use_id"], tool_use_id);
    assert_eq!(result_event.payload["content"][0]["text"], "found");

    let stored = vec![
        event(
            1,
            "u1",
            "user.message",
            json!({"type": "user.message", "content": [{"type": "text", "text": "hello"}]}),
        ),
        event(
            2,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            3,
            &tool_use_id,
            "agent.mcp_tool_use",
            use_event.payload.clone(),
        ),
        event(
            4,
            "end_1",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s1"}),
        ),
        event(
            5,
            "r1",
            "agent.mcp_tool_result",
            result_event.payload.clone(),
        ),
    ];
    let snapshot = json!({
        "tools": [{
            "type": "mcp_toolset",
            "mcp_server_name": "docs",
            "default_config": {"enabled": true, "permission_policy": {"type": "always_allow"}},
            "configs": []
        }]
    });
    let mut discovered = std::collections::BTreeMap::new();
    discovered.insert(
        "docs".to_owned(),
        vec![crate::mcp_types::McpDiscoveredTool {
            name: "search".to_owned(),
            description: "Search".to_owned(),
            input_schema: json!({"type": "object"}),
        }],
    );
    let context = derive_model_context_with_mcp(
        &stored,
        &snapshot,
        "thread",
        &HashMap::new(),
        "provider",
        "model",
        &discovered,
    )
    .expect("context");
    assert_eq!(
        context.tools.permission("docs_search"),
        EvaluatedPermission::Allow
    );
    assert_eq!(context.messages.len(), 3);
    assert!(
        !context
            .messages
            .iter()
            .any(|message| format!("{message:?}").contains("missing"))
    );
}

#[test]
fn builtin_bash_schema_describes_persistent_shell_and_restart() {
    let snapshot = json!({"tools": [{"type": "agent_toolset_20260401"}]});
    let catalog = ToolCatalog::from_snapshot(&snapshot);
    let bash = catalog
        .tools
        .iter()
        .find(|entry| entry.name() == "bash")
        .expect("bash definition");
    let ToolEntry::Tool(definition) = bash;
    assert!(definition.description.contains("persistent shell"));
    assert_eq!(
        definition.input_schema["properties"]["restart"]["type"],
        "boolean"
    );
    assert!(definition.input_schema["properties"]["command"]["type"] == "string");
    assert!(definition.input_schema.get("required").is_none());
}

#[test]
fn mcp_error_event_carries_server_name() {
    let draft = events::session_mcp_error(
        "mcp_authentication_failed_error",
        "auth failed",
        "terminal",
        "docs",
        "2026-01-02T03:04:05.678Z",
    );
    assert_eq!(draft.payload["error"]["mcp_server_name"], "docs");
    assert_eq!(
        draft.payload["error"]["type"],
        "mcp_authentication_failed_error"
    );
}

mod event_builders;
