// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use ma_harness::model::{AssistantContentPart, AssistantMessage};
use opencode_ai::error::{AiError, AiErrorReason};
use opencode_ai::schema::messages as oc_msg;
use serde_json::json;

use super::{map_ai_error, to_oc_assistant_message};

mod cache_breakpoints;
mod media;
mod model_options;
mod usage;

#[test]
fn persisted_opencode_assistant_message_deserializes_into_harness_model() {
    let mut reasoning_native = opencode_ai::NativeMetadata::new();
    let mut anth = serde_json::Map::new();
    anth.insert(
        "signature".to_owned(),
        serde_json::Value::String("sig_123".to_owned()),
    );
    reasoning_native.insert("anthropic".to_owned(), anth);

    let mut call_native = opencode_ai::NativeMetadata::new();
    let mut call_meta = serde_json::Map::new();
    call_meta.insert(
        "raw_id".to_owned(),
        serde_json::Value::String("toolu_1".to_owned()),
    );
    call_native.insert("anthropic".to_owned(), call_meta);

    let legacy = oc_msg::AssistantMessage::new(vec![
        oc_msg::AssistantContentPart::Reasoning(oc_msg::ReasoningPart {
            text: "step by step".to_owned(),
            encrypted: Some("enc_blob".to_owned()),
            cache: None,
            native: Some(reasoning_native),
        }),
        oc_msg::AssistantContentPart::Text(oc_msg::TextPart::new("final answer")),
        oc_msg::AssistantContentPart::ToolCall(oc_msg::ToolCallPart {
            id: "call_1".to_owned(),
            name: "bash".to_owned(),
            namespace: Some("builtin".to_owned()),
            input: json!({"command": "echo hi"}),
            provider_executed: Some(false),
            cache: None,
            native: Some(call_native),
        }),
    ]);

    let persisted_json = serde_json::to_value(&legacy).expect("serialize legacy assistant message");
    let decoded: AssistantMessage =
        serde_json::from_value(persisted_json).expect("decode into ma_harness::model");

    assert_eq!(decoded.content.len(), 3);
    assert!(matches!(
        &decoded.content[0],
        AssistantContentPart::Reasoning(reasoning)
            if reasoning.text == "step by step"
                && reasoning.encrypted.as_deref() == Some("enc_blob")
                && reasoning.native == Some(json!({"anthropic": {"signature": "sig_123"}}))
    ));
    assert!(matches!(
        &decoded.content[1],
        AssistantContentPart::Text(text) if text.text == "final answer"
    ));
    assert!(matches!(
        &decoded.content[2],
        AssistantContentPart::ToolCall(call)
            if call.id == "call_1"
                && call.name == "bash"
                && call.namespace.as_deref() == Some("builtin")
                && call.input == json!({"command": "echo hi"})
                && call.provider_executed == Some(false)
                && call.native == Some(json!({"anthropic": {"raw_id": "toolu_1"}}))
    ));

    let round_tripped = to_oc_assistant_message(decoded);
    assert_eq!(round_tripped.content.len(), 3);
}

#[test]
fn maps_opencode_errors_into_classified_provider_failures() {
    let rate_limit = map_ai_error(AiError::new(
        AiErrorReason::RateLimit {
            retry_after: Some(Duration::from_secs(7)),
            rate_limit: None,
        },
        "slow down",
    ));
    assert!(rate_limit.retryable);
    assert_eq!(rate_limit.retry_after, Some(Duration::from_secs(7)));
    assert_eq!(rate_limit.error_type, "model_rate_limited_error");
    assert!(!rate_limit.context_overflow);

    let quota = map_ai_error(AiError::new(
        AiErrorReason::QuotaExceeded { retry_after: None },
        "out of credits",
    ));
    assert!(!quota.retryable);
    assert_eq!(quota.error_type, "billing_error");

    let overflow = map_ai_error(AiError::new(
        AiErrorReason::ContextOverflow,
        "prompt too long",
    ));
    assert!(overflow.context_overflow);
    assert!(!overflow.retryable);
    assert_eq!(overflow.error_type, "model_request_failed_error");
}

#[test]
fn converts_all_message_tool_and_usage_shapes() {
    use ma_harness::model::{
        Message, ReasoningPart, SystemMessage, TextPart, ToolCallPart, ToolEntry, ToolMessage,
        ToolResultPart, ToolResultValue, UserContentPart, UserMessage,
    };
    use opencode_ai::{
        CacheHint, FinishDetails as OcFinishDetails, FinishReason as OcFinishReason, Usage,
    };

    let native: opencode_ai::NativeMetadata = std::collections::BTreeMap::from([(
        "anthropic".to_owned(),
        serde_json::Map::from_iter([("signature".to_owned(), json!("sig"))]),
    )]);
    let cache = Some(json!({"type": "ephemeral"}));

    let messages = super::to_oc_messages_with_capabilities(
        vec![
            Message::System(SystemMessage {
                content: "system".to_owned(),
            }),
            Message::User(UserMessage {
                content: vec![UserContentPart::Text(TextPart {
                    text: "user".to_owned(),
                    cache: cache.clone(),
                    native: Some(json!({"anthropic": {"signature": "sig"}})),
                })],
            }),
            Message::Assistant(AssistantMessage {
                content: vec![
                    AssistantContentPart::Text(TextPart {
                        text: "assistant".to_owned(),
                        cache: None,
                        native: None,
                    }),
                    AssistantContentPart::Reasoning(ReasoningPart {
                        text: "reason".to_owned(),
                        encrypted: Some("cipher".to_owned()),
                        cache: cache.clone(),
                        native: Some(json!({"anthropic": {"signature": "sig"}})),
                    }),
                    AssistantContentPart::ToolCall(ToolCallPart {
                        id: "call_1".to_owned(),
                        name: "bash".to_owned(),
                        namespace: Some("builtin".to_owned()),
                        input: json!({"command": "echo hi"}),
                        provider_executed: Some(false),
                        cache,
                        native: None,
                    }),
                    AssistantContentPart::Other,
                ],
                native: Some(json!({"anthropic": {"signature": "sig"}})),
            }),
            Message::Tool(ToolMessage {
                content: vec![
                    ToolResultPart {
                        id: "call_1".to_owned(),
                        name: "bash".to_owned(),
                        value: ToolResultValue::Text {
                            text: "ok".to_owned(),
                        },
                    },
                    ToolResultPart {
                        id: "call_2".to_owned(),
                        name: "bash".to_owned(),
                        value: ToolResultValue::Error {
                            text: "failed".to_owned(),
                        },
                    },
                ],
            }),
        ],
        None,
        super::media::MediaCapabilities::default(),
    );
    assert_eq!(messages.len(), 4);
    let assistant_json = serde_json::to_value(&messages[2]).expect("assistant json");
    assert_eq!(
        assistant_json["content"].as_array().expect("parts").len(),
        3
    );
    assert_eq!(assistant_json["content"][1]["cache"]["type"], "ephemeral");

    let tools = super::to_oc_tools_with_cache(
        vec![ToolEntry::Tool(Box::new(
            ma_harness::model::ToolDefinition {
                name: "bash".to_owned(),
                description: "run".to_owned(),
                input_schema: json!({"type": "object"}),
            },
        ))],
        Default::default(),
    );
    assert_eq!(tools.len(), 1);

    let oc_assistant = oc_msg::AssistantMessage {
        content: vec![
            oc_msg::AssistantContentPart::Text(oc_msg::TextPart {
                text: "answer".to_owned(),
                cache: Some(CacheHint::ephemeral()),
                native: Some(native.clone()),
            }),
            oc_msg::AssistantContentPart::Reasoning(oc_msg::ReasoningPart {
                text: "think".to_owned(),
                encrypted: None,
                cache: Some(CacheHint::ephemeral()),
                native: Some(native.clone()),
            }),
            oc_msg::AssistantContentPart::ToolCall(oc_msg::ToolCallPart {
                id: "call_1".to_owned(),
                name: "bash".to_owned(),
                namespace: Some("builtin".to_owned()),
                input: json!({"command": "echo hi"}),
                provider_executed: Some(true),
                cache: Some(CacheHint::ephemeral()),
                native: Some(native.clone()),
            }),
        ],
        native: Some(native.clone()),
    };
    let converted = super::from_oc_assistant_message(oc_assistant);
    assert_eq!(converted.content.len(), 3);
    assert_eq!(
        converted.native,
        Some(json!({"anthropic": {"signature": "sig"}}))
    );

    let usage = Usage {
        input_tokens: Some(13),
        non_cached_input_tokens: Some(10),
        output_tokens: Some(4),
        cache_read_input_tokens: Some(2),
        cache_write_input_tokens: Some(1),
        ..Usage::default()
    };
    let mapped = super::from_oc_usage(usage.clone());
    assert_eq!(mapped.input_tokens, Some(10));
    assert_eq!(mapped.output_tokens, Some(4));
    assert_eq!(mapped.cache_read_input_tokens, Some(2));
    assert_eq!(mapped.cache_write_input_tokens, Some(1));

    for (reason, expected) in [
        (OcFinishReason::Stop, ma_harness::model::FinishReason::Stop),
        (
            OcFinishReason::Length,
            ma_harness::model::FinishReason::Length,
        ),
        (
            OcFinishReason::ToolCalls,
            ma_harness::model::FinishReason::ToolCalls,
        ),
        (
            OcFinishReason::ContentFilter,
            ma_harness::model::FinishReason::ContentFilter,
        ),
        (
            OcFinishReason::Error,
            ma_harness::model::FinishReason::Error,
        ),
    ] {
        let finish = super::from_oc_finish(OcFinishDetails::new(reason).with_raw("raw"));
        assert_eq!(finish.reason, expected);
        assert_eq!(finish.raw.as_deref(), Some("raw"));
    }
    let unknown = super::from_oc_finish(OcFinishDetails::new(OcFinishReason::Unknown));
    assert_eq!(
        unknown.reason,
        ma_harness::model::FinishReason::Other("Unknown".to_owned())
    );

    let events = vec![
        opencode_ai::schema::events::StreamEvent::TextStart(
            opencode_ai::schema::events::TextStartEvent {
                id: "t1".to_owned(),
                native: Some(native.clone()),
            },
        ),
        opencode_ai::schema::events::StreamEvent::TextDelta(
            opencode_ai::schema::events::TextDeltaEvent {
                id: "t1".to_owned(),
                text: "hi".to_owned(),
                native: None,
            },
        ),
        opencode_ai::schema::events::StreamEvent::TextEnd(
            opencode_ai::schema::events::TextEndEvent {
                id: "t1".to_owned(),
                text: Some("hi".to_owned()),
                native: None,
            },
        ),
        opencode_ai::schema::events::StreamEvent::ReasoningStart(
            opencode_ai::schema::events::ReasoningStartEvent {
                id: "r1".to_owned(),
                native: None,
            },
        ),
        opencode_ai::schema::events::StreamEvent::ReasoningDelta(
            opencode_ai::schema::events::ReasoningDeltaEvent {
                id: "r1".to_owned(),
                text: "think".to_owned(),
                native: None,
            },
        ),
        opencode_ai::schema::events::StreamEvent::ReasoningEnd(
            opencode_ai::schema::events::ReasoningEndEvent {
                id: "r1".to_owned(),
                text: Some("think".to_owned()),
                native: None,
            },
        ),
        opencode_ai::schema::events::StreamEvent::ToolCall(
            opencode_ai::schema::events::ToolCallEvent {
                id: "call_1".to_owned(),
                name: "bash".to_owned(),
                namespace: Some("builtin".to_owned()),
                input: json!({"command": "echo hi"}),
                provider_executed: Some(false),
                native: None,
            },
        ),
        opencode_ai::schema::events::StreamEvent::ToolInputError(
            opencode_ai::schema::events::ToolInputErrorEvent {
                id: "call_2".to_owned(),
                name: "bash".to_owned(),
                namespace: None,
                raw: "{".to_owned(),
            },
        ),
        opencode_ai::schema::events::StreamEvent::StepFinish(
            opencode_ai::schema::events::StepFinishEvent {
                index: 0,
                finish: OcFinishDetails::new(OcFinishReason::Stop),
                usage: Some(usage.clone()),
                native: None,
            },
        ),
        opencode_ai::schema::events::StreamEvent::Finish(
            opencode_ai::schema::events::FinishEvent {
                finish: OcFinishDetails::new(OcFinishReason::Stop),
                usage: Some(usage),
                message: Some(oc_msg::AssistantMessage::new(vec![
                    oc_msg::AssistantContentPart::Text(oc_msg::TextPart::new("answer")),
                ])),
                native: Some(native),
            },
        ),
        opencode_ai::schema::events::StreamEvent::StepStart(
            opencode_ai::schema::events::StepStartEvent { index: 1 },
        ),
    ];
    let mut mapped = events
        .into_iter()
        .map(super::from_oc_stream_event)
        .collect::<Vec<_>>();
    assert_eq!(mapped.len(), 11);
    assert!(matches!(
        mapped.pop(),
        Some(ma_harness::model::ModelStreamEvent::Other)
    ));
    assert!(matches!(
        mapped.first(),
        Some(ma_harness::model::ModelStreamEvent::TextStart(_))
    ));
}

#[test]
fn maps_remaining_ai_error_reasons() {
    for reason in [
        AiErrorReason::Authentication,
        AiErrorReason::Provider {
            problem: opencode_ai::ProviderProblem::Internal,
            retry_after: None,
        },
        AiErrorReason::InvalidRequest {
            parameter: Some("x".to_owned()),
        },
        AiErrorReason::InvalidOutput { route: None },
        AiErrorReason::Timeout {
            scope: None,
            timeout: None,
            operation: None,
            url: None,
        },
    ] {
        let mapped = map_ai_error(AiError::new(reason, "message"));
        assert_eq!(mapped.message, "message");
    }
}

#[derive(Debug, Clone)]
struct CapturedRequest {
    headers: axum::http::HeaderMap,
    body: serde_json::Value,
}

async fn mock_messages_endpoint(
    sse: String,
) -> (
    String,
    std::sync::Arc<std::sync::Mutex<Vec<CapturedRequest>>>,
) {
    use axum::extract::State;
    use axum::http::HeaderMap;
    use axum::routing::post;
    use std::sync::{Arc, Mutex};

    let captured: Arc<Mutex<Vec<CapturedRequest>>> = Arc::new(Mutex::new(Vec::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let state = captured.clone();
    let app = axum::Router::new().route(
        "/v1/messages",
        post(
            move |State(store): State<Arc<Mutex<Vec<CapturedRequest>>>>,
                  headers: HeaderMap,
                  body: String| {
                let sse = sse.clone();
                async move {
                    if let Ok(body) = serde_json::from_str::<serde_json::Value>(&body) {
                        store
                            .lock()
                            .expect("capture")
                            .push(CapturedRequest { headers, body });
                    }
                    (
                        [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                        sse,
                    )
                }
            },
        ),
    );
    let app = app.with_state(state);
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), captured)
}

fn capture_sse(start_usage: &str) -> String {
    [
        format!(
            "event: message_start\ndata: {{\"type\":\"message_start\",\"message\":{{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"model\":\"claude-sonnet-4-6\",\"stop_reason\":null,\"stop_sequence\":null,\"usage\":{start_usage}}}}}\n\n"
        ),
        "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n".to_owned(),
        "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n".to_owned(),
        "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n".to_owned(),
        "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":3}}\n\n".to_owned(),
        "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n".to_owned(),
    ]
    .join("")
}

fn count_cache_markers(value: &serde_json::Value) -> usize {
    match value {
        serde_json::Value::Object(map) => {
            usize::from(map.contains_key("cache_control"))
                + map.values().map(count_cache_markers).sum::<usize>()
        }
        serde_json::Value::Array(items) => items.iter().map(count_cache_markers).sum(),
        _ => 0,
    }
}

fn count_cache_hints(value: &serde_json::Value) -> usize {
    match value {
        serde_json::Value::Object(map) => {
            usize::from(map.get("cache").is_some_and(|hint| !hint.is_null()))
                + map.values().map(count_cache_hints).sum::<usize>()
        }
        serde_json::Value::Array(items) => items.iter().map(count_cache_hints).sum(),
        _ => 0,
    }
}

fn count_request_cache_hints(request: &opencode_ai::Request) -> usize {
    let mut count = request
        .system
        .iter()
        .map(|part| serde_json::to_value(part).expect("system part"))
        .map(|value| count_cache_hints(&value))
        .sum::<usize>();
    count += request
        .messages
        .iter()
        .map(|message| serde_json::to_value(message).expect("message"))
        .map(|value| count_cache_hints(&value))
        .sum::<usize>();
    count += request
        .tools
        .iter()
        .filter(|entry| {
            matches!(
                entry,
                opencode_ai::schema::tools::ToolEntry::Tool(definition)
                    if definition.cache.is_some()
            )
        })
        .count();
    count
}

fn cache_request() -> ma_harness::provider::ModelRequest {
    use ma_harness::model::{
        AssistantContentPart, AssistantMessage, Message, TextPart, ToolDefinition, ToolEntry,
    };
    use ma_harness::provider::CacheBreakpoints;
    ma_harness::provider::ModelRequest {
        system: "sys".to_owned(),
        messages: vec![
            Message::user("hi"),
            Message::Assistant(AssistantMessage::new(vec![AssistantContentPart::Text(
                TextPart::new("ok"),
            )])),
            Message::user("again"),
        ],
        tools: vec![
            ToolEntry::Tool(Box::new(ToolDefinition::new(
                "alpha",
                "a",
                json!({"type": "object"}),
            ))),
            ToolEntry::Tool(Box::new(ToolDefinition::new(
                "zeta",
                "z",
                json!({"type": "object"}),
            ))),
        ],
        max_tokens: None,
        session_id: None,
        cache: CacheBreakpoints {
            system: true,
            tools: true,
            stable_tool_index: None,
            message_index: Some(2),
        },
    }
}

async fn resolve_route(
    base_url: String,
) -> std::sync::Arc<dyn ma_harness::provider::ModelProviderRoute> {
    let router = crate::ProviderRouter::new(crate::ProviderConfig::new(
        None,
        Some("test-key".to_owned()),
        Some(base_url),
    ));
    router.resolve(&json!("claude-sonnet-4-6")).expect("route")
}

/// Model handle for request-assembly tests that never open a connection.
fn test_model() -> opencode_ai::Model {
    opencode_ai::Provider::builder("anthropic")
        .base_url("http://127.0.0.1:9")
        .auth(opencode_ai::AuthSource::header("x-api-key", "test-key"))
        .api(opencode_ai::apis::messages())
        .build()
        .expect("provider")
        .try_model("claude-sonnet-4-6")
        .expect("model")
}

fn build_request(
    model: &opencode_ai::Model,
    request: &ma_harness::provider::ModelRequest,
    cache: bool,
) -> opencode_ai::Request {
    crate::request::build_provider_request(model, request, cache, &Default::default())
}

#[tokio::test]
async fn anthropic_wire_marks_three_cache_breakpoints() {
    let (base_url, captured) =
        mock_messages_endpoint(capture_sse("{\"input_tokens\":10,\"output_tokens\":0}")).await;
    let route = resolve_route(base_url).await;
    let stream = route
        .stream(std::sync::Arc::new(cache_request()))
        .await
        .expect("stream");
    let response = stream.collect_response().await.expect("response");
    assert_eq!(response.message.text(), "ok");

    let body = captured
        .lock()
        .expect("capture")
        .first()
        .expect("body")
        .body
        .clone();
    assert_eq!(
        count_cache_markers(&body),
        3,
        "exactly system + last tool + last message markers: {body}"
    );
    assert_eq!(count_cache_markers(&body["system"]), 1);
    let tools = body["tools"].as_array().expect("tools");
    assert_eq!(tools.len(), 2);
    assert_eq!(
        count_cache_markers(&tools[1]),
        1,
        "only the last tool is marked"
    );
    assert_eq!(count_cache_markers(&tools[0]), 0);
    let messages = body["messages"].as_array().expect("messages");
    assert_eq!(messages.len(), 3);
    assert_eq!(count_cache_markers(&messages[2]), 1);
    let last_blocks = messages[2]["content"].as_array().expect("content");
    assert!(
        last_blocks
            .last()
            .is_some_and(|block| block.get("cache_control").is_some()),
        "the marker lands on the last content block: {messages:?}"
    );
    assert_eq!(count_cache_markers(&messages[0]), 0);
    assert_eq!(count_cache_markers(&messages[1]), 0);
}

#[tokio::test]
async fn prompt_cache_disabled_strips_all_wire_markers() {
    let (base_url, captured) =
        mock_messages_endpoint(capture_sse("{\"input_tokens\":10,\"output_tokens\":0}")).await;
    let router = crate::ProviderRouter::new(
        crate::ProviderConfig::new(None, Some("test-key".to_owned()), Some(base_url))
            .with_prompt_cache(false),
    );
    let route = router.resolve(&json!("claude-sonnet-4-6")).expect("route");
    let stream = route
        .stream(std::sync::Arc::new(cache_request()))
        .await
        .expect("stream");
    stream.collect_response().await.expect("response");

    let body = captured
        .lock()
        .expect("capture")
        .first()
        .expect("body")
        .body
        .clone();
    assert_eq!(
        count_cache_markers(&body),
        0,
        "prompt_cache=false must degrade to a marker-free wire request: {body}"
    );
}

#[test]
fn request_builder_gates_markers_on_prompt_cache_flag() {
    let model = test_model();
    let request = cache_request();

    let enabled = build_request(&model, &request, true);
    assert_eq!(count_request_cache_hints(&enabled), 3);

    let disabled = build_request(&model, &request, false);
    assert_eq!(
        count_request_cache_hints(&disabled),
        0,
        "prompt_cache=false must build a marker-free request"
    );
}

#[test]
fn request_builder_carries_output_cap_and_session_affinity() {
    let model = test_model();
    let mut request = cache_request();
    request.max_tokens = Some(64);
    request.session_id = Some("sess_affinity_key".to_owned());

    let built = build_request(&model, &request, true);
    assert_eq!(built.max_tokens, Some(64));
    assert_eq!(built.affinity.as_deref(), Some("sess_affinity_key"));
    assert_eq!(built.system.len(), 1);
    assert!(
        matches!(built.cache, Some(opencode_ai::CachePolicy::None)),
        "the harness owns breakpoint placement, so SDK auto-caching stays off"
    );

    request.max_tokens = None;
    request.session_id = None;
    request.system = String::new();
    let unset = build_request(&model, &request, true);
    assert_eq!(unset.max_tokens, None);
    assert_eq!(unset.affinity, None);
    assert!(
        unset.system.is_empty(),
        "an empty system prompt emits no block"
    );
}

#[test]
fn part_level_cache_hints_map_only_valid_ephemeral_values() {
    use opencode_ai::CacheHint;

    assert_eq!(super::to_oc_cache(None), None);
    assert_eq!(
        super::to_oc_cache(Some(json!({"type": "ephemeral", "ttl": "1h"}))),
        Some(CacheHint::ephemeral().ttl(Duration::from_secs(3_600)))
    );
    for hint in [
        json!({"type": "persistent"}),
        json!({"ttl": "1h"}),
        json!({"type": "ephemeral", "ttl": "soon"}),
        json!("ephemeral"),
    ] {
        assert_eq!(super::to_oc_cache(Some(hint.clone())), None, "{hint}");
    }
}

#[test]
fn empty_sections_and_out_of_range_index_emit_no_markers() {
    use ma_harness::provider::CacheBreakpoints;

    let model = test_model();
    let request = ma_harness::provider::ModelRequest {
        system: String::new(),
        messages: vec![ma_harness::model::Message::user("hi")],
        tools: Vec::new(),
        max_tokens: None,
        session_id: None,
        cache: CacheBreakpoints {
            system: true,
            tools: true,
            stable_tool_index: None,
            message_index: Some(9),
        },
    };
    let built = build_request(&model, &request, true);
    assert_eq!(count_request_cache_hints(&built), 0);
}

#[tokio::test]
async fn cache_usage_flows_through_streamed_response() {
    let (base_url, _captured) = mock_messages_endpoint(capture_sse(
        "{\"input_tokens\":10,\"output_tokens\":0,\"cache_creation_input_tokens\":7,\"cache_read_input_tokens\":5}",
    ))
    .await;
    let route = resolve_route(base_url).await;
    let mut request = cache_request();
    request.cache = Default::default();
    let stream = route
        .stream(std::sync::Arc::new(request))
        .await
        .expect("stream");
    let response = stream.collect_response().await.expect("response");
    let usage = response.usage.expect("usage");
    // The SDK exposes an inclusive input total plus the non-cached count; Runtide
    // persists only the non-cached count as input_tokens.
    assert_eq!(usage.input_tokens, Some(10));
    assert_eq!(usage.output_tokens, Some(3));
    assert_eq!(usage.cache_read_input_tokens, Some(5));
    assert_eq!(usage.cache_write_input_tokens, Some(7));
}

#[test]
fn provider_tls_config_advertises_h2_before_http11_alpn() {
    let config = crate::transport::tls_client_config().expect("tls config");
    assert_eq!(
        config.alpn_protocols,
        vec![b"h2".to_vec(), b"http/1.1".to_vec()]
    );
}
