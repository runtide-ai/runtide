// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;

use super::support::MockStdio;
use super::{sample_input, stored_event};
use crate::acp::{
    AcpContextUsage, AcpOpenRequest, AcpPermissionMode, AcpProtocolError, AcpStreamMapper,
    AcpToolCallObservation, AcpTransport, ContentBlock, JsonRpcFrame, RequestId, SessionId,
    build_new_session_request, build_prompt_request, build_set_model_request, decode_frame,
    parse_initialize_response, parse_new_session, parse_new_session_response,
    parse_permission_request, parse_prompt_response, parse_session_notification,
    render_acp_incremental_prompt, render_acp_prompt, resolve_permission_request,
};
use crate::model::{FinishReason, TextDeltaEvent, TextEndEvent, TextStartEvent};

#[test]
fn standard_parser_handles_all_stop_reasons_and_invalid_payloads() {
    assert!(build_new_session_request(RequestId::Number(1), "   ").is_err());
    assert!(build_new_session_request(RequestId::Number(1), "relative").is_err());
    assert!(parse_initialize_response(&json!({"protocolVersion": 2})).is_err());
    assert!(parse_initialize_response(&json!({})).is_err());
    assert!(parse_new_session_response(&json!({})).is_err());
    let empty_id = SessionId::new("");
    assert!(build_prompt_request(RequestId::Number(1), &empty_id, &[]).is_err());

    for (raw, expected) in [
        ("end_turn", FinishReason::Stop),
        ("max_tokens", FinishReason::Length),
        (
            "max_turn_requests",
            FinishReason::Other("max_turn_requests".to_owned()),
        ),
        ("refusal", FinishReason::Other("refusal".to_owned())),
        ("cancelled", FinishReason::Other("cancelled".to_owned())),
    ] {
        let result = parse_prompt_response(&json!({"stopReason": raw})).expect("finish");
        assert_eq!(result.finish.reason, expected);
    }
    assert!(parse_prompt_response(&json!({"stopReason": 1})).is_err());

    let update = parse_session_notification(
        &json!({
            "sessionId": "sesn_1",
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "hi"}}
        }),
        "sesn_1",
    )
    .expect("update")
    .expect("known update");
    let frame = crate::acp::build_session_update_notification(&SessionId::new("sesn_1"), update)
        .expect("notification");
    assert!(matches!(frame, JsonRpcFrame::Notification { .. }));

    assert!(parse_session_notification(&json!({}), "sesn_1").is_err());
    assert!(parse_session_notification(&json!({"sessionId": "sesn_1"}), "sesn_1").is_err());
    assert!(parse_session_notification(&json!({"sessionId": ""}), "sesn_1").is_err());
    let observational = json!({
        "sessionId": "sesn_1",
        "update": {"sessionUpdate": "user_message_chunk", "content": 42}
    });
    assert_eq!(
        parse_session_notification(&observational, "sesn_1").expect("ignored"),
        None
    );
}

#[test]
fn permission_parser_and_resolver_cover_fallbacks_and_errors() {
    assert!(parse_permission_request(&json!([])).is_err());
    assert!(parse_permission_request(&json!({})).is_err());
    assert!(parse_permission_request(&json!({"sessionId": ""})).is_err());
    assert!(parse_permission_request(&json!({"sessionId": "s"})).is_err());
    assert!(
        parse_permission_request(&json!({"sessionId": "s", "options": [{"name": "missing id"}]}))
            .is_err()
    );

    let request = parse_permission_request(&json!({
        "sessionId": "s",
        "toolCall": "not-an-object",
        "options": [
            {"optionId": "no-kind"},
            {"optionId": "weird", "kind": "future"},
            {"optionId": "allow_me", "kind": "future"}
        ]
    }))
    .expect("tolerant permission");
    let response = serde_json::to_value(resolve_permission_request(
        &request,
        AcpPermissionMode::AllowOnce,
    ))
    .expect("response");
    assert_eq!(response["outcome"]["optionId"], "allow_me");

    let reject_always = parse_permission_request(&json!({
        "sessionId": "s",
        "options": [{"optionId": "deny-by-kind", "kind": "reject_always"}]
    }))
    .expect("reject always");
    let response = serde_json::to_value(resolve_permission_request(
        &reject_always,
        AcpPermissionMode::Deny,
    ))
    .expect("response");
    assert_eq!(response["outcome"]["optionId"], "deny-by-kind");

    let reject_by_id = parse_permission_request(&json!({
        "sessionId": "s",
        "options": [{"optionId": "please-deny", "kind": "allow_once"}]
    }))
    .expect("reject id");
    let response = serde_json::to_value(resolve_permission_request(
        &reject_by_id,
        AcpPermissionMode::Deny,
    ))
    .expect("response");
    assert_eq!(response["outcome"]["optionId"], "please-deny");

    let allow_always = parse_permission_request(&json!({
        "sessionId": "s",
        "options": [{"optionId": "allow-always", "kind": "allow_always"}]
    }))
    .expect("allow always");
    let response = serde_json::to_value(resolve_permission_request(
        &allow_always,
        AcpPermissionMode::AllowOnce,
    ))
    .expect("response");
    assert_eq!(response["outcome"]["optionId"], "allow-always");

    let cancelled = parse_permission_request(&json!({
        "sessionId": "s",
        "options": [{"optionId": "other", "kind": "reject_always"}]
    }))
    .expect("cancelled");
    let response = serde_json::to_value(resolve_permission_request(
        &cancelled,
        AcpPermissionMode::AllowOnce,
    ))
    .expect("response");
    assert_eq!(response["outcome"]["outcome"], "cancelled");
}

#[test]
fn mapper_handles_empty_chunks_usage_tool_calls_and_missing_finish() {
    let empty = AcpStreamMapper::new();
    assert!(!empty.is_finished());
    assert!(matches!(
        empty.finish(),
        Err(AcpProtocolError::MissingFinish)
    ));

    let mut mapper = AcpStreamMapper::new();
    for (update, used) in [
        (
            json!({"sessionId": "s", "update": {"sessionUpdate": "usage_update", "used": 0, "size": 10}}),
            0,
        ),
        (
            json!({"sessionId": "s", "update": {"sessionUpdate": "usage_update", "used": 7, "size": 10}}),
            7,
        ),
        (
            json!({"sessionId": "s", "update": {"sessionUpdate": "tool_call", "toolCallId": "call_1", "title": "run"}}),
            7,
        ),
        (
            json!({"sessionId": "s", "update": {"sessionUpdate": "tool_call_update", "toolCallId": "call_1", "status": "completed"}}),
            7,
        ),
        (
            json!({"sessionId": "s", "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": ""}}}),
            7,
        ),
        (
            json!({"sessionId": "s", "update": {"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": ""}}}),
            7,
        ),
    ] {
        let parsed = parse_session_notification(&update, "s")
            .expect("update")
            .expect("known update");
        let previews = mapper.apply_standard_update(parsed).expect("apply");
        if used == 0 || update["update"]["sessionUpdate"] != "agent_message_chunk" {
            assert!(previews.is_empty(), "{update}");
        }
    }
    mapper.apply_finish(
        parse_prompt_response(&json!({"stopReason": "end_turn"}))
            .expect("finish")
            .finish,
    );
    assert!(mapper.is_finished());
    let assembled = mapper.finish().expect("assembled");
    assert!(assembled.output.usage.is_none());
    assert_eq!(
        assembled.context_usage,
        Some(AcpContextUsage {
            used_tokens: 7,
            window_tokens: 10,
        })
    );
}

#[test]
fn render_acp_prompt_covers_fast_path_and_assistant_tool_error_formatting() {
    let mut fast = sample_input();
    fast.agent_snapshot = Arc::new(json!({"tools": []}));
    Arc::make_mut(&mut fast.discovered_mcp).clear();
    fast.memory_stores.clear();
    fast.events = Arc::new(vec![stored_event(
        1,
        "evt_user",
        "user.message",
        json!({"type":"user.message","id":"evt_user","content":[{"type":"text","text":"hello"}]}),
    )]);
    let fast_rendered = render_acp_prompt(&fast).expect("fast render");
    let ContentBlock::Text(text) = &fast_rendered[0] else {
        panic!("expected text");
    };
    assert_eq!(text.text, "hello");

    let mut rich = sample_input();
    rich.events = Arc::new(vec![
        stored_event(
            1,
            "u1",
            "user.message",
            json!({"type":"user.message","content":[{"type":"text","text":"hello"}]}),
        ),
        stored_event(
            2,
            "sys1",
            "system.message",
            json!({"type":"system.message","content":[{"type":"text","text":"extra system"}]}),
        ),
        stored_event(
            3,
            "s1",
            "span.model_request_start",
            json!({"type":"span.model_request_start"}),
        ),
        stored_event(
            4,
            "m1",
            "agent.message",
            json!({"type":"agent.message","content":[{"type":"text","text":"answer"}]}),
        ),
        stored_event(
            5,
            "tool1",
            "agent.tool_use",
            json!({"type":"agent.tool_use","name":"bash","input":{"command":"false"}}),
        ),
        stored_event(
            6,
            "e1",
            "span.model_request_end",
            json!({"type":"span.model_request_end","model_request_start_id":"s1"}),
        ),
        stored_event(
            7,
            "r1",
            "agent.tool_result",
            json!({"type":"agent.tool_result","tool_use_id":"tool1","content":[{"type":"text","text":"bad"}],"is_error":true}),
        ),
    ]);
    let rendered = render_acp_prompt(&rich).expect("rich render");
    let ContentBlock::Text(text) = &rendered[0] else {
        panic!("expected text");
    };
    assert!(text.text.contains("extra system"), "{}", text.text);
    assert!(text.text.contains("Assistant:"), "{}", text.text);
    assert!(text.text.contains("[tool call bash]"), "{}", text.text);
    assert!(text.text.contains("[error] bad"), "{}", text.text);
}

#[test]
fn protocol_decoder_rejects_malformed_frames_and_accepts_null_params() {
    assert!(decode_frame(b"[]", 1024).is_err());
    assert!(decode_frame(br#"{"id":1,"result":{}}"#, 1024).is_err());
    assert!(decode_frame(br#"{"jsonrpc":"2.0","id":1,"method":""}"#, 1024).is_err());
    assert!(decode_frame(br#"{"jsonrpc":"2.0","method":"x","params":null}"#, 1024).is_ok());
    assert!(decode_frame(br#"{"jsonrpc":"2.0","id":1,"result":{},"extra":1}"#, 1024).is_err());
    assert!(decode_frame(br#"{"jsonrpc":"2.0"}"#, 1024).is_err());
    assert!(decode_frame(br#"{"jsonrpc":"2.0","id":1}"#, 1024).is_err());
    assert!(decode_frame(br#"{"jsonrpc":"2.0","id":1,"error":{}}"#, 1024).is_err());
    assert!(
        decode_frame(
            br#"{"jsonrpc":"2.0","id":1,"result":{},"error":{"code":1,"message":"x"}}"#,
            1024
        )
        .is_err()
    );
}

#[tokio::test]
async fn model_event_stream_accumulates_all_shapes_and_rejects_missing_finish() {
    use crate::model::{
        FinishDetails as ModelFinishDetails, FinishEvent as ModelFinishEvent, ModelEventStream,
        ModelStreamEvent, ModelUsage, ReasoningDeltaEvent, ReasoningEndEvent, ReasoningStartEvent,
        StepFinishEvent, ToolCallEvent, ToolInputErrorEvent,
    };
    let usage = ModelUsage {
        input_tokens: Some(10),
        output_tokens: Some(4),
        cache_read_input_tokens: Some(2),
        cache_write_input_tokens: Some(1),
    };
    let events = vec![
        Ok(ModelStreamEvent::TextStart(TextStartEvent {
            id: "t1".to_owned(),
            native: None,
        })),
        Ok(ModelStreamEvent::TextDelta(TextDeltaEvent {
            id: "t1".to_owned(),
            text: "partial".to_owned(),
            native: None,
        })),
        Ok(ModelStreamEvent::TextEnd(TextEndEvent {
            id: "t1".to_owned(),
            text: Some("final".to_owned()),
            native: None,
        })),
        Ok(ModelStreamEvent::TextDelta(TextDeltaEvent {
            id: "t2".to_owned(),
            text: "orphan".to_owned(),
            native: None,
        })),
        Ok(ModelStreamEvent::ReasoningStart(ReasoningStartEvent {
            id: "r1".to_owned(),
            native: Some(json!({"k": "v"})),
        })),
        Ok(ModelStreamEvent::ReasoningDelta(ReasoningDeltaEvent {
            id: "r1".to_owned(),
            text: "think".to_owned(),
            native: Some(json!({"k": "v2"})),
        })),
        Ok(ModelStreamEvent::ReasoningEnd(ReasoningEndEvent {
            id: "r1".to_owned(),
            text: Some("final think".to_owned()),
            native: Some(json!({"k": "v3"})),
        })),
        Ok(ModelStreamEvent::ReasoningDelta(ReasoningDeltaEvent {
            id: "r2".to_owned(),
            text: "orphan think".to_owned(),
            native: None,
        })),
        Ok(ModelStreamEvent::ToolCall(ToolCallEvent {
            id: "call_1".to_owned(),
            name: "bash".to_owned(),
            namespace: Some("builtin".to_owned()),
            input: json!({"command": "echo hi"}),
            provider_executed: Some(false),
            native: None,
        })),
        Ok(ModelStreamEvent::ToolInputError(ToolInputErrorEvent {
            id: "call_2".to_owned(),
            name: "bash".to_owned(),
            namespace: None,
            raw: "{".to_owned(),
        })),
        Ok(ModelStreamEvent::StepFinish(StepFinishEvent {
            usage: None,
        })),
        Ok(ModelStreamEvent::Other),
        Ok(ModelStreamEvent::Finish(ModelFinishEvent {
            finish: ModelFinishDetails::new(FinishReason::Stop),
            usage: Some(usage.clone()),
            message: None,
            native: None,
        })),
    ];
    let stream = ModelEventStream::new(futures_util::stream::iter(events));
    assert!(format!("{stream:?}").contains("ModelEventStream"));
    let collected = stream.collect_response().await.expect("collected");
    assert_eq!(collected.usage, Some(usage));
    assert_eq!(collected.finish.reason, FinishReason::Stop);
    assert_eq!(collected.message.content.len(), 6);
    assert_eq!(collected.message.text(), "finalorphan");

    let empty = ModelEventStream::new(futures_util::stream::iter(Vec::<
        Result<ModelStreamEvent, crate::provider::ProviderFailure>,
    >::new()));
    let error = empty.collect_response().await.expect_err("finish required");
    assert!(error.retryable);
}

#[tokio::test]
async fn stdio_spawn_failure_is_classified_as_retryable() {
    let transport = MockStdio::command("/definitely/not/a/real/command")
        .transport()
        .expect("transport");
    let error = transport
        .open(
            AcpOpenRequest {
                workspace_id: "ws_1".to_owned(),
                session_id: "sesn_1".to_owned(),
                model: Some("claude-sonnet-4-6".to_owned()),
                replay_prompt: Arc::new(Vec::new()),
                incremental_prompt: None,
            },
            Duration::from_secs(1),
        )
        .await
        .err()
        .expect("spawn failure");
    assert!(error.retryable);
}

#[test]
fn standard_unknown_kind_without_allow_prefix_and_malformed_thought() {
    let request = parse_permission_request(&json!({
        "sessionId": "s",
        "options": [{"optionId": "allow_by_id"}]
    }))
    .expect("permission");
    let response = serde_json::to_value(resolve_permission_request(
        &request,
        AcpPermissionMode::AllowOnce,
    ))
    .expect("response");
    assert_eq!(response["outcome"]["optionId"], "allow_by_id");

    let malformed = json!({
        "sessionId": "s",
        "update": {"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": 42}}
    });
    assert!(parse_session_notification(&malformed, "s").is_err());
}

#[tokio::test]
async fn model_event_stream_covers_sparse_end_and_step_usage_edges() {
    use crate::model::{
        FinishDetails as ModelFinishDetails, FinishEvent as ModelFinishEvent, ModelEventStream,
        ModelStreamEvent, ModelUsage, ReasoningEndEvent, StepFinishEvent,
    };
    let usage = ModelUsage {
        input_tokens: Some(3),
        ..ModelUsage::default()
    };
    let events = vec![
        Ok(ModelStreamEvent::TextEnd(TextEndEvent {
            id: "missing".to_owned(),
            text: Some("ignored".to_owned()),
            native: None,
        })),
        Ok(ModelStreamEvent::ReasoningEnd(ReasoningEndEvent {
            id: "missing".to_owned(),
            text: Some("ignored".to_owned()),
            native: Some(json!({"k": "v"})),
        })),
        Ok(ModelStreamEvent::StepFinish(StepFinishEvent {
            usage: Some(usage.clone()),
        })),
        Ok(ModelStreamEvent::Finish(ModelFinishEvent {
            finish: ModelFinishDetails::new(FinishReason::Stop),
            usage: None,
            message: None,
            native: None,
        })),
    ];
    let collected = ModelEventStream::new(futures_util::stream::iter(events))
        .collect_response()
        .await
        .expect("collected");
    assert_eq!(collected.usage, Some(usage));
    assert_eq!(collected.message.content.len(), 2);
    assert!(matches!(
        &collected.message.content[0],
        crate::model::AssistantContentPart::Text(text) if text.text == "ignored"
    ));
    assert!(matches!(
        &collected.message.content[1],
        crate::model::AssistantContentPart::Reasoning(reasoning)
            if reasoning.text == "ignored"
                && reasoning.native == Some(json!({"k": "v"}))
    ));
}

#[test]
fn event_helpers_cover_optional_permission_and_content_shapes() {
    let ts = "2026-01-02T03:04:05.678Z";
    let use_without_permission = crate::events::agent_tool_use("bash", &json!({}), None, ts);
    assert!(
        use_without_permission
            .payload
            .get("evaluated_permission")
            .is_none()
    );
    let mcp_use = crate::events::agent_mcp_tool_use("search", "docs", &json!({}), Some("ask"), ts);
    assert_eq!(mcp_use.payload["evaluated_permission"], "ask");

    let blocks = crate::events::agent_mcp_tool_result(
        "toolu_1",
        &json!([{"type": "text", "text": "ok"}]),
        false,
        ts,
    );
    assert_eq!(blocks.payload["content"][0]["text"], "ok");
    let text = crate::events::agent_mcp_tool_result("toolu_2", &json!("plain"), true, ts);
    assert_eq!(text.payload["content"][0]["text"], "plain");
    let empty = crate::events::agent_mcp_tool_result("toolu_3", &json!([]), false, ts);
    assert!(empty.payload.get("content").is_none());

    assert_eq!(crate::events::content_text(None), "");
    assert_eq!(
        crate::events::content_text(Some(&json!([{"text": "a"}, {"other": 1}, {"text": "b"}]))),
        "a\n[unsupported content block]\nb"
    );
    assert!(crate::events::user_message_texts(&json!({})).is_empty());
    let action = crate::events::requires_action(&["evt_1".to_owned()]);
    assert_eq!(action["event_ids"][0], "evt_1");
}

#[test]
fn usage_update_is_context_diagnostic_and_never_billing_usage() {
    let mut mapper = AcpStreamMapper::new();
    let update = parse_session_notification(
        &json!({
            "sessionId": "s",
            "update": {"sessionUpdate": "usage_update", "used": 500, "size": 200000}
        }),
        "s",
    )
    .expect("usage update")
    .expect("known usage");
    assert!(
        mapper
            .apply_standard_update(update)
            .expect("apply usage")
            .is_empty()
    );
    mapper.apply_finish(
        parse_prompt_response(&json!({"stopReason": "end_turn"}))
            .expect("finish")
            .finish,
    );
    let assembled = mapper.finish().expect("assembled");
    assert!(assembled.output.usage.is_none());
    assert_eq!(
        assembled.context_usage,
        Some(AcpContextUsage {
            used_tokens: 500,
            window_tokens: 200_000,
        })
    );
}

#[test]
fn tool_call_observations_track_updates_without_canonical_calls() {
    let mut mapper = AcpStreamMapper::new();
    for update in [
        json!({
            "sessionId": "s",
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "call_1",
                "title": "run tests",
                "status": "in_progress",
                "rawInput": {"command": "cargo test"}
            }
        }),
        json!({
            "sessionId": "s",
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "call_1",
                "status": "completed",
                "rawOutput": {"exit_code": 0},
                "content": [{"type": "content", "content": {"type": "text", "text": "done"}}]
            }
        }),
        json!({
            "sessionId": "s",
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "call_2",
                "status": "failed"
            }
        }),
    ] {
        let parsed = parse_session_notification(&update, "s")
            .expect("update")
            .expect("known update");
        assert!(
            mapper
                .apply_standard_update(parsed)
                .expect("apply tool observation")
                .is_empty()
        );
    }
    mapper.apply_finish(
        parse_prompt_response(&json!({"stopReason": "end_turn"}))
            .expect("finish")
            .finish,
    );
    let assembled = mapper.finish().expect("assembled");
    assert!(assembled.output.tool_calls.is_empty());
    assert_eq!(
        assembled.tool_calls,
        vec![
            AcpToolCallObservation {
                tool_call_id: "call_1".to_owned(),
                title: "run tests".to_owned(),
                name: None,
                kind: "other".to_owned(),
                status: "completed".to_owned(),
                started: true,
                terminal: true,
                has_input: true,
                has_output: true,
                content_items: 1,
            },
            AcpToolCallObservation {
                tool_call_id: "call_2".to_owned(),
                title: String::new(),
                name: None,
                kind: "other".to_owned(),
                status: "failed".to_owned(),
                started: false,
                terminal: true,
                has_input: false,
                has_output: false,
                content_items: 0,
            },
        ]
    );
}

#[test]
fn set_model_request_targets_advertised_model_options_only() {
    let response = parse_new_session(&json!({
        "sessionId": "acp_sess_1",
        "configOptions": [
            {
                "id": "mode",
                "name": "Mode",
                "category": "mode",
                "type": "select",
                "currentValue": "default",
                "options": [{"value": "default", "name": "Default"}]
            },
            {
                "id": "model",
                "name": "Model",
                "category": "model",
                "type": "select",
                "currentValue": "claude-haiku-4-5",
                "options": [
                    {"value": "claude-haiku-4-5", "name": "Haiku"},
                    {"value": "claude-sonnet-4-6", "name": "Sonnet"}
                ]
            }
        ]
    }))
    .expect("session/new with config options");
    assert_eq!(response.session_id.0.as_ref(), "acp_sess_1");
    let options = response.config_options.expect("config options");
    let session_id = SessionId::new("acp_sess_1");

    let frame = build_set_model_request(
        RequestId::Number(4),
        &session_id,
        &options,
        "claude-sonnet-4-6",
    )
    .expect("set model request")
    .expect("model switch frame");
    let JsonRpcFrame::Request(request) = frame else {
        panic!("set model request must be a request frame");
    };
    assert_eq!(request.method, "session/set_config_option");
    let params = request.params.expect("params");
    assert_eq!(params["sessionId"], "acp_sess_1");
    assert_eq!(params["configId"], "model");
    assert_eq!(params["value"], "claude-sonnet-4-6");

    assert!(
        build_set_model_request(
            RequestId::Number(5),
            &session_id,
            &options,
            "claude-haiku-4-5"
        )
        .expect("already selected")
        .is_none()
    );
    assert!(
        build_set_model_request(
            RequestId::Number(6),
            &session_id,
            &options,
            "gpt-not-offered"
        )
        .expect("not offered")
        .is_none()
    );
    assert!(
        build_set_model_request(
            RequestId::Number(7),
            &session_id,
            &options[..1],
            "claude-sonnet-4-6"
        )
        .expect("no model option")
        .is_none()
    );

    let grouped = parse_new_session(&json!({
        "sessionId": "acp_sess_2",
        "configOptions": [{
            "id": "model",
            "name": "Model",
            "type": "select",
            "currentValue": "fast-model",
            "options": [{
                "group": "anthropic",
                "name": "Anthropic",
                "options": [{"value": "claude-sonnet-4-6", "name": "Sonnet"}]
            }]
        }]
    }))
    .expect("grouped model options");
    let frame = build_set_model_request(
        RequestId::Number(8),
        &SessionId::new("acp_sess_2"),
        &grouped.config_options.expect("grouped config options"),
        "claude-sonnet-4-6",
    )
    .expect("grouped set model request")
    .expect("grouped model switch frame");
    let JsonRpcFrame::Request(request) = frame else {
        panic!("grouped set model request must be a request frame");
    };
    assert_eq!(request.method, "session/set_config_option");
    let params = request.params.expect("params");
    assert_eq!(params["configId"], "model");
    assert_eq!(params["value"], "claude-sonnet-4-6");
}

#[test]
fn render_acp_incremental_prompt_requires_trailing_user_messages() {
    let mut input = sample_input();
    input.events = Arc::new(vec![
        stored_event(
            1,
            "u1",
            "user.message",
            json!({"type":"user.message","content":[{"type":"text","text":"first"}]}),
        ),
        stored_event(
            2,
            "a1",
            "agent.message",
            json!({"type":"agent.message","content":[{"type":"text","text":"answer"}]}),
        ),
        stored_event(
            3,
            "u2",
            "user.message",
            json!({"type":"user.message","content":[{"type":"text","text":"second"}]}),
        ),
    ]);
    let blocks = render_acp_incremental_prompt(&input).expect("trailing user message");
    assert_eq!(blocks.len(), 1);
    let ContentBlock::Text(text) = &blocks[0] else {
        panic!("expected text block");
    };
    assert_eq!(text.text, "second");

    input.events = Arc::new(vec![
        stored_event(
            1,
            "u1",
            "user.message",
            json!({"type":"user.message","content":[{"type":"text","text":"first"}]}),
        ),
        stored_event(
            2,
            "a1",
            "agent.message",
            json!({"type":"agent.message","content":[{"type":"text","text":"answer"}]}),
        ),
    ]);
    assert!(render_acp_incremental_prompt(&input).is_none());

    input.events = Arc::new(vec![stored_event(
        2,
        "a1",
        "agent.message",
        json!({"type":"agent.message","content":[{"type":"text","text":"answer"}]}),
    )]);
    assert!(render_acp_incremental_prompt(&input).is_none());
}
