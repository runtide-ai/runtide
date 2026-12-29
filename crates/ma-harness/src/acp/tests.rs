// SPDX-License-Identifier: Apache-2.0

#![cfg(test)]

#[path = "tests/driver.rs"]
mod driver;
#[path = "tests/http_transport.rs"]
mod http_transport;
#[path = "tests/model_collect.rs"]
mod model_collect;
#[path = "tests/model_observability.rs"]
mod model_observability;
#[path = "tests/pool.rs"]
mod pool;
#[path = "tests/prompt_outcome.rs"]
mod prompt_outcome;
#[path = "tests/retry_backoff.rs"]
mod retry_backoff;
#[path = "tests/standard.rs"]
mod standard;
#[path = "tests/stdio_cancel.rs"]
mod stdio_cancel;
#[path = "tests/support.rs"]
mod support;
#[path = "tests/timeouts.rs"]
mod timeouts;
#[path = "tests/upstream_fixtures.rs"]
mod upstream_fixtures;
#[path = "tests/usage.rs"]
mod usage;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;

use crate::StoredEvent;
use crate::acp::{
    AcpPermissionMode, AcpProtocolError, AcpStreamMapper, ContentBlock, JsonRpcFrame,
    MAX_STEP_FRAME_BYTES, PermissionOptionKind, RequestId, SessionId, TextContent,
    build_cancel_notification, build_initialize_request, build_new_session_request,
    build_prompt_request, decode_frame, encode_frame, encode_line, parse_initialize_response,
    parse_new_session_response, parse_permission_request, parse_prompt_response,
    parse_session_notification, permission_response_frame, render_acp_prompt,
    resolve_permission_request, unsupported_method_response,
};
use crate::context::MemoryStoreResource;
use crate::driver::DriverStepInput;
use crate::mcp::McpDiscoveredTool;
use crate::model::FinishReason;

fn stored_event(seq: i64, id: &str, event_type: &str, data: serde_json::Value) -> StoredEvent {
    StoredEvent {
        seq,
        id: id.to_owned(),
        thread_id: Some("thr_1".to_owned()),
        event_type: event_type.to_owned(),
        data,
    }
}

fn sample_input() -> DriverStepInput {
    let events = vec![
        stored_event(
            1,
            "evt_user",
            "user.message",
            json!({"type":"user.message","id":"evt_user","content":[{"type":"text","text":"hello"}]}),
        ),
        stored_event(
            2,
            "evt_start",
            "span.model_request_start",
            json!({"type":"span.model_request_start","id":"evt_start"}),
        ),
        stored_event(
            3,
            "toolu_1",
            "agent.tool_use",
            json!({"type":"agent.tool_use","id":"toolu_1","name":"bash","input":{"command":"echo hi"}}),
        ),
        stored_event(
            4,
            "evt_result",
            "agent.tool_result",
            json!({"type":"agent.tool_result","id":"evt_result","tool_use_id":"toolu_1","content":[{"type":"text","text":"ok"}],"is_error":false}),
        ),
        stored_event(
            5,
            "evt_end",
            "span.model_request_end",
            json!({"type":"span.model_request_end","id":"evt_end","model_request_start_id":"evt_start","is_error":false}),
        ),
    ];
    let mut discovered = BTreeMap::new();
    discovered.insert(
        "docs".to_owned(),
        vec![McpDiscoveredTool {
            name: "search".to_owned(),
            description: "search docs".to_owned(),
            input_schema: json!({"type":"object"}),
        }],
    );
    DriverStepInput {
        workspace_id: "ws_1".to_owned(),
        session_id: "sesn_1".to_owned(),
        thread_id: "thr_1".to_owned(),
        session_status: "running".to_owned(),
        idle_requires_action: false,
        agent_snapshot: Arc::new(json!({
            "system": "be concise",
            "tools": [
                {"type": "agent_toolset_20260401"},
                {"type": "mcp_toolset", "mcp_server_name": "docs"}
            ],
            "mcp_servers": [{"type":"url","name":"docs","url":"https://mcp.example.com"}]
        })),
        events: Arc::new(events),
        attempts: Arc::new(HashMap::new()),
        discovered_mcp: Arc::new(discovered),
        mcp_exposure: crate::policy::McpExposurePlan::default(),
        memory_stores: vec![MemoryStoreResource {
            name: "notes".to_owned(),
            description: Some("notes".to_owned()),
            mount_path: "/memory".to_owned(),
            access: "read_only".to_owned(),
            instructions: None,
        }],
        skills: Vec::new(),
        max_attempts: 1,
        step_timeout: Duration::from_secs(1),
    }
}

#[test]
fn json_rpc_round_trips_all_frame_kinds_and_rejects_malformed_frames() {
    let request = build_initialize_request(RequestId::Number(1)).expect("initialize");
    let encoded = encode_line(&request, 1024).expect("encode initialize");
    assert_eq!(encoded.last(), Some(&b'\n'));
    assert_eq!(
        decode_frame(&encoded[..encoded.len() - 1], 1024).expect("decode initialize"),
        request
    );

    let notification =
        build_cancel_notification(&SessionId::new("sesn_1")).expect("cancel notification");
    let encoded = encode_frame(&notification, 1024).expect("encode cancel");
    assert_eq!(
        decode_frame(&encoded, 1024).expect("decode cancel"),
        notification
    );

    let response = JsonRpcFrame::Response {
        id: RequestId::String("abc".to_owned()),
        result: json!({"ok": true}),
    };
    let encoded = encode_frame(&response, 1024).expect("encode response");
    assert_eq!(
        decode_frame(&encoded, 1024).expect("decode response"),
        response
    );

    let error = JsonRpcFrame::Error {
        id: RequestId::Number(2),
        error: crate::acp::JsonRpcError {
            code: -32000,
            message: "bad".to_owned(),
            data: Some(json!({"detail":"x"})),
        },
    };
    let encoded = encode_frame(&error, 1024).expect("encode error");
    assert_eq!(decode_frame(&encoded, 1024).expect("decode error"), error);

    assert!(matches!(
        decode_frame(br#"{"jsonrpc":"1.0","id":1,"method":"initialize"}"#, 1024),
        Err(AcpProtocolError::UnsupportedVersion(_))
    ));
    assert!(matches!(
        decode_frame(br#"{"jsonrpc":"2.0","id":1}"#, 1024),
        Err(AcpProtocolError::Malformed(_))
    ));
    assert!(matches!(
        decode_frame(
            br#"{"jsonrpc":"2.0","id":1,"result":{},"error":{"code":1,"message":"x"}}"#,
            1024
        ),
        Err(AcpProtocolError::Malformed(_))
    ));
    assert!(matches!(
        decode_frame(br#"{"jsonrpc":"2.0","method":"x","params":"bad"}"#, 1024),
        Err(AcpProtocolError::Malformed(_))
    ));
    assert!(matches!(
        encode_frame(&request, 8),
        Err(AcpProtocolError::FrameTooLarge { .. })
    ));
    let oversized = vec![b' '; 16];
    assert!(matches!(
        decode_frame(&oversized, 8),
        Err(AcpProtocolError::FrameTooLarge { .. })
    ));
    assert!(matches!(
        encode_line(&request, 20),
        Err(AcpProtocolError::FrameTooLarge { .. })
    ));
}

#[test]
fn cancel_notification_and_initialize_have_expected_shapes() {
    let init = build_initialize_request(RequestId::Number(1)).expect("initialize");
    let JsonRpcFrame::Request(request) = init else {
        panic!("initialize must be request");
    };
    assert_eq!(request.method, "initialize");
    let params = request.params.expect("params");
    assert_eq!(params["protocolVersion"], 1);
    assert_eq!(params["clientCapabilities"]["fs"]["readTextFile"], false);
    assert_eq!(params["clientCapabilities"]["fs"]["writeTextFile"], false);
    assert_eq!(params["clientCapabilities"]["terminal"], false);
    assert_eq!(params["clientInfo"]["name"], "runtide");
    let cancel = build_cancel_notification(&SessionId::new("sesn_1")).expect("cancel notification");
    let JsonRpcFrame::Notification { method, params } = cancel else {
        panic!("cancel must be notification");
    };
    assert_eq!(method, "session/cancel");
    let params = params.expect("params");
    assert_eq!(params["sessionId"], "sesn_1");
}

#[test]
fn standard_zed_acp_v1_frames_parse_and_forward_unknown_fields() {
    let parsed = parse_initialize_response(&json!({
        "protocolVersion": 1,
        "agentCapabilities": {"loadSession": false},
        "agentInfo": {"name": "zed-test", "version": "1.0"},
        "authMethods": [],
        "futureField": true
    }))
    .expect("initialize response");
    assert_eq!(parsed.protocol_version.as_u16(), 1);
    assert!(matches!(
        parse_initialize_response(&json!({"protocolVersion": "1"})),
        Err(AcpProtocolError::Malformed(_))
    ));

    let new_session =
        build_new_session_request(RequestId::Number(2), "/tmp/work").expect("new session request");
    let JsonRpcFrame::Request(request) = new_session else {
        panic!("session/new request");
    };
    assert_eq!(request.method, "session/new");
    let params = request.params.expect("params");
    assert_eq!(params["cwd"], "/tmp/work");
    assert_eq!(params["mcpServers"], json!([]));
    assert!(build_new_session_request(RequestId::Number(2), "relative/path").is_err());
    let session_id = parse_new_session_response(&json!({"sessionId": "acp_sess_1", "extra": true}))
        .expect("session/new response");
    assert_eq!(session_id.0.as_ref(), "acp_sess_1");
    assert!(parse_new_session_response(&json!({"sessionId": ""})).is_err());

    let prompt = build_prompt_request(
        RequestId::Number(3),
        &session_id,
        &[ContentBlock::Text(TextContent::new("hello"))],
    )
    .expect("prompt request");
    let JsonRpcFrame::Request(request) = prompt else {
        panic!("session/prompt request");
    };
    assert_eq!(request.method, "session/prompt");
    let params = request.params.expect("params");
    assert_eq!(params["sessionId"], "acp_sess_1");
    assert_eq!(params["prompt"][0]["type"], "text");
    assert_eq!(params["prompt"][0]["text"], "hello");

    let result = parse_prompt_response(&json!({"stopReason": "end_turn", "future": 1}))
        .expect("prompt response");
    assert_eq!(result.finish.reason, FinishReason::Stop);
    assert!(result.usage.is_none());
    let result = parse_prompt_response(&json!({"stopReason": "future_stop_reason"}))
        .expect("unknown stop reason is forward compatible");
    assert_eq!(
        result.finish.reason,
        FinishReason::Other("future_stop_reason".to_owned())
    );
    assert!(parse_prompt_response(&json!({})).is_err());
}

#[test]
fn non_text_agent_message_chunk_emits_visible_placeholder() {
    let mut mapper = AcpStreamMapper::new();
    let message = json!({
        "sessionId": "sesn_1",
        "update": {
            "sessionUpdate": "agent_message_chunk",
            "content": {"type": "image", "data": "AA==", "mimeType": "image/png"}
        }
    });
    let update = parse_session_notification(&message, "sesn_1")
        .expect("message update")
        .expect("known update");
    mapper.apply_standard_update(update).expect("apply message");
    mapper.apply_finish(
        parse_prompt_response(&json!({"stopReason": "end_turn"}))
            .expect("finish")
            .finish,
    );
    let assembled = mapper.finish().expect("assembled");
    assert_eq!(
        assembled.output.texts,
        vec!["[unsupported ACP content block omitted]"]
    );
}

#[test]
fn standard_session_updates_permissions_and_unknown_reverse_methods() {
    let thought = json!({
        "sessionId": "sesn_1",
        "update": {
            "sessionUpdate": "agent_thought_chunk",
            "content": {"type": "text", "text": "thinking"}
        }
    });
    let update = parse_session_notification(&thought, "sesn_1")
        .expect("thought update")
        .expect("known update");
    let mut mapper = AcpStreamMapper::new();
    let previews = mapper.apply_standard_update(update).expect("apply thought");
    assert!(
        previews
            .iter()
            .all(|preview| preview.event != "event_delta"),
        "official agent.thinking previews are start-only: {previews:?}"
    );
    assert!(
        previews
            .iter()
            .any(|preview| preview.data["event"]["type"] == "agent.thinking")
    );
    assert!(
        previews.iter().all(|preview| {
            preview.data["event"]["type"] != crate::events::RUNTIDE_THINKING_EVENT_TYPE
        }),
        "extension previews are disabled by default: {previews:?}"
    );

    let message = json!({
        "sessionId": "sesn_1",
        "update": {
            "sessionUpdate": "agent_message_chunk",
            "content": {"type": "text", "text": "answer"}
        }
    });
    let update = parse_session_notification(&message, "sesn_1")
        .expect("message update")
        .expect("known update");
    mapper.apply_standard_update(update).expect("apply message");
    let plan = json!({
        "sessionId": "sesn_1",
        "update": {"sessionUpdate": "plan", "entries": []}
    });
    let update = parse_session_notification(&plan, "sesn_1")
        .expect("plan update")
        .expect("known plan");
    assert!(
        mapper
            .apply_standard_update(update)
            .expect("ignored plan")
            .is_empty()
    );
    let unknown = json!({
        "sessionId": "sesn_1",
        "update": {"sessionUpdate": "future_update", "future": 1}
    });
    assert_eq!(
        parse_session_notification(&unknown, "sesn_1").expect("unknown ignored"),
        None
    );
    assert!(parse_session_notification(&message, "other").is_err());
    mapper.apply_finish(
        parse_prompt_response(&json!({"stopReason":"end_turn"}))
            .expect("finish")
            .finish,
    );
    let assembled = mapper.finish().expect("assembled");
    assert_eq!(assembled.output.texts, vec!["answer"]);

    let permission = json!({
        "sessionId": "sesn_1",
        "toolCall": {"toolCallId": "call_1", "title": "run"},
        "options": [
            {"optionId": "allow_1", "name": "Allow", "kind": "allow_once"},
            {"optionId": "reject_1", "name": "Deny", "kind": "reject_once"}
        ]
    });
    let request = parse_permission_request(&permission).expect("permission request");
    let deny = resolve_permission_request(&request, AcpPermissionMode::Deny);
    let deny_result = serde_json::to_value(&deny).expect("deny response");
    assert_eq!(deny_result["outcome"]["outcome"], "selected");
    assert_eq!(deny_result["outcome"]["optionId"], "reject_1");
    let allow = resolve_permission_request(&request, AcpPermissionMode::AllowOnce);
    let allow_result = serde_json::to_value(&allow).expect("allow response");
    assert_eq!(allow_result["outcome"]["optionId"], "allow_1");
    let frame = permission_response_frame(RequestId::Number(7), &request, AcpPermissionMode::Deny)
        .expect("permission frame");
    let JsonRpcFrame::Response { id, result } = frame else {
        panic!("permission response frame");
    };
    assert_eq!(id, RequestId::Number(7));
    assert_eq!(result["outcome"]["optionId"], "reject_1");

    let no_match = parse_permission_request(&json!({
        "sessionId": "sesn_1",
        "toolCall": {"toolCallId": "call_2"},
        "options": []
    }))
    .expect("empty options");
    let cancelled = resolve_permission_request(&no_match, AcpPermissionMode::Deny);
    assert_eq!(
        serde_json::to_value(cancelled).expect("cancelled")["outcome"]["outcome"],
        "cancelled"
    );
    let unsupported = unsupported_method_response(RequestId::Number(8), "fs/read_text_file");
    let JsonRpcFrame::Error { id, error } = unsupported else {
        panic!("unsupported response");
    };
    assert_eq!(id, RequestId::Number(8));
    assert_eq!(error.code, -32601);
    let _ = PermissionOptionKind::RejectOnce;
}

#[test]
fn acp_thought_previews_are_start_only_and_extension_is_opt_in() {
    use crate::events::RUNTIDE_THINKING_EVENT_TYPE;
    use crate::thinking::ThinkingContentPolicy;

    let thought = |text: &str| {
        parse_session_notification(
            &json!({
                "sessionId": "sesn_1",
                "update": {
                    "sessionUpdate": "agent_thought_chunk",
                    "content": {"type": "text", "text": text}
                }
            }),
            "sesn_1",
        )
        .expect("thought update")
        .expect("known update")
    };

    let mut disabled = AcpStreamMapper::new();
    let previews = disabled
        .apply_standard_update(thought("first"))
        .expect("apply");
    assert_eq!(previews.len(), 1, "{previews:?}");
    assert_eq!(previews[0].event, "event_start");
    assert_eq!(previews[0].data["event"]["type"], "agent.thinking");

    // ACP has no final-text override update: readable thought text accumulates
    // from chunks, and blocks complete only with a prompt finish.
    let mut unfinished = AcpStreamMapper::new().with_thinking_policy(ThinkingContentPolicy {
        enabled: true,
        max_bytes: 1024,
    });
    unfinished
        .apply_standard_update(thought("incomplete"))
        .expect("apply");
    assert!(matches!(
        unfinished.finish(),
        Err(AcpProtocolError::MissingFinish)
    ));

    let mut mapper = AcpStreamMapper::new().with_thinking_policy(ThinkingContentPolicy {
        enabled: true,
        max_bytes: 5,
    });
    let first = mapper
        .apply_standard_update(thought("ab"))
        .expect("apply first");
    let official_id = first
        .iter()
        .find(|preview| preview.data["event"]["type"] == "agent.thinking")
        .and_then(|preview| preview.data["event"]["id"].as_str())
        .expect("official thinking id")
        .to_owned();
    let extension_id = first
        .iter()
        .find(|preview| preview.data["event"]["type"] == RUNTIDE_THINKING_EVENT_TYPE)
        .and_then(|preview| preview.data["event"]["id"].as_str())
        .expect("extension thinking id")
        .to_owned();
    assert_ne!(official_id, extension_id);
    let first_delta = first
        .iter()
        .find(|preview| preview.event == "event_delta")
        .expect("extension delta");
    assert_eq!(first_delta.data["event_id"], extension_id);
    assert_eq!(
        first_delta.data["delta"]["content"],
        json!({"type": "thinking", "text": "ab"})
    );
    assert!(
        first
            .iter()
            .all(|preview| preview.data["event_id"] != official_id),
        "official agent.thinking never carries content deltas: {first:?}"
    );

    let second = mapper
        .apply_standard_update(thought("cdef"))
        .expect("apply second");
    assert_eq!(second.len(), 1, "{second:?}");
    assert_eq!(second[0].event, "event_delta");
    assert_eq!(second[0].data["event_id"], extension_id);
    assert_eq!(second[0].data["delta"]["content"]["text"], "cde");
    let third = mapper
        .apply_standard_update(thought("g"))
        .expect("apply third");
    assert!(
        third.is_empty(),
        "extension preview deltas stop at the byte limit: {third:?}"
    );

    let message = parse_session_notification(
        &json!({
            "sessionId": "sesn_1",
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": "answer"}
            }
        }),
        "sesn_1",
    )
    .expect("message update")
    .expect("known update");
    let message_previews = mapper
        .apply_standard_update(message)
        .expect("apply message");
    assert!(
        message_previews.iter().any(|preview| {
            preview.event == "event_delta" && preview.data["delta"]["content"]["type"] == "text"
        }),
        "{message_previews:?}"
    );
    mapper.apply_finish(
        parse_prompt_response(&json!({"stopReason": "end_turn"}))
            .expect("finish")
            .finish,
    );
    let assembled = mapper.finish().expect("assembled");
    assert!(assembled.output.has_reasoning);
    assert_eq!(assembled.thinking_blocks.len(), 1);
    assert_eq!(assembled.thinking_blocks[0].event_id, extension_id);
    assert_eq!(assembled.thinking_blocks[0].text, "abcde");
    assert!(assembled.thinking_blocks[0].truncated);
}

#[test]
fn observational_updates_are_forward_compatible_but_core_chunks_fail_closed() {
    let malformed_tool_update = json!({
        "sessionId": "sesn_1",
        "update": {"sessionUpdate": "tool_call_update", "title": "missing toolCallId"}
    });
    assert_eq!(
        parse_session_notification(&malformed_tool_update, "sesn_1")
            .expect("malformed observational update ignored"),
        None
    );
    let malformed_usage = json!({
        "sessionId": "sesn_1",
        "update": {"sessionUpdate": "usage_update"}
    });
    assert_eq!(
        parse_session_notification(&malformed_usage, "sesn_1")
            .expect("malformed observational update ignored"),
        None
    );
    let evolved_usage = json!({
        "sessionId": "sesn_1",
        "update": {"sessionUpdate": "usage_update", "used": 10, "size": 100, "futureField": 1}
    });
    let update = parse_session_notification(&evolved_usage, "sesn_1")
        .expect("evolved usage parsed")
        .expect("known usage update");
    let mut mapper = AcpStreamMapper::new();
    assert!(
        mapper
            .apply_standard_update(update)
            .expect("usage ignored")
            .is_empty()
    );

    let malformed_core = json!({
        "sessionId": "sesn_1",
        "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": 42}}
    });
    assert!(parse_session_notification(&malformed_core, "sesn_1").is_err());
}

#[test]
fn permission_parser_tolerates_evolved_tool_call_payloads() {
    let evolved = json!({
        "sessionId": "sesn_1",
        "toolCall": {"futureField": true, "nested": {"x": 1}},
        "options": [
            {"optionId": "deny_1", "name": "Deny", "kind": "reject_always"}
        ]
    });
    let request = parse_permission_request(&evolved).expect("tolerant permission request");
    let response = resolve_permission_request(&request, AcpPermissionMode::Deny);
    let value = serde_json::to_value(response).expect("response");
    assert_eq!(value["outcome"]["optionId"], "deny_1");
}

#[test]
fn render_acp_prompt_contains_system_memory_and_history() {
    let mut input = sample_input();
    input.skills = vec![crate::context::SkillResource {
        name: "acp-skill".to_owned(),
        description: "must stay internal".to_owned(),
        location: "skills/acp/SKILL.md".to_owned(),
    }];
    let first = render_acp_prompt(&input).expect("render");
    let second = render_acp_prompt(&input).expect("render again");
    assert_eq!(first, second);
    let text = match &first[0] {
        ContentBlock::Text(text) => text.text.clone(),
        other => panic!("expected text block: {other:?}"),
    };
    assert!(text.contains("be concise"), "{text}");
    assert!(text.contains("notes"), "{text}");
    assert!(text.contains("hello"), "{text}");
    assert!(text.contains("ok"), "{text}");
    assert!(
        !text.contains("available_skills") && !text.contains("acp-skill"),
        "ACP drivers keep their own skill handling: {text}"
    );
}

#[test]
fn render_acp_prompt_bounds_oversized_replay_history() {
    let mut input = sample_input();
    let mut events = Vec::new();
    for index in 0..80u64 {
        let text = format!("turn-{index} {}", "x".repeat(64 * 1024));
        events.push(stored_event(
            index as i64 + 1,
            &format!("u{index}"),
            "user.message",
            json!({
                "type": "user.message",
                "id": format!("u{index}"),
                "content": [{"type": "text", "text": text}]
            }),
        ));
    }
    input.events = Arc::new(events);
    let first = render_acp_prompt(&input).expect("render");
    let second = render_acp_prompt(&input).expect("render again");
    assert_eq!(first, second);
    let ContentBlock::Text(text) = &first[0] else {
        panic!("expected text block");
    };
    assert!(
        text.text.len() < MAX_STEP_FRAME_BYTES,
        "prompt must be bounded, got {} bytes",
        text.text.len()
    );
    assert!(text.text.contains("turn-79 "), "newest turn must be kept");
    assert!(
        text.text.contains("earlier transcript omitted"),
        "omission marker missing"
    );
    assert!(
        !text.text.contains("turn-0 "),
        "oldest turn must be replaced by the omission marker"
    );
    let frame = build_prompt_request(RequestId::Number(3), &SessionId::new("sesn_1"), &first)
        .expect("prompt request");
    let encoded = encode_frame(&frame, MAX_STEP_FRAME_BYTES)
        .expect("bounded replay prompt must fit the step frame cap");
    assert!(encoded.len() <= MAX_STEP_FRAME_BYTES);
}

#[test]
fn large_prompt_payload_encodes_only_with_step_limit() {
    let session_id = SessionId::new("sesn_1");
    let prompt = vec![ContentBlock::Text(TextContent::new("x".repeat(300 * 1024)))];
    let frame = build_prompt_request(RequestId::Number(3), &session_id, &prompt).expect("request");
    assert!(matches!(
        encode_frame(&frame, 256 * 1024),
        Err(AcpProtocolError::FrameTooLarge { .. })
    ));
    let encoded = encode_frame(&frame, MAX_STEP_FRAME_BYTES).expect("large frame");
    assert!(encoded.len() > 256 * 1024);
    assert_eq!(
        decode_frame(&encoded, MAX_STEP_FRAME_BYTES).expect("decode"),
        frame
    );
}
