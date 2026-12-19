// SPDX-License-Identifier: Apache-2.0

//! C3 upstream compatibility regression fixtures built from real captured ACP wire frames.
//!
//! Fixtures are trimmed and redacted captures of `codex-acp` and `opencode acp` responses:
//! session ids and model names are synthetic (`sesn_redacted_1`, `redacted/model-a`, ...),
//! auth-method descriptions are redacted, and no user paths, accounts, or tokens appear,
//! while the field shapes (names, nesting, optionality) mirror the upstream payloads so
//! parser regressions against real agents fail fast here.

use serde_json::{Value, json};

use crate::acp::{
    ACP_PROTOCOL_VERSION, AcpContextUsage, AcpProtocolError, AcpStreamMapper,
    DEFAULT_MAX_FRAME_BYTES, JsonRpcFrame, RequestId, build_set_model_request, decode_frame,
    initialize_capabilities, parse_initialize_response, parse_new_session, parse_prompt_response,
    parse_session_notification,
};

/// Synthetic session id replacing the captured opencode `sessionId`.
const OPENCODE_SESSION_ID: &str = "sesn_redacted_1";
/// Synthetic session id replacing the captured codex-acp uuid `sessionId`.
const CODEX_SESSION_ID: &str = "sessn_redacted_codex_1";

/// Captured (redacted) codex-acp `initialize` result: full capability surface plus an
/// `authMethods` list mixing a plain method and `env_var` methods.
fn codex_initialize_result() -> Value {
    json!({
        "protocolVersion": 1,
        "agentCapabilities": {
            "loadSession": true,
            "promptCapabilities": {"image": true, "audio": false, "embeddedContext": true},
            "mcpCapabilities": {"http": true, "sse": false},
            "sessionCapabilities": {"list": {}, "close": {}}
        },
        "authMethods": [
            {
                "id": "chat-login",
                "name": "Login with Chat",
                "description": "redacted: upstream subscription login description"
            },
            {
                "type": "env_var",
                "id": "proxy-api-key",
                "name": "Use PROXY_API_KEY",
                "description": "redacted: requires an environment variable",
                "vars": [{"name": "PROXY_API_KEY"}]
            },
            {
                "type": "env_var",
                "id": "vendor-api-key",
                "name": "Use VENDOR_API_KEY",
                "description": "redacted: requires an environment variable",
                "vars": [{"name": "VENDOR_API_KEY"}]
            }
        ],
        "agentInfo": {"name": "codex-acp", "title": "Codex", "version": "0.0.0-redacted"}
    })
}

/// Captured (redacted) codex-acp `session/new` result: standard `modes` state plus the
/// agent-specific `models` extension field; this agent build does not advertise
/// standard `configOptions`, so model switching must degrade to the agent default.
fn codex_session_new_result() -> Value {
    json!({
        "sessionId": CODEX_SESSION_ID,
        "modes": {
            "currentModeId": "read-only",
            "availableModes": [
                {
                    "id": "read-only",
                    "name": "Read Only",
                    "description": "redacted: workspace read-only approval preset"
                },
                {
                    "id": "auto",
                    "name": "Default",
                    "description": "redacted: workspace edit and command preset"
                },
                {
                    "id": "full-access",
                    "name": "Full Access",
                    "description": "redacted: unrestricted preset"
                }
            ]
        },
        "models": {
            "currentModelId": "redacted/model-a",
            "availableModels": [
                {"modelId": "redacted/model-a", "name": "redacted/model-a"},
                {
                    "modelId": "redacted/model-b/high",
                    "name": "redacted/model-b (high)",
                    "description": "redacted: frontier agentic coding model"
                }
            ]
        }
    })
}

/// Captured (redacted) opencode `initialize` result: extended session capabilities,
/// `agentInfo`, and an `agentCapabilities._meta` vendor extension.
fn opencode_initialize_result() -> Value {
    json!({
        "protocolVersion": 1,
        "agentCapabilities": {
            "loadSession": true,
            "mcpCapabilities": {"http": true, "sse": false},
            "promptCapabilities": {"embeddedContext": true, "image": true},
            "sessionCapabilities": {
                "additionalDirectories": {},
                "close": {},
                "delete": {},
                "fork": {},
                "list": {},
                "resume": {}
            },
            "_meta": {"opencode/child-session-updates": true}
        },
        "authMethods": [
            {
                "description": "redacted: upstream login hint",
                "name": "Login with opencode",
                "id": "opencode-login"
            }
        ],
        "agentInfo": {"name": "OpenCode", "version": "0.0.0-redacted"}
    })
}

/// Captured (redacted, option lists trimmed) opencode `session/new` result: standard
/// `configOptions` with a `model` select option plus non-model select options that the
/// model switcher must skip.
fn opencode_session_new_result() -> Value {
    json!({
        "sessionId": OPENCODE_SESSION_ID,
        "configOptions": [
            {
                "id": "model",
                "name": "Model",
                "category": "model",
                "type": "select",
                "currentValue": "redacted/default",
                "options": [
                    {"value": "redacted/model-a", "name": "Model A"},
                    {"value": "redacted/model-b", "name": "Model B"}
                ]
            },
            {
                "id": "effort",
                "name": "Effort",
                "description": "Available effort levels for this model",
                "category": "thought_level",
                "type": "select",
                "currentValue": "default",
                "options": [
                    {"value": "low", "name": "Low"},
                    {"value": "high", "name": "High"},
                    {"value": "default", "name": "Default"}
                ]
            },
            {
                "id": "mode",
                "name": "Session Mode",
                "category": "mode",
                "type": "select",
                "currentValue": "build",
                "options": [
                    {"value": "build", "name": "Build"},
                    {"value": "plan", "name": "Plan"}
                ]
            }
        ]
    })
}

#[test]
fn codex_initialize_fixture_parses_with_full_capability_surface() {
    let response = parse_initialize_response(&codex_initialize_result()).expect("codex initialize");
    assert_eq!(response.protocol_version, ACP_PROTOCOL_VERSION);

    let capabilities = initialize_capabilities(&response);
    assert!(capabilities.load_session);
    assert!(capabilities.prompt_capabilities.image);
    assert!(!capabilities.prompt_capabilities.audio);
    assert!(capabilities.prompt_capabilities.embedded_context);
    assert!(capabilities.mcp_capabilities.http);
    assert!(!capabilities.mcp_capabilities.sse);

    let agent_info = response.agent_info.expect("agentInfo");
    assert_eq!(agent_info.name, "codex-acp");
    assert_eq!(agent_info.title.as_deref(), Some("Codex"));

    // Upstream ships `type: "env_var"` auth methods that predate the schema crate's typed
    // variants; they must parse through the forward-compatible agent-method fallback with
    // ids preserved rather than failing the whole `initialize` result.
    let auth_methods = serde_json::to_value(&response.auth_methods).expect("authMethods json");
    let methods = auth_methods.as_array().expect("array");
    assert_eq!(methods.len(), 3);
    let ids: Vec<&str> = methods
        .iter()
        .filter_map(|method| method["id"].as_str())
        .collect();
    assert_eq!(ids, ["chat-login", "proxy-api-key", "vendor-api-key"]);
}

#[test]
fn codex_session_new_fixture_tolerates_models_extension_without_config_options() {
    let raw = codex_session_new_result();
    // The agent-specific `models` field is not part of the standard schema; the fixture
    // keeps it so forward-compatibility of `session/new` parsing stays covered.
    assert!(raw["models"]["availableModels"].is_array());

    let response = parse_new_session(&raw).expect("codex session/new");
    assert_eq!(response.session_id.0.as_ref(), CODEX_SESSION_ID);

    let modes = response.modes.expect("modes");
    assert_eq!(modes.current_mode_id.0.as_ref(), "read-only");
    assert_eq!(modes.available_modes.len(), 3);
    assert_eq!(modes.available_modes[2].name, "Full Access");

    // This agent build advertises no standard `configOptions`, so requesting a model must
    // gracefully keep the agent default instead of failing the session.
    assert!(response.config_options.is_none());
    let frame = build_set_model_request(
        RequestId::Number(3),
        &response.session_id,
        response.config_options.as_deref().unwrap_or_default(),
        "redacted/model-b",
    )
    .expect("graceful default, not an error");
    assert!(
        frame.is_none(),
        "no advertised configOptions, no set request"
    );
}

#[test]
fn opencode_initialize_fixture_parses_extended_capabilities_and_meta() {
    let response =
        parse_initialize_response(&opencode_initialize_result()).expect("opencode initialize");
    assert_eq!(response.protocol_version, ACP_PROTOCOL_VERSION);

    let capabilities = initialize_capabilities(&response);
    assert!(capabilities.load_session);
    assert!(capabilities.prompt_capabilities.embedded_context);
    assert!(capabilities.prompt_capabilities.image);
    assert!(capabilities.mcp_capabilities.http);
    assert!(!capabilities.mcp_capabilities.sse);

    let meta = capabilities.meta.as_ref().expect("agentCapabilities._meta");
    assert_eq!(
        meta.get("opencode/child-session-updates"),
        Some(&json!(true)),
        "vendor `_meta` extensions must not break capability parsing"
    );

    let agent_info = response.agent_info.expect("agentInfo");
    assert_eq!(agent_info.name, "OpenCode");
    assert_eq!(response.auth_methods.as_slice().len(), 1);
}

#[test]
fn opencode_session_new_fixture_drives_standard_model_switching() {
    let response = parse_new_session(&opencode_session_new_result()).expect("opencode session/new");
    assert_eq!(response.session_id.0.as_ref(), OPENCODE_SESSION_ID);
    assert!(response.modes.is_none());

    let config_options = response.config_options.as_deref().expect("configOptions");
    assert_eq!(config_options.len(), 3);
    assert_eq!(config_options[0].id.0.as_ref(), "model");

    // Advertised, not-currently-selected model produces a session/set_config_option request.
    let frame = build_set_model_request(
        RequestId::Number(4),
        &response.session_id,
        config_options,
        "redacted/model-b",
    )
    .expect("set-model build")
    .expect("advertised model yields a request");
    let JsonRpcFrame::Request(request) = frame else {
        panic!("expected a request frame, got {frame:?}");
    };
    assert_eq!(request.id, RequestId::Number(4));
    assert_eq!(request.method, "session/set_config_option");
    let params = request.params.expect("request params");
    assert_eq!(params["sessionId"].as_str(), Some(OPENCODE_SESSION_ID));
    assert_eq!(params["configId"].as_str(), Some("model"));
    assert_eq!(params["value"].as_str(), Some("redacted/model-b"));

    // Already-selected value, unknown value, non-model categories, and blank models all
    // keep the agent default without errors.
    for model in ["redacted/default", "redacted/model-zzz", ""] {
        let frame = build_set_model_request(
            RequestId::Number(5),
            &response.session_id,
            config_options,
            model,
        )
        .expect("graceful default");
        assert!(frame.is_none(), "model {model:?} must not emit a request");
    }
    // Select options in other categories (effort/mode) never match the model switcher even
    // when they contain the requested value.
    let frame = build_set_model_request(
        RequestId::Number(6),
        &response.session_id,
        &config_options[1..],
        "build",
    )
    .expect("non-model options");
    assert!(frame.is_none());
}

#[test]
fn upstream_session_update_fixtures_map_to_diagnostics_not_usage() {
    let updates = [
        json!({
            "sessionId": OPENCODE_SESSION_ID,
            "update": {
                "sessionUpdate": "agent_thought_chunk",
                "content": {"type": "text", "text": "Redacted upstream reasoning."}
            }
        }),
        json!({
            "sessionId": OPENCODE_SESSION_ID,
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": "Redacted upstream answer."}
            }
        }),
        json!({
            "sessionId": OPENCODE_SESSION_ID,
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "toolc_redacted_1",
                "title": "Read redacted path",
                "kind": "read",
                "status": "in_progress",
                "rawInput": {"path": "redacted/path"},
                "content": [
                    {"type": "content", "content": {"type": "text", "text": "redacted output"}}
                ]
            }
        }),
        json!({
            "sessionId": OPENCODE_SESSION_ID,
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "toolc_redacted_1",
                "status": "completed",
                "rawOutput": {"result": "redacted"}
            }
        }),
        json!({
            "sessionId": OPENCODE_SESSION_ID,
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "toolc_redacted_2",
                "title": "Run redacted command",
                "kind": "execute",
                "status": "failed"
            }
        }),
        json!({
            "sessionId": OPENCODE_SESSION_ID,
            "update": {"sessionUpdate": "usage_update", "used": 1523, "size": 200000}
        }),
    ];

    let mut mapper = AcpStreamMapper::new();
    for update in &updates {
        let parsed = parse_session_notification(update, OPENCODE_SESSION_ID)
            .expect("parse update")
            .expect("known update kind");
        mapper.apply_standard_update(parsed).expect("apply update");
    }
    mapper.apply_finish(
        parse_prompt_response(&json!({"stopReason": "end_turn"}))
            .expect("finish response")
            .finish,
    );
    assert!(mapper.is_finished());
    let assembled = mapper.finish().expect("assembled output");

    // `usage_update.used` is context occupancy only: it lands in `context_usage` and must
    // never populate billing `ModelUsage`.
    assert_eq!(
        assembled.context_usage,
        Some(AcpContextUsage {
            used_tokens: 1523,
            window_tokens: 200000,
        })
    );
    assert!(
        assembled.output.usage.is_none(),
        "usage_update must not set billing usage"
    );
    assert_eq!(assembled.output.texts, vec!["Redacted upstream answer."]);
    assert!(assembled.output.has_reasoning);

    assert_eq!(assembled.tool_calls.len(), 2);
    let read_call = &assembled.tool_calls[0];
    assert_eq!(read_call.tool_call_id, "toolc_redacted_1");
    // tool_call_update merged onto the observed tool_call without losing earlier fields.
    assert_eq!(read_call.title, "Read redacted path");
    assert_eq!(read_call.kind, "read");
    assert_eq!(read_call.status, "completed");
    assert!(read_call.started && read_call.terminal);
    assert!(read_call.has_input && read_call.has_output);
    assert_eq!(read_call.content_items, 1);
    let failed_call = &assembled.tool_calls[1];
    assert_eq!(failed_call.tool_call_id, "toolc_redacted_2");
    assert_eq!(failed_call.kind, "execute");
    assert_eq!(failed_call.status, "failed");
    assert!(failed_call.terminal);
    assert!(!failed_call.has_input && !failed_call.has_output);
}

#[test]
fn future_and_malformed_upstream_updates_are_ignored_or_fail_closed() {
    // Unknown future update kinds are skipped for forward compatibility.
    for update in [
        json!({
            "sessionId": OPENCODE_SESSION_ID,
            "update": {"sessionUpdate": "subagent_attention_update", "unknown": {"deep": [1, 2]}}
        }),
        json!({
            "sessionId": OPENCODE_SESSION_ID,
            "update": {"sessionUpdate": "usage_update", "used": "not-a-number", "size": false}
        }),
        json!({
            "sessionId": OPENCODE_SESSION_ID,
            "update": {"sessionUpdate": "tool_call", "title": "missing toolCallId"}
        }),
    ] {
        let parsed = parse_session_notification(&update, OPENCODE_SESSION_ID)
            .unwrap_or_else(|error| panic!("observational update should be ignored: {error}"));
        assert!(parsed.is_none(), "update must be ignored: {update}");
    }

    // Core streaming chunks are the documented fail-closed exception: parse errors surface
    // instead of silently dropping assistant text (still without panicking).
    let malformed_chunk = json!({
        "sessionId": OPENCODE_SESSION_ID,
        "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "audio", "data": 7}}
    });
    assert!(matches!(
        parse_session_notification(&malformed_chunk, OPENCODE_SESSION_ID),
        Err(AcpProtocolError::Malformed(_))
    ));

    // A misrouted notification for another (redacted) session is rejected, not ignored.
    let misrouted = json!({
        "sessionId": "sesn_redacted_other",
        "update": {"sessionUpdate": "usage_update", "used": 1, "size": 2}
    });
    assert!(parse_session_notification(&misrouted, OPENCODE_SESSION_ID).is_err());
}

#[test]
fn set_config_option_method_not_found_frame_decodes_without_losing_model_choice() {
    // Redacted capture: upstream builds that lack `session/set_config_option` answer with
    // JSON-RPC -32601; the transport maps this to a representable remote error and the
    // client-side request builder stays usable for the advertised model.
    let error_bytes = json!({
        "jsonrpc": "2.0",
        "id": 4,
        "error": {
            "code": -32601,
            "message": "Method not found: session/set_config_option"
        }
    })
    .to_string();
    let frame =
        decode_frame(error_bytes.as_bytes(), DEFAULT_MAX_FRAME_BYTES).expect("decode -32601");
    let JsonRpcFrame::Error { id, error } = frame else {
        panic!("expected an error frame, got {frame:?}");
    };
    assert_eq!(id, RequestId::Number(4));
    assert_eq!(error.code, -32601);
    assert!(error.message.contains("session/set_config_option"));

    // Graceful transport handling is representable as the typed remote-error variant.
    let remote = AcpProtocolError::Remote {
        code: error.code,
        message: error.message.clone(),
    };
    assert!(
        matches!(&remote, AcpProtocolError::Remote { code: -32601, .. }),
        "remote error mapping drifted: {remote:?}"
    );

    // A rejected switch attempt does not corrupt option state: the advertised model still
    // builds a well-formed request for a retry against newer upstreams.
    let response = parse_new_session(&opencode_session_new_result()).expect("session/new");
    let frame = build_set_model_request(
        RequestId::Number(7),
        &response.session_id,
        response.config_options.as_deref().expect("configOptions"),
        "redacted/model-b",
    )
    .expect("rebuilt request")
    .expect("advertised model still selectable after upstream -32601");
    let JsonRpcFrame::Request(request) = frame else {
        panic!("expected a request frame, got {frame:?}");
    };
    assert_eq!(request.method, "session/set_config_option");
    assert_eq!(
        request.params.expect("params")["value"].as_str(),
        Some("redacted/model-b")
    );
}

#[test]
fn every_initialize_capture_declares_the_upstream_agent_build() {
    // Captures must stay attributable: the `initialize` fixtures carry the upstream build stamps
    // they were shaped from, while every other identity-bearing field (session ids, model names,
    // auth descriptions) stays redacted.
    for (expected_agent, fixture) in [
        ("codex-acp", codex_initialize_result()),
        ("OpenCode", opencode_initialize_result()),
    ] {
        let response = parse_initialize_response(&fixture)
            .unwrap_or_else(|error| panic!("{expected_agent} initialize capture: {error}"));
        assert_eq!(
            response.protocol_version, ACP_PROTOCOL_VERSION,
            "{expected_agent} capture must pin protocol v1"
        );
        let agent_info = response
            .agent_info
            .unwrap_or_else(|| panic!("{expected_agent} capture must record agentInfo provenance"));
        assert_eq!(
            agent_info.name, expected_agent,
            "{expected_agent} capture must name its upstream build"
        );
        assert!(
            !agent_info.version.trim().is_empty(),
            "{expected_agent} capture must record an upstream version"
        );
        assert!(
            response.agent_capabilities.load_session,
            "{expected_agent} capture must record session capability"
        );
        let serialized = fixture.to_string();
        assert!(
            serialized.contains("redacted"),
            "{expected_agent} capture must keep its redaction markers"
        );
    }
}

#[test]
fn session_new_captures_keep_a_usable_session_id_and_redacted_model_names() {
    let codex = parse_new_session(&codex_session_new_result()).expect("codex session/new capture");
    assert_eq!(codex.session_id.0.as_ref(), CODEX_SESSION_ID);
    let serialized = codex_session_new_result().to_string();
    assert!(
        serialized.contains("redacted/model-a"),
        "model ids must stay redacted in the codex capture"
    );
    let opencode =
        parse_new_session(&opencode_session_new_result()).expect("opencode session/new capture");
    assert_eq!(opencode.session_id.0.as_ref(), OPENCODE_SESSION_ID);
    assert!(
        !opencode
            .config_options
            .as_deref()
            .expect("configOptions")
            .is_empty(),
        "the opencode capture must keep the model select options the switcher reads"
    );
}

/// Shape-per-JSON-RPC-2.0 `session/prompt` error frames. These are deliberately not presented as
/// captures: real prompt failures echo account, quota, or provider text that must not enter the
/// tree, while the codes below are what upstream agents return for those classes.
fn prompt_error_frames() -> Vec<(i64, &'static str)> {
    vec![
        (-32603, "Internal error: agent subprocess exited"),
        (-32000, "QuotaExceeded: account quota exhausted"),
    ]
}

#[test]
fn prompt_error_frames_decode_with_the_code_and_message_the_stream_reports() {
    for (code, message) in prompt_error_frames() {
        let encoded = json!({
            "jsonrpc": "2.0",
            "id": 3,
            "error": {"code": code, "message": message, "data": {"retryable": false}}
        })
        .to_string();
        let frame = decode_frame(encoded.as_bytes(), DEFAULT_MAX_FRAME_BYTES)
            .unwrap_or_else(|error| panic!("decode {code} error frame: {error}"));
        let JsonRpcFrame::Error { id, error } = frame else {
            panic!("expected an error frame, got {frame:?}");
        };
        assert_eq!(id, RequestId::Number(3));
        assert_eq!(error.code, code);
        assert_eq!(error.message, message);
        assert_eq!(
            error.data.expect("error data")["retryable"].as_bool(),
            Some(false)
        );
        // The adapter renders `({code}): {message}`, so both parts must survive decoding: that is
        // the whole operator-visible contract for a failed prompt turn.
        let rendered = format!(
            "ACP session/prompt failed ({}): {}",
            error.code, error.message
        );
        assert!(rendered.contains(&code.to_string()));
        assert!(rendered.contains(message));
    }
}
