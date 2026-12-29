// SPDX-License-Identifier: Apache-2.0

use serde_json::json;

use crate::error::ApiError;

use super::resource_params::validate_github_url;
use super::*;

#[test]
fn agent_reference_accepts_short_and_override_forms() {
    assert_eq!(
        parse_agent_reference(&json!("agent_1")).expect("short").id,
        "agent_1"
    );
    let parsed = parse_agent_reference(&json!({
        "type": "agent_with_overrides",
        "id": "agent_1",
        "version": 2,
        "system": null
    }))
    .expect("override");
    assert_eq!(parsed.version, Some(2));
    assert!(parsed.overrides.is_some());
}

#[test]
fn event_batch_enforces_system_message_rules() {
    let request = SendEventsRequest {
        events: vec![
            json!({"type": "user.message", "content": [{"type": "text", "text": "hi"}]}),
            json!({"type": "system.message", "content": [{"type": "text", "text": "ctx"}]}),
        ],
    };
    assert!(parse_send_events(&request).is_ok());
    let bad = SendEventsRequest {
        events: vec![
            json!({"type": "system.message", "content": [{"type": "text", "text": "ctx"}]}),
            json!({"type": "user.message", "content": [{"type": "text", "text": "hi"}]}),
        ],
    };
    assert!(parse_send_events(&bad).is_err());
}

#[test]
fn send_events_batch_size_is_bounded() {
    let accepted = SendEventsRequest {
        events: vec![json!({"type": "user.interrupt"}); MAX_SEND_EVENTS],
    };
    assert_eq!(
        parse_send_events(&accepted)
            .expect("boundary batch accepted")
            .len(),
        MAX_SEND_EVENTS
    );
    let rejected = SendEventsRequest {
        events: vec![json!({"type": "user.interrupt"}); MAX_SEND_EVENTS + 1],
    };
    match parse_send_events(&rejected) {
        Err(error @ ApiError::InvalidRequest(_)) => {
            assert_eq!(error.status_code(), 400);
            assert_eq!(
                error.message(),
                format!("events must contain at most {MAX_SEND_EVENTS} events")
            );
        }
        other => panic!("expected invalid_request_error, got {other:?}"),
    }
}

#[test]
fn lifecycle_events_are_not_sendable() {
    let request = SendEventsRequest {
        events: vec![json!({"type": "session.status_running"})],
    };
    assert!(parse_send_events(&request).is_err());
}

#[test]
fn server_generated_thinking_extension_events_are_not_sendable() {
    let request = SendEventsRequest {
        events: vec![json!({
            "type": "runtide.thinking",
            "text": "client supplied reasoning",
            "truncated": false
        })],
    };
    let error = parse_send_events(&request).expect_err("must reject client write");
    assert!(
        error
            .to_string()
            .contains("event type \"runtide.thinking\" is not sendable"),
        "{error}"
    );
}

#[test]
fn settle_events_accept_optional_session_thread_id() {
    for valid in [
        json!({
            "type": "user.tool_confirmation",
            "tool_use_id": "sevt_1",
            "result": "allow",
            "session_thread_id": "sthr_child"
        }),
        json!({
            "type": "user.tool_confirmation",
            "tool_use_id": "sevt_1",
            "result": "allow",
            "session_thread_id": null
        }),
        json!({
            "type": "user.tool_result",
            "tool_use_id": "sevt_1",
            "content": [{"type": "text", "text": "ok"}],
            "session_thread_id": "sthr_child"
        }),
        json!({
            "type": "user.custom_tool_result",
            "custom_tool_use_id": "sevt_2",
            "content": [{"type": "text", "text": "ok"}],
            "session_thread_id": "sthr_child"
        }),
    ] {
        let parsed = parse_event_params(&valid, "events[0]").expect("valid settle event");
        if valid["session_thread_id"].is_string() {
            assert_eq!(
                parsed.params.get("session_thread_id"),
                Some(&json!("sthr_child"))
            );
        } else {
            assert!(!parsed.params.contains_key("session_thread_id"));
        }
    }
    for invalid_event in [
        json!({
            "type": "user.tool_confirmation",
            "tool_use_id": "sevt_1",
            "result": "allow",
            "session_thread_id": ""
        }),
        json!({
            "type": "user.tool_result",
            "tool_use_id": "sevt_1",
            "session_thread_id": 42
        }),
        json!({
            "type": "user.custom_tool_result",
            "custom_tool_use_id": "sevt_2",
            "session_thread_id": "x".repeat(129)
        }),
    ] {
        assert!(parse_event_params(&invalid_event, "events[0]").is_err());
    }
}

#[test]
fn github_url_requires_https_host_and_no_credentials() {
    for valid in [
        "https://github.com/example/repo.git",
        "https://github.enterprise.example/team/repo",
    ] {
        assert!(validate_github_url(valid).is_ok(), "{valid}");
    }
    for invalid_url in [
        "http://github.com/example/repo.git",
        "ssh://git@github.com/example/repo.git",
        "git://github.com/example/repo.git",
        "git@github.com:example/repo.git",
        "https://user:token@github.com/example/repo.git",
        "https://github.com/example/repo.git#main",
        "https:///example/repo.git",
        "https://",
        "not a url",
    ] {
        assert!(
            validate_github_url(invalid_url).is_err(),
            "{invalid_url} should be rejected"
        );
    }
    let resource = serde_json::from_value::<SessionResourceParams>(json!({
        "type": "github_repository",
        "url": "http://github.com/example/repo.git",
        "authorization_token": "ghp_token"
    }))
    .expect("shape");
    assert!(resource.validate().is_err());
}

#[test]
fn resource_validation_is_discriminated() {
    let file = serde_json::from_value::<SessionResourceParams>(json!({
        "type": "file",
        "file_id": "file_1"
    }))
    .expect("file");
    assert!(file.validate().is_ok());
    let bad = serde_json::from_value::<SessionResourceParams>(json!({
        "type": "file",
        "file_id": "file_1",
        "url": "https://example.com"
    }))
    .expect("shape");
    assert!(bad.validate().is_err());
    for mount_path in [
        ".",
        "..",
        "/workspace/repo.",
        "/workspace/...",
        "/workspace",
        "/skills/notes",
        "/SKILLS/demo",
        "/.tmp/cache",
        "/workspace/.TMP/cache",
    ] {
        let resource = serde_json::from_value::<SessionResourceParams>(json!({
            "type": "file",
            "file_id": "file_1",
            "mount_path": mount_path
        }))
        .expect("shape");
        assert!(resource.validate().is_err(), "{mount_path}");
    }
    for mount_path in ["/workspace/repo", "/data", "/mnt/memory/notes"] {
        let resource = serde_json::from_value::<SessionResourceParams>(json!({
            "type": "file",
            "file_id": "file_1",
            "mount_path": mount_path
        }))
        .expect("shape");
        assert!(resource.validate().is_ok(), "{mount_path}");
    }
}

#[test]
fn session_title_and_metadata_counts_are_characters() {
    let request: CreateSessionRequest = serde_json::from_value(json!({
        "agent": "agent_1",
        "environment_id": "env_1",
        "title": "é".repeat(500),
        "metadata": {"k".repeat(64): "é".repeat(512)}
    }))
    .expect("deserialize");
    assert!(request.validate().is_ok());
    let request: CreateSessionRequest = serde_json::from_value(json!({
        "agent": "agent_1",
        "environment_id": "env_1",
        "title": "é".repeat(501)
    }))
    .expect("deserialize");
    assert!(request.validate().is_err());
    let request: UpdateSessionRequest = serde_json::from_value(json!({
        "title": "é".repeat(500)
    }))
    .expect("deserialize");
    assert!(request.validate().is_ok());
    let request: UpdateSessionRequest = serde_json::from_value(json!({
        "metadata": {"k".repeat(65): "v"}
    }))
    .expect("deserialize");
    assert!(request.validate().is_err());
    let request: UpdateSessionRequest = serde_json::from_value(json!({
        "metadata": {"k": "é".repeat(513)}
    }))
    .expect("deserialize");
    assert!(request.validate().is_err());
}

#[test]
fn agent_override_rejects_dangling_mcp_references() {
    assert!(
        parse_agent_reference(&json!({
            "type": "agent_with_overrides",
            "id": "agent_1",
            "tools": [{"type": "mcp_toolset", "mcp_server_name": "missing"}],
            "mcp_servers": []
        }))
        .is_err()
    );
    let request: UpdateSessionRequest = serde_json::from_value(json!({
        "agent": {
            "tools": [{"type": "mcp_toolset", "mcp_server_name": "missing"}],
            "mcp_servers": []
        }
    }))
    .expect("deserialize");
    assert!(request.validate().is_err());
}
