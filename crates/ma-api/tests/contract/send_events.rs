// SPDX-License-Identifier: Apache-2.0

//! Send-events contract: accepted event shapes, rejected shapes, and the
//! canonical parameter map each accepted event is stored with.

use ma_api::sessions::{
    ParsedEvent, SendEventsRequest, parse_deployment_initial_events, parse_send_events,
};
use ma_api::{ApiError, ErrorKind};
use serde_json::{Value, json};

fn send(event: Value) -> Result<Vec<ParsedEvent>, ApiError> {
    parse_send_events(&SendEventsRequest {
        events: vec![event],
    })
}

/// Canonical parameters of one accepted event, including the `type` key.
fn params(event: Value) -> Value {
    let events = send(event).expect("event accepted");
    assert_eq!(events.len(), 1);
    serde_json::to_value(&events[0].params).expect("serialize canonical params")
}

/// Message of the 400 `invalid_request_error` an event is rejected with.
fn reject(event: Value) -> String {
    match send(event) {
        Err(error @ ApiError::InvalidRequest(_)) => {
            assert_eq!(error.status_code(), 400);
            assert_eq!(error.kind(), ErrorKind::InvalidRequest);
            error.message().to_owned()
        }
        Err(other) => panic!("expected invalid_request_error, got {other:?}"),
        Ok(events) => panic!("expected rejection, accepted as {:?}", events[0].event_type),
    }
}

fn text(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

#[test]
fn user_interrupt_normalizes_its_thread_target() {
    // An interrupt with no target interrupts the session's current activity.
    assert_eq!(
        params(json!({"type": "user.interrupt"})),
        json!({"type": "user.interrupt"})
    );
    // An explicit null clears the target instead of storing a null thread.
    assert_eq!(
        params(json!({"type": "user.interrupt", "session_thread_id": null})),
        json!({"type": "user.interrupt"})
    );
    assert_eq!(
        params(json!({"type": "user.interrupt", "session_thread_id": "sthr_9"})),
        json!({"type": "user.interrupt", "session_thread_id": "sthr_9"})
    );
    for target in [json!(""), json!(42), json!(true), json!([])] {
        assert_eq!(
            reject(json!({"type": "user.interrupt", "session_thread_id": target})),
            "events[0].session_thread_id must be a non-empty string or null"
        );
    }
    assert_eq!(
        reject(json!({"type": "user.interrupt", "reason": "user pressed stop"})),
        "events[0].reason is not supported"
    );
}

#[test]
fn tool_confirmation_requires_allow_or_deny_and_ties_deny_message_to_deny() {
    assert_eq!(
        params(json!({
            "type": "user.tool_confirmation",
            "tool_use_id": "tu_1",
            "result": "allow"
        })),
        json!({
            "type": "user.tool_confirmation",
            "tool_use_id": "tu_1",
            "result": "allow"
        })
    );
    // A null deny_message is dropped, so an allow verdict never stores one.
    assert_eq!(
        params(json!({
            "type": "user.tool_confirmation",
            "tool_use_id": "tu_1",
            "result": "deny",
            "deny_message": null
        })),
        json!({
            "type": "user.tool_confirmation",
            "tool_use_id": "tu_1",
            "result": "deny"
        })
    );
    assert_eq!(
        params(json!({
            "type": "user.tool_confirmation",
            "tool_use_id": "tu_1",
            "result": "deny",
            "deny_message": "disk full"
        })),
        json!({
            "type": "user.tool_confirmation",
            "tool_use_id": "tu_1",
            "result": "deny",
            "deny_message": "disk full"
        })
    );
    assert_eq!(
        reject(json!({
            "type": "user.tool_confirmation",
            "tool_use_id": "tu_1",
            "result": "allow",
            "deny_message": "not applicable"
        })),
        "events[0].deny_message is only allowed when result is deny"
    );
    for result in [json!("ALLOW"), json!("approved")] {
        assert_eq!(
            reject(json!({
                "type": "user.tool_confirmation",
                "tool_use_id": "tu_1",
                "result": result
            })),
            "events[0].result must be allow or deny"
        );
    }
    assert_eq!(
        reject(json!({
            "type": "user.tool_confirmation",
            "tool_use_id": "tu_1",
            "result": null
        })),
        "events[0].result must be a string"
    );
    assert_eq!(
        reject(json!({
            "type": "user.tool_confirmation",
            "tool_use_id": "tu_1",
            "result": ""
        })),
        "events[0].result must not be empty"
    );
    assert_eq!(
        reject(json!({"type": "user.tool_confirmation", "result": "allow"})),
        "events[0].tool_use_id must be a string"
    );
    assert_eq!(
        reject(json!({
            "type": "user.tool_confirmation",
            "tool_use_id": "t".repeat(129),
            "result": "allow"
        })),
        "events[0].tool_use_id must be at most 128 characters"
    );
    assert_eq!(
        params(json!({
            "type": "user.tool_confirmation",
            "tool_use_id": "t".repeat(128),
            "result": "allow"
        }))["tool_use_id"],
        Value::String("t".repeat(128))
    );
}

#[test]
fn tool_result_families_keep_their_own_reference_field() {
    assert_eq!(
        params(json!({
            "type": "user.tool_result",
            "tool_use_id": "tu_1",
            "content": [text("ok")],
            "is_error": false
        })),
        json!({
            "type": "user.tool_result",
            "tool_use_id": "tu_1",
            "content": [text("ok")],
            "is_error": false
        })
    );
    assert_eq!(
        params(json!({
            "type": "user.custom_tool_result",
            "custom_tool_use_id": "ctu_1",
            "is_error": true
        })),
        json!({
            "type": "user.custom_tool_result",
            "custom_tool_use_id": "ctu_1",
            "is_error": true
        })
    );
    // The two families reference different tool-call records and are not
    // interchangeable.
    assert_eq!(
        reject(json!({
            "type": "user.tool_result",
            "custom_tool_use_id": "ctu_1",
            "content": [text("ok")]
        })),
        "events[0].custom_tool_use_id is not supported"
    );
    assert_eq!(
        reject(json!({
            "type": "user.custom_tool_result",
            "tool_use_id": "tu_1",
            "content": [text("ok")]
        })),
        "events[0].tool_use_id is not supported"
    );
    assert_eq!(
        reject(json!({"type": "user.tool_result"})),
        "events[0].tool_use_id must be a string"
    );
    assert_eq!(
        reject(json!({
            "type": "user.custom_tool_result",
            "custom_tool_use_id": "".to_owned(),
            "is_error": false
        })),
        "events[0].custom_tool_use_id must not be empty"
    );
    assert_eq!(
        reject(json!({
            "type": "user.tool_result",
            "tool_use_id": "t".repeat(129),
            "is_error": false
        })),
        "events[0].tool_use_id must be at most 128 characters"
    );
}

#[test]
fn tool_result_content_and_is_error_are_optional_with_preserved_nulls() {
    // Omitted stays omitted; an explicit null is stored as null so a later
    // reader can tell the caller cleared the flag.
    assert_eq!(
        params(json!({
            "type": "user.tool_result",
            "tool_use_id": "tu_1",
            "is_error": null
        })),
        json!({
            "type": "user.tool_result",
            "tool_use_id": "tu_1",
            "is_error": null
        })
    );
    assert_eq!(
        params(json!({"type": "user.tool_result", "tool_use_id": "tu_1"})),
        json!({"type": "user.tool_result", "tool_use_id": "tu_1"})
    );
    assert_eq!(
        params(json!({
            "type": "user.tool_result",
            "tool_use_id": "tu_1",
            "content": []
        })),
        json!({"type": "user.tool_result", "tool_use_id": "tu_1", "content": []})
    );
    for is_error in [json!("true"), json!(1), json!([])] {
        assert_eq!(
            reject(json!({
                "type": "user.tool_result",
                "tool_use_id": "tu_1",
                "is_error": is_error
            })),
            "events[0].is_error must be a boolean or null"
        );
    }
}

#[test]
fn define_outcome_requires_a_rubric_and_bounds_iterations() {
    assert_eq!(
        params(json!({
            "type": "user.define_outcome",
            "description": "ship the release",
            "rubric": {"type": "text", "content": "all tests pass"}
        })),
        json!({
            "type": "user.define_outcome",
            "description": "ship the release",
            "rubric": {"type": "text", "content": "all tests pass"}
        })
    );
    assert_eq!(
        params(json!({
            "type": "user.define_outcome",
            "description": "ship the release",
            "rubric": {"type": "file", "file_id": "file_1"},
            "max_iterations": 1
        })),
        json!({
            "type": "user.define_outcome",
            "description": "ship the release",
            "rubric": {"type": "file", "file_id": "file_1"},
            "max_iterations": 1
        })
    );
    // The default iteration budget is applied downstream, so a null stays out
    // of the canonical params.
    assert_eq!(
        params(json!({
            "type": "user.define_outcome",
            "description": "d",
            "rubric": {"type": "text", "content": "r"},
            "max_iterations": null
        })),
        json!({
            "type": "user.define_outcome",
            "description": "d",
            "rubric": {"type": "text", "content": "r"}
        })
    );
    for bounds in [1, 20] {
        assert_eq!(
            params(json!({
                "type": "user.define_outcome",
                "description": "d",
                "rubric": {"type": "text", "content": "r"},
                "max_iterations": bounds
            }))["max_iterations"],
            json!(bounds)
        );
    }
    for out_of_range in [0, 21, -1] {
        assert_eq!(
            reject(json!({
                "type": "user.define_outcome",
                "description": "d",
                "rubric": {"type": "text", "content": "r"},
                "max_iterations": out_of_range
            })),
            "events[0].max_iterations must be 1-20"
        );
    }
    assert_eq!(
        reject(json!({
            "type": "user.define_outcome",
            "description": "d",
            "rubric": {"type": "text", "content": "r"},
            "max_iterations": 1.5
        })),
        "events[0].max_iterations must be an integer"
    );
    for not_a_number in [json!("5"), json!(true)] {
        assert_eq!(
            reject(json!({
                "type": "user.define_outcome",
                "description": "d",
                "rubric": {"type": "text", "content": "r"},
                "max_iterations": not_a_number
            })),
            "events[0].max_iterations must be an integer or null"
        );
    }
    assert_eq!(
        reject(json!({
            "type": "user.define_outcome",
            "rubric": {"type": "text", "content": "r"}
        })),
        "events[0].description must be a string"
    );
    assert_eq!(
        reject(json!({
            "type": "user.define_outcome",
            "description": "d"
        })),
        "events[0].rubric is required"
    );
    assert_eq!(
        reject(json!({
            "type": "user.define_outcome",
            "description": "d",
            "rubric": {"type": "suggestion", "content": "r"}
        })),
        "events[0].rubric.type \"suggestion\" is not supported"
    );
    assert_eq!(
        reject(json!({
            "type": "user.define_outcome",
            "description": "d",
            "rubric": {"type": "file"}
        })),
        "events[0].rubric.file_id must be a string"
    );
    assert_eq!(
        reject(json!({
            "type": "user.define_outcome",
            "description": "d",
            "rubric": {"type": "text", "content": "r"},
            "outcome_id": "outc_1"
        })),
        "events[0].outcome_id is not supported"
    );
}

#[test]
fn event_ids_are_optional_bounds_checked_and_kept_out_of_params() {
    let accepted = send(json!({
        "type": "user.message",
        "id": "sevt_client_1",
        "content": [text("hi")]
    }))
    .expect("accepted");
    assert_eq!(accepted[0].id.as_deref(), Some("sevt_client_1"));
    assert_eq!(accepted[0].event_type, "user.message");
    // The caller id deduplicates the event; the stored params carry only the
    // event body, so a replay cannot forge a different id inside the params.
    assert_eq!(
        params(json!({
            "type": "user.message",
            "id": "sevt_client_1",
            "content": [text("hi")]
        })),
        json!({"type": "user.message", "content": [text("hi")]})
    );
    let anonymous = send(json!({
        "type": "user.message",
        "content": [text("hi")]
    }))
    .expect("accepted");
    assert_eq!(anonymous[0].id, None);
    let message = "events[0].id must be 1-128 characters";
    for id in [json!(""), json!(42), json!(null), json!("i".repeat(129))] {
        assert_eq!(
            reject(json!({
                "type": "user.message",
                "id": id,
                "content": [text("hi")]
            })),
            message
        );
    }
    assert_eq!(
        send(json!({
            "type": "user.message",
            "id": "i".repeat(128),
            "content": [text("hi")]
        }))
        .expect("accepted")[0]
            .id
            .as_deref()
            .map(str::len),
        Some(128)
    );
}

#[test]
fn batches_keep_canonical_order_and_per_event_ids() {
    let events = parse_send_events(&SendEventsRequest {
        events: vec![
            json!({"type": "user.message", "id": "a", "content": [text("hi")]}),
            json!({
                "type": "user.tool_result",
                "id": "b",
                "tool_use_id": "tu_1",
                "content": [text("ok")]
            }),
            json!({"type": "user.interrupt", "id": "c", "session_thread_id": "sthr_1"}),
        ],
    })
    .expect("accepted");
    assert_eq!(
        events
            .iter()
            .map(|event| event.event_type.as_str())
            .collect::<Vec<_>>(),
        ["user.message", "user.tool_result", "user.interrupt"]
    );
    assert_eq!(
        events
            .iter()
            .filter_map(|event| event.id.as_deref())
            .collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    // A rejection reports the offending batch index.
    let bad = SendEventsRequest {
        events: vec![
            json!({"type": "user.message", "content": [text("hi")]}),
            json!({"type": "user.interrupt", "session_thread_id": ""}),
        ],
    };
    match parse_send_events(&bad) {
        Err(ApiError::InvalidRequest(message)) => assert_eq!(
            message,
            "events[1].session_thread_id must be a non-empty string or null"
        ),
        other => panic!("expected a batch-indexed rejection, got {other:?}"),
    }
}

#[test]
fn non_sendable_event_types_are_named_in_the_rejection() {
    for event_type in ["agent.message", "session.status_idle", "span.model_request"] {
        assert_eq!(
            reject(json!({"type": event_type})),
            format!("event type {event_type:?} is not sendable")
        );
    }
    assert_eq!(reject(json!("user.message")), "events[0] must be an object");
    assert_eq!(
        reject(json!({"content": [text("hi")]})),
        "events[0].type must be a string"
    );
    assert_eq!(
        reject(json!({"type": "", "content": [text("hi")]})),
        "events[0].type must not be empty"
    );
}

#[test]
fn define_outcome_rubric_content_is_capped() {
    let outcome = |content: String| {
        json!({
            "type": "user.define_outcome",
            "description": "d",
            "rubric": {"type": "text", "content": content}
        })
    };
    assert_eq!(
        params(outcome("r".repeat(262_144)))["rubric"]["content"]
            .as_str()
            .expect("rubric text")
            .len(),
        262_144
    );
    assert_eq!(
        reject(outcome("r".repeat(262_145))),
        "events[0].rubric.content must be at most 262144 characters"
    );
}

#[test]
fn content_block_errors_report_the_offending_index() {
    assert_eq!(
        reject(json!({
            "type": "user.message",
            "content": [text("first"), {"type": "text", "text": ""}],
        })),
        "events[0].content[1].text must not be empty"
    );
    assert_eq!(
        params(json!({
            "type": "user.message",
            "content": [text("a"), text("b"), {"type": "redacted"}],
        }))["content"]
            .as_array()
            .expect("content array")
            .len(),
        3
    );
}

#[test]
fn deployment_initial_events_reject_caller_ids_and_unsupported_types() {
    let accepted = parse_deployment_initial_events(&[
        json!({"type": "user.message", "content": [text("kick off")]}),
        json!({"type": "system.message", "content": [text("context")]}),
    ])
    .expect("accepted");
    assert_eq!(
        accepted[0].id, None,
        "initial events never carry a caller id",
    );
    assert_eq!(accepted[1].event_type, "system.message");
    for (events, expected) in [
        (
            vec![json!({
                "type": "user.message",
                "id": "sevt_1",
                "content": [text("kick off")]
            })],
            "initial_events[0].id is not supported",
        ),
        (
            vec![json!({"type": "user.interrupt"})],
            "initial_events[0].type \"user.interrupt\" is not supported",
        ),
        (
            vec![
                json!({"type": "system.message", "content": [text("context")]}),
                json!({"type": "user.message", "content": [text("kick off")]}),
            ],
            "system.message must be the final event in initial_events",
        ),
        (vec![], "initial_events must contain at least one event"),
    ] {
        assert_eq!(
            parse_deployment_initial_events(&events)
                .expect_err("batch must be rejected")
                .message(),
            expected,
            "{events:?}",
        );
    }
}
