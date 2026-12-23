// SPDX-License-Identifier: Apache-2.0

//! `session/prompt` usage extension parsing and context-occupancy separation tests.

use serde_json::json;

use crate::acp::{parse_prompt_response, parse_session_notification};
use crate::model::ModelUsage;

#[test]
fn prompt_usage_extension_maps_to_model_usage() {
    let result = parse_prompt_response(&json!({
        "stopReason": "end_turn",
        "usage": {
            "inputTokens": 13080,
            "outputTokens": 100,
            "cachedReadTokens": 50,
            "cachedWriteTokens": 7,
            "totalTokens": 13237
        }
    }))
    .expect("prompt response");
    assert_eq!(
        result.usage,
        Some(ModelUsage {
            input_tokens: Some(13023),
            output_tokens: Some(100),
            cache_read_input_tokens: Some(50),
            cache_write_input_tokens: Some(7),
        })
    );

    let unknown_stop = parse_prompt_response(&json!({
        "stopReason": "future_stop_reason",
        "usage": {"input_tokens": 12, "output_tokens": 3}
    }))
    .expect("unknown stop reason");
    assert_eq!(
        unknown_stop.usage,
        Some(ModelUsage {
            input_tokens: Some(12),
            output_tokens: Some(3),
            ..ModelUsage::default()
        })
    );

    let empty_usage = parse_prompt_response(&json!({
        "stopReason": "end_turn",
        "usage": {"totalTokens": 10}
    }))
    .expect("usage without input/output counts");
    assert!(empty_usage.usage.is_none());

    let all_cached = parse_prompt_response(&json!({
        "stopReason": "end_turn",
        "usage": {
            "inputTokens": 12,
            "outputTokens": 2,
            "cachedReadTokens": 5,
            "cachedWriteTokens": 7
        }
    }))
    .expect("all-cached prompt response");
    assert_eq!(
        all_cached.usage,
        Some(ModelUsage {
            input_tokens: Some(0),
            output_tokens: Some(2),
            cache_read_input_tokens: Some(5),
            cache_write_input_tokens: Some(7),
        })
    );
}

/// Standard ACP `usage_update` is context-window occupancy: a diagnostic on the assembled
/// output, never billable usage, and never merged with the `session/prompt` usage extension.
fn context_occupancy() -> serde_json::Value {
    json!({
        "sessionId": "sesn_1",
        "update": {"sessionUpdate": "usage_update", "used": 4_200, "size": 200_000}
    })
}

#[test]
fn context_occupancy_and_prompt_usage_stay_separate_channels() {
    let mut mapper = crate::acp::AcpStreamMapper::new();
    let update = parse_session_notification(&context_occupancy(), "sesn_1")
        .expect("usage_update")
        .expect("known usage update");
    assert!(
        mapper
            .apply_standard_update(update)
            .expect("usage update accepted")
            .is_empty(),
        "context occupancy must not emit preview events"
    );
    let chunk = parse_session_notification(
        &json!({
            "sessionId": "sesn_1",
            "update": {"sessionUpdate": "agent_message_chunk",
                       "content": {"type": "text", "text": "done"}}
        }),
        "sesn_1",
    )
    .expect("message chunk")
    .expect("known chunk");
    let previews = mapper.apply_standard_update(chunk).expect("chunk applied");
    assert!(
        previews
            .iter()
            .all(|preview| preview.event == "event_delta" || preview.event == "event_start"),
        "only message preview frames may accompany occupancy: {previews:?}"
    );
    mapper.apply_prompt_result(
        parse_prompt_response(&json!({
            "stopReason": "end_turn",
            "usage": {"inputTokens": 100, "outputTokens": 5}
        }))
        .expect("prompt response"),
    );
    let assembled = mapper.finish().expect("assembled output");
    assert_eq!(
        assembled.context_usage,
        Some(crate::acp::AcpContextUsage {
            used_tokens: 4_200,
            window_tokens: 200_000
        }),
        "occupancy stays observable as a diagnostic"
    );
    assert_eq!(
        assembled.output.usage,
        Some(ModelUsage {
            input_tokens: Some(100),
            output_tokens: Some(5),
            ..ModelUsage::default()
        }),
        "only the prompt-result usage extension is billable"
    );
}
