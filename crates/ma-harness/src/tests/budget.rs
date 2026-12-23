// SPDX-License-Identifier: Apache-2.0

//! Usage-anchor selection and output-token budget fitting.

use std::collections::HashMap;

use serde_json::{Value, json};

use super::event;
use crate::StoredEvent;
use crate::budget::{
    KNOWN_CLAUDE_CONTEXT_WINDOW, MIN_FITTED_OUTPUT_TOKENS, OutputBudget, UsageAnchor,
    fit_output_tokens, known_context_window, latest_usage_anchor,
};
use crate::model::Message;

fn model_end(id: &str, start_id: &str, usage: Option<Value>, is_error: bool) -> StoredEvent {
    let mut data = json!({
        "type": "span.model_request_end",
        "model_request_start_id": start_id,
        "is_error": is_error,
    });
    if let Some(usage) = usage {
        data["model_usage"] = usage;
    }
    event(0, id, "span.model_request_end", data)
}

fn model_start(id: &str) -> StoredEvent {
    event(
        0,
        id,
        "span.model_request_start",
        json!({"type": "span.model_request_start"}),
    )
}

#[test]
fn latest_usage_anchor_requires_matching_successful_span() {
    assert!(latest_usage_anchor(&[]).is_none());

    let dangling = model_end(
        "e1",
        "missing",
        Some(json!({"input_tokens": 10, "output_tokens": 2})),
        false,
    );
    assert!(latest_usage_anchor(&[model_start("s1"), dangling]).is_none());

    let usage = json!({"input_tokens": 10, "output_tokens": 5});
    let errored = model_end("e9", "s9", Some(usage.clone()), true);
    let zero_input = model_end(
        "e8",
        "s8",
        Some(json!({"input_tokens": 0, "output_tokens": 5})),
        false,
    );
    let no_usage = model_end("e7", "s7", None, false);
    let bad_shape = model_end("e6", "s6", Some(json!({"input_tokens": "x"})), false);
    assert!(latest_usage_anchor(&[model_start("s9"), errored]).is_none());
    assert!(latest_usage_anchor(&[model_start("s8"), zero_input]).is_none());
    assert!(latest_usage_anchor(&[model_start("s7"), no_usage]).is_none());
    assert!(latest_usage_anchor(&[model_start("s6"), bad_shape]).is_none());

    // Newest successful anchored span wins.
    let anchor = latest_usage_anchor(&[
        model_start("s1"),
        model_end(
            "e1",
            "s1",
            Some(json!({"input_tokens": 10, "output_tokens": 5})),
            false,
        ),
        model_start("s2"),
        model_end(
            "e2",
            "s2",
            Some(json!({"input_tokens": 100, "output_tokens": 1})),
            false,
        ),
    ])
    .expect("anchor");
    assert_eq!(anchor.tokens, 101);
    assert_eq!(anchor.start_event_index, 2);

    // An invalid newest span falls back to the previous trustworthy one.
    let anchor = latest_usage_anchor(&[
        model_start("s1"),
        model_end(
            "e1",
            "s1",
            Some(json!({"input_tokens": 10, "output_tokens": 5})),
            false,
        ),
        model_start("s2"),
        model_end(
            "e2",
            "s2",
            Some(json!({"input_tokens": 100, "output_tokens": 1})),
            true,
        ),
    ])
    .expect("fallback anchor");
    assert_eq!(anchor.tokens, 15);
    assert_eq!(anchor.start_event_index, 0);

    // Non-start events sharing the start id are skipped in favor of the
    // actual span.model_request_start event.
    let anchor = latest_usage_anchor(&[
        event(0, "s1", "message", json!({"type": "message"})),
        model_start("s1"),
        model_end(
            "e1",
            "s1",
            Some(json!({"input_tokens": 10, "output_tokens": 5})),
            false,
        ),
    ])
    .expect("anchor skips non-start events sharing the start id");
    assert_eq!(anchor.start_event_index, 1);
}

#[test]
fn latest_usage_anchor_sums_non_cached_and_cache_input_tokens_once() {
    // `model_usage.input_tokens` is non-cached input; context-window estimation
    // adds cache read/creation once so cached prompt tokens are still counted.
    let anchor = latest_usage_anchor(&[
        model_start("s1"),
        model_end(
            "e1",
            "s1",
            Some(json!({
                "input_tokens": 10,
                "output_tokens": 3,
                "cache_read_input_tokens": 5,
                "cache_creation_input_tokens": 7,
            })),
            false,
        ),
    ])
    .expect("inclusive prompt anchor");
    assert_eq!(anchor.tokens, 25);

    let all_cached = latest_usage_anchor(&[
        model_start("s2"),
        model_end(
            "e2",
            "s2",
            Some(json!({
                "input_tokens": 0,
                "output_tokens": 3,
                "cache_read_input_tokens": 50,
                "cache_creation_input_tokens": 0,
            })),
            false,
        ),
    ])
    .expect("all-cached prompt anchor");
    assert_eq!(all_cached.tokens, 53);

    let nested = latest_usage_anchor(&[
        model_start("s3"),
        model_end(
            "e3",
            "s3",
            Some(json!({
                "input_tokens": 0,
                "output_tokens": 2,
                "cache_creation": {
                    "ephemeral_5m_input_tokens": 5,
                    "ephemeral_1h_input_tokens": 7,
                },
            })),
            false,
        ),
    ])
    .expect("nested cache-creation anchor");
    assert_eq!(nested.tokens, 14);
}

#[test]
fn anchored_estimate_only_prices_the_incremental_tail() {
    let big = "x".repeat(80_000);
    let messages = vec![Message::user(big), Message::user("small new tail")];
    let anchored = fit_output_tokens(
        Some(KNOWN_CLAUDE_CONTEXT_WINDOW),
        "system",
        &[],
        &messages,
        None,
        Some(UsageAnchor {
            tokens: 1000,
            prefix_message_count: 1,
        }),
    );
    let full = fit_output_tokens(
        Some(KNOWN_CLAUDE_CONTEXT_WINDOW),
        "system",
        &[],
        &messages,
        None,
        None,
    );
    let (
        OutputBudget::Fit {
            prompt_tokens: anchored_tokens,
            ..
        },
        OutputBudget::Fit {
            prompt_tokens: full_tokens,
            ..
        },
    ) = (anchored, full)
    else {
        panic!("both budgets should fit");
    };
    assert!(
        anchored_tokens < full_tokens / 4,
        "anchored tail estimate {anchored_tokens} should be far below the full estimate {full_tokens}"
    );
}

fn anchor(tokens: u64) -> Option<UsageAnchor> {
    Some(UsageAnchor {
        tokens,
        prefix_message_count: 0,
    })
}

#[test]
fn dynamic_fit_tightens_and_overflows_near_the_window_limit() {
    let window = KNOWN_CLAUDE_CONTEXT_WINDOW;
    // Prompt 198_000 leaves 200_000 - 198_000 - 64 headway = 1_936 output tokens.
    let default_fit = fit_output_tokens(Some(window), "", &[], &[], None, anchor(198_000));
    assert_eq!(
        default_fit,
        OutputBudget::Fit {
            max_tokens: Some(1_936),
            prompt_tokens: 198_000,
            context_window: window,
        }
    );
    let requested_fit = fit_output_tokens(Some(window), "", &[], &[], Some(8_000), anchor(198_000));
    assert_eq!(
        requested_fit,
        OutputBudget::Fit {
            max_tokens: Some(1_936),
            prompt_tokens: 198_000,
            context_window: window,
        }
    );

    // Room above the requested cap preserves the caller's request unchanged.
    let preserved = fit_output_tokens(Some(window), "", &[], &[], Some(1_000), anchor(198_000));
    assert_eq!(
        preserved,
        OutputBudget::Fit {
            max_tokens: Some(1_000),
            prompt_tokens: 198_000,
            context_window: window,
        }
    );
    let wide_room = fit_output_tokens(Some(250_000), "", &[], &[], None, anchor(198_000));
    assert_eq!(
        wide_room,
        OutputBudget::Fit {
            max_tokens: None,
            prompt_tokens: 198_000,
            context_window: 250_000,
        }
    );

    // Room below MIN_FITTED_OUTPUT_TOKENS is a terminal context overflow.
    let overflow = fit_output_tokens(Some(window), "", &[], &[], Some(4_096), anchor(199_000));
    assert_eq!(
        overflow,
        OutputBudget::ContextOverflow {
            prompt_tokens: 199_000,
            context_window: window,
        }
    );
    assert!(window - 199_000 - 64 < MIN_FITTED_OUTPUT_TOKENS);
}

#[test]
fn unknown_windows_pass_requested_caps_through() {
    let kept = fit_output_tokens(None, "", &[], &[], Some(4_096), None);
    assert_eq!(
        kept,
        OutputBudget::Fit {
            max_tokens: Some(4_096),
            prompt_tokens: 0,
            context_window: 0,
        }
    );
    let default_kept = fit_output_tokens(None, "", &[], &[], None, None);
    assert_eq!(
        default_kept,
        OutputBudget::Fit {
            max_tokens: None,
            prompt_tokens: 0,
            context_window: 0,
        }
    );
}

#[test]
fn known_context_windows_cover_claude_families_only() {
    for model in ["claude-sonnet-4-6", "claude-opus-4-5", "claude-haiku-4-5"] {
        assert_eq!(known_context_window(model), Some(200_000), "{model}");
    }
    for model in ["gpt-5", "mystery"] {
        assert_eq!(known_context_window(model), None, "{model}");
    }
}

#[test]
fn context_projection_populates_usage_anchor_with_prefix() {
    let events = vec![
        event(
            1,
            "u1",
            "user.message",
            json!({"type": "user.message", "content": [{"type": "text", "text": "hi"}]}),
        ),
        model_start("s1"),
        event(
            3,
            "m1",
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": "answer"}]}),
        ),
        model_end(
            "e1",
            "s1",
            Some(json!({"input_tokens": 100, "output_tokens": 20})),
            false,
        ),
        model_start("s2"),
        event(
            6,
            "t1",
            "agent.tool_use",
            json!({"type": "agent.tool_use", "name": "bash", "input": {"command": "ls"}}),
        ),
        model_end("e2", "s2", None, false),
        event(
            8,
            "r1",
            "agent.tool_result",
            json!({"type": "agent.tool_result", "tool_use_id": "t1", "content": [{"type": "text", "text": "done"}], "is_error": false}),
        ),
    ];
    let context = crate::context::derive_model_context(
        &events,
        &json!({"system": "", "tools": [{"type": "agent_toolset_20260401"}]}),
        "thread",
        &HashMap::new(),
        "mock",
        "model",
    )
    .expect("context");
    assert_eq!(
        context.usage_anchor,
        Some(UsageAnchor {
            tokens: 120,
            // The anchor covers the user turn plus the anchored assistant reply;
            // the following tool-result message is priced as tail.
            prefix_message_count: 2,
        })
    );
    // The anchored prefix is [user, assistant]; the follow-up assistant tool-call
    // message and its tool-result message are priced as tail.
    assert_eq!(context.messages.len(), 4);
}
