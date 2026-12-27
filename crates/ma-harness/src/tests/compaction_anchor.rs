// SPDX-License-Identifier: Apache-2.0

//! Usage-anchor rebaselining around compaction checkpoints: an anchor whose request counted the
//! summarized prefix is dropped, an anchor reported after the checkpoint is kept, and an explicit
//! checkpoint override rebaselines immediately. Also covers the retry gate that keeps a provider
//! failure marked both retryable and context-overflow from being resent raw.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::json;

use super::compaction::{
    WINDOW, checkpoint_event, is_summary_message, matching_attempts, project, rendered, snapshot,
    turn_at, user_event,
};
use super::compaction_driver::{
    MockHost, ScriptedReply, drive_step, drive_step_with_attempts, failed, scripted_route,
};
use super::context_helpers::derive_model_context_with_resources_and_checkpoint;
use super::event;
use crate::StoredEvent;
use crate::budget::UsageAnchor;
use crate::context::{CompactionCheckpoint, ModelContext};
use crate::driver::DriverStepOutcome;
use crate::provider::ProviderFailure;

/// Reported usage of a pre-checkpoint request: above the 80% trigger of [`WINDOW`], so a stale
/// anchor would re-trigger compaction on every following step.
const STALE_INPUT_TOKENS: u64 = 8_000;
const STALE_OUTPUT_TOKENS: u64 = 500;
const STALE_TOTAL_TOKENS: u64 = STALE_INPUT_TOKENS + STALE_OUTPUT_TOKENS;

/// One complete model span whose end event reports provider usage, so its
/// `input_tokens + output_tokens` becomes the newest usage anchor.
fn usage_span(
    start_seq: i64,
    prefix: &str,
    answer: &str,
    input_tokens: u64,
    output_tokens: u64,
) -> Vec<StoredEvent> {
    let id = |suffix: &str| format!("{prefix}_{suffix}");
    vec![
        event(
            start_seq,
            &id("s"),
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            start_seq + 1,
            &id("a"),
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": answer}]}),
        ),
        event(
            start_seq + 2,
            &id("e"),
            "span.model_request_end",
            json!({
                "type": "span.model_request_end",
                "model_request_start_id": id("s"),
                "model_usage": {
                    "input_tokens": input_tokens,
                    "output_tokens": output_tokens,
                },
            }),
        ),
    ]
}

/// Projects `events` with an explicit checkpoint override, the shape used in the step right after
/// a compaction committed before its checkpoint event was stored.
fn project_with_override(
    events: &[StoredEvent],
    checkpoint: &CompactionCheckpoint,
) -> ModelContext {
    let snapshot = snapshot();
    let attempts = matching_attempts(events, &snapshot, "mock", "model");
    derive_model_context_with_resources_and_checkpoint(
        events,
        &snapshot,
        "thread_1",
        &attempts,
        "mock",
        "model",
        &BTreeMap::new(),
        &[],
        &[],
        Some(checkpoint),
    )
    .expect("project with explicit checkpoint")
}

/// A summarized turn (sequences 1-4), a kept suffix span (5-7) reporting [`STALE_TOTAL_TOKENS`]
/// of usage, then the checkpoint event (sequence 8) whose boundary summarizes the first turn.
fn events_with_pre_checkpoint_usage() -> Vec<StoredEvent> {
    let mut events = turn_at(0, "old", "old question", "old answer");
    events.extend(usage_span(
        5,
        "kept",
        "kept answer",
        STALE_INPUT_TOKENS,
        STALE_OUTPUT_TOKENS,
    ));
    events.push(checkpoint_event(
        8,
        Some("thread_1"),
        "## Goal\nold discussion",
        4,
    ));
    events
}

#[tokio::test]
async fn stored_checkpoint_drops_usage_anchor_that_counted_the_summarized_prefix() {
    let events = events_with_pre_checkpoint_usage();

    // Without the checkpoint the suffix span is the newest anchor: it prices the whole
    // pre-checkpoint prefix that the summary now replaces.
    let stale = project(&events[..events.len() - 1]);
    assert_eq!(
        stale.usage_anchor,
        Some(UsageAnchor {
            tokens: STALE_TOTAL_TOKENS,
            prefix_message_count: 3,
        }),
    );

    let context = project(&events);
    assert_eq!(
        context.usage_anchor, None,
        "a span that started before the checkpoint event reported summarized prefix usage"
    );
    let projected = rendered(&context.messages);
    assert_eq!(projected.len(), 2, "{projected:?}");
    assert!(is_summary_message(&context.messages[0]));
    assert!(projected[0].contains("## Goal\nold discussion"));
    assert!(projected[1].contains("kept answer"), "{projected:?}");
    assert!(
        !projected.iter().any(|text| text.contains("old question")),
        "{projected:?}"
    );

    // The kept suffix alone is far below the 80% trigger of the window, so the step that follows
    // sends one request instead of compacting again on the stale anchor.
    let route = scripted_route(vec![ScriptedReply::text("all done")]);
    let host = MockHost::new(Arc::clone(&route), Some(WINDOW));
    match drive_step(&host, events).await {
        DriverStepOutcome::Completed(step) => {
            assert_eq!(step.output.texts, vec!["all done".to_owned()]);
        }
        other => panic!("expected completed outcome, got {other:?}"),
    }
    assert!(
        host.commits().is_empty(),
        "a rebaselined suffix must not re-trigger threshold compaction"
    );

    assert_eq!(route.calls(), 1, "no summarizer call before the request");
    assert_eq!(host.attempts(), 1);
    assert_eq!(host.retries(), 0);

    let captured = route.requests();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0].system, "be helpful");
    let projected = rendered(&captured[0].messages);
    assert!(
        projected[0].contains("# Conversation Summary"),
        "{projected:?}"
    );
    assert!(projected[1].contains("kept answer"), "{projected:?}");
    assert!(
        !projected.iter().any(|text| text.contains("old question")),
        "{projected:?}"
    );
}

#[test]
fn checkpoint_keeps_usage_anchor_reported_after_it() {
    let mut events = turn_at(0, "old", "old question", "old answer");
    events.push(checkpoint_event(
        5,
        Some("thread_1"),
        "## Goal\nold discussion",
        4,
    ));
    events.extend(usage_span(6, "fresh", "fresh answer", 100, 20));

    let context = project(&events);
    assert_eq!(
        context.usage_anchor,
        Some(UsageAnchor {
            tokens: 120,
            prefix_message_count: 2,
        }),
        "the request started after the checkpoint, so its usage covers the summary plus its own answer"
    );

    let projected = rendered(&context.messages);
    assert_eq!(projected.len(), 2, "{projected:?}");
    assert!(is_summary_message(&context.messages[0]));
    assert!(projected[1].contains("fresh answer"), "{projected:?}");
    assert!(
        !projected.iter().any(|text| text.contains("old question")),
        "{projected:?}"
    );
}

#[test]
fn explicit_checkpoint_override_drops_every_stored_anchor() {
    let mut events = turn_at(0, "old", "old question", "old answer");
    events.extend(usage_span(
        5,
        "kept",
        "kept answer",
        STALE_INPUT_TOKENS,
        STALE_OUTPUT_TOKENS,
    ));
    // The override is consulted in the same step the checkpoint committed, while every event in
    // the slice still predates it.
    assert_eq!(
        project(&events).usage_anchor,
        Some(UsageAnchor {
            tokens: STALE_TOTAL_TOKENS,
            prefix_message_count: 3,
        }),
    );

    let checkpoint = CompactionCheckpoint {
        summary: "## Goal\njust committed".to_owned(),
        boundary_seq: 4,
    };
    let context = project_with_override(&events, &checkpoint);

    assert_eq!(
        context.usage_anchor, None,
        "every stored anchor counted the prefix the override summarizes"
    );
    let projected = rendered(&context.messages);
    assert_eq!(projected.len(), 2, "{projected:?}");
    assert!(
        projected[0].contains("## Goal\njust committed"),
        "{projected:?}"
    );
    assert!(projected[1].contains("kept answer"), "{projected:?}");
}

#[tokio::test]
async fn retryable_context_overflow_is_not_retried_raw() {
    let route = scripted_route(vec![ScriptedReply::Fail(ProviderFailure {
        message: "prompt too long".to_owned(),
        retryable: true,
        retry_after: None,
        error_type: "model_request_failed_error".to_owned(),
        context_overflow: true,
    })]);
    let host = MockHost::new(Arc::clone(&route), Some(WINDOW));
    // A single in-flight turn: nothing is compactable, so recovery cannot help.
    let events = vec![user_event(1, "u1", "hello")];

    let failure = failed(drive_step_with_attempts(&host, events, 2).await);

    assert!(failure.failure.context_overflow, "{:?}", failure.failure);
    assert!(
        failure.failure.retryable,
        "the provider's own flag is reported verbatim"
    );
    assert_eq!(failure.failure.message, "prompt too long");
    assert!(!failure.exhausted);
    assert_eq!(
        route.calls(),
        1,
        "an oversized prompt must never be resent unchanged"
    );
    assert_eq!(
        host.retries(),
        0,
        "a recorded retry means the raw prompt was sent again"
    );
    assert_eq!(host.attempts(), 1);
    assert!(
        host.commits().is_empty(),
        "an inapplicable compaction commits no checkpoint"
    );
}

#[test]
fn checkpoint_keeps_anchor_only_while_request_manifest_matches() {
    let mut events = turn_at(0, "old", "old question", "old answer");
    events.push(checkpoint_event(
        5,
        Some("thread_1"),
        "## Goal\nold discussion",
        4,
    ));
    events.extend(usage_span(6, "fresh", "fresh answer", 100, 20));

    let matching = project(&events);
    assert_eq!(
        matching.usage_anchor,
        Some(UsageAnchor {
            tokens: 120,
            prefix_message_count: 2,
        })
    );

    let snapshot = snapshot();
    let attempts = matching_attempts(&events, &snapshot, "mock", "model");
    let changed_snapshot = json!({
        "system": "changed system",
        "tools": snapshot["tools"].clone(),
    });
    let changed = derive_model_context_with_resources_and_checkpoint(
        &events,
        &changed_snapshot,
        "thread_1",
        &attempts,
        "mock",
        "model",
        &BTreeMap::new(),
        &[],
        &[],
        None,
    )
    .expect("changed projection");
    assert_eq!(
        changed.usage_anchor, None,
        "the anchored system manifest no longer matches the changed prompt"
    );
    let projected = rendered(&changed.messages);
    assert!(is_summary_message(&changed.messages[0]), "{projected:?}");
    assert!(projected[1].contains("fresh answer"), "{projected:?}");
}
