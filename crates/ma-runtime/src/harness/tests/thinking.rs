// SPDX-License-Identifier: Apache-2.0

//! Canonical `runtide.thinking` commit construction (ADR 0059).

use ma_harness::events::RUNTIDE_THINKING_EVENT_TYPE;
use ma_harness::model::{
    AssistantContentPart, AssistantMessage, FinishDetails, FinishReason, ReasoningPart, TextPart,
};
use ma_harness::provider::extract_model_output;
use ma_harness::thinking::{ThinkingContentBlock, ThinkingContentPolicy};
use serde_json::{Value, json};

use ma_harness::step_commit::output_event_drafts as output_events;

const TS: &str = "2026-01-02T03:04:05.678Z";

fn output() -> ma_harness::provider::ModelOutput {
    let message = AssistantMessage::new(vec![
        AssistantContentPart::Reasoning(ReasoningPart {
            text: "provider reasoning".to_owned(),
            encrypted: Some("enc-secret".to_owned()),
            cache: None,
            native: Some(json!({"anthropic": {"signature": "sig-secret"}})),
        }),
        AssistantContentPart::Text(TextPart::new("answer")),
    ]);
    extract_model_output(message, None, FinishDetails::new(FinishReason::Stop))
}

#[test]
fn output_events_orders_extension_between_official_thinking_and_message() {
    let blocks = vec![
        ThinkingContentBlock {
            event_id: "sevt_think_1".to_owned(),
            text: "ok".to_owned(),
            truncated: false,
        },
        ThinkingContentBlock {
            event_id: "sevt_think_2".to_owned(),
            text: "aéé".to_owned(),
            truncated: false,
        },
        ThinkingContentBlock {
            event_id: "sevt_think_empty".to_owned(),
            text: String::new(),
            truncated: false,
        },
    ];
    let evs = output_events(
        &output(),
        Some("sevt_official"),
        &blocks,
        ThinkingContentPolicy {
            enabled: true,
            max_bytes: 4,
        },
        Some("sevt_message"),
        TS,
    );
    let types: Vec<&str> = evs.iter().map(|event| event.event_type.as_str()).collect();
    assert_eq!(
        types,
        vec![
            "agent.thinking",
            RUNTIDE_THINKING_EVENT_TYPE,
            RUNTIDE_THINKING_EVENT_TYPE,
            "agent.message",
        ],
        "empty blocks are skipped and extension events stay in block order"
    );
    assert_eq!(evs[0].id, "sevt_official");
    assert_eq!(evs[3].id, "sevt_message");

    let first = &evs[1];
    assert_eq!(first.id, "sevt_think_1");
    assert_eq!(
        first.payload,
        json!({
            "type": "runtide.thinking",
            "id": "sevt_think_1",
            "processed_at": TS,
            "text": "ok",
            "truncated": false,
        })
    );
    let second = &evs[2];
    assert_eq!(second.id, "sevt_think_2");
    assert_eq!(second.payload["text"], "aé");
    assert_eq!(second.payload["truncated"], true);
    let keys: std::collections::BTreeSet<&str> = second
        .payload
        .as_object()
        .expect("payload object")
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        keys,
        std::collections::BTreeSet::from(["type", "id", "processed_at", "text", "truncated"])
    );
    let serialized = evs
        .iter()
        .map(|event| event.payload.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    for leaked in ["enc-secret", "sig-secret"] {
        assert!(
            !serialized.contains(leaked),
            "{leaked} leaked in {serialized}"
        );
    }
}

#[test]
fn output_events_emits_no_extension_when_policy_is_disabled() {
    let blocks = vec![ThinkingContentBlock {
        event_id: "sevt_think_1".to_owned(),
        text: "readable".to_owned(),
        truncated: false,
    }];
    let evs = output_events(
        &output(),
        None,
        &blocks,
        ThinkingContentPolicy::default(),
        None,
        TS,
    );
    let types: Vec<&str> = evs.iter().map(|event| event.event_type.as_str()).collect();
    assert_eq!(types, vec!["agent.thinking", "agent.message"]);
}

#[test]
fn output_events_preserves_driver_truncation_flag() {
    let blocks = vec![ThinkingContentBlock {
        event_id: "sevt_think_1".to_owned(),
        text: "ab".to_owned(),
        truncated: true,
    }];
    let evs = output_events(
        &output(),
        None,
        &blocks,
        ThinkingContentPolicy {
            enabled: true,
            max_bytes: 1_024,
        },
        None,
        TS,
    );
    let extension: Vec<&Value> = evs
        .iter()
        .filter(|event| event.event_type == RUNTIDE_THINKING_EVENT_TYPE)
        .map(|event| &event.payload)
        .collect();
    assert_eq!(extension.len(), 1);
    assert_eq!(extension[0]["text"], "ab");
    assert_eq!(extension[0]["truncated"], true);
}
