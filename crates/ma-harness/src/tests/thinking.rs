// SPDX-License-Identifier: Apache-2.0

//! Optional `runtide.thinking` extension boundaries (ADR 0059): normalized
//! extraction, UTF-8 truncation, canonical event shape, context/compaction
//! exclusion, and native/local-runner preview and commit behavior.

use std::collections::HashMap;

use super::context_helpers::derive_model_context;
use super::event;
use crate::StoredEvent;
use crate::events::RUNTIDE_THINKING_EVENT_TYPE;
use crate::model::{AssistantContentPart, ReasoningPart};
use crate::thinking::{
    ThinkingContentBlock, ThinkingContentPolicy, extract_thinking_blocks, truncate_utf8_bytes,
};
use serde_json::json;

#[cfg(feature = "local-runner")]
mod local_runner;

fn enabled(max_bytes: usize) -> ThinkingContentPolicy {
    ThinkingContentPolicy {
        enabled: true,
        max_bytes,
    }
}

#[test]
fn truncate_utf8_bytes_preserves_valid_prefixes_and_exact_limit() {
    let (text, truncated) = truncate_utf8_bytes("abcdef", 4);
    assert_eq!(text, "abcd");
    assert!(truncated);

    let (text, truncated) = truncate_utf8_bytes("abcdef", 6);
    assert_eq!(text, "abcdef");
    assert!(!truncated);

    // "aéé" is 1 + 2 + 2 bytes; a 4-byte cap ends after "aé" without splitting a code point.
    let (text, truncated) = truncate_utf8_bytes("aéé", 4);
    assert_eq!(text, "aé");
    assert!(truncated);
    let (text, truncated) = truncate_utf8_bytes("aé", 3);
    assert_eq!(text, "aé");
    assert!(!truncated);
}

#[test]
fn extract_thinking_blocks_reads_only_readable_normalized_text() {
    let content = vec![
        AssistantContentPart::Reasoning(ReasoningPart {
            text: String::new(),
            encrypted: Some("enc-secret".to_owned()),
            cache: None,
            native: Some(json!({"anthropic": {"signature": "sig-secret"}})),
        }),
        AssistantContentPart::Reasoning(ReasoningPart::new("first block")),
        AssistantContentPart::Text(crate::model::TextPart::new("visible")),
        AssistantContentPart::Reasoning(ReasoningPart {
            text: "second block".to_owned(),
            encrypted: Some("enc-two".to_owned()),
            cache: None,
            native: Some(json!({"signature": "sig-two"})),
        }),
        AssistantContentPart::Reasoning(ReasoningPart {
            text: String::new(),
            encrypted: None,
            cache: None,
            native: Some(json!({"opaque": "native-only"})),
        }),
    ];
    let ids = vec![
        "sevt_r0".to_owned(),
        "sevt_r1".to_owned(),
        "sevt_r2".to_owned(),
        "sevt_r3".to_owned(),
        "sevt_r4".to_owned(),
    ];
    let blocks = extract_thinking_blocks(&content, &ids, enabled(65_536));
    assert_eq!(
        blocks,
        vec![
            ThinkingContentBlock {
                event_id: "sevt_r1".to_owned(),
                text: "first block".to_owned(),
                truncated: false,
            },
            ThinkingContentBlock {
                event_id: "sevt_r2".to_owned(),
                text: "second block".to_owned(),
                truncated: false,
            },
        ]
    );
    let serialized = format!("{blocks:?}");
    for leaked in [
        "enc-secret",
        "enc-two",
        "sig-secret",
        "sig-two",
        "native-only",
    ] {
        assert!(
            !serialized.contains(leaked),
            "{leaked} leaked in {serialized}"
        );
    }
    assert!(extract_thinking_blocks(&content, &ids, ThinkingContentPolicy::default()).is_empty());

    // Truncation mutates only the copy; the normalized provider content is untouched.
    let long = vec![
        AssistantContentPart::Reasoning(ReasoningPart::new("aéé")),
        AssistantContentPart::Reasoning(ReasoningPart::new("éé")),
    ];
    let blocks = extract_thinking_blocks(
        &long,
        &["sevt_a".to_owned(), "sevt_b".to_owned()],
        enabled(3),
    );
    assert_eq!(blocks[0].text, "aé");
    assert!(blocks[0].truncated);
    assert_eq!(blocks[1].text, "éé".chars().take(1).collect::<String>());
    assert!(blocks[1].truncated);
    assert!(matches!(
        &long[0],
        AssistantContentPart::Reasoning(reasoning) if reasoning.text == "aéé"
    ));
    assert!(matches!(
        &long[1],
        AssistantContentPart::Reasoning(reasoning) if reasoning.text == "éé"
    ));
}

#[test]
fn extension_event_payload_has_exact_shape() {
    let draft =
        crate::events::runtide_thinking("readable reasoning", true, "2026-01-02T03:04:05.678Z");
    assert_eq!(draft.event_type, RUNTIDE_THINKING_EVENT_TYPE);
    let object = draft.payload.as_object().expect("object payload");
    let keys: std::collections::BTreeSet<&str> = object.keys().map(String::as_str).collect();
    assert_eq!(
        keys,
        std::collections::BTreeSet::from(["type", "id", "processed_at", "text", "truncated"])
    );
    assert_eq!(object["type"], "runtide.thinking");
    assert_eq!(object["id"], draft.id);
    assert_eq!(object["processed_at"], "2026-01-02T03:04:05.678Z");
    assert_eq!(object["text"], "readable reasoning");
    assert_eq!(object["truncated"], true);
    assert_eq!(
        crate::events::public_event_payload(RUNTIDE_THINKING_EVENT_TYPE, &draft.payload),
        draft.payload,
        "public projection keeps the extension payload intact"
    );
}

#[test]
fn context_and_compaction_exclude_runtide_thinking_events() {
    let thinking = crate::events::runtide_thinking(
        "sensitive canonical reasoning",
        false,
        "2026-01-02T03:04:05.678Z",
    );
    let events = vec![
        event(
            1,
            "u1",
            "user.message",
            json!({"type": "user.message", "content": [{"type": "text", "text": "question"}]}),
        ),
        event(
            2,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            3,
            &thinking.id,
            RUNTIDE_THINKING_EVENT_TYPE,
            thinking.payload,
        ),
        event(
            4,
            "m1",
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": "answer"}]}),
        ),
        event(
            5,
            "e1",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s1", "is_error": false}),
        ),
    ];
    let context = derive_model_context(
        &events,
        &json!({"system": "", "tools": []}),
        "thread_1",
        &HashMap::new(),
        "mock",
        "model",
    )
    .expect("context");
    let projected = serde_json::to_string(&context.messages).expect("context json");
    assert!(
        !projected.contains("sensitive canonical reasoning"),
        "runtide.thinking must not enter model context: {projected}"
    );

    let refs: Vec<&StoredEvent> = events.iter().collect();
    let transcript = crate::compaction::serialize_transcript(&refs);
    assert!(
        !transcript.contains("sensitive canonical reasoning"),
        "runtide.thinking must not enter compaction input: {transcript}"
    );
    assert!(transcript.contains("answer"), "{transcript}");
}
