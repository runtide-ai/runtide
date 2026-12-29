// SPDX-License-Identifier: Apache-2.0

//! Multimodal content projection, placeholders, file resolution, and text-only stability.

use std::collections::HashMap;

use serde_json::{Value, json};

use super::context_helpers::{
    derive_model_context, derive_model_context_with_resources_checkpoint_and_media,
};
use super::event;
use crate::content::collect_file_ids;
use crate::media::{MAX_MEDIA_IMAGE_BYTES, ResolvedMediaFile};
use crate::model::{
    DocumentPart, ImagePart, MediaSource, Message, TextPart, ToolResultValue, UserContentPart,
};
use crate::{HarnessError, StoredEvent};

fn snapshot() -> Value {
    json!({"system": "", "tools": [{"type": "agent_toolset_20260401"}]})
}

fn project(events: &[StoredEvent]) -> Vec<Message> {
    derive_model_context(
        events,
        &snapshot(),
        "thread",
        &HashMap::new(),
        "mock",
        "model",
    )
    .expect("context")
    .messages
}

fn project_with_files(
    events: &[StoredEvent],
    files: &HashMap<String, ResolvedMediaFile>,
) -> Vec<Message> {
    derive_model_context_with_resources_checkpoint_and_media(
        events,
        &snapshot(),
        "thread",
        &HashMap::new(),
        "mock",
        "model",
        &std::collections::BTreeMap::new(),
        &[],
        &[],
        None,
        files,
    )
    .expect("context")
    .messages
}

fn user_event(content: Value) -> StoredEvent {
    event(
        1,
        "u1",
        "user.message",
        json!({"type": "user.message", "content": content}),
    )
}

fn tool_span(result_content: Value, is_error: bool) -> Vec<StoredEvent> {
    vec![
        event(
            1,
            "u1",
            "user.message",
            json!({"type": "user.message", "content": [{"type": "text", "text": "go"}]}),
        ),
        event(
            2,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            3,
            "t1",
            "agent.tool_use",
            json!({"type": "agent.tool_use", "name": "bash", "input": {"command": "run"}}),
        ),
        event(
            4,
            "e1",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s1"}),
        ),
        event(
            5,
            "r1",
            "agent.tool_result",
            json!({
                "type": "agent.tool_result",
                "tool_use_id": "t1",
                "content": result_content,
                "is_error": is_error
            }),
        ),
    ]
}

#[test]
fn text_only_projection_and_serialization_shapes_are_unchanged() {
    assert_eq!(
        serde_json::to_string(&UserContentPart::Text(TextPart::new("hi"))).expect("part json"),
        r#"{"type":"text","text":"hi"}"#
    );
    assert_eq!(
        serde_json::to_string(&ToolResultValue::text("ok")).expect("text json"),
        r#"{"type":"text","text":"ok"}"#
    );
    assert_eq!(
        serde_json::to_string(&ToolResultValue::error("bad")).expect("error json"),
        r#"{"type":"error","text":"bad"}"#
    );
    let events = vec![
        user_event(json!([{"type": "text", "text": "hello"}])),
        event(
            2,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            3,
            "a1",
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": "calling"}]}),
        ),
        event(
            4,
            "t1",
            "agent.tool_use",
            json!({"type": "agent.tool_use", "name": "bash", "input": {}}),
        ),
        event(
            5,
            "e1",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s1"}),
        ),
        event(
            6,
            "r1",
            "agent.tool_result",
            json!({"type": "agent.tool_result", "tool_use_id": "t1", "content": [{"type": "text", "text": "done"}], "is_error": false}),
        ),
    ];
    let messages = project(&events);
    assert_eq!(
        serde_json::to_value(&messages[0]).expect("user json"),
        json!({"role": "user", "content": [{"type": "text", "text": "hello"}]})
    );
    assert_eq!(
        serde_json::to_value(&messages[2]).expect("tool json"),
        json!({
            "role": "tool",
            "content": [{
                "id": "t1",
                "name": "bash",
                "value": {"type": "text", "text": "done"}
            }]
        })
    );
}

#[test]
fn text_image_and_document_parts_keep_original_order_and_metadata() {
    let events = vec![user_event(json!([
        {"type": "text", "text": "look"},
        {"type": "image", "source": {"type": "base64", "data": "aGk=", "media_type": "image/png"}},
        {
            "type": "document",
            "source": {"type": "text", "data": "log line", "media_type": "text/plain"},
            "title": "run.log",
            "context": "latest build"
        },
        {"type": "text", "text": "end"}
    ]))];
    let messages = project(&events);
    let Message::User(user) = &messages[0] else {
        panic!("expected user message");
    };
    assert_eq!(user.content.len(), 4);
    assert!(matches!(&user.content[0], UserContentPart::Text(part) if part.text == "look"));
    assert!(matches!(
        &user.content[1],
        UserContentPart::Image(ImagePart {
            source: MediaSource::Base64 { data, media_type },
            ..
        }) if data == "aGk=" && media_type == "image/png"
    ));
    assert!(matches!(
        &user.content[2],
        UserContentPart::Document(DocumentPart {
            source: MediaSource::Text { data, media_type },
            title,
            context,
            ..
        }) if data == "log line"
            && media_type == "text/plain"
            && title.as_deref() == Some("run.log")
            && context.as_deref() == Some("latest build")
    ));
    assert!(matches!(&user.content[3], UserContentPart::Text(part) if part.text == "end"));
}

#[test]
fn media_only_messages_receive_deterministic_text_placeholders() {
    let image =
        json!({"type": "image", "source": {"type": "url", "url": "https://example.com/a.png"}});
    let document = json!({
        "type": "document",
        "source": {"type": "base64", "data": "JVBERi0=", "media_type": "application/pdf"}
    });
    for (content, expected) in [
        (json!([image.clone()]), "(see attached image)"),
        (json!([document.clone()]), "(see attached document)"),
        (
            json!([image.clone(), document.clone()]),
            "(see attached content)",
        ),
    ] {
        let messages = project(&[user_event(content.clone())]);
        let Message::User(user) = &messages[0] else {
            panic!("expected user message");
        };
        assert!(
            matches!(
                user.content.first(),
                Some(UserContentPart::Text(part)) if part.text == expected
            ),
            "{content}: {:?}",
            user.content
        );
    }
}

#[test]
fn unknown_and_malformed_blocks_become_explicit_placeholders() {
    let events = vec![user_event(json!([
        {"type": "hologram", "payload": {"secret": "raw"}},
        {"type": "image", "source": {"type": "base64", "data": "***", "media_type": "image/png"}},
        {"type": "document", "source": {"type": "missing"}},
        {"type": "redacted"}
    ]))];
    let messages = project(&events);
    let Message::User(user) = &messages[0] else {
        panic!("expected user message");
    };
    let texts: Vec<&str> = user
        .content
        .iter()
        .map(|part| match part {
            UserContentPart::Text(text) => text.text.as_str(),
            other => panic!("expected placeholder text, got {other:?}"),
        })
        .collect();
    assert_eq!(texts[0], "[unsupported content block: hologram]");
    assert_eq!(texts[1], "[image unavailable: invalid base64]");
    assert_eq!(texts[2], "[document unavailable: unsupported source]");
    assert_eq!(texts[3], "[redacted content]");
    let rendered = serde_json::to_string(&user).expect("user json");
    assert!(!rendered.contains("payload"), "{rendered}");
    assert!(!rendered.contains("raw"), "{rendered}");
}

#[test]
fn file_sources_resolve_only_from_the_workspace_map_and_degrade_explicitly() {
    let content = json!([
        {"type": "image", "source": {"type": "file", "file_id": "file_img"}},
        {
            "type": "document",
            "source": {"type": "file", "file_id": "file_doc"},
            "title": "spec.pdf",
            "context": "release spec"
        }
    ]);
    let events = vec![user_event(content)];
    let missing = project(&events);
    let Message::User(user) = &missing[0] else {
        panic!("expected user message");
    };
    assert_eq!(
        serde_json::to_string(&user.content).expect("content"),
        r#"[{"type":"text","text":"[image: file file_img unavailable]"},{"type":"text","text":"[document: file file_doc unavailable]"}]"#
    );

    let files = HashMap::from([
        (
            "file_img".to_owned(),
            ResolvedMediaFile {
                media_type: "image/png".to_owned(),
                data: "aGk=".to_owned(),
                size_bytes: 2,
            },
        ),
        (
            "file_doc".to_owned(),
            ResolvedMediaFile {
                media_type: "application/pdf".to_owned(),
                data: "JVBERi0=".to_owned(),
                size_bytes: 5,
            },
        ),
    ]);
    let resolved = project_with_files(&events, &files);
    let Message::User(user) = &resolved[0] else {
        panic!("expected user message");
    };
    assert_eq!(user.content.len(), 3, "{:?}", user.content);
    assert!(matches!(
        &user.content[0],
        UserContentPart::Text(text) if text.text == "(see attached content)"
    ));
    assert!(
        matches!(
            &user.content[1],
            UserContentPart::Image(ImagePart {
                source: MediaSource::Base64 { data, media_type },
                ..
            }) if data == "aGk=" && media_type == "image/png"
        ),
        "{:?}",
        user.content
    );
    assert!(
        matches!(
            &user.content[2],
            UserContentPart::Document(DocumentPart {
                source: MediaSource::Base64 { data, media_type },
                title,
                context,
                ..
            }) if data == "JVBERi0="
                && media_type == "application/pdf"
                && title.as_deref() == Some("spec.pdf")
                && context.as_deref() == Some("release spec")
        ),
        "{:?}",
        user.content
    );

    let oversized = HashMap::from([(
        "file_img".to_owned(),
        ResolvedMediaFile {
            media_type: "image/png".to_owned(),
            data: "aGk=".to_owned(),
            size_bytes: u64::try_from(MAX_MEDIA_IMAGE_BYTES + 1).unwrap_or(u64::MAX),
        },
    )]);
    let denied = project_with_files(&events, &oversized);
    let Message::User(user) = &denied[0] else {
        panic!("expected user message");
    };
    assert!(matches!(
        &user.content[0],
        UserContentPart::Text(text) if text.text == "[image unavailable: file exceeds size limit]"
    ));
    assert_eq!(
        collect_file_ids(&events, "thread")
            .into_iter()
            .collect::<Vec<_>>(),
        vec!["file_doc".to_owned(), "file_img".to_owned()]
    );
}

#[test]
fn rich_tool_results_preserve_media_and_order() {
    let events = tool_span(
        json!([
            {"type": "text", "text": "before"},
            {"type": "image", "source": {"type": "base64", "data": "aGk=", "media_type": "image/png"}},
            {
                "type": "document",
                "source": {"type": "base64", "data": "JVBERi0=", "media_type": "application/pdf"},
                "title": "spec.pdf",
                "context": "read this",
                "citations": {"enabled": true}
            },
            {
                "type": "search_result",
                "source": "https://example.com",
                "title": "Doc",
                "content": [{"type": "text", "text": "snippet"}],
                "citations": {"enabled": true}
            }
        ]),
        false,
    );
    let messages = project(&events);
    let Message::Tool(tool) = &messages[2] else {
        panic!("expected tool message");
    };
    let ToolResultValue::Content { content } = &tool.content[0].value else {
        panic!("expected rich content, got {:?}", tool.content[0].value);
    };
    assert!(matches!(&content[0], UserContentPart::Text(part) if part.text == "before"));
    assert!(matches!(
        &content[1],
        UserContentPart::Image(ImagePart { source: MediaSource::Base64 { data, .. }, .. })
            if data == "aGk="
    ));
    assert!(matches!(
        &content[2],
        UserContentPart::Document(DocumentPart {
            title,
            context,
            citations,
            ..
        }) if title.as_deref() == Some("spec.pdf")
            && context.as_deref() == Some("read this")
            && citations == &Some(json!({"enabled": true}))
    ));
    assert!(matches!(
        &content[3],
        UserContentPart::Text(part)
            if part.text.contains("Doc") && part.text.contains("snippet")
    ));

    let media_only = project(&tool_span(
        json!([{"type": "image", "source": {"type": "base64", "data": "aGk=", "media_type": "image/png"}}]),
        false,
    ));
    let Message::Tool(tool) = &media_only[2] else {
        panic!("expected tool message");
    };
    let ToolResultValue::Content { content } = &tool.content[0].value else {
        panic!("expected content");
    };
    assert!(
        matches!(&content[0], UserContentPart::Text(part) if part.text == "(see attached image)")
    );
    assert!(matches!(&content[1], UserContentPart::Image(_)));

    let failed = project(&tool_span(
        json!([
            {"type": "text", "text": "failed"},
            {"type": "image", "source": {"type": "base64", "data": "aGk=", "media_type": "image/png"}}
        ]),
        true,
    ));
    let Message::Tool(tool) = &failed[2] else {
        panic!("expected tool message");
    };
    let ToolResultValue::Error { text } = &tool.content[0].value else {
        panic!("expected error result");
    };
    assert!(
        text.contains("failed") && text.contains("[image omitted: image/png]"),
        "{text}"
    );
    assert!(
        !text.contains("aGk="),
        "base64 must not leak as text: {text}"
    );
}

#[test]
fn tool_result_truncation_never_touches_media_payloads() {
    let huge = "x".repeat(crate::truncation::MAX_PROJECTED_TOOL_RESULT_BYTES + 2048);
    let image_data = "aGVsbG8=";
    let events = tool_span(
        json!([
            {"type": "text", "text": huge},
            {"type": "image", "source": {"type": "base64", "data": image_data, "media_type": "image/png"}}
        ]),
        false,
    );
    let messages = project(&events);
    let Message::Tool(tool) = &messages[2] else {
        panic!("expected tool message");
    };
    let ToolResultValue::Content { content } = &tool.content[0].value else {
        panic!("expected content");
    };
    let UserContentPart::Text(text) = &content[0] else {
        panic!("expected text");
    };
    assert!(text.text.len() <= crate::truncation::MAX_PROJECTED_TOOL_RESULT_BYTES);
    assert!(text.text.contains("truncated"));
    assert!(matches!(
        &content[1],
        UserContentPart::Image(ImagePart {
            source: MediaSource::Base64 { data, .. },
            ..
        }) if data == image_data
    ));
}

#[test]
fn compaction_and_acp_outputs_use_deterministic_media_placeholders() {
    let events = [
        user_event(json!([
            {"type": "text", "text": "inspect"},
            {"type": "image", "source": {"type": "base64", "data": "aGVsbG8=", "media_type": "image/png"}},
            {"type": "document", "source": {"type": "base64", "data": "JVBERi0=", "media_type": "application/pdf"}}
        ])),
        event(
            2,
            "a1",
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": "done"}]}),
        ),
    ];
    let refs: Vec<&StoredEvent> = events.iter().collect();
    let transcript = crate::compaction::serialize_transcript(&refs);
    assert!(
        transcript.contains("[image omitted: image/png]"),
        "{transcript}"
    );
    assert!(
        transcript.contains("[document omitted: application/pdf]"),
        "{transcript}"
    );
    assert!(!transcript.contains("aGVsbG8="), "{transcript}");
    assert!(!transcript.contains("JVBERi0="), "{transcript}");

    #[cfg(feature = "acp")]
    {
        let input = crate::driver::DriverStepInput {
            workspace_id: "ws".to_owned(),
            session_id: "sess".to_owned(),
            thread_id: "thread".to_owned(),
            session_status: "running".to_owned(),
            idle_requires_action: false,
            agent_snapshot: std::sync::Arc::new(snapshot()),
            events: std::sync::Arc::new(events.to_vec()),
            attempts: std::sync::Arc::new(HashMap::new()),
            discovered_mcp: std::sync::Arc::new(std::collections::BTreeMap::new()),
            mcp_exposure: crate::policy::McpExposurePlan::default(),
            memory_stores: Vec::new(),
            skills: Vec::new(),
            max_attempts: 3,
            step_timeout: std::time::Duration::from_secs(5),
        };
        let blocks = crate::acp::standard::render_acp_prompt(&input).expect("acp prompt");
        let rendered = serde_json::to_string(&blocks).expect("blocks json");
        assert!(
            rendered.contains("[image omitted: image/png]"),
            "{rendered}"
        );
        assert!(
            rendered.contains("[document omitted: application/pdf]"),
            "{rendered}"
        );
        assert!(!rendered.contains("aGVsbG8="), "{rendered}");
    }
}

#[test]
fn budget_estimates_media_fixed_without_counting_base64_as_text() {
    let small = derive_estimate(json!([
        {"type": "image", "source": {"type": "base64", "data": "aGk=", "media_type": "image/png"}}
    ]));
    let large = derive_estimate(json!([
        {"type": "image", "source": {"type": "base64", "data": "A".repeat(200_000), "media_type": "image/png"}}
    ]));
    assert_eq!(small, large);
    let document = derive_estimate(json!([
        {"type": "document", "source": {"type": "base64", "data": "JVBERi0=", "media_type": "application/pdf"}}
    ]));
    assert!(document > small, "{document} vs {small}");
}

fn derive_estimate(content: Value) -> u64 {
    let events = vec![user_event(content)];
    let messages = project(&events);
    match crate::budget::fit_output_tokens(Some(200_000), "", &[], &messages, None, None) {
        crate::budget::OutputBudget::Fit { prompt_tokens, .. } => prompt_tokens,
        crate::budget::OutputBudget::ContextOverflow { .. } => panic!("unexpected overflow"),
    }
}

#[test]
fn appending_media_preserves_existing_text_prefix_and_cache_boundaries() {
    let base = vec![
        user_event(json!([{"type": "text", "text": "first"}])),
        event(
            2,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            3,
            "a1",
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": "ok"}]}),
        ),
        event(
            4,
            "e1",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s1"}),
        ),
    ];
    let before = project(&base);
    let mut extended = base;
    extended.push(event(
        5,
        "u2",
        "user.message",
        json!({
            "type": "user.message",
            "content": [
                {"type": "image", "source": {"type": "base64", "data": "aGk=", "media_type": "image/png"}}
            ]
        }),
    ));
    let after = project(&extended);
    assert_eq!(after.len(), before.len() + 1);
    for (left, right) in before.iter().zip(after.iter()) {
        assert_eq!(
            serde_json::to_string(left).expect("before json"),
            serde_json::to_string(right).expect("after json"),
            "existing prefix bytes must stay stable"
        );
    }
    let cache = crate::cache::request_cache_breakpoints("", &[], &after);
    assert_eq!(cache.message_index, Some(after.len() - 1));
}

#[test]
fn missing_tool_result_still_errors() {
    let events = vec![user_event(json!([{"type": "text", "text": "go"}]))];
    let result = derive_model_context_with_resources_checkpoint_and_media(
        &events,
        &snapshot(),
        "thread",
        &HashMap::new(),
        "mock",
        "model",
        &std::collections::BTreeMap::new(),
        &[],
        &[],
        None,
        &HashMap::new(),
    );
    assert!(result.is_ok());
    let missing = derive_model_context(
        &[
            event(
                1,
                "s1",
                "span.model_request_start",
                json!({"type": "span.model_request_start"}),
            ),
            event(
                2,
                "t1",
                "agent.tool_use",
                json!({"type": "agent.tool_use", "name": "bash", "input": {}}),
            ),
            event(
                3,
                "e1",
                "span.model_request_end",
                json!({"type": "span.model_request_end", "model_request_start_id": "s1"}),
            ),
        ],
        &snapshot(),
        "thread",
        &HashMap::new(),
        "mock",
        "model",
    );
    assert!(matches!(missing, Err(HarnessError::MissingToolResult(id)) if id == "t1"));
}

#[test]
fn file_id_collection_only_reads_active_post_checkpoint_events() {
    let media = |file_id: &str| {
        json!([
            {"type": "image", "source": {"type": "file", "file_id": file_id}}
        ])
    };
    let mut old = user_event(media("file_old"));
    old.seq = 1;
    let mut new = user_event(media("file_new"));
    new.seq = 3;
    new.thread_id = Some("thread".to_owned());
    let mut foreign = user_event(media("file_foreign"));
    foreign.seq = 4;
    foreign.thread_id = Some("other".to_owned());

    let without_checkpoint = vec![old.clone(), new.clone(), foreign.clone()];
    assert_eq!(
        collect_file_ids(&without_checkpoint, "thread")
            .into_iter()
            .collect::<Vec<_>>(),
        vec!["file_new".to_owned(), "file_old".to_owned()]
    );

    let checkpoint = event(
        2,
        "cp1",
        "agent.thread_context_compacted",
        json!({
            "type": "agent.thread_context_compacted",
            "summary": "earlier turn summarized",
            "boundary_seq": 1
        }),
    );
    let with_checkpoint = vec![old, checkpoint, new, foreign];
    assert_eq!(
        collect_file_ids(&with_checkpoint, "thread")
            .into_iter()
            .collect::<Vec<_>>(),
        vec!["file_new".to_owned()],
        "checkpointed history and foreign threads are not resolved"
    );
}
