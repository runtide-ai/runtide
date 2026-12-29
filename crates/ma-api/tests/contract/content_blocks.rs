// SPDX-License-Identifier: Apache-2.0

//! Content block, document/image source, and search-result validation matrix
//! for the event types that carry content.

use ma_api::ApiError;
use ma_api::sessions::{SendEventsRequest, parse_send_events};
use serde_json::{Value, json};

/// Batch carrying one content block in the given event family. A
/// `system.message` must follow a user event, so it is anchored to one.
fn block_batch(event_type: &str, block: Value) -> Vec<Value> {
    let mut event = json!({"type": event_type, "content": [block]});
    if event_type == "user.tool_result" {
        event
            .as_object_mut()
            .expect("event object")
            .insert("tool_use_id".to_owned(), json!("tu_1"));
    }
    if event_type == "system.message" {
        return vec![
            json!({"type": "user.message", "content": [text("before")]}),
            event,
        ];
    }
    vec![event]
}

/// Canonical params index the block is validated at.
fn block_path(event_type: &str) -> &'static str {
    if event_type == "system.message" {
        "events[1]"
    } else {
        "events[0]"
    }
}

/// Canonical content array for one accepted block in the given event family.
fn accepted_block(event_type: &str, block: Value) -> Vec<Value> {
    let index = usize::from(event_type == "system.message");
    let request = SendEventsRequest {
        events: block_batch(event_type, block),
    };
    let events = parse_send_events(&request).expect("block accepted");
    serde_json::to_value(&events[index].params).expect("serialize canonical params")["content"]
        .as_array()
        .expect("content array")
        .clone()
}

/// Rejection message for one content block in the given event family.
fn reject_block(event_type: &str, block: Value) -> String {
    let request = SendEventsRequest {
        events: block_batch(event_type, block.clone()),
    };
    match parse_send_events(&request) {
        Err(ApiError::InvalidRequest(message)) => message,
        other => panic!("expected rejection for {block}, got {other:?}"),
    }
}

fn reject_user_block(block: Value) -> String {
    reject_block("user.message", block)
}

/// Image/source rejection with a compact path prefix.
fn reject_source(source: Value) -> String {
    reject_user_block(json!({"type": "image", "source": source}))
}

fn text(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

fn search_result() -> Value {
    json!({
        "type": "search_result",
        "citations": {"enabled": true},
        "content": [text("hit")],
        "source": "https://example.com/doc",
        "title": "Doc"
    })
}

fn search_result_without(field: &str) -> String {
    let mut block = search_result();
    block
        .as_object_mut()
        .expect("search result object")
        .remove(field);
    reject_block("user.tool_result", block)
}

#[test]
fn accepted_content_blocks_are_stored_verbatim() {
    let image = json!({
        "type": "image",
        "source": {"type": "base64", "data": "aGVsbG8=", "media_type": "image/png"}
    });
    assert_eq!(
        accepted_block("user.message", image.clone()),
        vec![image.clone()],
        "accepted blocks keep every field the caller sent"
    );
    let document = json!({
        "type": "document",
        "source": {"type": "text", "data": "log line", "media_type": "text/plain"},
        "title": "run.log",
        "context": null
    });
    assert_eq!(
        accepted_block("user.tool_result", document.clone()),
        vec![document]
    );
    assert_eq!(
        accepted_block("user.message", json!({"type": "redacted"})),
        vec![json!({"type": "redacted"})]
    );
    assert_eq!(
        accepted_block("system.message", text("context")),
        vec![text("context")]
    );
}

#[test]
fn block_kinds_are_scoped_to_the_event_family() {
    // search_result is a tool-result-only block.
    assert_eq!(
        reject_user_block(search_result()),
        "events[0].content[0].type \"search_result\" is not supported"
    );
    assert_eq!(accepted_block("user.tool_result", search_result()).len(), 1);
    // redacted markers only arrive on the user side.
    assert_eq!(
        reject_block("user.tool_result", json!({"type": "redacted"})),
        "events[0].content[0].type \"redacted\" is not supported"
    );
    // system.message carries plain context only.
    for block in [
        json!({"type": "image", "source": {"type": "url", "url": "https://example.com/a.png"}}),
        json!({
            "type": "document",
            "source": {"type": "text", "data": "d", "media_type": "text/plain"}
        }),
        json!({"type": "redacted"}),
        search_result(),
    ] {
        let kind = block["type"].as_str().expect("block type").to_owned();
        let rejection = reject_block("system.message", block);
        assert_eq!(
            rejection,
            format!(
                "{}.content[0].type {kind:?} is not supported",
                block_path("system.message"),
            ),
        );
    }
    assert_eq!(
        reject_user_block(json!({"type": "thinking", "thinking": "hmm"})),
        "events[0].content[0].type \"thinking\" is not supported"
    );
}

#[test]
fn text_blocks_require_non_empty_text_and_reject_extra_fields() {
    assert_eq!(
        reject_user_block(json!({"type": "text", "text": ""})),
        "events[0].content[0].text must not be empty"
    );
    assert_eq!(
        reject_user_block(json!({"type": "text"})),
        "events[0].content[0].text must be a string"
    );
    assert_eq!(
        reject_user_block(json!({"type": "text", "text": "hi", "cache_control": null})),
        "events[0].content[0].cache_control is not supported"
    );
    assert_eq!(
        reject_user_block(json!({"text": "hi"})),
        "events[0].content[0].type must be a string"
    );
    assert_eq!(
        reject_user_block(json!("plain string")),
        "events[0].content[0] must be an object"
    );
    assert_eq!(
        reject_content("user.message", json!("hi")),
        "events[0].content must be an array"
    );
}

fn reject_content(event_type: &str, content: Value) -> String {
    let request = SendEventsRequest {
        events: vec![json!({"type": event_type, "content": content})],
    };
    match parse_send_events(&request) {
        Err(ApiError::InvalidRequest(message)) => message,
        other => panic!("expected rejection, got {other:?}"),
    }
}

#[test]
fn image_sources_are_validated_per_source_kind() {
    assert_eq!(
        reject_user_block(json!({"type": "image"})),
        "events[0].content[0].source is required"
    );
    assert_eq!(
        reject_source(json!("base64")),
        "events[0].content[0].source must be an object"
    );
    assert_eq!(
        reject_source(json!({"type": "base64", "media_type": "image/png"})),
        "events[0].content[0].source.data must be a string"
    );
    assert_eq!(
        reject_source(json!({"type": "base64", "data": "aGk="})),
        "events[0].content[0].source.media_type must be a string"
    );
    assert_eq!(
        reject_source(json!({"type": "base64", "data": "aGk=", "media_type": ""})),
        "events[0].content[0].source.media_type must not be empty"
    );
    assert_eq!(
        reject_source(json!({
            "type": "base64",
            "data": "aGk=",
            "media_type": format!("image/{}", "x".repeat(250))
        })),
        "events[0].content[0].source.media_type is too long"
    );
    assert_eq!(
        reject_source(json!({
            "type": "base64",
            "data": "aGk=",
            "media_type": "image/png",
            "url": "https://example.com/a.png"
        })),
        "events[0].content[0].source.url is not supported"
    );
    assert_eq!(
        reject_source(json!({"type": "url"})),
        "events[0].content[0].source.url must be a string"
    );
    assert_eq!(
        reject_source(json!({"type": "url", "url": ""})),
        "events[0].content[0].source.url must not be empty"
    );
    assert_eq!(
        reject_source(json!({"type": "file"})),
        "events[0].content[0].source.file_id must be a string"
    );
    assert_eq!(
        reject_source(json!({"type": "s3", "bucket": "b"})),
        "events[0].content[0].source.type \"s3\" is not supported"
    );
    // A text source is document-only.
    assert_eq!(
        reject_source(json!({"type": "text", "data": "d", "media_type": "text/plain"})),
        "events[0].content[0].source.type \"text\" is not supported"
    );
    assert_eq!(
        reject_user_block(json!({
            "type": "document",
            "source": {"type": "text", "data": "d", "media_type": "application/pdf"}
        })),
        "events[0].content[0].source.media_type must be text/plain for text sources"
    );
    assert_eq!(
        accepted_block(
            "user.message",
            json!({"type": "document", "source": {"type": "file", "file_id": "file_1"}}),
        )
        .len(),
        1
    );
}

#[test]
fn document_citations_are_optional_and_validated_when_present() {
    for event_type in ["user.message", "user.tool_result"] {
        for citations in [
            None,
            Some(Value::Null),
            Some(json!({"enabled": true})),
            Some(json!({"enabled": false})),
        ] {
            let mut block = json!({
                "type": "document",
                "source": {"type": "text", "data": "doc", "media_type": "text/plain"}
            });
            if let Some(citations) = citations {
                block
                    .as_object_mut()
                    .expect("document object")
                    .insert("citations".to_owned(), citations);
            }
            assert_eq!(
                accepted_block(event_type, block).len(),
                1,
                "{event_type} citations"
            );
        }
    }
    let document = |citations: Value| {
        json!({
            "type": "document",
            "source": {"type": "file", "file_id": "file_1"},
            "citations": citations,
        })
    };
    assert_eq!(
        reject_user_block(document(json!("yes"))),
        "events[0].content[0].citations must be an object"
    );
    assert_eq!(
        reject_user_block(document(json!({"enabled": "true"}))),
        "events[0].content[0].citations.enabled must be a boolean"
    );
    assert_eq!(
        reject_user_block(document(json!({"enabled": true, "style": "numeric"}))),
        "events[0].content[0].citations.style is not supported"
    );
}

#[test]
fn document_title_and_context_must_be_strings_or_null() {
    for (field, value) in [
        ("title", json!(7)),
        ("context", json!(["a"])),
        ("title", json!(true)),
    ] {
        let mut block = json!({
            "type": "document",
            "source": {"type": "file", "file_id": "file_1"}
        });
        block
            .as_object_mut()
            .expect("document object")
            .insert(field.to_owned(), value);
        assert_eq!(
            reject_user_block(block),
            format!("events[0].content[0].{field} must be a string or null"),
        );
    }
    assert_eq!(
        reject_user_block(json!({
            "type": "document",
            "source": {"type": "file", "file_id": "file_1"},
            "caption": "Figure 1"
        })),
        "events[0].content[0].caption is not supported"
    );
    assert_eq!(
        reject_user_block(json!({"type": "redacted", "data": "x"})),
        "events[0].content[0].data is not supported"
    );
}

#[test]
fn search_result_blocks_require_citations_source_title_and_text_content() {
    assert_eq!(
        search_result_without("citations"),
        "events[0].content[0].citations is required"
    );
    assert_eq!(
        search_result_without("source"),
        "events[0].content[0].source must be a string"
    );
    assert_eq!(
        search_result_without("title"),
        "events[0].content[0].title must be a string"
    );
    assert_eq!(
        search_result_without("content"),
        "events[0].content[0].content is required"
    );
    assert_eq!(
        reject_block(
            "user.tool_result",
            json!({
                "type": "search_result",
                "citations": {"enabled": "true"},
                "content": [text("hit")],
                "source": "https://example.com/doc",
                "title": "Doc"
            })
        ),
        "events[0].content[0].citations.enabled must be a boolean"
    );
    assert_eq!(
        reject_block(
            "user.tool_result",
            json!({
                "type": "search_result",
                "citations": {"enabled": true, "style": "numeric"},
                "content": [text("hit")],
                "source": "https://example.com/doc",
                "title": "Doc"
            })
        ),
        "events[0].content[0].citations.style is not supported"
    );
    // Nested search-result content is text-only.
    assert_eq!(
        reject_block(
            "user.tool_result",
            json!({
                "type": "search_result",
                "citations": {"enabled": true},
                "content": [{"type": "image", "source": {"type": "url", "url": "https://x/y.png"}}],
                "source": "https://example.com/doc",
                "title": "Doc"
            })
        ),
        "events[0].content[0].content[0].type \"image\" is not supported"
    );
    assert_eq!(
        reject_block(
            "user.tool_result",
            json!({
                "type": "search_result",
                "citations": {"enabled": true},
                "content": [text("hit")],
                "source": "https://example.com/doc",
                "title": "Doc",
                "url": "https://example.com/doc"
            })
        ),
        "events[0].content[0].url is not supported"
    );
}

#[test]
fn content_is_required_where_a_message_needs_it() {
    assert_eq!(
        reject_content("user.message", Value::Null),
        "events[0].content must be an array"
    );
    assert_eq!(
        reject_content("system.message", Value::Null),
        "events[0].content must be an array"
    );
    let missing = SendEventsRequest {
        events: vec![json!({"type": "user.message"})],
    };
    match parse_send_events(&missing) {
        Err(ApiError::InvalidRequest(message)) => {
            assert_eq!(message, "events[0].content is required");
        }
        other => panic!("expected a missing-content rejection, got {other:?}"),
    }
    // user.tool_result is the family where content may be omitted entirely.
    assert!(
        parse_send_events(&SendEventsRequest {
            events: vec![json!({"type": "user.tool_result", "tool_use_id": "tu_1"})],
        })
        .is_ok()
    );
}

#[test]
fn media_sources_validate_base64_media_types_urls_and_bounds() {
    assert_eq!(
        reject_user_block(json!({
            "type": "image",
            "source": {"type": "base64", "data": "", "media_type": "image/png"}
        })),
        "events[0].content[0].source.data must not be empty"
    );
    assert_eq!(
        reject_user_block(json!({
            "type": "image",
            "source": {"type": "base64", "data": "not base64!", "media_type": "image/png"}
        })),
        "events[0].content[0].source.data must be valid base64"
    );
    assert_eq!(
        reject_user_block(json!({
            "type": "image",
            "source": {"type": "base64", "data": "aGk=", "media_type": "application/pdf"}
        })),
        "events[0].content[0].source.media_type must be a supported image MIME type"
    );
    assert_eq!(
        reject_user_block(json!({
            "type": "document",
            "source": {"type": "base64", "data": "aGk=", "media_type": "application/msword"}
        })),
        "events[0].content[0].source.media_type must be application/pdf or text/plain"
    );
    assert_eq!(
        reject_user_block(json!({
            "type": "document",
            "source": {"type": "text", "data": "", "media_type": "text/plain"}
        })),
        "events[0].content[0].source.data must not be empty"
    );
    assert_eq!(
        reject_user_block(json!({
            "type": "image",
            "source": {"type": "url", "url": "file:///etc/passwd"}
        })),
        "events[0].content[0].source.url must use http or https"
    );
    assert_eq!(
        reject_user_block(json!({
            "type": "image",
            "source": {"type": "url", "url": "https://user:pass@example.com/a.png"}
        })),
        "events[0].content[0].source.url must not contain embedded credentials"
    );
    assert_eq!(
        reject_user_block(json!({
            "type": "image",
            "source": {"type": "url", "url": format!("https://example.com/{}", "a".repeat(4096))}
        })),
        "events[0].content[0].source.url is too long"
    );
    assert_eq!(
        reject_user_block(json!({
            "type": "image",
            "source": {"type": "file", "file_id": "f".repeat(129)}
        })),
        "events[0].content[0].source.file_id must be at most 128 characters"
    );
    for media_type in ["image/jpg", "image/JPEG", "image/gif", "image/webp"] {
        assert_eq!(
            accepted_block(
                "user.message",
                json!({
                    "type": "image",
                    "source": {"type": "base64", "data": "aGk=", "media_type": media_type}
                })
            )
            .len(),
            1,
            "{media_type}"
        );
    }
    assert_eq!(
        accepted_block(
            "user.tool_result",
            json!({
                "type": "document",
                "source": {"type": "base64", "data": "JVBERi0=", "media_type": "application/pdf"}
            })
        )
        .len(),
        1
    );
    for media_type in ["Text/Plain", "text/plain; charset=utf-8"] {
        assert_eq!(
            accepted_block(
                "user.message",
                json!({
                    "type": "document",
                    "source": {"type": "text", "data": "body", "media_type": media_type}
                })
            )
            .len(),
            1,
            "{media_type}"
        );
    }
    assert_eq!(
        reject_user_block(json!({
            "type": "document",
            "source": {"type": "text", "data": "body", "media_type": "application/pdf; charset=utf-8"}
        })),
        "events[0].content[0].source.media_type must be text/plain for text sources"
    );
}

#[test]
fn media_base64_rejects_mixed_alphabets_and_noncanonical_trailing_bits() {
    for data in ["a+b_cd", "a-b/cd", "aG==", "aGl=", "aGl"] {
        assert_eq!(
            reject_user_block(json!({
                "type": "image",
                "source": {"type": "base64", "data": data, "media_type": "image/png"}
            })),
            "events[0].content[0].source.data must be valid base64",
            "{data}"
        );
    }
    for data in ["aGk=", "aGk", "/+8=", "/+8", "_-8=", "_-8"] {
        assert_eq!(
            accepted_block(
                "user.message",
                json!({
                    "type": "image",
                    "source": {"type": "base64", "data": data, "media_type": "image/png"}
                })
            )
            .len(),
            1,
            "{data}"
        );
    }
}

#[test]
fn media_blocks_enforce_per_source_and_per_content_limits() {
    let oversized = "A".repeat(ma_api::media::MAX_MEDIA_IMAGE_BYTES.div_ceil(3) * 4 + 4);
    assert_eq!(
        reject_user_block(json!({
            "type": "image",
            "source": {"type": "base64", "data": oversized, "media_type": "image/png"}
        })),
        "events[0].content[0].source.data exceeds the maximum media size"
    );
    let blocks: Vec<Value> = (0..=ma_api::media::MAX_MEDIA_BLOCKS_PER_CONTENT)
        .map(|_| json!({"type": "image", "source": {"type": "url", "url": "https://example.com/a.png"}}))
        .collect();
    let request = SendEventsRequest {
        events: vec![json!({"type": "user.message", "content": blocks})],
    };
    match parse_send_events(&request) {
        Err(ApiError::InvalidRequest(message)) => assert_eq!(
            message,
            format!(
                "events[0].content must contain at most {} media blocks",
                ma_api::media::MAX_MEDIA_BLOCKS_PER_CONTENT
            )
        ),
        other => panic!("expected media block limit rejection, got {other:?}"),
    }
}

#[test]
fn ordered_mixed_media_blocks_are_preserved_verbatim() {
    let content = vec![
        text("describe these"),
        json!({
            "type": "image",
            "source": {"type": "base64", "data": "aGVsbG8=", "media_type": "image/png"}
        }),
        json!({
            "type": "document",
            "source": {"type": "text", "data": "log line", "media_type": "text/plain"},
            "title": "run.log",
            "context": "latest build"
        }),
        text("end"),
    ];
    let request = SendEventsRequest {
        events: vec![json!({"type": "user.message", "content": content})],
    };
    let parsed = parse_send_events(&request).expect("mixed media accepted");
    assert_eq!(parsed[0].params["content"], json!(content));
}
