// SPDX-License-Identifier: Apache-2.0

use ma_harness::model::{
    AssistantContentPart, AssistantMessage, DocumentPart, ImagePart, MediaSource, Message,
    TextPart, ToolCallPart, ToolMessage, ToolResultPart, ToolResultValue, UserContentPart,
    UserMessage,
};
use ma_harness::provider::{CacheBreakpoints, ModelRequest};
use serde_json::{Value, json};

async fn capture_body(mut request: ModelRequest) -> Value {
    let (base_url, captured) = super::mock_messages_endpoint(super::capture_sse(
        "{\"input_tokens\":10,\"output_tokens\":0}",
    ))
    .await;
    let route = super::resolve_route(base_url).await;
    if request.cache.message_index.is_none() {
        request.cache = CacheBreakpoints::default();
    }
    let stream = route
        .stream(std::sync::Arc::new(request))
        .await
        .expect("stream");
    stream.collect_response().await.expect("response");
    captured
        .lock()
        .expect("capture")
        .first()
        .expect("captured request")
        .body
        .clone()
}

fn base_request(messages: Vec<Message>) -> ModelRequest {
    ModelRequest {
        system: String::new(),
        messages,
        tools: Vec::new(),
        max_tokens: None,
        session_id: None,
        cache: CacheBreakpoints::default(),
    }
}

fn model_with_input_modalities(input: &[&str]) -> opencode_ai::Model {
    let provider = opencode_ai::Provider::builder("test")
        .base_url("https://example.test")
        .api(opencode_ai::apis::messages())
        .build()
        .expect("provider");
    let mut definition = opencode_ai::ModelDefinition::default();
    definition.modalities = Some(opencode_ai::ModelModalities {
        input: input.iter().map(|kind| (*kind).to_owned()).collect(),
        output: Vec::new(),
    });
    provider
        .try_model_with("test-model", definition)
        .expect("model")
}

#[test]
fn media_capabilities_match_catalog_mime_modalities_and_fail_open_on_unknown() {
    use crate::convert::media::MediaCapabilities;

    let capabilities =
        |input: &[&str]| MediaCapabilities::from_model(&model_with_input_modalities(input));

    let anthropic = capabilities(&[
        "text",
        "image/jpeg",
        "image/png",
        "image/gif",
        "image/webp",
        "application/pdf",
    ]);
    assert!(anthropic.image, "image/* modality enables images");
    assert!(
        anthropic.document,
        "application/pdf modality enables documents"
    );

    let text_only = capabilities(&["text"]);
    assert!(!text_only.image);
    assert!(!text_only.document);

    let image_only = capabilities(&["text", "image/jpeg"]);
    assert!(image_only.image);
    assert!(!image_only.document);

    let document_tokens = capabilities(&["document", "file", "pdf"]);
    assert!(!document_tokens.image);
    assert!(document_tokens.document);

    let media_other = capabilities(&["text", "video/mp4", "audio/mpeg"]);
    assert!(!media_other.image);
    assert!(!media_other.document);

    let unknown = capabilities(&["text", "application/x-future-media"]);
    assert!(unknown.image, "unrecognized modality vocabulary fails open");
    assert!(
        unknown.document,
        "unrecognized modality vocabulary fails open"
    );

    let empty = capabilities(&[]);
    assert!(!empty.image);
    assert!(!empty.document);
}

#[test]
fn catalog_backed_model_keeps_image_and_document_conversion() {
    let model = model_with_input_modalities(&[
        "text",
        "image/jpeg",
        "image/png",
        "image/gif",
        "image/webp",
        "application/pdf",
    ]);
    let converted = crate::convert::to_oc_messages_for_model(
        vec![Message::User(UserMessage {
            content: vec![
                UserContentPart::Image(ImagePart::new(MediaSource::Base64 {
                    data: "aGk=".to_owned(),
                    media_type: "image/png".to_owned(),
                })),
                UserContentPart::Document(DocumentPart::new(MediaSource::Base64 {
                    data: "JVBERi0=".to_owned(),
                    media_type: "application/pdf".to_owned(),
                })),
            ],
        })],
        None,
        &model,
    );
    match &converted[0] {
        opencode_ai::schema::messages::Message::User(user) => {
            assert!(matches!(
                user.content[0],
                opencode_ai::schema::messages::UserContentPart::Media(_)
            ));
            assert!(matches!(
                user.content[1],
                opencode_ai::schema::messages::UserContentPart::Media(_)
            ));
        }
        other => panic!("unexpected message variant: {other:?}"),
    }
}

#[tokio::test]
async fn anthropic_wire_converts_user_media_and_document_metadata() {
    let mut document = DocumentPart::new(MediaSource::Base64 {
        data: "JVBERi0=".to_owned(),
        media_type: "application/pdf".to_owned(),
    });
    document.title = Some("spec.pdf".to_owned());
    document.context = Some("release spec".to_owned());
    document.citations = Some(json!({"enabled": true}));
    let mut text_document = DocumentPart::new(MediaSource::Text {
        data: "hello doc".to_owned(),
        media_type: "text/plain".to_owned(),
    });
    text_document.title = Some("notes.txt".to_owned());

    let request = base_request(vec![Message::User(UserMessage {
        content: vec![
            UserContentPart::Text(TextPart::new("see attached")),
            UserContentPart::Image(ImagePart::new(MediaSource::Base64 {
                data: "aGk=".to_owned(),
                media_type: "image/png".to_owned(),
            })),
            UserContentPart::Document(document),
            UserContentPart::Document(text_document),
            UserContentPart::Image(ImagePart::new(MediaSource::Url {
                url: "https://example.com/a.png".to_owned(),
            })),
            UserContentPart::Document(DocumentPart::new(MediaSource::Url {
                url: "https://example.com/a.pdf".to_owned(),
            })),
        ],
    })]);
    let body = capture_body(request).await;
    let content = body["messages"][0]["content"]
        .as_array()
        .expect("user content");
    assert_eq!(content.len(), 6, "{body}");
    assert_eq!(content[0], json!({"type": "text", "text": "see attached"}));
    assert_eq!(
        content[1],
        json!({
            "type": "image",
            "source": {"type": "base64", "media_type": "image/png", "data": "aGk="}
        })
    );
    assert_eq!(
        content[2],
        json!({
            "type": "document",
            "source": {"type": "base64", "media_type": "application/pdf", "data": "JVBERi0="},
            "title": "spec.pdf",
            "context": "release spec",
            "citations": {"enabled": true}
        }),
        "{body}"
    );
    assert_eq!(
        content[3],
        json!({
            "type": "document",
            "source": {"type": "text", "media_type": "text/plain", "data": "hello doc"},
            "title": "notes.txt"
        }),
        "{body}"
    );
    assert_eq!(
        content[4],
        json!({"type": "image", "source": {"type": "url", "url": "https://example.com/a.png"}})
    );
    assert_eq!(
        content[5],
        json!({"type": "document", "source": {"type": "url", "url": "https://example.com/a.pdf"}})
    );
}

#[tokio::test]
async fn anthropic_wire_cache_marker_lands_on_user_media_block() {
    let mut request = base_request(vec![Message::User(UserMessage {
        content: vec![
            UserContentPart::Text(TextPart::new("look")),
            UserContentPart::Image(ImagePart::new(MediaSource::Base64 {
                data: "aGk=".to_owned(),
                media_type: "image/png".to_owned(),
            })),
        ],
    })]);
    request.cache = CacheBreakpoints {
        system: false,
        tools: false,
        stable_tool_index: None,
        message_index: Some(0),
    };
    let body = capture_body(request).await;
    let content = body["messages"][0]["content"]
        .as_array()
        .expect("user content");
    assert_eq!(content.len(), 2);
    assert!(content[0].get("cache_control").is_none(), "{body}");
    assert_eq!(
        content[1]["cache_control"],
        json!({"type": "ephemeral"}),
        "{body}"
    );
    assert_eq!(content[1]["type"], "image");
}

#[tokio::test]
async fn anthropic_wire_converts_rich_tool_result_content() {
    let mut document = DocumentPart::new(MediaSource::Base64 {
        data: "JVBERi0=".to_owned(),
        media_type: "application/pdf".to_owned(),
    });
    document.title = Some("result.pdf".to_owned());
    document.context = Some("tool context".to_owned());
    document.citations = Some(json!({"enabled": true}));
    let request = base_request(vec![
        Message::Assistant(AssistantMessage::new(vec![AssistantContentPart::ToolCall(
            ToolCallPart::new("call_1", "read", json!({})),
        )])),
        Message::Tool(ToolMessage {
            content: vec![ToolResultPart::new(
                "call_1",
                "read",
                ToolResultValue::Content {
                    content: vec![
                        UserContentPart::Text(TextPart::new("output")),
                        UserContentPart::Image(ImagePart::new(MediaSource::Base64 {
                            data: "aGk=".to_owned(),
                            media_type: "image/png".to_owned(),
                        })),
                        UserContentPart::Document(document),
                    ],
                },
            )],
        }),
    ]);
    let body = capture_body(request).await;
    let messages = body["messages"].as_array().expect("messages");
    let tool_result = messages
        .iter()
        .flat_map(|message| message["content"].as_array().cloned().unwrap_or_default())
        .find(|block| block["type"] == "tool_result")
        .expect("tool_result block");
    let content = tool_result["content"].as_array().expect("tool content");
    assert_eq!(content[0], json!({"type": "text", "text": "output"}));
    assert_eq!(
        content[1],
        json!({
            "type": "image",
            "source": {"type": "base64", "media_type": "image/png", "data": "aGk="}
        })
    );
    assert_eq!(content[2]["type"], "document", "{body}");
    assert_eq!(content[2]["title"], "result.pdf");
    assert_eq!(content[2]["source"]["type"], "base64");
    assert!(
        content
            .iter()
            .any(|block| block["text"] == "[document context: tool context]"),
        "{body}"
    );
    assert!(
        content
            .iter()
            .any(|block| block["text"] == "[document citations enabled]"),
        "{body}"
    );
}

#[tokio::test]
async fn unsupported_media_degrades_to_explicit_placeholders() {
    let request = base_request(vec![Message::User(UserMessage {
        content: vec![
            UserContentPart::Image(ImagePart::new(MediaSource::Base64 {
                data: "aGk=".to_owned(),
                media_type: "image/svg+xml".to_owned(),
            })),
            UserContentPart::Document(DocumentPart::new(MediaSource::Base64 {
                data: "aGk=".to_owned(),
                media_type: "application/msword".to_owned(),
            })),
            UserContentPart::Image(ImagePart::new(MediaSource::File {
                file_id: "file_1".to_owned(),
            })),
            UserContentPart::Image(ImagePart::new(MediaSource::Base64 {
                data: "***".to_owned(),
                media_type: "image/png".to_owned(),
            })),
        ],
    })]);
    let body = capture_body(request).await;
    let content = body["messages"][0]["content"]
        .as_array()
        .expect("user content");
    let texts: Vec<&str> = content
        .iter()
        .filter_map(|block| block.get("text").and_then(Value::as_str))
        .collect();
    assert_eq!(
        texts,
        vec![
            "[image omitted: unsupported media type image/svg+xml]",
            "[document omitted: unsupported media type application/msword]",
            "[image: file file_1 unavailable]",
            "[image omitted: invalid base64]",
        ],
        "{body}"
    );
    assert!(
        content.iter().all(|block| block["type"] == "text"),
        "no invalid media block may reach the wire: {body}"
    );
}

#[tokio::test]
async fn url_safe_and_unpadded_base64_normalize_before_the_wire() {
    let request = base_request(vec![Message::User(UserMessage {
        content: vec![
            UserContentPart::Image(ImagePart::new(MediaSource::Base64 {
                data: "_-7d".to_owned(),
                media_type: "image/png".to_owned(),
            })),
            UserContentPart::Document(DocumentPart::new(MediaSource::Base64 {
                data: "JVBERi0".to_owned(),
                media_type: "application/pdf".to_owned(),
            })),
            UserContentPart::Image(ImagePart::new(MediaSource::Base64 {
                data: "/+8".to_owned(),
                media_type: "image/png".to_owned(),
            })),
        ],
    })]);
    let body = capture_body(request).await;
    let content = body["messages"][0]["content"]
        .as_array()
        .expect("user content");
    assert_eq!(content[0]["source"]["data"], "/+7d", "{body}");
    assert_eq!(content[1]["source"]["data"], "JVBERi0=", "{body}");
    assert_eq!(content[2]["source"]["data"], "/+8=", "{body}");
}
