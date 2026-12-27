// SPDX-License-Identifier: Apache-2.0

//! Tests that [`ModelEventStream::collect_response`] uses the production stream accumulator.

use serde_json::json;

use crate::model::{
    AssistantContentPart, FinishDetails, FinishEvent, FinishReason, ModelEventStream,
    ModelStreamEvent, ReasoningDeltaEvent, ReasoningEndEvent, ReasoningStartEvent, TextDeltaEvent,
    TextEndEvent, TextStartEvent, ToolCallEvent, ToolInputErrorEvent,
};

fn finished(events: Vec<ModelStreamEvent>) -> ModelEventStream {
    let mut items: Vec<_> = events.into_iter().map(Ok).collect();
    items.push(Ok(ModelStreamEvent::Finish(FinishEvent {
        finish: FinishDetails::new(FinishReason::Stop),
        usage: None,
        message: None,
        native: None,
    })));
    ModelEventStream::new(futures_util::stream::iter(items))
}

fn tool_call(id: &str, input: serde_json::Value) -> ModelStreamEvent {
    ModelStreamEvent::ToolCall(ToolCallEvent {
        id: id.to_owned(),
        name: "bash".to_owned(),
        namespace: Some("builtin".to_owned()),
        input,
        provider_executed: Some(false),
        native: None,
    })
}

#[tokio::test]
async fn collect_response_upserts_duplicate_tool_calls_and_text_blocks() {
    let stream = finished(vec![
        ModelStreamEvent::TextStart(TextStartEvent {
            id: "t1".to_owned(),
            native: None,
        }),
        ModelStreamEvent::TextDelta(TextDeltaEvent {
            id: "t1".to_owned(),
            text: "first".to_owned(),
            native: None,
        }),
        ModelStreamEvent::TextStart(TextStartEvent {
            id: "t1".to_owned(),
            native: None,
        }),
        ModelStreamEvent::TextDelta(TextDeltaEvent {
            id: "t1".to_owned(),
            text: "-second".to_owned(),
            native: None,
        }),
        ModelStreamEvent::TextEnd(TextEndEvent {
            id: "t1".to_owned(),
            text: Some("first-second".to_owned()),
            native: None,
        }),
        tool_call("call_1", json!({"command": "echo first"})),
        tool_call("call_1", json!({"command": "echo second"})),
    ]);

    let collected = stream.collect_response().await.expect("collected");
    assert_eq!(collected.message.content.len(), 2);
    let AssistantContentPart::Text(text) = &collected.message.content[0] else {
        panic!("expected text block: {:?}", collected.message.content);
    };
    assert_eq!(text.text, "first-second");
    let AssistantContentPart::ToolCall(call) = &collected.message.content[1] else {
        panic!("expected tool call: {:?}", collected.message.content);
    };
    assert_eq!(call.id, "call_1");
    assert_eq!(call.input, json!({"command": "echo second"}));
}

#[tokio::test]
async fn collect_response_replaces_invalid_tool_input_placeholder_in_place() {
    let stream = finished(vec![
        ModelStreamEvent::ToolInputError(ToolInputErrorEvent {
            id: "call_1".to_owned(),
            name: "bash".to_owned(),
            namespace: None,
            raw: "{".to_owned(),
        }),
        tool_call("call_1", json!({"command": "echo recovered"})),
        ModelStreamEvent::ToolInputError(ToolInputErrorEvent {
            id: "call_2".to_owned(),
            name: "read".to_owned(),
            namespace: None,
            raw: "{".to_owned(),
        }),
        ModelStreamEvent::ReasoningStart(ReasoningStartEvent {
            id: "r1".to_owned(),
            native: Some(json!({"v": 1})),
        }),
        ModelStreamEvent::ReasoningDelta(ReasoningDeltaEvent {
            id: "r1".to_owned(),
            text: "think".to_owned(),
            native: Some(json!({"v": 2})),
        }),
        ModelStreamEvent::ReasoningStart(ReasoningStartEvent {
            id: "r1".to_owned(),
            native: Some(json!({"v": 3})),
        }),
        ModelStreamEvent::ReasoningEnd(ReasoningEndEvent {
            id: "r1".to_owned(),
            text: None,
            native: Some(json!({"v": 4})),
        }),
    ]);

    let collected = stream.collect_response().await.expect("collected");
    assert_eq!(collected.message.content.len(), 3);
    let AssistantContentPart::ToolCall(recovered) = &collected.message.content[0] else {
        panic!(
            "expected recovered tool call: {:?}",
            collected.message.content
        );
    };
    assert_eq!(recovered.id, "call_1");
    assert_eq!(recovered.input, json!({"command": "echo recovered"}));

    let AssistantContentPart::ToolCall(invalid) = &collected.message.content[1] else {
        panic!(
            "expected invalid tool call: {:?}",
            collected.message.content
        );
    };
    assert_eq!(invalid.id, "call_2");
    assert_eq!(invalid.input, json!({}));

    let AssistantContentPart::Reasoning(reasoning) = &collected.message.content[2] else {
        panic!("expected reasoning block: {:?}", collected.message.content);
    };
    assert_eq!(reasoning.text, "think");
    assert_eq!(reasoning.native, Some(json!({"v": 4})));
}
