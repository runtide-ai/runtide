// SPDX-License-Identifier: Apache-2.0

//! Terminal stream events that are the only carrier of text or reasoning block content.

use super::*;

use crate::model::ReasoningEndEvent;

struct StaticStreamRoute {
    events: Vec<ModelStreamEvent>,
    calls: AtomicUsize,
}

impl StaticStreamRoute {
    fn new(events: Vec<ModelStreamEvent>) -> Arc<Self> {
        Arc::new(Self {
            events,
            calls: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl ModelProviderRoute for StaticStreamRoute {
    fn provider_id(&self) -> &str {
        "mock"
    }

    fn route(&self) -> &str {
        "mock://static-stream"
    }

    fn wire_model(&self) -> &str {
        "mock-model"
    }

    async fn stream(
        &self,
        _request: Arc<ModelRequest>,
    ) -> Result<ModelEventStream, ProviderFailure> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(ModelEventStream::new(futures_util::stream::iter(
            self.events.clone().into_iter().map(Ok),
        )))
    }
}

fn finish_stop() -> ModelStreamEvent {
    ModelStreamEvent::Finish(FinishEvent {
        finish: FinishDetails::new(FinishReason::Stop),
        usage: None,
        message: None,
        native: None,
    })
}

#[tokio::test]
async fn text_end_only_block_commits_message_and_previews() {
    let route = StaticStreamRoute::new(vec![
        ModelStreamEvent::TextEnd(TextEndEvent {
            id: "t-end".to_owned(),
            text: Some("delivered at close".to_owned()),
            native: Some(json!({"signature": "text-sig"})),
        }),
        finish_stop(),
    ]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    let mut previews = host.subscribe_previews();

    let outcome = runner(Arc::clone(&host))
        .run(snapshot(), THREAD, "close only")
        .await
        .expect("run");
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: Some("delivered at close".to_owned()),
        }
    );
    let frames = frames(&mut previews);
    let message_id = preview_id_of(&frames, "agent.message");
    let deltas: Vec<&Value> = frames
        .iter()
        .filter(|(event, data)| event == "event_delta" && data["event_id"] == message_id)
        .map(|(_, data)| data)
        .collect();
    assert_eq!(deltas.len(), 1, "{frames:?}");
    assert_eq!(deltas[0]["delta"]["content"]["text"], "delivered at close");

    let events = host.events();
    let message = only(&events, "agent.message");
    assert_eq!(message.id, message_id);
    assert_eq!(
        message.data["content"],
        json!([{"type": "text", "text": "delivered at close"}])
    );
    let start = only(&events, "span.model_request_start");
    let attempts = host.attempts();
    let provider = attempts[&start.id]
        .message
        .as_ref()
        .expect("replayable provider message");
    assert!(matches!(
        &provider.content[0],
        AssistantContentPart::Text(text)
            if text.text == "delivered at close"
                && text.native == Some(json!({"signature": "text-sig"}))
    ));
}

#[tokio::test]
async fn reasoning_end_only_block_commits_thinking_and_previews() {
    let route = StaticStreamRoute::new(vec![
        ModelStreamEvent::ReasoningEnd(ReasoningEndEvent {
            id: "r-end".to_owned(),
            text: Some("closed thought".to_owned()),
            native: Some(json!({"signature": "reasoning-sig"})),
        }),
        finish_stop(),
    ]);
    let host = Arc::new(
        InMemoryHost::new(Arc::clone(&route) as Arc<dyn ModelProviderRoute>)
            .with_thinking_content_policy(crate::thinking::ThinkingContentPolicy {
                enabled: true,
                max_bytes: 1024,
            }),
    );
    let mut previews = host.subscribe_previews();

    let outcome = runner(Arc::clone(&host))
        .run(snapshot(), THREAD, "think only")
        .await
        .expect("run");
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: None,
        }
    );
    let frames = frames(&mut previews);
    let thinking_id = preview_id_of(&frames, "agent.thinking");
    let extension_id = preview_id_of(&frames, "runtide.thinking");
    let extension_deltas: Vec<&Value> = frames
        .iter()
        .filter(|(event, data)| {
            event == "event_delta" && data["delta"]["content"]["type"] == "thinking"
        })
        .map(|(_, data)| data)
        .collect();
    assert_eq!(extension_deltas.len(), 1, "{frames:?}");
    assert_eq!(extension_deltas[0]["event_id"], extension_id);
    assert_eq!(
        extension_deltas[0]["delta"]["content"]["text"],
        "closed thought"
    );

    let events = host.events();
    assert_eq!(only(&events, "agent.thinking").id, thinking_id);
    let extension = only(&events, "runtide.thinking");
    assert_eq!(extension.id, extension_id);
    assert_eq!(extension.data["text"], "closed thought");
    let start = only(&events, "span.model_request_start");
    let attempts = host.attempts();
    let provider = attempts[&start.id]
        .message
        .as_ref()
        .expect("replayable provider message");
    assert!(matches!(
        &provider.content[0],
        AssistantContentPart::Reasoning(reasoning)
            if reasoning.text == "closed thought"
                && reasoning.native == Some(json!({"signature": "reasoning-sig"}))
    ));
}
