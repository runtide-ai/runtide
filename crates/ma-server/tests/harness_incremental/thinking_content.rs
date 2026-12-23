// SPDX-License-Identifier: Apache-2.0

//! Harness effective thinking-content policy, override toggling, and attempt
//! snapshot behavior against the server runtime.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::http::StatusCode;
use ma_harness::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream as EventStream,
    ModelStreamEvent as StreamEvent, ModelUsage as Usage, ReasoningDeltaEvent, ReasoningEndEvent,
    ReasoningStartEvent, TextDeltaEvent, TextEndEvent, TextStartEvent,
};
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_harness::thinking::ThinkingContentPolicy;
use ma_server::harness::HarnessRuntime;
use ma_store::Store;
use serde_json::{Value, json};

use super::{create_agent, create_environment, create_session, events, send, setup};
use crate::common::Auth;

type StreamSender = tokio::sync::mpsc::Receiver<Result<StreamEvent, ProviderFailure>>;

enum Reply {
    Reasoning { reasoning: String, text: String },
    Channel(Arc<Mutex<Option<StreamSender>>>),
}

struct ThinkingRoute {
    replies: Mutex<VecDeque<Reply>>,
}

impl ThinkingRoute {
    fn new(replies: Vec<Reply>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
        })
    }
}

fn finish_event() -> Result<StreamEvent, ProviderFailure> {
    Ok(StreamEvent::Finish(FinishEvent {
        finish: FinishDetails::new(FinishReason::Stop),
        usage: Some(Usage {
            input_tokens: Some(10),
            output_tokens: Some(5),
            ..Default::default()
        }),
        message: None,
        native: None,
    }))
}

fn text_events(text: &str) -> Vec<Result<StreamEvent, ProviderFailure>> {
    vec![
        Ok(StreamEvent::TextStart(TextStartEvent {
            id: "text_1".to_owned(),
            native: None,
        })),
        Ok(StreamEvent::TextDelta(TextDeltaEvent {
            id: "text_1".to_owned(),
            text: text.to_owned(),
            native: None,
        })),
        Ok(StreamEvent::TextEnd(TextEndEvent {
            id: "text_1".to_owned(),
            text: None,
            native: None,
        })),
    ]
}

fn reply_stream(reply: Reply) -> Result<EventStream, ProviderFailure> {
    match reply {
        Reply::Reasoning { reasoning, text } => {
            let mut events = vec![
                Ok(StreamEvent::ReasoningStart(ReasoningStartEvent {
                    id: "reasoning_1".to_owned(),
                    native: None,
                })),
                Ok(StreamEvent::ReasoningDelta(ReasoningDeltaEvent {
                    id: "reasoning_1".to_owned(),
                    text: reasoning,
                    native: None,
                })),
                Ok(StreamEvent::ReasoningEnd(ReasoningEndEvent {
                    id: "reasoning_1".to_owned(),
                    text: None,
                    native: None,
                })),
            ];
            events.extend(text_events(&text));
            events.push(finish_event());
            Ok(EventStream::new(tokio_stream::iter(events)))
        }
        Reply::Channel(receiver) => {
            let rx = receiver.lock().unwrap().take().expect("channel receiver");
            Ok(EventStream::new(
                tokio_stream::wrappers::ReceiverStream::new(rx),
            ))
        }
    }
}

#[async_trait]
impl ModelProviderRoute for ThinkingRoute {
    fn provider_id(&self) -> &str {
        "mock"
    }

    fn route(&self) -> &str {
        "mock://local"
    }

    fn wire_model(&self) -> &str {
        "mock-model"
    }

    async fn stream(&self, _request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .ok_or_else(|| ProviderFailure {
                message: "no recorded mock response".to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            })?;
        reply_stream(reply)
    }
}

struct ThinkingResolver(Arc<ThinkingRoute>);

impl ModelRouteResolver for ThinkingResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

fn make_runtime(store: &Store, route: &Arc<ThinkingRoute>) -> HarnessRuntime {
    HarnessRuntime::new(
        store.clone(),
        Arc::new(ThinkingResolver(route.clone())),
        "thinking-content-owner".to_owned(),
        30,
        3,
        10,
    )
}

async fn append_user_message(router: &axum::Router, key: &str, session_id: &str, text: &str) {
    let (status, body) = send(
        router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(key),
        Some(json!({
            "events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": text}],
            }],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn thinking_content_deployment_default_and_override_control_runtime_policy() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = ThinkingRoute::new(vec![
        Reply::Reasoning {
            reasoning: "default-on reasoning".to_owned(),
            text: "first answer".to_owned(),
        },
        Reply::Reasoning {
            reasoning: "override-off reasoning".to_owned(),
            text: "second answer".to_owned(),
        },
    ]);
    let runtime =
        make_runtime(&store, &route).with_thinking_content_policy(ThinkingContentPolicy {
            enabled: true,
            max_bytes: 4_096,
        });

    // Without a workspace row the deployment default enables the extension.
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    let extension: Vec<&Value> = listing
        .iter()
        .filter(|event| event["type"] == "runtide.thinking")
        .collect();
    assert_eq!(extension.len(), 1, "{listing:?}");
    assert_eq!(extension[0]["text"], "default-on reasoning");

    // An explicit workspace override of false wins over the deployment default
    // on the next model step.
    store
        .set_workspace_runtime_settings(
            &workspace_id,
            &json!({"thinking_content_enabled": false}),
            "test",
        )
        .await
        .expect("set override");
    append_user_message(&router, &admin_key, &session_id, "again").await;
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    let extension: Vec<&Value> = listing
        .iter()
        .filter(|event| event["type"] == "runtide.thinking")
        .collect();
    assert_eq!(extension.len(), 1, "{listing:?}");
    assert!(
        listing.iter().any(|event| {
            event["type"] == "agent.message" && event["content"][0]["text"] == "second answer"
        }),
        "{listing:?}"
    );
}

#[tokio::test]
async fn thinking_content_max_bytes_override_truncates_preview_and_canonical_events() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let reasoning = "a".repeat(1_500);
    let route = ThinkingRoute::new(vec![Reply::Reasoning {
        reasoning,
        text: "bounded answer".to_owned(),
    }]);
    store
        .set_workspace_runtime_settings(
            &workspace_id,
            &json!({
                "thinking_content_enabled": true,
                "thinking_content_max_bytes": 1024,
            }),
            "test",
        )
        .await
        .expect("set override");
    let runtime = make_runtime(&store, &route);
    let mut previews = store
        .subscribe_session_previews()
        .await
        .expect("preview subscription");

    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let listing = events(&router, &admin_key, &session_id).await;
    let extension: Vec<&Value> = listing
        .iter()
        .filter(|event| event["type"] == "runtide.thinking")
        .collect();
    assert_eq!(extension.len(), 1, "{listing:?}");
    let text = extension[0]["text"].as_str().expect("thinking text");
    assert_eq!(
        text.len(),
        1024,
        "workspace max_bytes bounds canonical text"
    );
    assert_eq!(extension[0]["truncated"], true);

    let mut preview_bytes = 0usize;
    let mut saw_preview_start = false;
    while let Ok(preview) = previews.try_recv() {
        if preview.session_id != session_id {
            continue;
        }
        if preview.event == "event_start" && preview.data["event"]["type"] == "runtide.thinking" {
            saw_preview_start = true;
        }
        if preview.event == "event_delta" && preview.data["delta"]["content"]["type"] == "thinking"
        {
            preview_bytes = preview_bytes.saturating_add(
                preview.data["delta"]["content"]["text"]
                    .as_str()
                    .map(str::len)
                    .unwrap_or(0),
            );
        }
    }
    assert!(saw_preview_start, "extension preview start");
    assert_eq!(
        preview_bytes, 1024,
        "workspace max_bytes bounds preview text"
    );
}

#[tokio::test]
async fn thinking_content_workspace_override_drives_attempt_snapshot_and_previews() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    let route = ThinkingRoute::new(vec![
        Reply::Channel(Arc::new(Mutex::new(Some(rx)))),
        Reply::Reasoning {
            reasoning: "disabled next turn".to_owned(),
            text: "next answer".to_owned(),
        },
    ]);
    let runtime = make_runtime(&store, &route);
    store
        .set_workspace_runtime_settings(
            &workspace_id,
            &json!({"thinking_content_enabled": true}),
            "test",
        )
        .await
        .expect("set override");
    let mut previews = store
        .subscribe_session_previews()
        .await
        .expect("preview subscription");

    let run = tokio::spawn({
        let runtime = runtime.clone();
        let workspace_id = workspace_id.clone();
        async move { runtime.run_once(Some(&workspace_id)).await }
    });
    tx.send(Ok(StreamEvent::ReasoningStart(ReasoningStartEvent {
        id: "reasoning_1".to_owned(),
        native: None,
    })))
    .await
    .expect("reasoning start");
    tx.send(Ok(StreamEvent::ReasoningDelta(ReasoningDeltaEvent {
        id: "reasoning_1".to_owned(),
        text: "snapshot reasoning".to_owned(),
        native: None,
    })))
    .await
    .expect("reasoning delta");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut preview_start_id = None;
    while preview_start_id.is_none() && tokio::time::Instant::now() < deadline {
        let preview = tokio::time::timeout(Duration::from_millis(500), previews.recv())
            .await
            .expect("preview timeout")
            .expect("preview");
        if preview.session_id == session_id
            && preview.event == "event_start"
            && preview.data["event"]["type"] == "runtide.thinking"
        {
            preview_start_id = preview.data["event"]["id"].as_str().map(str::to_owned);
        }
    }
    let preview_start_id = preview_start_id.expect("extension preview start");

    // Flip the workspace override while the attempt is still streaming; the
    // attempt keeps its captured enabled policy through canonical commit.
    store
        .set_workspace_runtime_settings(
            &workspace_id,
            &json!({"thinking_content_enabled": false}),
            "test",
        )
        .await
        .expect("disable override");
    tx.send(Ok(StreamEvent::ReasoningEnd(ReasoningEndEvent {
        id: "reasoning_1".to_owned(),
        text: None,
        native: None,
    })))
    .await
    .expect("reasoning end");
    for event in text_events("snapshot answer") {
        tx.send(event).await.expect("text event");
    }
    tx.send(finish_event()).await.expect("finish");
    drop(tx);
    tokio::time::timeout(Duration::from_secs(3), run)
        .await
        .expect("runtime completes")
        .expect("join")
        .expect("run");

    let listing = events(&router, &admin_key, &session_id).await;
    let extension: Vec<&Value> = listing
        .iter()
        .filter(|event| event["type"] == "runtide.thinking")
        .collect();
    assert_eq!(extension.len(), 1, "{listing:?}");
    assert_eq!(extension[0]["id"], preview_start_id.as_str());
    assert_eq!(extension[0]["text"], "snapshot reasoning");

    // The next model step sees the disabled override and emits no canonical
    // extension event or extension preview frame.
    let mut next_previews = store
        .subscribe_session_previews()
        .await
        .expect("preview subscription");
    append_user_message(&router, &admin_key, &session_id, "again").await;
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    assert_eq!(
        listing
            .iter()
            .filter(|event| event["type"] == "runtide.thinking")
            .count(),
        1,
        "{listing:?}"
    );
    let mut saw_extension_preview = false;
    while let Ok(preview) = next_previews.try_recv() {
        if preview.session_id != session_id {
            continue;
        }
        if preview.event == "event_start" && preview.data["event"]["type"] == "runtide.thinking" {
            saw_extension_preview = true;
        }
        if preview.event == "event_delta" && preview.data["delta"]["content"]["type"] == "thinking"
        {
            saw_extension_preview = true;
        }
    }
    assert!(
        !saw_extension_preview,
        "disabled override must suppress extension previews"
    );
}
