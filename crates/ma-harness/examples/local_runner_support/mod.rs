// SPDX-License-Identifier: Apache-2.0

//! Shared scripted model route for the `local-runner` examples.

use std::collections::VecDeque;
use std::sync::Mutex;

use async_trait::async_trait;
use futures_util::stream;
use ma_harness::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream, ModelStreamEvent, ModelUsage,
    TextDeltaEvent, TextEndEvent, TextStartEvent, ToolCallEvent,
};
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ProviderFailure};
use serde_json::Value;

/// One scripted assistant reply.
#[derive(Debug, Clone)]
pub(crate) struct ScriptedReply {
    /// Visible assistant text.
    pub(crate) text: String,
    /// Tool calls as `(name, input)` tuples.
    pub(crate) tool_calls: Vec<(String, Value)>,
}

impl ScriptedReply {
    /// Creates a text-only reply.
    pub(crate) fn text(text: &str) -> Self {
        Self {
            text: text.to_owned(),
            tool_calls: Vec::new(),
        }
    }

    /// Creates a reply with one tool call.
    pub(crate) fn tool(name: &str, input: Value) -> Self {
        Self {
            text: String::new(),
            tool_calls: vec![(name.to_owned(), input)],
        }
    }
}

/// Deterministic provider that returns queued replies in order.
pub(crate) struct ScriptedRoute {
    replies: Mutex<VecDeque<ScriptedReply>>,
}

impl ScriptedRoute {
    /// Creates a route serving `replies` in FIFO order.
    pub(crate) fn new(replies: Vec<ScriptedReply>) -> Self {
        Self {
            replies: Mutex::new(replies.into()),
        }
    }
}

#[async_trait]
impl ModelProviderRoute for ScriptedRoute {
    fn provider_id(&self) -> &str {
        "scripted"
    }

    fn route(&self) -> &str {
        "scripted"
    }

    fn wire_model(&self) -> &str {
        "scripted-model"
    }

    async fn stream(
        &self,
        _request: std::sync::Arc<ModelRequest>,
    ) -> Result<ModelEventStream, ProviderFailure> {
        let reply = {
            let mut replies = self.replies.lock().map_err(|_| ProviderFailure {
                message: "scripted route lock poisoned".to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            })?;
            replies.pop_front()
        };
        let Some(reply) = reply else {
            return Err(ProviderFailure {
                message: "scripted provider has no remaining replies".to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            });
        };
        let mut events = Vec::new();
        if !reply.text.is_empty() {
            let id = "text_0".to_owned();
            events.push(ModelStreamEvent::TextStart(TextStartEvent {
                id: id.clone(),
                native: None,
            }));
            events.push(ModelStreamEvent::TextDelta(TextDeltaEvent {
                id: id.clone(),
                text: reply.text.clone(),
                native: None,
            }));
            events.push(ModelStreamEvent::TextEnd(TextEndEvent {
                id,
                text: Some(reply.text),
                native: None,
            }));
        }
        for (index, (name, input)) in reply.tool_calls.into_iter().enumerate() {
            events.push(ModelStreamEvent::ToolCall(ToolCallEvent {
                id: format!("call_{index}"),
                name,
                namespace: None,
                input,
                provider_executed: None,
                native: None,
            }));
        }
        let finish = if events
            .iter()
            .any(|event| matches!(event, ModelStreamEvent::ToolCall(_)))
        {
            FinishReason::ToolCalls
        } else {
            FinishReason::Stop
        };
        events.push(ModelStreamEvent::Finish(FinishEvent {
            finish: FinishDetails::new(finish),
            usage: Some(ModelUsage {
                input_tokens: Some(12),
                output_tokens: Some(4),
                cache_read_input_tokens: Some(0),
                cache_write_input_tokens: Some(0),
            }),
            message: None,
            native: None,
        }));
        Ok(ModelEventStream::new(stream::iter(
            events.into_iter().map(Ok),
        )))
    }
}
