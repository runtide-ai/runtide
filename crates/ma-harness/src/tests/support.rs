// SPDX-License-Identifier: Apache-2.0

//! Shared scripted provider-route double for the harness tests: one superset reply
//! script plus a [`ScriptedRoute`] that streams queued replies under a per-test
//! identity, exhaustion policy, and default usage.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::stream;
#[cfg(feature = "local-runner")]
use futures_util::{StreamExt, future};
#[cfg(feature = "local-runner")]
use serde_json::{Value, json};

use crate::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream, ModelStreamEvent, ModelUsage,
    TextDeltaEvent, TextEndEvent, TextStartEvent,
};
#[cfg(feature = "local-runner")]
use crate::model::{
    ReasoningDeltaEvent, ReasoningEndEvent, ReasoningStartEvent, ToolCallEvent, ToolInputErrorEvent,
};
use crate::provider::{ModelProviderRoute, ModelRequest, ProviderFailure};

/// Provider identity strings a scripted route reports.
pub(super) struct RouteIdentity {
    pub(super) provider_id: &'static str,
    pub(super) route: &'static str,
    pub(super) wire_model: &'static str,
}

/// What a scripted route does once its queued replies drain.
pub(super) enum OnEmpty {
    /// Keep answering with a default text reply carrying the route's default usage.
    DefaultText,
    /// Fail every further stream with this non-retryable provider message.
    #[cfg(feature = "local-runner")]
    Fail(&'static str),
}

/// One scripted assistant stream for a [`ScriptedRoute`].
pub(super) enum ScriptedReply {
    /// Streams one text block, then a terminal finish event.
    Text {
        text: String,
        /// Reported usage; the route's default usage applies when `None`.
        usage: Option<ModelUsage>,
    },
    /// Fails before the first stream event.
    Fail(ProviderFailure),
    /// Streams each entry as its own text block, then a terminal finish event.
    #[cfg(feature = "local-runner")]
    Blocks(Vec<String>),
    /// Streams a reasoning block plus a text block, then a terminal finish event.
    #[cfg(feature = "local-runner")]
    Reasoning { reasoning: String, text: String },
    /// Assistant turn that calls one tool, then a `tool_use` finish event.
    #[cfg(feature = "local-runner")]
    Tool { name: String, input: Value },
    /// Streams a malformed tool-call argument error, then a terminal finish event.
    #[cfg(feature = "local-runner")]
    InvalidTool { name: String, raw: String },
    /// Streams a text block and ends the stream without any terminal finish event.
    #[cfg(feature = "local-runner")]
    Truncated(String),
    /// Never returns from `stream`, standing in for a hung provider connection.
    #[cfg(feature = "local-runner")]
    Hang,
    /// Streams a text block, then never yields another event or the end of the stream.
    #[cfg(feature = "local-runner")]
    Stall(String),
}

impl ScriptedReply {
    /// Text reply reported under the route's default usage.
    pub(super) fn text(text: &str) -> Self {
        ScriptedReply::Text {
            text: text.to_owned(),
            usage: None,
        }
    }

    /// Text reply reporting `usage` on its finish event.
    pub(super) fn text_with_usage(text: &str, usage: ModelUsage) -> Self {
        ScriptedReply::Text {
            text: text.to_owned(),
            usage: Some(usage),
        }
    }

    /// Assistant turn calling the tool `name` with `input`.
    #[cfg(feature = "local-runner")]
    pub(super) fn tool(name: &str, input: Value) -> Self {
        ScriptedReply::Tool {
            name: name.to_owned(),
            input,
        }
    }

    /// Streams each entry of `bodies` as its own text block.
    #[cfg(feature = "local-runner")]
    pub(super) fn blocks(bodies: &[&str]) -> Self {
        ScriptedReply::Blocks(bodies.iter().map(|body| (*body).to_owned()).collect())
    }

    /// Streams one reasoning block, then one text block.
    #[cfg(feature = "local-runner")]
    pub(super) fn reasoning(reasoning: &str, text: &str) -> Self {
        ScriptedReply::Reasoning {
            reasoning: reasoning.to_owned(),
            text: text.to_owned(),
        }
    }

    /// Streams a text block and ends without a terminal finish event.
    #[cfg(feature = "local-runner")]
    pub(super) fn truncated(body: &str) -> Self {
        ScriptedReply::Truncated(body.to_owned())
    }

    /// Streams a text block, then holds the stream open forever.
    #[cfg(feature = "local-runner")]
    pub(super) fn stall(body: &str) -> Self {
        ScriptedReply::Stall(body.to_owned())
    }

    /// Streams a malformed tool-call argument error carrying `raw`.
    #[cfg(feature = "local-runner")]
    pub(super) fn invalid_tool(name: &str, raw: String) -> Self {
        ScriptedReply::InvalidTool {
            name: name.to_owned(),
            raw,
        }
    }
}

pub(super) struct ScriptedRoute {
    identity: RouteIdentity,
    replies: Mutex<VecDeque<ScriptedReply>>,
    requests: Mutex<Vec<Arc<ModelRequest>>>,
    calls: AtomicUsize,
    on_empty: OnEmpty,
    default_usage: ModelUsage,
}

impl ScriptedRoute {
    /// Builds a route over `replies` with an explicit identity and exhaustion policy.
    /// `default_usage` is reported by finish events for replies without their own usage.
    pub(super) fn with_identity(
        identity: RouteIdentity,
        on_empty: OnEmpty,
        default_usage: ModelUsage,
        replies: Vec<ScriptedReply>,
    ) -> Arc<Self> {
        Arc::new(ScriptedRoute {
            identity,
            replies: Mutex::new(replies.into()),
            requests: Mutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
            on_empty,
            default_usage,
        })
    }

    /// Captured requests in arrival order.
    pub(super) fn requests(&self) -> Vec<Arc<ModelRequest>> {
        self.requests.lock().expect("requests lock").clone()
    }

    /// Number of stream attempts started against the route.
    pub(super) fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn next_reply(&self) -> Result<ScriptedReply, ProviderFailure> {
        let reply = self.replies.lock().expect("replies lock").pop_front();
        if let Some(reply) = reply {
            return Ok(reply);
        }
        match &self.on_empty {
            OnEmpty::DefaultText => Ok(ScriptedReply::text("default")),
            #[cfg(feature = "local-runner")]
            OnEmpty::Fail(message) => Err(ProviderFailure {
                message: (*message).to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            }),
        }
    }

    async fn stream_for(&self, reply: ScriptedReply) -> Result<ModelEventStream, ProviderFailure> {
        let (mut events, reason, usage) = match reply {
            ScriptedReply::Fail(failure) => return Err(failure),
            ScriptedReply::Text { text, usage } => {
                (text_blocks(vec![text]), FinishReason::Stop, usage)
            }
            #[cfg(feature = "local-runner")]
            ScriptedReply::Blocks(bodies) => (text_blocks(bodies), FinishReason::Stop, None),
            #[cfg(feature = "local-runner")]
            ScriptedReply::Reasoning { reasoning, text } => {
                let mut events = reasoning_blocks(&reasoning);
                events.extend(text_blocks(vec![text]));
                (events, FinishReason::Stop, None)
            }
            #[cfg(feature = "local-runner")]
            ScriptedReply::Tool { name, input } => (
                vec![ModelStreamEvent::ToolCall(ToolCallEvent {
                    id: "call_0".to_owned(),
                    name,
                    namespace: None,
                    input,
                    provider_executed: None,
                    native: None,
                })],
                FinishReason::ToolCalls,
                None,
            ),
            #[cfg(feature = "local-runner")]
            ScriptedReply::InvalidTool { name, raw } => (
                vec![ModelStreamEvent::ToolInputError(ToolInputErrorEvent {
                    id: "call_invalid".to_owned(),
                    name,
                    namespace: None,
                    raw,
                })],
                FinishReason::Stop,
                None,
            ),
            #[cfg(feature = "local-runner")]
            ScriptedReply::Truncated(body) => return Ok(event_stream(text_blocks(vec![body]))),
            #[cfg(feature = "local-runner")]
            ScriptedReply::Stall(body) => {
                let items = text_blocks(vec![body]).into_iter().map(Ok);
                return Ok(ModelEventStream::new(
                    stream::iter(items).chain(stream::pending()),
                ));
            }
            #[cfg(feature = "local-runner")]
            ScriptedReply::Hang => {
                future::pending::<()>().await;
                unreachable!("a pending connection never resolves")
            }
        };
        let usage = usage.unwrap_or_else(|| self.default_usage.clone());
        events.push(ModelStreamEvent::Finish(FinishEvent {
            finish: FinishDetails::new(reason),
            usage: Some(usage),
            message: None,
            native: None,
        }));
        Ok(event_stream(events))
    }
}

#[async_trait]
impl ModelProviderRoute for ScriptedRoute {
    fn provider_id(&self) -> &str {
        self.identity.provider_id
    }

    fn route(&self) -> &str {
        self.identity.route
    }

    fn wire_model(&self) -> &str {
        self.identity.wire_model
    }

    async fn stream(
        &self,
        request: Arc<ModelRequest>,
    ) -> Result<ModelEventStream, ProviderFailure> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().expect("requests lock").push(request);
        let reply = self.next_reply()?;
        self.stream_for(reply).await
    }
}

fn event_stream(events: Vec<ModelStreamEvent>) -> ModelEventStream {
    ModelEventStream::new(stream::iter(events.into_iter().map(Ok)))
}

fn text_blocks(bodies: Vec<String>) -> Vec<ModelStreamEvent> {
    let mut events = Vec::with_capacity(bodies.len() * 3);
    for (index, body) in bodies.into_iter().enumerate() {
        let id = format!("b{index}");
        events.push(ModelStreamEvent::TextStart(TextStartEvent {
            id: id.clone(),
            native: None,
        }));
        events.push(ModelStreamEvent::TextDelta(TextDeltaEvent {
            id: id.clone(),
            text: body,
            native: None,
        }));
        events.push(ModelStreamEvent::TextEnd(TextEndEvent {
            id,
            text: None,
            native: None,
        }));
    }
    events
}

#[cfg(feature = "local-runner")]
fn reasoning_blocks(reasoning: &str) -> Vec<ModelStreamEvent> {
    vec![
        ModelStreamEvent::ReasoningStart(ReasoningStartEvent {
            id: "r0".to_owned(),
            native: Some(json!({"signature": "sig-native-1"})),
        }),
        ModelStreamEvent::ReasoningDelta(ReasoningDeltaEvent {
            id: "r0".to_owned(),
            text: reasoning.to_owned(),
            native: None,
        }),
        ModelStreamEvent::ReasoningEnd(ReasoningEndEvent {
            id: "r0".to_owned(),
            text: None,
            native: None,
        }),
    ]
}
