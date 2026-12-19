// SPDX-License-Identifier: Apache-2.0

//! Provider-neutral model request, message, tool, usage, and streaming types.
//!
//! These types form the anti-corruption boundary between `ma-harness`/`ma-server`
//! and concrete provider SDKs inside `ma-provider` (ADR 0035).

use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::{Stream, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::provider::ProviderFailure;

/// Plain text content part.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TextPart {
    /// Text payload.
    pub text: String,
    /// Optional cache control metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<Value>,
    /// Optional provider-native metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native: Option<Value>,
}

impl TextPart {
    /// Creates a new text part.
    #[must_use]
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            cache: None,
            native: None,
        }
    }
}

/// Model reasoning/thinking content part retained for same-route replay.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReasoningPart {
    /// Reasoning text (may be empty for redacted/encrypted blocks).
    #[serde(default)]
    pub text: String,
    /// Optional provider-encrypted reasoning payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encrypted: Option<String>,
    /// Optional cache control metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<Value>,
    /// Opaque provider-native metadata (for example Anthropic signature blocks).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native: Option<Value>,
}

impl ReasoningPart {
    /// Creates a new reasoning part with only visible text.
    #[must_use]
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            encrypted: None,
            cache: None,
            native: None,
        }
    }
}

/// Model tool invocation content part.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolCallPart {
    /// Provider or canonical call identifier.
    pub id: String,
    /// Tool name.
    pub name: String,
    /// Optional provider tool namespace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    /// Parsed JSON tool arguments.
    #[serde(default)]
    pub input: Value,
    /// Whether the provider executed this call server-side.
    #[serde(
        rename = "providerExecuted",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub provider_executed: Option<bool>,
    /// Optional cache control metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<Value>,
    /// Optional provider-native metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native: Option<Value>,
}

impl ToolCallPart {
    /// Creates a new client-executed tool call part.
    #[must_use]
    pub fn new(id: impl Into<String>, name: impl Into<String>, input: Value) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            namespace: None,
            input,
            provider_executed: None,
            cache: None,
            native: None,
        }
    }
}

/// Content part of a user message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum UserContentPart {
    /// Plain text block.
    Text(TextPart),
}

/// Content part of an assistant message.
///
/// The internally tagged JSON shape (`type: "text" | "reasoning" | "tool-call"`)
/// stays compatible with rows previously persisted in `harness_model_attempts.provider_state`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum AssistantContentPart {
    /// Visible assistant text.
    Text(TextPart),
    /// Reasoning/thinking block.
    Reasoning(ReasoningPart),
    /// Tool invocation block.
    ToolCall(ToolCallPart),
    /// Forward-compatible fallback for unrecognized persisted provider blocks.
    #[serde(other)]
    Other,
}

/// System message in the conversation history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SystemMessage {
    /// System text content.
    pub content: String,
}

/// User message in the conversation history.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UserMessage {
    /// Ordered user content parts.
    #[serde(default)]
    pub content: Vec<UserContentPart>,
}

/// Assistant message in the conversation history or persisted replay state.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AssistantMessage {
    /// Ordered assistant content parts.
    #[serde(default)]
    pub content: Vec<AssistantContentPart>,
    /// Optional provider-native metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native: Option<Value>,
}

impl AssistantMessage {
    /// Creates an assistant message from content parts.
    #[must_use]
    pub fn new(content: Vec<AssistantContentPart>) -> Self {
        Self {
            content,
            native: None,
        }
    }

    /// Concatenates all visible text parts.
    #[must_use]
    pub fn text(&self) -> String {
        let mut combined = String::new();
        for part in &self.content {
            if let AssistantContentPart::Text(text) = part {
                combined.push_str(&text.text);
            }
        }
        combined
    }
}

/// Value carried by a tool result sent back to the model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToolResultValue {
    /// Successful text tool output.
    Text {
        /// Output text.
        text: String,
    },
    /// Error text tool output.
    Error {
        /// Error message text.
        text: String,
    },
}

impl ToolResultValue {
    /// Creates a successful text tool result value.
    #[must_use]
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text { text: text.into() }
    }

    /// Creates an error tool result value.
    #[must_use]
    pub fn error(text: impl Into<String>) -> Self {
        Self::Error { text: text.into() }
    }
}

/// Single tool result paired with an earlier [`ToolCallPart`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolResultPart {
    /// Matching tool call identifier.
    pub id: String,
    /// Tool name.
    pub name: String,
    /// Tool output or error payload.
    pub value: ToolResultValue,
}

impl ToolResultPart {
    /// Creates a new tool result part.
    #[must_use]
    pub fn new(id: impl Into<String>, name: impl Into<String>, value: ToolResultValue) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            value,
        }
    }
}

/// Message carrying one or more tool results.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolMessage {
    /// Tool results corresponding to the preceding assistant tool calls.
    #[serde(default)]
    pub content: Vec<ToolResultPart>,
}

/// Provider-neutral conversation message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "snake_case")]
pub enum Message {
    /// System instruction turn.
    System(SystemMessage),
    /// User input turn.
    User(UserMessage),
    /// Assistant output turn.
    Assistant(AssistantMessage),
    /// Tool result turn.
    Tool(ToolMessage),
}

impl Message {
    /// Creates a system message.
    #[must_use]
    pub fn system(content: impl Into<String>) -> Self {
        Self::System(SystemMessage {
            content: content.into(),
        })
    }

    /// Creates a user message from a single text string.
    #[must_use]
    pub fn user(text: impl Into<String>) -> Self {
        Self::User(UserMessage {
            content: vec![UserContentPart::Text(TextPart::new(text))],
        })
    }

    /// Creates a user message from pre-built content parts.
    #[must_use]
    pub fn user_parts(content: Vec<UserContentPart>) -> Self {
        Self::User(UserMessage { content })
    }
}

/// Function/tool declaration exposed to the model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolDefinition {
    /// Tool name as invoked by the model.
    pub name: String,
    /// Tool description.
    pub description: String,
    /// JSON Schema for the tool input object.
    pub input_schema: Value,
}

impl ToolDefinition {
    /// Creates a new tool definition.
    #[must_use]
    pub fn new(
        name: impl Into<String>,
        description: impl Into<String>,
        input_schema: Value,
    ) -> Self {
        Self {
            name: name.into(),
            description: description.into(),
            input_schema,
        }
    }
}

/// Tool catalog entry sent to a provider.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ToolEntry {
    /// Function/tool schema definition.
    Tool(Box<ToolDefinition>),
}

impl ToolEntry {
    /// Returns the tool name.
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Tool(definition) => &definition.name,
        }
    }
}

/// Token usage reported for a model call.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelUsage {
    /// Prompt input tokens.
    pub input_tokens: Option<u64>,
    /// Generated output tokens.
    pub output_tokens: Option<u64>,
    /// Tokens served from prompt cache.
    pub cache_read_input_tokens: Option<u64>,
    /// Tokens written into prompt cache.
    pub cache_write_input_tokens: Option<u64>,
}

/// Normalized reason why a model generation stopped.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinishReason {
    /// Normal end of turn.
    Stop,
    /// Token limit reached.
    Length,
    /// Model requested one or more tool calls.
    ToolCalls,
    /// Blocked by content/safety filter.
    ContentFilter,
    /// Terminated with a model error.
    Error,
    /// Any other provider-reported reason.
    Other(String),
}

/// Terminal stop details for a model call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FinishDetails {
    /// Normalized stop reason.
    pub reason: FinishReason,
    /// Optional raw provider stop reason string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw: Option<String>,
}

impl FinishDetails {
    /// Creates finish details from a normalized reason.
    #[must_use]
    pub fn new(reason: FinishReason) -> Self {
        Self { reason, raw: None }
    }
}

/// Start of a streamed text block.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TextStartEvent {
    /// Block identifier.
    pub id: String,
    /// Optional provider-native metadata.
    pub native: Option<Value>,
}

/// Incremental text delta.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TextDeltaEvent {
    /// Block identifier.
    pub id: String,
    /// Appended text chunk.
    pub text: String,
    /// Optional provider-native metadata.
    pub native: Option<Value>,
}

/// End of a streamed text block.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TextEndEvent {
    /// Block identifier.
    pub id: String,
    /// Optional final text override.
    pub text: Option<String>,
    /// Optional provider-native metadata.
    pub native: Option<Value>,
}

/// Start of a streamed reasoning/thinking block.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReasoningStartEvent {
    /// Block identifier.
    pub id: String,
    /// Optional provider-native metadata.
    pub native: Option<Value>,
}

/// Incremental reasoning/thinking delta.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReasoningDeltaEvent {
    /// Block identifier.
    pub id: String,
    /// Appended reasoning text chunk.
    pub text: String,
    /// Optional provider-native metadata.
    pub native: Option<Value>,
}

/// End of a streamed reasoning/thinking block.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReasoningEndEvent {
    /// Block identifier.
    pub id: String,
    /// Optional final text override.
    pub text: Option<String>,
    /// Optional provider-native metadata.
    pub native: Option<Value>,
}

/// Complete tool call emitted by the model stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolCallEvent {
    /// Call identifier.
    pub id: String,
    /// Tool name.
    pub name: String,
    /// Optional provider namespace.
    pub namespace: Option<String>,
    /// Parsed JSON arguments.
    pub input: Value,
    /// Whether the provider executed this call server-side.
    pub provider_executed: Option<bool>,
    /// Optional provider-native metadata.
    pub native: Option<Value>,
}

/// Malformed tool arguments emitted by the model stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolInputErrorEvent {
    /// Call identifier.
    pub id: String,
    /// Tool name.
    pub name: String,
    /// Optional provider namespace.
    pub namespace: Option<String>,
    /// Raw non-JSON argument string.
    pub raw: String,
}

/// Per-step usage update.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepFinishEvent {
    /// Usage snapshot, if present.
    pub usage: Option<ModelUsage>,
}

/// Terminal finish event for a model stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FinishEvent {
    /// Terminal stop details.
    pub finish: FinishDetails,
    /// Final reported usage, if any.
    pub usage: Option<ModelUsage>,
    /// Optional assembled assistant message.
    pub message: Option<AssistantMessage>,
    /// Optional provider-native metadata.
    pub native: Option<Value>,
}

/// Provider-neutral streaming event yielded by [`ModelEventStream`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ModelStreamEvent {
    /// Start of a text block.
    TextStart(TextStartEvent),
    /// Text block delta.
    TextDelta(TextDeltaEvent),
    /// End of a text block.
    TextEnd(TextEndEvent),
    /// Start of a reasoning/thinking block.
    ReasoningStart(ReasoningStartEvent),
    /// Reasoning/thinking block delta.
    ReasoningDelta(ReasoningDeltaEvent),
    /// End of a reasoning/thinking block.
    ReasoningEnd(ReasoningEndEvent),
    /// Completed tool call.
    ToolCall(ToolCallEvent),
    /// Invalid tool call JSON arguments.
    ToolInputError(ToolInputErrorEvent),
    /// Intermediate step usage.
    StepFinish(StepFinishEvent),
    /// Terminal stream completion event.
    Finish(FinishEvent),
    /// Ignored provider-specific stream event.
    Other,
}

/// Assembled result produced by [`ModelEventStream::collect_response`].
#[derive(Debug, Clone, PartialEq)]
pub struct CollectedModelResponse {
    /// Assembled assistant message.
    pub message: AssistantMessage,
    /// Reported usage, if any.
    pub usage: Option<ModelUsage>,
    /// Terminal finish details.
    pub finish: FinishDetails,
}

/// Boxed stream of provider-neutral [`ModelStreamEvent`]s and classified [`ProviderFailure`]s.
pub struct ModelEventStream {
    inner: Pin<Box<dyn Stream<Item = Result<ModelStreamEvent, ProviderFailure>> + Send>>,
}

impl fmt::Debug for ModelEventStream {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ModelEventStream")
            .finish_non_exhaustive()
    }
}

impl ModelEventStream {
    /// Wraps any `Send` stream of model events.
    pub fn new<S>(stream: S) -> Self
    where
        S: Stream<Item = Result<ModelStreamEvent, ProviderFailure>> + Send + 'static,
    {
        Self {
            inner: Box::pin(stream),
        }
    }

    /// Returns the next event or classified provider error from the stream.
    pub async fn next(&mut self) -> Option<Result<ModelStreamEvent, ProviderFailure>> {
        self.inner.next().await
    }

    /// Drains the stream and assembles a complete [`CollectedModelResponse`].
    pub async fn collect_response(mut self) -> Result<CollectedModelResponse, ProviderFailure> {
        let mut content: Vec<AssistantContentPart> = Vec::new();
        let mut text_slots: HashMap<String, usize> = HashMap::new();
        let mut reasoning_slots: HashMap<String, usize> = HashMap::new();
        let mut usage: Option<ModelUsage> = None;
        let mut finish: Option<FinishDetails> = None;

        while let Some(item) = self.next().await {
            match item? {
                ModelStreamEvent::TextStart(ev) => {
                    let index = content.len();
                    content.push(AssistantContentPart::Text(TextPart::new("")));
                    text_slots.insert(ev.id, index);
                }
                ModelStreamEvent::TextDelta(ev) => {
                    let index = *text_slots.entry(ev.id).or_insert_with(|| {
                        let index = content.len();
                        content.push(AssistantContentPart::Text(TextPart::new("")));
                        index
                    });
                    if let Some(AssistantContentPart::Text(text)) = content.get_mut(index) {
                        text.text.push_str(&ev.text);
                    }
                }
                ModelStreamEvent::TextEnd(ev) => {
                    if let Some(full) = ev.text
                        && let Some(&index) = text_slots.get(&ev.id)
                        && let Some(AssistantContentPart::Text(text)) = content.get_mut(index)
                    {
                        text.text = full;
                    }
                }
                ModelStreamEvent::ReasoningStart(ev) => {
                    let index = content.len();
                    let mut reasoning = ReasoningPart::new("");
                    reasoning.native = ev.native;
                    content.push(AssistantContentPart::Reasoning(reasoning));
                    reasoning_slots.insert(ev.id, index);
                }
                ModelStreamEvent::ReasoningDelta(ev) => {
                    let index = *reasoning_slots.entry(ev.id).or_insert_with(|| {
                        let index = content.len();
                        content.push(AssistantContentPart::Reasoning(ReasoningPart::new("")));
                        index
                    });
                    if let Some(AssistantContentPart::Reasoning(reasoning)) = content.get_mut(index)
                    {
                        reasoning.text.push_str(&ev.text);
                        if ev.native.is_some() {
                            reasoning.native = ev.native;
                        }
                    }
                }
                ModelStreamEvent::ReasoningEnd(ev) => {
                    if let Some(&index) = reasoning_slots.get(&ev.id)
                        && let Some(AssistantContentPart::Reasoning(reasoning)) =
                            content.get_mut(index)
                    {
                        if let Some(full) = ev.text {
                            reasoning.text = full;
                        }
                        if ev.native.is_some() {
                            reasoning.native = ev.native;
                        }
                    }
                }
                ModelStreamEvent::ToolCall(ev) => {
                    content.push(AssistantContentPart::ToolCall(ToolCallPart {
                        id: ev.id,
                        name: ev.name,
                        namespace: ev.namespace,
                        input: ev.input,
                        provider_executed: ev.provider_executed,
                        cache: None,
                        native: ev.native,
                    }));
                }
                ModelStreamEvent::ToolInputError(ev) => {
                    content.push(AssistantContentPart::ToolCall(ToolCallPart {
                        id: ev.id,
                        name: ev.name,
                        namespace: ev.namespace,
                        input: json!({}),
                        provider_executed: None,
                        cache: None,
                        native: None,
                    }));
                }
                ModelStreamEvent::StepFinish(ev) => {
                    if ev.usage.is_some() {
                        usage = ev.usage;
                    }
                }
                ModelStreamEvent::Finish(ev) => {
                    if ev.usage.is_some() {
                        usage = ev.usage;
                    }
                    finish = Some(ev.finish);
                }
                ModelStreamEvent::Other => {}
            }
        }

        let Some(finish) = finish else {
            return Err(ProviderFailure {
                message: "stream ended without terminal finish event".to_owned(),
                retryable: true,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            });
        };

        Ok(CollectedModelResponse {
            message: AssistantMessage::new(content),
            usage,
            finish,
        })
    }
}

impl Stream for ModelEventStream {
    type Item = Result<ModelStreamEvent, ProviderFailure>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}
