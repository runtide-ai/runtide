// SPDX-License-Identifier: Apache-2.0

//! Provider port and model stream output extraction.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use thiserror::Error;

use crate::model::{
    AssistantContentPart, AssistantMessage, FinishDetails, Message, ModelEventStream, ModelUsage,
    ToolEntry,
};

/// Provider-neutral prompt caching breakpoints for one model request.
///
/// The harness marks at most four breakpoints: the static system block, the last tool of
/// the stable base segment (when an active deferred MCP segment follows it), the final tool
/// declaration, and the last stable content block of `messages[message_index]`. Provider
/// adapters map these hints to their wire cache markers and enforce their own provider limit
/// (Anthropic allows at most four breakpoints).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CacheBreakpoints {
    /// Cache the static system prompt block when non-empty.
    pub system: bool,
    /// Cache the end of the tool catalog (the last tool definition) when non-empty.
    pub tools: bool,
    /// 0-based index of the last stable-base tool when an active deferred MCP segment
    /// follows it and the stable base is non-empty; `None` for a contiguous eager catalog.
    pub stable_tool_index: Option<usize>,
    /// Index into `messages` whose last stable cacheable content block is marked.
    pub message_index: Option<usize>,
}

/// A single model step request assembled from canonical session events.
#[derive(Debug, Clone)]
pub struct ModelRequest {
    /// System prompt.
    pub system: String,
    /// Ordered canonical conversation messages.
    pub messages: Vec<Message>,
    /// Tool declarations available to the model.
    pub tools: Vec<ToolEntry>,
    /// Optional output token cap.
    pub max_tokens: Option<u64>,
    /// Optional session affinity key for prompt caching.
    pub session_id: Option<String>,
    /// Provider-neutral prompt cache breakpoint hints.
    pub cache: CacheBreakpoints,
}

/// Pre-stream provider failure classified by the adapter.
#[derive(Debug, Clone, Error)]
#[error("{message}")]
pub struct ProviderFailure {
    /// Human-readable message (safe for diagnostics; never contains credentials).
    pub message: String,
    /// Whether retrying the call may succeed.
    pub retryable: bool,
    /// Server-provided retry hint.
    pub retry_after: Option<Duration>,
    /// Stable provider error type for `session.error`.
    pub error_type: String,
    /// Whether this is a context-window overflow.
    pub context_overflow: bool,
}

/// Provider port for one model call.
#[async_trait]
pub trait ModelProviderRoute: Send + Sync {
    /// Provider id (for example `anthropic`).
    fn provider_id(&self) -> &str;
    /// Serving route identity.
    fn route(&self) -> &str;
    /// Wire model id.
    fn wire_model(&self) -> &str;
    /// Resolved model context window in tokens, when the provider exposes limits.
    fn context_window(&self) -> Option<u64> {
        None
    }
    /// Starts a streaming request; returned stream produces provider-neutral events.
    async fn stream(&self, request: Arc<ModelRequest>)
    -> Result<ModelEventStream, ProviderFailure>;
}

/// Resolves an agent snapshot model value to a provider route.
pub trait ModelRouteResolver: Send + Sync {
    /// Resolves `model` to a route or a classified provider/configuration failure.
    fn resolve(&self, model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure>;
}

/// One tool call extracted from a completed assistant message.
#[derive(Debug, Clone)]
pub struct ToolCallOutput {
    /// Provider-assigned raw call id.
    pub raw_id: String,
    /// Tool name.
    pub name: String,
    /// Parsed JSON input (empty object when invalid).
    pub input: Value,
}

/// A completed model call extracted from the provider stream.
#[derive(Debug, Clone)]
pub struct ModelOutput {
    /// Visible text blocks in message order.
    pub texts: Vec<String>,
    /// Whether the response contained reasoning/thinking.
    pub has_reasoning: bool,
    /// Client tool calls in message order.
    pub tool_calls: Vec<ToolCallOutput>,
    /// Provider-native assistant message, retained internally for replay metadata.
    pub provider_message: AssistantMessage,
    /// Reported usage.
    pub usage: Option<ModelUsage>,
    /// Finish details.
    pub finish: FinishDetails,
}

/// Extracts canonical model output from the assembled provider message.
#[must_use]
pub fn extract_model_output(
    message: AssistantMessage,
    usage: Option<ModelUsage>,
    finish: FinishDetails,
) -> ModelOutput {
    let mut texts = Vec::new();
    let mut tool_calls = Vec::new();
    let mut has_reasoning = false;
    for part in &message.content {
        match part {
            AssistantContentPart::Text(text) => {
                if !text.text.is_empty() {
                    texts.push(text.text.clone());
                }
            }
            AssistantContentPart::Reasoning(_) => {
                has_reasoning = true;
            }
            AssistantContentPart::ToolCall(call) => {
                if call.provider_executed == Some(true) {
                    continue;
                }
                tool_calls.push(ToolCallOutput {
                    raw_id: call.id.clone(),
                    name: call.name.clone(),
                    input: call.input.clone(),
                });
            }
            _ => {}
        }
    }
    ModelOutput {
        texts,
        has_reasoning,
        tool_calls,
        provider_message: message,
        usage,
        finish,
    }
}
