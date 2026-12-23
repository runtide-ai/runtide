// SPDX-License-Identifier: Apache-2.0

//! Standard `session/prompt` response parsing, including optional token usage.

use agent_client_protocol_schema::v1::{PromptResponse, StopReason};
use serde_json::Value;

use crate::model::{FinishDetails, FinishReason, ModelUsage};

use super::protocol_error;
use crate::acp::protocol::AcpProtocolError;

/// Parsed `session/prompt` response with normalized finish details and optional token usage.
#[derive(Debug, Clone, PartialEq)]
pub struct AcpPromptResult {
    /// Normalized finish details.
    pub finish: FinishDetails,
    /// Token usage reported in the prompt response's optional `usage` extension.
    pub usage: Option<ModelUsage>,
}

impl AcpPromptResult {
    /// Builds a prompt result with no reported usage.
    #[must_use]
    pub fn finish_only(finish: FinishDetails) -> Self {
        Self {
            finish,
            usage: None,
        }
    }
}

/// Parses a standard `session/prompt` result, mapping all stop reasons (including unknown future
/// values) without failing the session and preserving an optional `usage` extension.
pub fn parse_prompt_response(result: &Value) -> Result<AcpPromptResult, AcpProtocolError> {
    let finish = if let Ok(response) = serde_json::from_value::<PromptResponse>(result.clone()) {
        finish_for_stop_reason(response.stop_reason)
    } else {
        let raw = result
            .get("stopReason")
            .and_then(Value::as_str)
            .ok_or_else(|| protocol_error("invalid ACP prompt response: missing stopReason"))?;
        if matches!(
            raw,
            "end_turn" | "max_tokens" | "max_turn_requests" | "refusal" | "cancelled"
        ) {
            return Err(protocol_error(format!(
                "invalid ACP prompt response stopReason {raw:?}"
            )));
        }
        FinishDetails {
            reason: FinishReason::Other(raw.to_owned()),
            raw: Some(raw.to_owned()),
        }
    };
    Ok(AcpPromptResult {
        finish,
        usage: parse_prompt_usage(result),
    })
}

fn parse_prompt_usage(result: &Value) -> Option<ModelUsage> {
    let usage = result.get("usage")?.as_object()?;
    let read = |camel: &str, snake: &str| {
        usage
            .get(camel)
            .or_else(|| usage.get(snake))
            .and_then(Value::as_u64)
    };
    let cache_read_input_tokens = read("cachedReadTokens", "cached_read_tokens")
        .or_else(|| read("cacheReadTokens", "cache_read_input_tokens"));
    let cache_write_input_tokens = read("cachedWriteTokens", "cached_write_tokens")
        .or_else(|| read("cacheWriteTokens", "cache_write_input_tokens"));
    // ACP reports `inputTokens` inclusive of cached read/write tokens.
    let parsed = ModelUsage::from_inclusive_input(
        read("inputTokens", "input_tokens"),
        None,
        read("outputTokens", "output_tokens"),
        cache_read_input_tokens,
        cache_write_input_tokens,
    );
    if parsed.input_tokens.is_none()
        && parsed.output_tokens.is_none()
        && parsed.cache_read_input_tokens.is_none()
        && parsed.cache_write_input_tokens.is_none()
    {
        None
    } else {
        Some(parsed)
    }
}

fn finish_for_stop_reason(reason: StopReason) -> FinishDetails {
    match reason {
        StopReason::EndTurn => FinishDetails {
            reason: FinishReason::Stop,
            raw: Some("end_turn".to_owned()),
        },
        StopReason::MaxTokens => FinishDetails {
            reason: FinishReason::Length,
            raw: Some("max_tokens".to_owned()),
        },
        StopReason::MaxTurnRequests => FinishDetails {
            reason: FinishReason::Other("max_turn_requests".to_owned()),
            raw: Some("max_turn_requests".to_owned()),
        },
        StopReason::Refusal => FinishDetails {
            reason: FinishReason::Other("refusal".to_owned()),
            raw: Some("refusal".to_owned()),
        },
        StopReason::Cancelled => FinishDetails {
            reason: FinishReason::Other("cancelled".to_owned()),
            raw: Some("cancelled".to_owned()),
        },
        _ => FinishDetails {
            reason: FinishReason::Other("unknown".to_owned()),
            raw: None,
        },
    }
}
