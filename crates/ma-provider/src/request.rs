// SPDX-License-Identifier: Apache-2.0

//! Anti-corruption request construction from provider-neutral harness requests.

use ma_harness::provider::{CacheBreakpoints, ModelRequest};
use opencode_ai::error::{AiError, AiErrorReason};
use opencode_ai::providers::anthropic::AnthropicOptions;
use opencode_ai::schema::messages::SystemPart;
use opencode_ai::schema::request::Request;
use opencode_ai::{AnthropicSpeed, CacheHint, CachePolicy, Model, ReasoningEffort};
use serde_json::Value;

use crate::convert::{to_oc_messages_for_model, to_oc_tools_with_cache};

/// Validated agent `model` options forwarded to Anthropic Messages calls.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ModelOptions {
    effort: Option<ReasoningEffort>,
    speed: Option<AnthropicSpeed>,
}

impl ModelOptions {
    fn is_empty(&self) -> bool {
        self.effort.is_none() && self.speed.is_none()
    }

    fn apply(&self, request: Request) -> Request {
        if self.is_empty() {
            return request;
        }
        let mut options = AnthropicOptions::new();
        if let Some(effort) = &self.effort {
            options = options.effort(effort.clone());
        }
        if let Some(speed) = &self.speed {
            options = options.speed(speed.clone());
        }
        request.provider_options(options)
    }
}

/// Parses normalized agent `model` options (`effort`, `speed`) into typed SDK values.
///
/// Absent or null fields stay unset so the default request shape is unchanged. Malformed stored
/// values fail explicitly instead of being silently dropped.
pub(crate) fn parse_model_options(model: &Value) -> Result<ModelOptions, String> {
    let Some(object) = model.as_object() else {
        return Ok(ModelOptions::default());
    };
    let effort = parse_effort(object.get("effort"))?;
    let speed = parse_speed(object.get("speed"))?;
    Ok(ModelOptions { effort, speed })
}

fn parse_effort(value: Option<&Value>) -> Result<Option<ReasoningEffort>, String> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(level)) => parse_effort_level(level).map(Some),
        Some(Value::Object(object)) => {
            if object.keys().any(|key| key != "type") {
                return Err("model.effort must be a level string or an object with type".to_owned());
            }
            let level = object
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or_default();
            parse_effort_level(level).map(Some)
        }
        Some(_) => Err("model.effort must be a level string or an object with type".to_owned()),
    }
}

fn parse_effort_level(level: &str) -> Result<ReasoningEffort, String> {
    match level {
        "low" => Ok(ReasoningEffort::Low),
        "medium" => Ok(ReasoningEffort::Medium),
        "high" => Ok(ReasoningEffort::High),
        "xhigh" => Ok(ReasoningEffort::XHigh),
        "max" => Ok(ReasoningEffort::Max),
        _ => Err("model.effort must be one of low, medium, high, xhigh, max".to_owned()),
    }
}

fn parse_speed(value: Option<&Value>) -> Result<Option<AnthropicSpeed>, String> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(speed)) => match speed.as_str() {
            "standard" => Ok(Some(AnthropicSpeed::Standard)),
            "fast" => Ok(Some(AnthropicSpeed::Fast)),
            _ => Err("model.speed must be standard or fast".to_owned()),
        },
        Some(_) => Err("model.speed must be standard or fast".to_owned()),
    }
}

/// Builds one SDK request, mapping provider-neutral cache breakpoints to `CacheHint`s.
pub(crate) fn build_provider_request(
    model: &Model,
    request: &ModelRequest,
    cache_enabled: bool,
    options: &ModelOptions,
) -> Request {
    let breakpoints = if cache_enabled {
        request.cache
    } else {
        CacheBreakpoints::default()
    };
    let messages =
        to_oc_messages_for_model(request.messages.clone(), breakpoints.message_index, model);
    let tools = to_oc_tools_with_cache(request.tools.clone(), breakpoints);
    let mut provider_request = Request::messages(model.clone(), messages).tools(tools);
    // The harness owns breakpoint placement (including the disabled/degraded case), so
    // suppress the SDK's automatic cache-policy injection.
    provider_request.cache = Some(CachePolicy::None);
    if !request.system.is_empty() {
        let mut system = SystemPart::new(request.system.clone());
        if breakpoints.system {
            system = system.cache(CacheHint::ephemeral());
        }
        provider_request.system = vec![system];
    }
    if let Some(max_tokens) = request.max_tokens {
        provider_request = provider_request.max_tokens(max_tokens);
    }
    if let Some(session_id) = &request.session_id {
        provider_request = provider_request.affinity(session_id.clone());
    }
    options.apply(provider_request)
}

/// Returns whether the request carries at least one explicit cache breakpoint.
pub(crate) fn has_cache_breakpoints(cache: &CacheBreakpoints) -> bool {
    cache.system
        || cache.tools
        || cache.stable_tool_index.is_some()
        || cache.message_index.is_some()
}

/// Recognizes a gateway rejection that names `cache_control`, allowing one downgraded retry.
pub(crate) fn is_cache_control_rejection(error: &AiError) -> bool {
    matches!(error.reason(), AiErrorReason::InvalidRequest { .. })
        && error
            .message()
            .to_ascii_lowercase()
            .contains("cache_control")
}
