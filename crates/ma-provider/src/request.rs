// SPDX-License-Identifier: Apache-2.0

//! Anti-corruption request construction from provider-neutral harness requests.

use ma_harness::provider::{CacheBreakpoints, ModelRequest};
use opencode_ai::error::{AiError, AiErrorReason};
use opencode_ai::schema::messages::SystemPart;
use opencode_ai::schema::request::Request;
use opencode_ai::{CacheHint, CachePolicy, Model};

use crate::convert::{to_oc_messages_with_cache, to_oc_tools_with_cache};

/// Builds one SDK request, mapping provider-neutral cache breakpoints to `CacheHint`s.
pub(crate) fn build_provider_request(
    model: &Model,
    request: &ModelRequest,
    cache_enabled: bool,
) -> Request {
    let breakpoints = if cache_enabled {
        request.cache
    } else {
        CacheBreakpoints::default()
    };
    let messages = to_oc_messages_with_cache(request.messages.clone(), breakpoints.message_index);
    let tools = to_oc_tools_with_cache(request.tools.clone(), breakpoints.tools);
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
    provider_request
}

/// Returns whether the request carries at least one explicit cache breakpoint.
pub(crate) fn has_cache_breakpoints(cache: &CacheBreakpoints) -> bool {
    cache.system || cache.tools || cache.message_index.is_some()
}

/// Recognizes a gateway rejection that names `cache_control`, allowing one downgraded retry.
pub(crate) fn is_cache_control_rejection(error: &AiError) -> bool {
    matches!(error.reason(), AiErrorReason::InvalidRequest { .. })
        && error
            .message()
            .to_ascii_lowercase()
            .contains("cache_control")
}
