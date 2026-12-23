// SPDX-License-Identifier: Apache-2.0

//! Thinking-content extension configuration parsing (ADR 0059).

use super::env::{optional, parse_bool, parse_usize};
use super::*;

pub(super) fn parse<F>(lookup: &F) -> Result<(bool, usize), ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let enabled = match optional(lookup, ENV_THINKING_CONTENT_ENABLED) {
        None => false,
        Some(value) => parse_bool(ENV_THINKING_CONTENT_ENABLED, &value)?,
    };
    let max_bytes = match optional(lookup, ENV_THINKING_CONTENT_MAX_BYTES) {
        None => DEFAULT_THINKING_CONTENT_MAX_BYTES,
        Some(value) => {
            let parsed = parse_usize(ENV_THINKING_CONTENT_MAX_BYTES, &value)?;
            if !(MIN_THINKING_CONTENT_MAX_BYTES..=MAX_THINKING_CONTENT_MAX_BYTES).contains(&parsed)
            {
                return Err(ConfigError::Invalid {
                    name: ENV_THINKING_CONTENT_MAX_BYTES,
                    reason: format!(
                        "must be between {MIN_THINKING_CONTENT_MAX_BYTES} and {MAX_THINKING_CONTENT_MAX_BYTES}"
                    ),
                });
            }
            parsed
        }
    };
    Ok((enabled, max_bytes))
}
