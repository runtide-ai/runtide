// SPDX-License-Identifier: Apache-2.0

//! Token accounting for one model attempt, parsed from usage JSON payloads.

use serde_json::Value;

/// Token counts for one model attempt.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TokenUsage {
    /// Non-cached input tokens.
    pub input_tokens: i64,
    /// Generated output tokens.
    pub output_tokens: i64,
    /// Tokens read from the provider cache.
    pub cache_read_input_tokens: i64,
    /// Tokens written to the provider cache.
    pub cache_creation_input_tokens: i64,
}

impl TokenUsage {
    /// Parses token usage from an attempt or session usage JSON object.
    #[must_use]
    pub fn from_json(value: &Value) -> Self {
        let field = |name: &str| value.get(name).and_then(Value::as_i64).unwrap_or(0).max(0);
        let flat_cache_creation = value
            .get("cache_creation_input_tokens")
            .and_then(Value::as_i64);
        let cache_creation_input_tokens = match flat_cache_creation {
            Some(tokens) => tokens.max(0),
            None => {
                let nested = value.get("cache_creation");
                let sum = |name: &str| {
                    nested
                        .and_then(|object| object.get(name))
                        .and_then(Value::as_i64)
                        .unwrap_or(0)
                        .max(0)
                };
                sum("ephemeral_5m_input_tokens").saturating_add(sum("ephemeral_1h_input_tokens"))
            }
        };
        Self {
            input_tokens: field("input_tokens"),
            output_tokens: field("output_tokens"),
            cache_read_input_tokens: field("cache_read_input_tokens"),
            cache_creation_input_tokens,
        }
    }

    /// Returns the total tokens counted against a monthly budget.
    #[must_use]
    pub fn total(&self) -> i64 {
        self.input_tokens
            .saturating_add(self.output_tokens)
            .saturating_add(self.cache_read_input_tokens)
            .saturating_add(self.cache_creation_input_tokens)
    }
}
