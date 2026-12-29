// SPDX-License-Identifier: Apache-2.0

//! Dream token usage accumulation and serialization helpers.

use ma_harness::model::ModelUsage;
use ma_store::usage::TokenUsage;
use serde_json::{Value, json};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct DreamUsageTotals {
    pub(super) input_tokens: i64,
    pub(super) output_tokens: i64,
    pub(super) cache_read_input_tokens: i64,
    pub(super) cache_creation_input_tokens: i64,
}

impl DreamUsageTotals {
    pub(super) fn from_model_usage(usage: &ModelUsage) -> Self {
        let field = |value: Option<u64>| i64::try_from(value.unwrap_or(0)).unwrap_or(i64::MAX);
        Self {
            input_tokens: field(usage.input_tokens),
            output_tokens: field(usage.output_tokens),
            cache_read_input_tokens: field(usage.cache_read_input_tokens),
            cache_creation_input_tokens: field(usage.cache_write_input_tokens),
        }
    }

    pub(super) fn add(&mut self, other: Self) {
        self.input_tokens = self.input_tokens.saturating_add(other.input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(other.output_tokens);
        self.cache_read_input_tokens = self
            .cache_read_input_tokens
            .saturating_add(other.cache_read_input_tokens);
        self.cache_creation_input_tokens = self
            .cache_creation_input_tokens
            .saturating_add(other.cache_creation_input_tokens);
    }

    pub(super) fn total(self) -> i64 {
        self.input_tokens
            .saturating_add(self.output_tokens)
            .saturating_add(self.cache_read_input_tokens)
            .saturating_add(self.cache_creation_input_tokens)
    }

    pub(super) fn to_dream_json(self) -> Value {
        let clamp = |value: i64| i32::try_from(value.max(0)).unwrap_or(i32::MAX);
        json!({
            "input_tokens": clamp(self.input_tokens),
            "output_tokens": clamp(self.output_tokens),
            "cache_read_input_tokens": clamp(self.cache_read_input_tokens),
            "cache_creation_input_tokens": clamp(self.cache_creation_input_tokens),
        })
    }

    pub(super) fn to_token_usage(self) -> TokenUsage {
        TokenUsage {
            input_tokens: self.input_tokens.max(0),
            output_tokens: self.output_tokens.max(0),
            cache_read_input_tokens: self.cache_read_input_tokens.max(0),
            cache_creation_input_tokens: self.cache_creation_input_tokens.max(0),
        }
    }
}
