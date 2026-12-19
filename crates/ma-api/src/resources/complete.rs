// SPDX-License-Identifier: Apache-2.0

//! Legacy text completion request and response wire types.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::ApiError;

use super::common::invalid;

/// Maximum length of `metadata.user_id`.
pub const MAX_COMPLETE_USER_ID_CHARS: usize = 512;

/// Optional metadata object for legacy completions.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompleteMetadata {
    /// External user identifier.
    #[serde(default)]
    pub user_id: Option<String>,
}

/// Legacy Text Completions request body.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompleteRequest {
    /// Model identifier.
    pub model: String,
    /// Prompt using `\n\nHuman:` / `\n\nAssistant:` framing.
    pub prompt: String,
    /// Maximum number of tokens to generate.
    pub max_tokens_to_sample: i64,
    /// Sequences that stop generation.
    #[serde(default)]
    pub stop_sequences: Option<Vec<String>>,
    /// Sampling temperature in `0.0..=1.0`.
    #[serde(default)]
    pub temperature: Option<f64>,
    /// Nucleus sampling probability in `0.0..=1.0`.
    #[serde(default)]
    pub top_p: Option<f64>,
    /// Top-K sampling cutoff.
    #[serde(default)]
    pub top_k: Option<i64>,
    /// Optional metadata.
    #[serde(default)]
    pub metadata: Option<CompleteMetadata>,
    /// Streaming flag; streaming responses are not supported.
    #[serde(default)]
    pub stream: Option<bool>,
}

impl CompleteRequest {
    /// Validates the request against the pinned CompletionRequest schema.
    pub fn validate(&self) -> Result<(), ApiError> {
        if self.model.trim().is_empty() {
            return Err(invalid("model must not be empty"));
        }
        if self.prompt.is_empty() {
            return Err(invalid("prompt must contain at least one character"));
        }
        if self.max_tokens_to_sample < 1 {
            return Err(invalid("max_tokens_to_sample must be at least 1"));
        }
        if let Some(temperature) = self.temperature
            && (!temperature.is_finite() || !(0.0..=1.0).contains(&temperature))
        {
            return Err(invalid("temperature must be between 0.0 and 1.0"));
        }
        if let Some(top_p) = self.top_p
            && (!top_p.is_finite() || !(0.0..=1.0).contains(&top_p))
        {
            return Err(invalid("top_p must be between 0.0 and 1.0"));
        }
        if let Some(top_k) = self.top_k
            && top_k < 0
        {
            return Err(invalid("top_k must be at least 0"));
        }
        if let Some(metadata) = &self.metadata
            && let Some(user_id) = &metadata.user_id
            && user_id.chars().count() > MAX_COMPLETE_USER_ID_CHARS
        {
            return Err(invalid(format!(
                "metadata.user_id must be at most {MAX_COMPLETE_USER_ID_CHARS} characters"
            )));
        }
        if self.stream == Some(true) {
            return Err(invalid("streaming is not supported on /v1/complete"));
        }
        Ok(())
    }

    /// Builds the JSON body forwarded to the configured provider.
    #[must_use]
    pub fn provider_payload(&self) -> Value {
        let mut object = Map::new();
        object.insert("model".to_owned(), Value::String(self.model.clone()));
        object.insert("prompt".to_owned(), Value::String(self.prompt.clone()));
        object.insert(
            "max_tokens_to_sample".to_owned(),
            Value::from(self.max_tokens_to_sample),
        );
        if let Some(stop_sequences) = &self.stop_sequences {
            object.insert(
                "stop_sequences".to_owned(),
                Value::Array(
                    stop_sequences
                        .iter()
                        .map(|value| Value::String(value.clone()))
                        .collect(),
                ),
            );
        }
        if let Some(temperature) = self.temperature {
            object.insert("temperature".to_owned(), Value::from(temperature));
        }
        if let Some(top_p) = self.top_p {
            object.insert("top_p".to_owned(), Value::from(top_p));
        }
        if let Some(top_k) = self.top_k {
            object.insert("top_k".to_owned(), Value::from(top_k));
        }
        if let Some(metadata) = &self.metadata {
            let mut metadata_object = Map::new();
            if let Some(user_id) = &metadata.user_id {
                metadata_object.insert("user_id".to_owned(), Value::String(user_id.clone()));
            }
            object.insert("metadata".to_owned(), Value::Object(metadata_object));
        }
        Value::Object(object)
    }
}

/// Legacy Text Completions response object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompleteResponse {
    /// Generated completion text.
    pub completion: String,
    /// Unique completion identifier.
    pub id: String,
    /// Model identifier.
    pub model: String,
    /// Stop reason string or null.
    pub stop_reason: Option<String>,
    /// Object type; always `completion`.
    #[serde(rename = "type")]
    pub kind: String,
}

impl CompleteResponse {
    /// Returns whether the response discriminator matches the pinned schema.
    #[must_use]
    pub fn has_valid_type(&self) -> bool {
        self.kind == "completion"
    }
}
