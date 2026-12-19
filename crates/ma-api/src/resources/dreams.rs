// SPDX-License-Identifier: Apache-2.0

//! Dream request/response wire types and validation rules.

use serde::{Deserialize, Serialize};

use crate::error::ApiError;

use super::common::invalid;

/// Maximum length of a dream `instructions` string.
pub const MAX_DREAM_INSTRUCTIONS_CHARS: usize = 4096;
/// Maximum length of a dream model identifier.
pub const MAX_DREAM_MODEL_ID_CHARS: usize = 256;

/// Lifecycle status of a dream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DreamStatus {
    /// Waiting to start.
    Pending,
    /// In progress.
    Running,
    /// Finished successfully.
    Completed,
    /// Finished with an error.
    Failed,
    /// Canceled before completion.
    Canceled,
}

impl DreamStatus {
    /// Lowercase wire spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Canceled => "canceled",
        }
    }

    /// Parses a wire spelling.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "pending" => Some(Self::Pending),
            "running" => Some(Self::Running),
            "completed" => Some(Self::Completed),
            "failed" => Some(Self::Failed),
            "canceled" => Some(Self::Canceled),
            _ => None,
        }
    }
}

/// Inference speed mode for a dream model.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DreamSpeed {
    /// Standard inference speed.
    #[default]
    Standard,
    /// Faster inference at premium pricing.
    Fast,
}

impl DreamSpeed {
    /// Lowercase wire spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Fast => "fast",
        }
    }
}

/// Discriminator for a dream object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DreamType {
    /// The only valid dream object type.
    Dream,
}

/// Input to a dream request, decoded with strict unknown-field rejection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DreamInputRequest {
    /// Discriminator: `memory_store` or `sessions`.
    #[serde(rename = "type")]
    pub kind: String,
    /// Memory store identifier for `memory_store` inputs.
    #[serde(default)]
    pub memory_store_id: Option<String>,
    /// Session identifiers for `sessions` inputs.
    #[serde(default)]
    pub session_ids: Option<Vec<String>>,
}

impl DreamInputRequest {
    fn validate(&self, path: &str) -> Result<DreamInput, ApiError> {
        match self.kind.as_str() {
            "memory_store" => {
                if self.session_ids.is_some() {
                    return Err(invalid(format!(
                        "{path}.session_ids is not allowed for a memory_store input"
                    )));
                }
                let memory_store_id = self
                    .memory_store_id
                    .as_deref()
                    .ok_or_else(|| invalid(format!("{path}.memory_store_id is required")))?;
                if memory_store_id.is_empty() {
                    return Err(invalid(format!("{path}.memory_store_id must not be empty")));
                }
                Ok(DreamInput::MemoryStore {
                    memory_store_id: memory_store_id.to_owned(),
                })
            }
            "sessions" => {
                if self.memory_store_id.is_some() {
                    return Err(invalid(format!(
                        "{path}.memory_store_id is not allowed for a sessions input"
                    )));
                }
                let session_ids = self
                    .session_ids
                    .as_ref()
                    .ok_or_else(|| invalid(format!("{path}.session_ids is required")))?;
                for (index, session_id) in session_ids.iter().enumerate() {
                    if session_id.is_empty() {
                        return Err(invalid(format!(
                            "{path}.session_ids[{index}] must not be empty"
                        )));
                    }
                }
                Ok(DreamInput::Sessions {
                    session_ids: session_ids.clone(),
                })
            }
            other => Err(invalid(format!("{path}.type {other:?} is not supported"))),
        }
    }
}

/// Validated dream input object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DreamInput {
    /// A memory store the dream reads from.
    MemoryStore {
        /// Store identifier.
        memory_store_id: String,
    },
    /// Session transcripts the dream reads.
    Sessions {
        /// Session identifiers.
        session_ids: Vec<String>,
    },
}

/// Model object parameters for a dream request.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DreamModelConfigParams {
    /// Model identifier.
    pub id: String,
    /// Optional inference speed mode; `null` selects the default.
    #[serde(default)]
    pub speed: Option<DreamSpeed>,
}

/// Model parameter union: a bare model id string or a config object.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum DreamModelParams {
    /// Bare model identifier string.
    Id(String),
    /// Model configuration object.
    Config(DreamModelConfigParams),
}

/// Response model configuration for a dream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DreamModelConfig {
    /// Model identifier.
    pub id: String,
    /// Inference speed mode (defaults to `standard`).
    #[serde(default)]
    pub speed: DreamSpeed,
}

/// Request body for creating a dream.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateDreamRequest {
    /// Input sources read by the dream.
    pub inputs: Vec<DreamInputRequest>,
    /// Model string or configuration object.
    pub model: DreamModelParams,
    /// Optional steering instructions.
    #[serde(default)]
    pub instructions: Option<String>,
}

/// Validated dream creation values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedCreateDream {
    /// Normalized inputs.
    pub inputs: Vec<DreamInput>,
    /// Normalized model configuration.
    pub model: DreamModelConfig,
    /// Validated instructions.
    pub instructions: Option<String>,
}

impl CreateDreamRequest {
    /// Validates and normalizes the request.
    pub fn validate(&self) -> Result<ValidatedCreateDream, ApiError> {
        let mut inputs = Vec::with_capacity(self.inputs.len());
        for (index, input) in self.inputs.iter().enumerate() {
            inputs.push(input.validate(&format!("inputs[{index}]"))?);
        }
        let model = match &self.model {
            DreamModelParams::Id(id) => {
                if id.is_empty() || id.chars().count() > MAX_DREAM_MODEL_ID_CHARS {
                    return Err(invalid(format!(
                        "model must be 1-{MAX_DREAM_MODEL_ID_CHARS} characters"
                    )));
                }
                DreamModelConfig {
                    id: id.clone(),
                    speed: DreamSpeed::Standard,
                }
            }
            DreamModelParams::Config(config) => {
                if config.id.is_empty() || config.id.chars().count() > MAX_DREAM_MODEL_ID_CHARS {
                    return Err(invalid(format!(
                        "model.id must be 1-{MAX_DREAM_MODEL_ID_CHARS} characters"
                    )));
                }
                DreamModelConfig {
                    id: config.id.clone(),
                    speed: config.speed.unwrap_or(DreamSpeed::Standard),
                }
            }
        };
        let instructions = match &self.instructions {
            None => None,
            Some(text)
                if !text.is_empty() && text.chars().count() <= MAX_DREAM_INSTRUCTIONS_CHARS =>
            {
                Some(text.clone())
            }
            Some(_) => {
                return Err(invalid(format!(
                    "instructions must be 1-{MAX_DREAM_INSTRUCTIONS_CHARS} characters or null"
                )));
            }
        };
        Ok(ValidatedCreateDream {
            inputs,
            model,
            instructions,
        })
    }
}

/// Output memory store reference for a dream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DreamOutput {
    /// A memory store that holds the consolidated result.
    MemoryStore {
        /// Store identifier.
        memory_store_id: String,
    },
}

/// Failure detail for a failed dream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DreamError {
    /// Stable failure code.
    #[serde(rename = "type")]
    pub kind: String,
    /// Human-readable explanation.
    pub message: String,
}

/// Cumulative token usage for a dream.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DreamUsage {
    /// Uncached input tokens.
    pub input_tokens: i32,
    /// Generated output tokens.
    pub output_tokens: i32,
    /// Tokens read from prompt cache.
    pub cache_read_input_tokens: i32,
    /// Tokens used to create prompt-cache entries.
    pub cache_creation_input_tokens: i32,
}

/// Dream wire response object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DreamResponse {
    /// Object type.
    #[serde(rename = "type")]
    pub kind: DreamType,
    /// Dream identifier.
    pub id: String,
    /// Inputs from the creating request.
    pub inputs: Vec<DreamInput>,
    /// Output memory stores, empty until recorded.
    pub outputs: Vec<DreamOutput>,
    /// Lifecycle status.
    pub status: DreamStatus,
    /// Creation timestamp.
    pub created_at: String,
    /// Terminal timestamp or null.
    pub ended_at: Option<String>,
    /// Archive timestamp or null.
    pub archived_at: Option<String>,
    /// Failure detail or null.
    pub error: Option<DreamError>,
    /// Model configuration.
    pub model: DreamModelConfig,
    /// Steering instructions or null.
    pub instructions: Option<String>,
    /// Session running the dream, or null.
    pub session_id: Option<String>,
    /// Cumulative usage.
    pub usage: DreamUsage,
}

/// Paginated dream list response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DreamListResponse {
    /// Dreams on this page.
    pub data: Vec<DreamResponse>,
    /// Cursor for the next page, or null.
    pub next_page: Option<String>,
}
