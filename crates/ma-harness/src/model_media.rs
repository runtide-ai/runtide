// SPDX-License-Identifier: Apache-2.0

//! Media content parts and rich tool result values owned by the harness model boundary.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::UserContentPart;

/// Source of an image or document content part, mirroring the canonical wire union.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MediaSource {
    /// Inline base64 bytes with an explicit MIME type.
    Base64 {
        /// Base64 payload.
        data: String,
        /// MIME type of the decoded bytes.
        media_type: String,
    },
    /// Remote HTTP(S) URL evaluated by the provider.
    Url {
        /// Absolute HTTP(S) URL.
        url: String,
    },
    /// Workspace-scoped file reference resolved before provider delivery.
    File {
        /// Workspace file identifier.
        file_id: String,
    },
    /// Plain-text document payload.
    Text {
        /// Plain text content.
        data: String,
        /// MIME type; always `text/plain`.
        media_type: String,
    },
}

impl MediaSource {
    /// Returns the declared MIME type for inline or plain-text sources.
    #[must_use]
    pub fn media_type(&self) -> Option<&str> {
        match self {
            Self::Base64 { media_type, .. } | Self::Text { media_type, .. } => Some(media_type),
            Self::Url { .. } | Self::File { .. } => None,
        }
    }

    /// Returns the workspace file id for unresolved file sources.
    #[must_use]
    pub fn file_id(&self) -> Option<&str> {
        match self {
            Self::File { file_id } => Some(file_id),
            _ => None,
        }
    }
}

/// Image content part attached to a user message or rich tool result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ImagePart {
    /// Image source.
    pub source: MediaSource,
    /// Optional cache control metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<Value>,
    /// Optional provider-native metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native: Option<Value>,
}

impl ImagePart {
    /// Creates an image part with no cache or native metadata.
    #[must_use]
    pub fn new(source: MediaSource) -> Self {
        Self {
            source,
            cache: None,
            native: None,
        }
    }
}

/// Document content part attached to a user message or rich tool result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DocumentPart {
    /// Document source.
    pub source: MediaSource,
    /// Optional document title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Optional model-facing document context.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<String>,
    /// Optional provider citation configuration (for example `{"enabled": true}`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub citations: Option<Value>,
    /// Optional cache control metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<Value>,
    /// Optional provider-native metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native: Option<Value>,
}

impl DocumentPart {
    /// Creates a document part with no title, context, citations, or metadata.
    #[must_use]
    pub fn new(source: MediaSource) -> Self {
        Self {
            source,
            title: None,
            context: None,
            citations: None,
            cache: None,
            native: None,
        }
    }
}

/// Value carried by a tool result sent back to the model.
///
/// The `Text` and `Error` JSON shapes are unchanged from earlier releases; rich multimodal
/// results serialize as `{"type":"content","content":[...]}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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
    /// Successful rich multimodal tool output (text, image, and document parts in order).
    Content {
        /// Ordered rich content parts.
        content: Vec<UserContentPart>,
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

    /// Creates a successful rich content tool result value.
    #[must_use]
    pub fn content(content: Vec<UserContentPart>) -> Self {
        Self::Content { content }
    }
}
