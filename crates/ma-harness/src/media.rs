// SPDX-License-Identifier: Apache-2.0

//! Shared media limits, validation helpers, and resolved workspace file media.

pub use ma_api::media::{
    Base64LengthError, MAX_MEDIA_BLOCKS_PER_CONTENT, MAX_MEDIA_DOCUMENT_BYTES,
    MAX_MEDIA_FILE_ID_LENGTH, MAX_MEDIA_IMAGE_BYTES, MAX_MEDIA_TOTAL_BYTES_PER_CONTENT,
    MAX_MEDIA_URL_LENGTH, MediaUrlError, decoded_base64_len, encode_base64, max_media_bytes,
    media_type_essence, normalize_base64, supported_document_media_type,
    supported_image_media_type, validate_media_url,
};

/// Workspace-scoped file content resolved into inline base64 before model request assembly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedMediaFile {
    /// Stored file MIME type.
    pub media_type: String,
    /// Standard padded base64 encoding of the stored bytes.
    pub data: String,
    /// Decoded byte length.
    pub size_bytes: u64,
}
