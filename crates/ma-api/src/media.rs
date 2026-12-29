// SPDX-License-Identifier: Apache-2.0

//! Shared media validation, limits, and base64 helpers for image/document content.

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use url::Url;

/// Maximum decoded bytes for one image content source (Anthropic's per-image limit).
pub const MAX_MEDIA_IMAGE_BYTES: usize = 5 * 1024 * 1024;
/// Maximum decoded bytes for one document content source.
pub const MAX_MEDIA_DOCUMENT_BYTES: usize = 32 * 1024 * 1024;
/// Maximum summed decoded bytes for media sources in one content array.
pub const MAX_MEDIA_TOTAL_BYTES_PER_CONTENT: usize = 32 * 1024 * 1024;
/// Maximum image/document blocks in one content array.
pub const MAX_MEDIA_BLOCKS_PER_CONTENT: usize = 100;
/// Maximum URL source length in bytes.
pub const MAX_MEDIA_URL_LENGTH: usize = 4096;
/// Maximum file identifier length in bytes.
pub const MAX_MEDIA_FILE_ID_LENGTH: usize = 128;
/// Maximum uploaded file name length in bytes.
pub const MAX_FILE_FILENAME_BYTES: usize = 255;
/// Maximum uploaded MIME type length in bytes.
pub const MAX_FILE_MIME_TYPE_BYTES: usize = 255;

/// Validation failure for uploaded file metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileMetadataError {
    /// The file name exceeds [`MAX_FILE_FILENAME_BYTES`] bytes.
    InvalidFilename,
    /// The MIME type exceeds [`MAX_FILE_MIME_TYPE_BYTES`] bytes.
    InvalidMimeType,
    /// The file name contains control characters.
    ControlCharacterInFilename,
    /// The MIME type contains control characters.
    ControlCharacterInMimeType,
}

impl fmt::Display for FileMetadataError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFilename => write!(
                formatter,
                "filename must be at most {MAX_FILE_FILENAME_BYTES} bytes"
            ),
            Self::InvalidMimeType => write!(
                formatter,
                "mime_type must be at most {MAX_FILE_MIME_TYPE_BYTES} bytes"
            ),
            Self::ControlCharacterInFilename => {
                formatter.write_str("filename must not contain control characters")
            }
            Self::ControlCharacterInMimeType => {
                formatter.write_str("mime_type must not contain control characters")
            }
        }
    }
}

/// Validates and normalizes caller-supplied file upload metadata.
///
/// The file name replaces path separators with `_` and falls back to `"upload"`
/// when empty; the MIME type is reduced to its lowercase essence without
/// parameters, falling back to `application/octet-stream` when empty.
pub fn normalize_file_upload_metadata(
    filename: &str,
    mime_type: &str,
) -> Result<(String, String), FileMetadataError> {
    if filename.chars().any(char::is_control) {
        return Err(FileMetadataError::ControlCharacterInFilename);
    }
    let mut filename: String = filename
        .chars()
        .map(|character| match character {
            '/' | '\\' => '_',
            other => other,
        })
        .collect();
    if filename.is_empty() {
        filename = "upload".to_owned();
    }
    if filename.len() > MAX_FILE_FILENAME_BYTES {
        return Err(FileMetadataError::InvalidFilename);
    }
    if mime_type.chars().any(char::is_control) {
        return Err(FileMetadataError::ControlCharacterInMimeType);
    }
    if mime_type.len() > MAX_FILE_MIME_TYPE_BYTES {
        return Err(FileMetadataError::InvalidMimeType);
    }
    let essence = media_type_essence(mime_type);
    let mime_type = if essence.is_empty() {
        "application/octet-stream".to_owned()
    } else {
        essence
    };
    if mime_type.len() > MAX_FILE_MIME_TYPE_BYTES {
        return Err(FileMetadataError::InvalidMimeType);
    }
    Ok((filename, mime_type))
}

/// Error returned while validating a base64 payload without decoding it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Base64LengthError {
    /// The payload contains no base64 symbols.
    Empty,
    /// The payload is not valid standard or URL-safe base64.
    Invalid,
}

impl fmt::Display for Base64LengthError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => formatter.write_str("must not be empty"),
            Self::Invalid => formatter.write_str("must be valid base64"),
        }
    }
}

/// Error returned while validating a media URL source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaUrlError {
    /// The URL exceeds [`MAX_MEDIA_URL_LENGTH`].
    TooLong,
    /// The URL is not syntactically valid.
    Invalid,
    /// The URL is not an absolute `http` or `https` URL.
    UnsupportedScheme,
    /// The URL embeds user credentials.
    EmbeddedCredentials,
}

impl fmt::Display for MediaUrlError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLong => formatter.write_str("is too long"),
            Self::Invalid => formatter.write_str("must be a valid URL"),
            Self::UnsupportedScheme => formatter.write_str("must use http or https"),
            Self::EmbeddedCredentials => {
                formatter.write_str("must not contain embedded credentials")
            }
        }
    }
}

/// Validates an encoded base64 string and returns its decoded byte length.
///
/// This intentionally performs no allocation and accepts either the standard or the URL-safe
/// alphabet (with or without padding), but never a mix of the two. Non-canonical trailing bits
/// are rejected so acceptance matches the strict provider decoder chain. Whitespace is ignored.
pub fn decoded_base64_len(data: &str) -> Result<usize, Base64LengthError> {
    let mut symbols = 0usize;
    let mut padding = 0usize;
    let mut saw_padding = false;
    let mut saw_standard_symbol = false;
    let mut saw_url_safe_symbol = false;
    let mut last_symbol_value = 0u8;
    for byte in data.bytes() {
        if byte.is_ascii_whitespace() {
            continue;
        }
        if byte == b'=' {
            saw_padding = true;
            padding += 1;
            if padding > 2 {
                return Err(Base64LengthError::Invalid);
            }
            continue;
        }
        if saw_padding {
            return Err(Base64LengthError::Invalid);
        }
        let value = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' => {
                saw_standard_symbol = true;
                62
            }
            b'/' => {
                saw_standard_symbol = true;
                63
            }
            b'-' => {
                saw_url_safe_symbol = true;
                62
            }
            b'_' => {
                saw_url_safe_symbol = true;
                63
            }
            _ => return Err(Base64LengthError::Invalid),
        };
        if saw_standard_symbol && saw_url_safe_symbol {
            return Err(Base64LengthError::Invalid);
        }
        last_symbol_value = value;
        symbols += 1;
    }
    if symbols == 0 {
        return if padding == 0 {
            Err(Base64LengthError::Empty)
        } else {
            Err(Base64LengthError::Invalid)
        };
    }
    let remainder = symbols % 4;
    if remainder == 1 {
        return Err(Base64LengthError::Invalid);
    }
    let has_invalid_trailing_bits = match remainder {
        2 => last_symbol_value & 0x0f != 0,
        3 => last_symbol_value & 0x03 != 0,
        _ => false,
    };
    if has_invalid_trailing_bits {
        return Err(Base64LengthError::Invalid);
    }
    if padding > 0 {
        let expected = match remainder {
            0 => 0,
            2 => 2,
            3 => 1,
            _ => return Err(Base64LengthError::Invalid),
        };
        if padding != expected {
            return Err(Base64LengthError::Invalid);
        }
        if !(symbols + padding).is_multiple_of(4) {
            return Err(Base64LengthError::Invalid);
        }
    }
    let decoded = (symbols / 4) * 3
        + match remainder {
            0 => 0,
            2 => 1,
            3 => 2,
            _ => 0,
        };
    Ok(decoded)
}

/// Encodes raw bytes as standard padded base64.
#[must_use]
pub fn encode_base64(bytes: &[u8]) -> String {
    STANDARD.encode(bytes)
}

fn is_canonical_standard_base64(data: &str) -> bool {
    !data.is_empty()
        && data.len().is_multiple_of(4)
        && data
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/' | b'='))
}

/// Normalizes a validated base64 payload to standard padded base64.
///
/// Canonical input is returned without re-encoding; URL-safe, unpadded, or whitespace-bearing
/// input is decoded and re-encoded once so provider wire payloads are always canonical.
pub fn normalize_base64(data: String) -> Result<String, Base64LengthError> {
    decoded_base64_len(&data)?;
    if is_canonical_standard_base64(&data) {
        return Ok(data);
    }
    let cleaned: String = data
        .chars()
        .filter(|character| !character.is_ascii_whitespace())
        .collect();
    let decoded = if cleaned.bytes().any(|byte| matches!(byte, b'-' | b'_')) {
        URL_SAFE
            .decode(&cleaned)
            .or_else(|_| URL_SAFE_NO_PAD.decode(&cleaned))
    } else {
        STANDARD
            .decode(&cleaned)
            .or_else(|_| STANDARD_NO_PAD.decode(&cleaned))
    };
    let bytes = decoded.map_err(|_| Base64LengthError::Invalid)?;
    Ok(STANDARD.encode(bytes))
}

/// Lowercases a bare MIME type without parameters and trims whitespace.
#[must_use]
pub fn media_type_essence(media_type: &str) -> String {
    media_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase()
}

/// Returns the canonical Anthropic-supported image MIME type, when supported.
///
/// The official image source accepts `image/png`, `image/jpeg`, `image/gif`, and
/// `image/webp`; the common `image/jpg` spelling normalizes to `image/jpeg`.
#[must_use]
pub fn supported_image_media_type(media_type: &str) -> Option<&'static str> {
    match media_type_essence(media_type).as_str() {
        "image/png" => Some("image/png"),
        "image/jpeg" | "image/jpg" => Some("image/jpeg"),
        "image/gif" => Some("image/gif"),
        "image/webp" => Some("image/webp"),
        _ => None,
    }
}

/// Returns the canonical Anthropic-supported document MIME type, when supported.
#[must_use]
pub fn supported_document_media_type(media_type: &str) -> Option<&'static str> {
    match media_type_essence(media_type).as_str() {
        "application/pdf" => Some("application/pdf"),
        "text/plain" => Some("text/plain"),
        _ => None,
    }
}

/// Validates a media URL source as an absolute credential-free `http`/`https` URL.
pub fn validate_media_url(raw: &str) -> Result<(), MediaUrlError> {
    if raw.len() > MAX_MEDIA_URL_LENGTH {
        return Err(MediaUrlError::TooLong);
    }
    let parsed = Url::parse(raw).map_err(|_| MediaUrlError::Invalid)?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(MediaUrlError::UnsupportedScheme);
    }
    if parsed.host_str().is_none_or(str::is_empty) {
        return Err(MediaUrlError::Invalid);
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(MediaUrlError::EmbeddedCredentials);
    }
    Ok(())
}

/// Maximum decoded bytes for a media source kind.
#[must_use]
pub fn max_media_bytes(is_image: bool) -> usize {
    if is_image {
        MAX_MEDIA_IMAGE_BYTES
    } else {
        MAX_MEDIA_DOCUMENT_BYTES
    }
}
