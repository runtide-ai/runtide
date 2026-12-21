// SPDX-License-Identifier: Apache-2.0

//! Tunnel request/response wire types and CA certificate PEM validation.

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use time::{Date, Month, OffsetDateTime, PrimitiveDateTime, Time};

use crate::error::ApiError;

use super::common::invalid;

/// Maximum display-name length for a tunnel.
pub const MAX_TUNNEL_DISPLAY_NAME_CHARS: usize = 255;
/// Maximum PEM certificate size in bytes.
pub const MAX_TUNNEL_CERTIFICATE_BYTES: usize = 8192;
/// Maximum number of non-archived certificates on one tunnel.
pub const MAX_TUNNEL_CERTIFICATES: usize = 2;
/// Maximum rotation reason length.
pub const MAX_TUNNEL_ROTATE_REASON_CHARS: usize = 1024;

/// Discriminator for a tunnel object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TunnelType {
    /// The only valid tunnel object type.
    Tunnel,
}

/// Discriminator for a tunnel certificate object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TunnelCertificateType {
    /// The only valid certificate object type.
    TunnelCertificate,
}

/// Discriminator for a tunnel token object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TunnelTokenType {
    /// The only valid tunnel token object type.
    TunnelToken,
}

/// Request body for creating a tunnel.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateTunnelRequest {
    /// Optional human-readable name (`1..=255` characters when present).
    #[serde(default)]
    pub display_name: Option<String>,
}

impl CreateTunnelRequest {
    /// Validates the request.
    pub fn validate(&self) -> Result<(), ApiError> {
        if let Some(display_name) = &self.display_name {
            let length = display_name.chars().count();
            if length == 0 || length > MAX_TUNNEL_DISPLAY_NAME_CHARS {
                return Err(invalid(format!(
                    "display_name must be 1-{MAX_TUNNEL_DISPLAY_NAME_CHARS} characters or null"
                )));
            }
        }
        Ok(())
    }
}

/// Request body for rotating a tunnel token.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RotateTunnelTokenRequest {
    /// Optional free-text reason recorded for audit.
    #[serde(default)]
    pub reason: Option<String>,
}

impl RotateTunnelTokenRequest {
    /// Validates the request.
    pub fn validate(&self) -> Result<(), ApiError> {
        if let Some(reason) = &self.reason
            && reason.chars().count() > MAX_TUNNEL_ROTATE_REASON_CHARS
        {
            return Err(invalid(format!(
                "reason must be at most {MAX_TUNNEL_ROTATE_REASON_CHARS} characters or null"
            )));
        }
        Ok(())
    }
}

/// Request body for registering a CA certificate on a tunnel.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateTunnelCertificateRequest {
    /// PEM-encoded X.509 CA certificate.
    pub ca_certificate_pem: String,
}

/// Parsed certificate fields derived from a PEM request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedTunnelCertificate {
    /// Original PEM text.
    pub ca_certificate_pem: String,
    /// Lowercase hex SHA-256 fingerprint of the DER encoding.
    pub fingerprint: String,
    /// Certificate `notAfter` timestamp.
    pub expires_at: Option<OffsetDateTime>,
}

impl CreateTunnelCertificateRequest {
    /// Validates the request and parses its X.509 certificate, rejecting
    /// certificates that are expired or not yet valid at the current UTC instant.
    pub fn validate(&self) -> Result<ParsedTunnelCertificate, ApiError> {
        let parsed = parse_tunnel_certificate_pem(&self.ca_certificate_pem)?;
        Ok(ParsedTunnelCertificate {
            ca_certificate_pem: self.ca_certificate_pem.clone(),
            fingerprint: parsed.fingerprint,
            expires_at: parsed.expires_at,
        })
    }
}

/// Parsed certificate metadata produced before persistence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedPemCertificate {
    /// Lowercase hex SHA-256 fingerprint of the DER encoding.
    pub fingerprint: String,
    /// Certificate `notAfter` timestamp.
    pub expires_at: Option<OffsetDateTime>,
}

fn invalid_certificate(message: &str) -> ApiError {
    invalid(format!("ca_certificate_pem {message}"))
}

struct DerReader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> DerReader<'a> {
    const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    const fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.offset)
    }

    fn read_tlv(&mut self, context: &str) -> Result<(u8, &'a [u8]), ApiError> {
        if self.remaining() < 2 {
            return Err(invalid_certificate(&format!(
                "is truncated while reading {context}"
            )));
        }
        let tag = self.bytes[self.offset];
        if tag & 0x1f == 0x1f {
            return Err(invalid_certificate(
                "uses an unsupported high-tag DER value",
            ));
        }
        self.offset += 1;
        let first_length = self.bytes[self.offset];
        self.offset += 1;
        let length = if first_length < 0x80 {
            usize::from(first_length)
        } else {
            let count = usize::from(first_length & 0x7f);
            if count == 0 || count > 4 || self.remaining() < count {
                return Err(invalid_certificate("has an invalid DER length"));
            }
            let mut value = 0usize;
            for _ in 0..count {
                value = value
                    .checked_mul(256)
                    .and_then(|current| current.checked_add(usize::from(self.bytes[self.offset])))
                    .ok_or_else(|| invalid_certificate("has an overflowing DER length"))?;
                self.offset += 1;
            }
            value
        };
        if self.remaining() < length {
            return Err(invalid_certificate("has a DER value beyond the buffer"));
        }
        let content = &self.bytes[self.offset..self.offset + length];
        self.offset += length;
        Ok((tag, content))
    }
}

fn parse_x509_time(tag: u8, bytes: &[u8]) -> Result<OffsetDateTime, ApiError> {
    let expected = match tag {
        0x17 => 13,
        0x18 => 15,
        _ => return Err(invalid_certificate("has an unsupported X.509 time type")),
    };
    if bytes.len() != expected || bytes.last() != Some(&b'Z') {
        return Err(invalid_certificate("has an invalid X.509 time value"));
    }
    let digits = &bytes[..expected - 1];
    if !digits.iter().all(u8::is_ascii_digit) {
        return Err(invalid_certificate("has a non-numeric X.509 time value"));
    }
    let parse_range = |range: std::ops::Range<usize>| -> Result<i32, ApiError> {
        let text = std::str::from_utf8(&digits[range])
            .map_err(|_| invalid_certificate("has an invalid X.509 time value"))?;
        text.parse::<i32>()
            .map_err(|_| invalid_certificate("has an invalid X.509 time value"))
    };
    let (year, month_start) = if tag == 0x17 {
        let short = parse_range(0..2).map_err(|_| invalid_certificate("has an invalid year"))?;
        (
            if short >= 50 {
                1900 + short
            } else {
                2000 + short
            },
            2,
        )
    } else {
        (
            parse_range(0..4).map_err(|_| invalid_certificate("has an invalid year"))?,
            4,
        )
    };
    let month = parse_range(month_start..month_start + 2)?;
    let day = parse_range(month_start + 2..month_start + 4)?;
    let hour = parse_range(month_start + 4..month_start + 6)?;
    let minute = parse_range(month_start + 6..month_start + 8)?;
    let second = parse_range(month_start + 8..month_start + 10)?;
    let month = u8::try_from(month)
        .ok()
        .and_then(|value| Month::try_from(value).ok())
        .ok_or_else(|| invalid_certificate("has an invalid month"))?;
    let day = u8::try_from(day).map_err(|_| invalid_certificate("has an invalid day"))?;
    let date = Date::from_calendar_date(year, month, day)
        .map_err(|_| invalid_certificate("has an invalid calendar date"))?;
    let hour = u8::try_from(hour).map_err(|_| invalid_certificate("has an invalid hour"))?;
    let minute = u8::try_from(minute).map_err(|_| invalid_certificate("has an invalid minute"))?;
    let second = u8::try_from(second).map_err(|_| invalid_certificate("has an invalid second"))?;
    let time = Time::from_hms(hour, minute, second)
        .map_err(|_| invalid_certificate("has an invalid clock time"))?;
    Ok(PrimitiveDateTime::new(date, time).assume_utc())
}

fn parse_certificate_validity(der: &[u8]) -> Result<(OffsetDateTime, OffsetDateTime), ApiError> {
    let mut reader = DerReader::new(der);
    let (tag, certificate) = reader.read_tlv("certificate")?;
    if tag != 0x30 || reader.remaining() != 0 {
        return Err(invalid_certificate(
            "is not a DER X.509 certificate sequence",
        ));
    }
    let mut certificate_reader = DerReader::new(certificate);
    let (tbs_tag, tbs) = certificate_reader.read_tlv("tbsCertificate")?;
    if tbs_tag != 0x30 {
        return Err(invalid_certificate(
            "does not start with a TBSCertificate sequence",
        ));
    }
    let (algorithm_tag, _) = certificate_reader.read_tlv("signatureAlgorithm")?;
    if algorithm_tag != 0x30 {
        return Err(invalid_certificate("has an invalid signatureAlgorithm"));
    }
    let (signature_tag, signature) = certificate_reader.read_tlv("signatureValue")?;
    if signature_tag != 0x03 || signature.is_empty() {
        return Err(invalid_certificate("has an invalid signatureValue"));
    }
    if certificate_reader.remaining() != 0 {
        return Err(invalid_certificate("has trailing DER data"));
    }
    let mut tbs_reader = DerReader::new(tbs);
    let mut field = tbs_reader.read_tlv("tbsCertificate field")?;
    if field.0 == 0xA0 {
        field = tbs_reader.read_tlv("serialNumber")?;
    }
    if field.0 != 0x02 {
        return Err(invalid_certificate("has an invalid serialNumber"));
    }
    let (signature_algorithm_tag, _) = tbs_reader.read_tlv("signature")?;
    if signature_algorithm_tag != 0x30 {
        return Err(invalid_certificate(
            "has an invalid TBSCertificate signature",
        ));
    }
    let (issuer_tag, _) = tbs_reader.read_tlv("issuer")?;
    if issuer_tag != 0x30 {
        return Err(invalid_certificate("has an invalid issuer"));
    }
    let (validity_tag, validity) = tbs_reader.read_tlv("validity")?;
    if validity_tag != 0x30 {
        return Err(invalid_certificate("has an invalid validity sequence"));
    }
    let mut validity_reader = DerReader::new(validity);
    let (not_before_tag, not_before) = validity_reader.read_tlv("notBefore")?;
    let (not_after_tag, not_after) = validity_reader.read_tlv("notAfter")?;
    if validity_reader.remaining() != 0 {
        return Err(invalid_certificate("has trailing validity data"));
    }
    let not_before = parse_x509_time(not_before_tag, not_before)?;
    let not_after = parse_x509_time(not_after_tag, not_after)?;
    if not_before > not_after {
        return Err(invalid_certificate("has an invalid validity period"));
    }
    let (subject_tag, _) = tbs_reader.read_tlv("subject")?;
    if subject_tag != 0x30 {
        return Err(invalid_certificate("has an invalid subject"));
    }
    let (spki_tag, _) = tbs_reader.read_tlv("subjectPublicKeyInfo")?;
    if spki_tag != 0x30 {
        return Err(invalid_certificate("has an invalid subjectPublicKeyInfo"));
    }
    while tbs_reader.remaining() > 0 {
        let _ = tbs_reader.read_tlv("tbsCertificate extension")?;
    }
    Ok((not_before, not_after))
}

/// Parses a PEM-encoded X.509 certificate and returns its DER SHA-256 fingerprint
/// and expiry when it is valid at the current UTC instant.
///
/// Rejects private keys, multiple certificates, malformed DER, certificates with
/// `notBefore` after `notAfter`, and certificates outside the inclusive
/// `notBefore..=notAfter` validity window.
pub fn parse_tunnel_certificate_pem(pem: &str) -> Result<ParsedPemCertificate, ApiError> {
    parse_tunnel_certificate_pem_at(pem, OffsetDateTime::now_utc())
}

/// Parses a PEM-encoded X.509 certificate and validates its inclusive
/// `notBefore..=notAfter` window against `now` (compared as UTC instants).
pub fn parse_tunnel_certificate_pem_at(
    pem: &str,
    now: OffsetDateTime,
) -> Result<ParsedPemCertificate, ApiError> {
    if pem.len() > MAX_TUNNEL_CERTIFICATE_BYTES
        || pem.chars().count() > MAX_TUNNEL_CERTIFICATE_BYTES
    {
        return Err(invalid(format!(
            "ca_certificate_pem must be at most {MAX_TUNNEL_CERTIFICATE_BYTES} characters"
        )));
    }
    let upper = pem.to_ascii_uppercase();
    if upper.contains("PRIVATE KEY") {
        return Err(invalid(
            "ca_certificate_pem must not contain private-key material",
        ));
    }
    let begin_count = upper.matches("-----BEGIN ").count();
    let end_count = upper.matches("-----END ").count();
    if begin_count != 1 || end_count != 1 {
        return Err(invalid(
            "ca_certificate_pem must contain exactly one certificate",
        ));
    }
    const BEGIN: &str = "-----BEGIN CERTIFICATE-----";
    const END: &str = "-----END CERTIFICATE-----";
    let trimmed = pem.trim();
    if !trimmed.starts_with(BEGIN) || !trimmed.ends_with(END) {
        return Err(invalid(
            "ca_certificate_pem must be a single PEM certificate block",
        ));
    }
    let body = &trimmed[BEGIN.len()..trimmed.len() - END.len()];
    if body.contains("-----") {
        return Err(invalid(
            "ca_certificate_pem must not contain additional PEM blocks",
        ));
    }
    let mut encoded = String::with_capacity(body.len());
    for character in body.chars() {
        if character.is_ascii_whitespace() {
            continue;
        }
        if !(character.is_ascii_alphanumeric() || matches!(character, '+' | '/' | '=')) {
            return Err(invalid("ca_certificate_pem contains invalid base64 data"));
        }
        encoded.push(character);
    }
    if encoded.is_empty() {
        return Err(invalid("ca_certificate_pem certificate body is empty"));
    }
    let der = STANDARD
        .decode(encoded.as_bytes())
        .map_err(|_| invalid("ca_certificate_pem contains invalid base64 data"))?;
    if der.is_empty() {
        return Err(invalid("ca_certificate_pem certificate body is empty"));
    }
    let (not_before, not_after) = parse_certificate_validity(&der)?;
    if now < not_before {
        return Err(invalid_certificate("is not yet valid"));
    }
    if now > not_after {
        return Err(invalid_certificate("has expired"));
    }
    let fingerprint = hex::encode(Sha256::digest(&der));
    Ok(ParsedPemCertificate {
        fingerprint,
        expires_at: Some(not_after),
    })
}

/// Tunnel wire response object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TunnelResponse {
    /// Object type.
    #[serde(rename = "type")]
    pub kind: TunnelType,
    /// Tunnel identifier.
    pub id: String,
    /// Globally unique tunnel domain.
    pub domain: String,
    /// Optional display name.
    pub display_name: Option<String>,
    /// Creation timestamp.
    pub created_at: String,
    /// Archive timestamp or null.
    pub archived_at: Option<String>,
}

/// Tunnel certificate wire response object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TunnelCertificateResponse {
    /// Object type.
    #[serde(rename = "type")]
    pub kind: TunnelCertificateType,
    /// Certificate identifier.
    pub id: String,
    /// Owning tunnel identifier.
    pub tunnel_id: String,
    /// Lowercase hex SHA-256 fingerprint of the DER certificate.
    pub fingerprint: String,
    /// Certificate expiry timestamp or null.
    pub expires_at: Option<String>,
    /// Registration timestamp.
    pub created_at: String,
    /// Archive timestamp or null.
    pub archived_at: Option<String>,
}

/// Tunnel connector token wire response object.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TunnelTokenResponse {
    /// Object type.
    #[serde(rename = "type")]
    pub kind: TunnelTokenType,
    /// Stable token identifier for the current token value.
    pub id: String,
    /// Connector token value; treat as a credential.
    pub tunnel_token: String,
}

impl fmt::Debug for TunnelTokenResponse {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TunnelTokenResponse")
            .field("kind", &self.kind)
            .field("id", &self.id)
            .field("tunnel_token", &"<redacted>")
            .finish()
    }
}

/// Paginated tunnel list response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TunnelListResponse {
    /// Tunnels on this page.
    pub data: Vec<TunnelResponse>,
    /// Cursor for the next page, or null.
    pub next_page: Option<String>,
}

/// Paginated tunnel certificate list response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TunnelCertificateListResponse {
    /// Certificates on this page.
    pub data: Vec<TunnelCertificateResponse>,
    /// Cursor for the next page, or null.
    pub next_page: Option<String>,
}
