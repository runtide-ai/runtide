// SPDX-License-Identifier: Apache-2.0

//! Ephemeral per-session TLS CA and leaf certificate generation.
//!
//! The CA private key and leaf private keys exist only in host-side proxy memory. Only the public
//! CA certificate is rendered as PEM for the read-only sandbox trust file.

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use ring::rand::{SecureRandom, SystemRandom};
use ring::signature::{ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair, KeyPair};
use secrecy::zeroize::Zeroize;
use thiserror::Error;

/// Maximum DNS name length accepted for a leaf certificate.
const MAX_LEAF_HOST_LENGTH: usize = 253;
/// Clock skew allowed at the start of certificate validity.
const NOT_BEFORE_SKEW_SECONDS: u64 = 300;

const OID_EC_PUBLIC_KEY: &[u8] = &[0x06, 0x07, 0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x02, 0x01];
const OID_PRIME256V1: &[u8] = &[0x06, 0x08, 0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x03, 0x01, 0x07];
const OID_ECDSA_WITH_SHA256: &[u8] = &[0x06, 0x08, 0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x04, 0x03, 0x02];
const OID_COMMON_NAME: &[u8] = &[0x06, 0x03, 0x55, 0x04, 0x03];
const OID_BASIC_CONSTRAINTS: &[u8] = &[0x06, 0x03, 0x55, 0x1D, 0x13];
const OID_KEY_USAGE: &[u8] = &[0x06, 0x03, 0x55, 0x1D, 0x0F];
const OID_EXT_KEY_USAGE: &[u8] = &[0x06, 0x03, 0x55, 0x1D, 0x25];
const OID_SUBJECT_ALT_NAME: &[u8] = &[0x06, 0x03, 0x55, 0x1D, 0x11];
const OID_SERVER_AUTH: &[u8] = &[0x06, 0x08, 0x2B, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x01];

/// Certificate generation error. Never includes private key material.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum EgressTlsError {
    /// The system clock is before the Unix epoch.
    #[error("system clock is invalid for certificate generation")]
    InvalidClock,
    /// The requested leaf hostname is not a valid DNS name.
    #[error("invalid certificate hostname")]
    InvalidHost,
    /// The validity period cannot be encoded.
    #[error("invalid certificate validity period")]
    InvalidValidity,
    /// Key generation or signing failed.
    #[error("certificate key operation failed")]
    KeyOperation,
    /// The generated leaf certificate did not match its private key.
    #[error("leaf certificate key mismatch")]
    KeyMismatch,
    /// TLS protocol configuration failed.
    #[error("TLS protocol configuration failed")]
    ProtocolConfig,
    /// Randomness generation failed.
    #[error("certificate randomness unavailable")]
    Randomness,
}

/// Ephemeral per-session CA. Private key material is never rendered.
pub struct EphemeralEgressCa {
    cert_der: Vec<u8>,
    key_pkcs8: Vec<u8>,
    ca_name_der: Vec<u8>,
    not_before: u64,
    not_after: u64,
}

impl fmt::Debug for EphemeralEgressCa {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EphemeralEgressCa")
            .field("cert_der_len", &self.cert_der.len())
            .field("key", &"<redacted>")
            .field("not_before", &self.not_before)
            .field("not_after", &self.not_after)
            .finish()
    }
}

impl Drop for EphemeralEgressCa {
    fn drop(&mut self) {
        self.key_pkcs8.zeroize();
    }
}

/// One leaf certificate and matching private key held in proxy memory.
pub struct LeafCertificate {
    pub(super) cert_der: Vec<u8>,
    pub(super) key_pkcs8: Vec<u8>,
}

impl fmt::Debug for LeafCertificate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LeafCertificate")
            .field("cert_der_len", &self.cert_der.len())
            .field("key", &"<redacted>")
            .finish()
    }
}

impl EphemeralEgressCa {
    /// Returns the current Unix timestamp.
    pub fn now_unix() -> Result<u64, EgressTlsError> {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_secs())
            .map_err(|_| EgressTlsError::InvalidClock)
    }

    /// Generates a new ephemeral CA valid for `validity` starting at `now_unix`.
    pub fn generate(validity: Duration, now_unix: u64) -> Result<Self, EgressTlsError> {
        let seconds = validity.as_secs();
        if seconds == 0 {
            return Err(EgressTlsError::InvalidValidity);
        }
        let not_after = now_unix
            .checked_add(seconds)
            .ok_or(EgressTlsError::InvalidValidity)?;
        let not_before = now_unix.saturating_sub(NOT_BEFORE_SKEW_SECONDS);
        let rng = SystemRandom::new();
        let key_pkcs8 = generate_pkcs8(&rng)?;
        let key_pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &key_pkcs8, &rng)
            .map_err(|_| EgressTlsError::KeyOperation)?;
        let spki = subject_public_key_info(key_pair.public_key().as_ref());
        let name_der = name_der("Runtide Session Egress CA")?;
        let mut extensions = Vec::new();
        extensions.extend(extension_der(
            OID_BASIC_CONSTRAINTS,
            true,
            &tlv(0x30, &tlv(0x01, &[0xFF])),
        ));
        extensions.extend(extension_der(
            OID_KEY_USAGE,
            true,
            &tlv(0x03, &[0x01, 0x86]),
        ));
        let extensions_der = tlv(0xA3, &tlv(0x30, &extensions));
        let tbs = tbs_certificate(
            &not_before,
            &not_after,
            &name_der,
            &name_der,
            &spki,
            &extensions_der,
            &rng,
        )?;
        let cert_der = sign_certificate(&tbs, &key_pair, &rng)?;
        Ok(Self {
            cert_der,
            key_pkcs8,
            ca_name_der: name_der,
            not_before,
            not_after,
        })
    }

    /// Public CA certificate DER.
    #[must_use]
    pub fn cert_der(&self) -> &[u8] {
        &self.cert_der
    }

    /// Public CA certificate in PEM form for the sandbox trust file.
    #[must_use]
    pub fn cert_pem(&self) -> String {
        let mut encoded = base64::engine::general_purpose::STANDARD.encode(&self.cert_der);
        let mut pem = String::from("-----BEGIN CERTIFICATE-----\n");
        while !encoded.is_empty() {
            let take = encoded.len().min(64);
            let rest = encoded.split_off(take);
            pem.push_str(&encoded);
            pem.push('\n');
            encoded = rest;
        }
        pem.push_str("-----END CERTIFICATE-----\n");
        pem
    }

    /// Issues a short-lived leaf certificate for `host` signed by this CA.
    pub fn issue_leaf(&self, host: &str, now_unix: u64) -> Result<LeafCertificate, EgressTlsError> {
        if host.is_empty()
            || host.len() > MAX_LEAF_HOST_LENGTH
            || !host.is_ascii()
            || host
                .bytes()
                .any(|byte| !(byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'.'))
        {
            return Err(EgressTlsError::InvalidHost);
        }
        let rng = SystemRandom::new();
        let key_pkcs8 = generate_pkcs8(&rng)?;
        let key_pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &key_pkcs8, &rng)
            .map_err(|_| EgressTlsError::KeyOperation)?;
        let ca_key_pair =
            EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &self.key_pkcs8, &rng)
                .map_err(|_| EgressTlsError::KeyOperation)?;
        let spki = subject_public_key_info(key_pair.public_key().as_ref());
        let subject = name_der(host)?;
        let leaf_not_before = now_unix
            .max(self.not_before)
            .saturating_sub(NOT_BEFORE_SKEW_SECONDS)
            .max(self.not_before);
        let leaf_not_after = self.not_after.min(now_unix.saturating_add(24 * 60 * 60));
        if leaf_not_after <= leaf_not_before {
            return Err(EgressTlsError::InvalidValidity);
        }
        let mut extensions = Vec::new();
        extensions.extend(extension_der(OID_BASIC_CONSTRAINTS, true, &tlv(0x30, &[])));
        extensions.extend(extension_der(
            OID_KEY_USAGE,
            true,
            &tlv(0x03, &[0x07, 0x80]),
        ));
        extensions.extend(extension_der(
            OID_EXT_KEY_USAGE,
            false,
            &tlv(0x30, OID_SERVER_AUTH),
        ));
        extensions.extend(extension_der(
            OID_SUBJECT_ALT_NAME,
            false,
            &tlv(0x30, &tlv(0x82, host.as_bytes())),
        ));
        let extensions_der = tlv(0xA3, &tlv(0x30, &extensions));
        let tbs = tbs_certificate(
            &leaf_not_before,
            &leaf_not_after,
            &self.ca_name_der,
            &subject,
            &spki,
            &extensions_der,
            &rng,
        )?;
        let cert_der = sign_certificate(&tbs, &ca_key_pair, &rng)?;
        Ok(LeafCertificate {
            cert_der,
            key_pkcs8,
        })
    }
}

fn generate_pkcs8(rng: &SystemRandom) -> Result<Vec<u8>, EgressTlsError> {
    let document = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, rng)
        .map_err(|_| EgressTlsError::KeyOperation)?;
    Ok(document.as_ref().to_vec())
}

fn tbs_certificate(
    not_before: &u64,
    not_after: &u64,
    issuer: &[u8],
    subject: &[u8],
    spki: &[u8],
    extensions: &[u8],
    rng: &SystemRandom,
) -> Result<Vec<u8>, EgressTlsError> {
    let mut content = Vec::new();
    content.extend(tlv(0xA0, &tlv(0x02, &[0x02])));
    let mut serial = [0u8; 16];
    rng.fill(&mut serial)
        .map_err(|_| EgressTlsError::Randomness)?;
    serial[0] &= 0x7F;
    if serial.iter().all(|byte| *byte == 0) {
        serial[15] = 1;
    }
    content.extend(tlv(0x02, &serial));
    content.extend(tlv(0x30, OID_ECDSA_WITH_SHA256));
    content.extend(issuer);
    let not_before_time = utc_time(*not_before)?;
    let not_after_time = utc_time(*not_after)?;
    content.extend(tlv(0x30, &concat(&[&not_before_time, &not_after_time])));
    content.extend(subject);
    content.extend(spki);
    content.extend(extensions);
    Ok(tlv(0x30, &content))
}

fn sign_certificate(
    tbs: &[u8],
    key_pair: &EcdsaKeyPair,
    rng: &SystemRandom,
) -> Result<Vec<u8>, EgressTlsError> {
    let signature = key_pair
        .sign(rng, tbs)
        .map_err(|_| EgressTlsError::KeyOperation)?;
    let mut content = Vec::new();
    content.extend(tbs);
    content.extend(tlv(0x30, OID_ECDSA_WITH_SHA256));
    content.extend(tlv(0x03, &concat(&[&[0u8][..], signature.as_ref()])));
    Ok(tlv(0x30, &content))
}

fn subject_public_key_info(public_key: &[u8]) -> Vec<u8> {
    let algorithm = tlv(0x30, &concat(&[OID_EC_PUBLIC_KEY, OID_PRIME256V1]));
    let bit_string = tlv(0x03, &concat(&[&[0u8][..], public_key]));
    tlv(0x30, &concat(&[&algorithm, &bit_string]))
}

fn name_der(common_name: &str) -> Result<Vec<u8>, EgressTlsError> {
    if common_name.is_empty() || common_name.len() > 255 || !common_name.is_ascii() {
        return Err(EgressTlsError::InvalidHost);
    }
    let attribute = tlv(
        0x30,
        &concat(&[OID_COMMON_NAME, &tlv(0x0C, common_name.as_bytes())]),
    );
    Ok(tlv(0x30, &tlv(0x31, &attribute)))
}

fn extension_der(oid: &[u8], critical: bool, value: &[u8]) -> Vec<u8> {
    let mut content = Vec::new();
    content.extend(oid);
    if critical {
        content.extend(tlv(0x01, &[0xFF]));
    }
    content.extend(tlv(0x04, value));
    tlv(0x30, &content)
}

fn utc_time(unix: u64) -> Result<Vec<u8>, EgressTlsError> {
    let timestamp = i64::try_from(unix).map_err(|_| EgressTlsError::InvalidValidity)?;
    let datetime = time::OffsetDateTime::from_unix_timestamp(timestamp)
        .map_err(|_| EgressTlsError::InvalidValidity)?;
    let year = datetime.year();
    if !(1950..=2049).contains(&year) {
        return Err(EgressTlsError::InvalidValidity);
    }
    let rendered = format!(
        "{:02}{:02}{:02}{:02}{:02}{:02}Z",
        year % 100,
        u8::from(datetime.month()),
        datetime.day(),
        datetime.hour(),
        datetime.minute(),
        datetime.second()
    );
    Ok(tlv(0x17, rendered.as_bytes()))
}

fn tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + content.len());
    out.push(tag);
    out.extend(length_bytes(content.len()));
    out.extend_from_slice(content);
    out
}

fn length_bytes(len: usize) -> Vec<u8> {
    if len < 0x80 {
        return vec![len as u8];
    }
    let bytes = len.to_be_bytes();
    let start = bytes
        .iter()
        .position(|byte| *byte != 0)
        .unwrap_or(bytes.len() - 1);
    let mut out = Vec::with_capacity(1 + bytes.len() - start);
    out.push(0x80 | ((bytes.len() - start) as u8));
    out.extend_from_slice(&bytes[start..]);
    out
}

fn concat(parts: &[&[u8]]) -> Vec<u8> {
    let total: usize = parts.iter().map(|part| part.len()).sum();
    let mut out = Vec::with_capacity(total);
    for part in parts {
        out.extend_from_slice(part);
    }
    out
}
