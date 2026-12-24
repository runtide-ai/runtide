// SPDX-License-Identifier: Apache-2.0

//! OIDC JWT verification and JWKS caching.

use std::fmt;
use std::time::{Duration, Instant};

use base64::Engine;
use jsonwebtoken::errors::ErrorKind;
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use ma_tls::ensure_crypto_provider;
use serde_json::Value;
use time::OffsetDateTime;
use tokio::sync::{Mutex, RwLock};

use crate::config::OidcConfig;

const JWKS_CACHE_TTL: Duration = Duration::from_secs(300);
const JWKS_REFRESH_COOLDOWN: Duration = Duration::from_secs(30);
const OIDC_HTTP_TIMEOUT: Duration = Duration::from_secs(10);

/// Errors returned by OIDC JWT verification.
#[derive(Debug, thiserror::Error)]
pub enum OidcError {
    /// OIDC configuration or HTTP client setup failed.
    #[error("invalid OIDC configuration: {0}")]
    Config(String),
    /// Fetching or parsing the JWKS document failed.
    #[error("failed to fetch JWKS: {0}")]
    Jwks(String),
    /// The presented bearer token is invalid.
    #[error("invalid OIDC token: {0}")]
    Token(String),
}

/// Verified OIDC claims mapped to internal principal inputs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OidcClaims {
    /// Verified issuer after the shared ASCII normalization.
    pub issuer: String,
    /// Verified external subject after the shared ASCII normalization.
    pub subject: String,
    /// Optional workspace claim value.
    pub workspace_id: Option<String>,
    /// Optional human-readable display name.
    pub display_name: Option<String>,
    /// Optional claimed email display metadata.
    pub email: Option<String>,
}

#[derive(Debug, Clone)]
struct JwkKey {
    kid: Option<String>,
    n: Vec<u8>,
    e: Vec<u8>,
}

#[derive(Debug, Clone)]
struct CachedJwks {
    keys: Vec<JwkKey>,
    fetched_at: Instant,
}

/// Generic RS256 JWKS-backed bearer token verifier.
pub struct OidcVerifier {
    config: OidcConfig,
    client: reqwest::Client,
    jwks: RwLock<Option<CachedJwks>>,
    refresh_lock: Mutex<()>,
}

impl fmt::Debug for OidcVerifier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OidcVerifier")
            .field("issuer", &self.config.issuer)
            .field("audience", &self.config.audience)
            .field("jwks_uri", &self.config.jwks_uri)
            .finish_non_exhaustive()
    }
}

impl OidcVerifier {
    /// Creates a verifier for `config`, normalizing the configured issuer with
    /// the shared OIDC identity normalization. The normalized issuer is cached
    /// in `config.issuer` and reused for every claim validation.
    pub fn new(mut config: OidcConfig) -> Result<Self, OidcError> {
        ensure_crypto_provider();
        config.issuer = ma_store::identity_global::normalize_oidc_issuer(&config.issuer)
            .map_err(|error| OidcError::Config(error.to_string()))?;
        let parsed = url::Url::parse(&config.jwks_uri)
            .map_err(|error| OidcError::Config(format!("invalid JWKS URI: {error}")))?;
        if !matches!(parsed.scheme(), "http" | "https") || parsed.host().is_none() {
            return Err(OidcError::Config(
                "JWKS URI must use http or https".to_owned(),
            ));
        }
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(OIDC_HTTP_TIMEOUT)
            .build()
            .map_err(|error| OidcError::Config(error.to_string()))?;
        Ok(Self {
            config,
            client,
            jwks: RwLock::new(None),
            refresh_lock: Mutex::new(()),
        })
    }

    /// Returns the verifier's configuration.
    #[must_use]
    pub fn config(&self) -> &OidcConfig {
        &self.config
    }

    /// Verifies token signature and claims against the configured issuer,
    /// audience, JWKS, and claim mappings.
    pub async fn verify(&self, token: &str) -> Result<OidcClaims, OidcError> {
        let header = jsonwebtoken::decode_header(token)
            .map_err(|_| OidcError::Token("malformed JWT".to_owned()))?;
        if header.alg != Algorithm::RS256 {
            return Err(OidcError::Token("unsupported JWT algorithm".to_owned()));
        }
        let kid = header.kid.as_deref();
        let validation = self.validation();

        let (keys, age) = self.keys(false).await?;
        if let Some(outcome) = self.verify_with_keys(token, &keys, kid, &validation) {
            return outcome;
        }
        // No key produced a valid signature, so refresh once on key rotation
        // or an unknown `kid`, but never more often than the cooldown; this
        // prevents per-request JWKS fetches by unauthenticated tokens
        // carrying arbitrary `kid` values.
        if age >= JWKS_REFRESH_COOLDOWN {
            let (keys, _) = self.keys(true).await?;
            if let Some(outcome) = self.verify_with_keys(token, &keys, kid, &validation) {
                return outcome;
            }
        }
        Err(OidcError::Token(
            "JWT signature verification failed".to_owned(),
        ))
    }

    /// Validation configuration for `jsonwebtoken`: RS256 only, with every
    /// standard claim check disabled so the library is used purely for JWS
    /// integrity (compact serialization, header algorithm, RS256 signature).
    /// Standard claims (`iss`, `aud`, `exp`, `nbf`) and custom claims are
    /// validated once, authoritatively, by [`validate_claims`].
    pub(super) fn validation(&self) -> Validation {
        let mut validation = Validation::new(Algorithm::RS256);
        validation.leeway = 0;
        validation.validate_exp = false;
        validation.validate_nbf = false;
        validation.validate_aud = false;
        validation.required_spec_claims.clear();
        validation
    }

    /// Attempts to verify `token` against the candidate keys. Returns
    /// `Some(result)` once a key produced a valid signature (the result then
    /// comes from [`validate_claims`]) or a decode failure that is independent
    /// of key selection, and `None` when no key matched so the caller may
    /// refresh the JWKS.
    fn verify_with_keys(
        &self,
        token: &str,
        keys: &[JwkKey],
        kid: Option<&str>,
        validation: &Validation,
    ) -> Option<Result<OidcClaims, OidcError>> {
        for key in keys {
            // Key selection mirrors the previous behaviour: when the token
            // carries a `kid` only the key with that id is a candidate; when
            // it is absent every usable key is considered.
            if kid.is_some() && key.kid.as_deref() != kid {
                continue;
            }
            // Restore the prior `ring` `RSA_PKCS1_2048_8192_SHA256` window,
            // which accepted only 2048..=8192-bit RSA moduli; `jsonwebtoken`
            // accepts any parseable key, so short/oversized keys are skipped
            // here exactly as `ring` rejected them at verification time.
            if !rsa_modulus_supported(&key.n) {
                continue;
            }
            let decoding_key = DecodingKey::from_rsa_raw_components(&key.n, &key.e);
            match jsonwebtoken::decode::<Value>(token, &decoding_key, validation) {
                Ok(data) => return Some(validate_claims(&self.config, &data.claims)),
                Err(error) => {
                    if matches!(
                        error.kind(),
                        ErrorKind::InvalidSignature
                            | ErrorKind::InvalidRsaKey(_)
                            | ErrorKind::InvalidKeyFormat
                    ) {
                        continue;
                    }
                    // Signature passed but the payload is not a decodable JWT
                    // claims object; not a key-rotation signal.
                    return Some(Err(OidcError::Token("invalid OIDC token".to_owned())));
                }
            }
        }
        None
    }

    async fn keys(&self, force_refresh: bool) -> Result<(Vec<JwkKey>, Duration), OidcError> {
        if !force_refresh {
            let guard = self.jwks.read().await;
            if let Some(cache) = guard.as_ref() {
                let age = cache.fetched_at.elapsed();
                if age < JWKS_CACHE_TTL {
                    return Ok((cache.keys.clone(), age));
                }
            }
        }
        let _refresh_guard = self.refresh_lock.lock().await;
        let guard = self.jwks.read().await;
        if let Some(cache) = guard.as_ref() {
            let age = cache.fetched_at.elapsed();
            if (!force_refresh && age < JWKS_CACHE_TTL)
                || (force_refresh && age < JWKS_REFRESH_COOLDOWN)
            {
                return Ok((cache.keys.clone(), age));
            }
        }
        drop(guard);
        let fresh = self.fetch_jwks().await?;
        let keys = fresh.keys.clone();
        *self.jwks.write().await = Some(fresh);
        Ok((keys, Duration::ZERO))
    }

    async fn fetch_jwks(&self) -> Result<CachedJwks, OidcError> {
        let response = self
            .client
            .get(&self.config.jwks_uri)
            .send()
            .await
            .map_err(|error| OidcError::Jwks(error.to_string()))?;
        if !response.status().is_success() {
            return Err(OidcError::Jwks(format!(
                "JWKS endpoint returned HTTP {}",
                response.status()
            )));
        }
        let payload: Value = response
            .json()
            .await
            .map_err(|error| OidcError::Jwks(error.to_string()))?;
        let entries = payload
            .get("keys")
            .and_then(Value::as_array)
            .ok_or_else(|| OidcError::Jwks("JWKS document has no keys array".to_owned()))?;
        let mut keys = Vec::new();
        for entry in entries {
            if entry.get("kty").and_then(Value::as_str) != Some("RSA") {
                continue;
            }
            if let Some(alg) = entry.get("alg").and_then(Value::as_str)
                && alg != "RS256"
            {
                continue;
            }
            if let Some(use_) = entry.get("use").and_then(Value::as_str)
                && use_ != "sig"
            {
                continue;
            }
            let Some(n_raw) = entry.get("n").and_then(Value::as_str) else {
                continue;
            };
            let Some(e_raw) = entry.get("e").and_then(Value::as_str) else {
                continue;
            };
            let Ok(n) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(n_raw) else {
                continue;
            };
            let Ok(e) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(e_raw) else {
                continue;
            };
            if n.is_empty() || e.is_empty() {
                continue;
            }
            keys.push(JwkKey {
                kid: entry.get("kid").and_then(Value::as_str).map(str::to_owned),
                n,
                e,
            });
        }
        if keys.is_empty() {
            return Err(OidcError::Jwks(
                "JWKS document has no usable RS256 keys".to_owned(),
            ));
        }
        Ok(CachedJwks {
            keys,
            fetched_at: Instant::now(),
        })
    }
}

/// Whether an RSA modulus falls in the 2048..=8192-bit window the previous
/// `ring` `RSA_PKCS1_2048_8192_SHA256` verification accepted (256..=1024 bytes).
pub(super) fn rsa_modulus_supported(n: &[u8]) -> bool {
    (256..=1024).contains(&n.len())
}

fn json_timestamp(value: &Value) -> Option<i64> {
    if let Some(value) = value.as_i64() {
        return Some(value);
    }
    if let Some(value) = value.as_u64() {
        return i64::try_from(value).ok();
    }
    value.as_f64().filter(|v| v.is_finite()).map(|v| v as i64)
}

/// Validates payload claims against `config`.
///
/// `config.issuer` must already be normalized by [`OidcVerifier::new`] (or the
/// shared identity normalization helper); only the presented `iss` claim is
/// normalized here.
pub(super) fn validate_claims(
    config: &OidcConfig,
    payload: &Value,
) -> Result<OidcClaims, OidcError> {
    let raw_issuer = payload
        .get("iss")
        .and_then(Value::as_str)
        .ok_or_else(|| OidcError::Token("missing iss claim".to_owned()))?;
    let issuer = ma_store::identity_global::normalize_oidc_issuer(raw_issuer)
        .map_err(|_| OidcError::Token("invalid iss claim".to_owned()))?;
    if issuer != config.issuer {
        return Err(OidcError::Token("issuer mismatch".to_owned()));
    }
    let audience_ok = match payload.get("aud") {
        Some(Value::String(audience)) => audience == &config.audience,
        Some(Value::Array(audiences)) => audiences
            .iter()
            .any(|value| value.as_str() == Some(config.audience.as_str())),
        _ => false,
    };
    if !audience_ok {
        return Err(OidcError::Token("audience mismatch".to_owned()));
    }
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let exp = payload
        .get("exp")
        .and_then(json_timestamp)
        .ok_or_else(|| OidcError::Token("missing exp claim".to_owned()))?;
    if exp <= now {
        return Err(OidcError::Token("token is expired".to_owned()));
    }
    if let Some(nbf) = payload.get("nbf") {
        let nbf =
            json_timestamp(nbf).ok_or_else(|| OidcError::Token("invalid nbf claim".to_owned()))?;
        if nbf > now {
            return Err(OidcError::Token("token is not yet valid".to_owned()));
        }
    }
    let raw_subject = payload
        .get(&config.subject_claim)
        .and_then(Value::as_str)
        .ok_or_else(|| OidcError::Token("missing subject claim".to_owned()))?;
    let subject = ma_store::identity_global::normalize_oidc_subject(raw_subject)
        .map_err(|_| OidcError::Token("invalid subject claim".to_owned()))?;
    let workspace_id = match payload.get(&config.workspace_claim) {
        None | Some(Value::Null) => None,
        Some(Value::String(value)) if !value.trim().is_empty() => Some(value.trim().to_owned()),
        Some(_) => {
            return Err(OidcError::Token(
                "workspace claim must be a non-empty string".to_owned(),
            ));
        }
    };
    let display_name = ["name", "preferred_username", "email"]
        .into_iter()
        .find_map(|key| {
            payload
                .get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
        });
    let email = payload
        .get("email")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    Ok(OidcClaims {
        issuer,
        subject,
        workspace_id,
        display_name,
        email,
    })
}
