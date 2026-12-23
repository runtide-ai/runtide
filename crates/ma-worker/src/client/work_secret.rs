// SPDX-License-Identifier: Apache-2.0

//! Decoding of the opaque poll `secret` payload.

use base64::Engine;
use serde_json::Value;

use super::WorkerError;

/// Session token and optional claim-generation hint carried by the poll secret.
pub(super) struct DecodedWorkSecret {
    pub(super) session_token: String,
    pub(super) claim_generation: Option<i64>,
}

/// Decodes the base64url JSON poll secret.
///
/// The `claim_generation` hint is internal to Runtide. Official control planes omit it,
/// and missing, non-integer, or non-positive values decode to `None` instead of failing
/// the claim.
pub(super) fn decode_work_secret(secret: &str) -> Result<DecodedWorkSecret, WorkerError> {
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(secret)
        .map_err(|error| WorkerError::InvalidSecret(error.to_string()))?;
    let parsed: Value = serde_json::from_slice(&decoded)
        .map_err(|error| WorkerError::InvalidSecret(error.to_string()))?;
    let session_token = parsed
        .get("sessions_token")
        .and_then(Value::as_str)
        .filter(|token| !token.is_empty())
        .ok_or_else(|| WorkerError::InvalidSecret("sessions_token is missing".to_owned()))?
        .to_owned();
    let claim_generation = parsed
        .get("claim_generation")
        .and_then(Value::as_i64)
        .filter(|generation| *generation > 0);
    Ok(DecodedWorkSecret {
        session_token,
        claim_generation,
    })
}
