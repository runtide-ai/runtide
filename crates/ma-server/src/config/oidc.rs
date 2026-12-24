// SPDX-License-Identifier: Apache-2.0

//! OIDC configuration validation shared with the OIDC identity normalization.

use super::*;

/// Normalizes the configured OIDC issuer with the shared ASCII-space and
/// trailing-slash rules, then validates it as a public URL.
pub(crate) fn validate_oidc_issuer(value: &str) -> Result<String, ConfigError> {
    let issuer = ma_store::identity_global::normalize_oidc_issuer(value).map_err(|error| {
        ConfigError::Invalid {
            name: ENV_OIDC_ISSUER,
            reason: error.to_string(),
        }
    })?;
    validate_public_url(ENV_OIDC_ISSUER, &issuer)?;
    Ok(issuer)
}
