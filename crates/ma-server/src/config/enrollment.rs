// SPDX-License-Identifier: Apache-2.0

//! Public base URL parsing for absolute server URLs and enrollment links.

use super::env::optional;
use super::*;

fn parse_base_url(raw: String, env: &'static str) -> Result<String, ConfigError> {
    let base = raw.trim().trim_end_matches('/').to_owned();
    let parsed = url::Url::parse(&base).map_err(|error| ConfigError::Invalid {
        name: env,
        reason: error.to_string(),
    })?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(ConfigError::Invalid {
            name: env,
            reason: "must be an http or https URL without credentials, query, or fragment"
                .to_owned(),
        });
    }
    Ok(base)
}

/// Resolves the public server base URL and the environment variable that supplied it.
pub(super) fn parse_server_base_url<F>(lookup: &F) -> Result<(String, &'static str), ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let (raw, env) = match optional(lookup, ENV_SERVER_BASE_URL) {
        Some(value) => (value, ENV_SERVER_BASE_URL),
        None => match optional(lookup, ENV_CLI_BASE_URL) {
            Some(value) => (value, ENV_CLI_BASE_URL),
            None => (DEFAULT_SERVER_BASE_URL.to_owned(), ENV_SERVER_BASE_URL),
        },
    };
    Ok((parse_base_url(raw, env)?, env))
}

/// Resolves the enrollment-link base URL, falling back to the server base URL.
pub(super) fn parse_enrollment_base_url<F>(
    lookup: &F,
    server_base_url: &str,
    server_base_url_env: &'static str,
) -> Result<(String, &'static str), ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    match optional(lookup, ENV_ENROLLMENT_BASE_URL) {
        Some(value) => Ok((
            parse_base_url(value, ENV_ENROLLMENT_BASE_URL)?,
            ENV_ENROLLMENT_BASE_URL,
        )),
        None => Ok((server_base_url.to_owned(), server_base_url_env)),
    }
}
