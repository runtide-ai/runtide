// SPDX-License-Identifier: Apache-2.0

//! Token-endpoint request building, response parsing, and secret scrubbing.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use ma_store::vaults::RotatedOAuthToken;
use serde_json::{Map, Value};
use time::OffsetDateTime;

use super::types::{OAuthCredentialState, OAuthRefreshConfig, TokenEndpointAuth};
use super::{PERMANENT_OAUTH_ERRORS, TEN_YEARS_SECONDS};

pub(super) enum ParsedExchange {
    Issued(RotatedOAuthToken),
    Failed,
    ConnectError,
}

pub(super) fn build_refresh_request(
    refresh: &OAuthRefreshConfig,
    state: &OAuthCredentialState,
) -> (String, Vec<(&'static str, String)>, Vec<String>) {
    let mut form = url::form_urlencoded::Serializer::new(String::new());
    form.append_pair("grant_type", "refresh_token");
    form.append_pair("refresh_token", &refresh.refresh_token);
    form.append_pair("client_id", &refresh.client_id);
    if let Some(scope) = refresh.scope.as_deref() {
        form.append_pair("scope", scope);
    }
    if let Some(resource) = refresh.resource.as_deref() {
        form.append_pair("resource", resource);
    }
    let mut headers = vec![
        (
            "content-type",
            "application/x-www-form-urlencoded".to_owned(),
        ),
        ("accept", "application/json".to_owned()),
    ];
    let mut header_secret = None;
    match &refresh.auth {
        TokenEndpointAuth::None => {}
        TokenEndpointAuth::ClientSecretPost(secret) => {
            form.append_pair("client_secret", secret);
        }
        TokenEndpointAuth::ClientSecretBasic(secret) => {
            let encoded_pair = format!(
                "{}:{}",
                form_encode(&refresh.client_id),
                form_encode(secret)
            );
            let header = format!("Basic {}", BASE64.encode(encoded_pair.as_bytes()));
            header_secret = Some(header.clone());
            headers.push(("authorization", header));
        }
    }
    let mut scrub = state.scrub_secrets();
    if let Some(header) = &header_secret {
        scrub.push(header.clone());
    }
    (form.finish(), headers, scrub)
}

pub(super) fn parse_token_body(text: &str, truncated: bool) -> ParsedExchange {
    if truncated {
        return ParsedExchange::ConnectError;
    }
    let Ok(value) = serde_json::from_str::<Value>(text) else {
        return ParsedExchange::ConnectError;
    };
    let Some(object) = value.as_object() else {
        return ParsedExchange::ConnectError;
    };
    let error = object.get("error").and_then(Value::as_str);
    if object.get("ok") == Some(&Value::Bool(false)) || error.is_some() {
        return if error.is_some_and(|error| PERMANENT_OAUTH_ERRORS.contains(&error)) {
            ParsedExchange::Failed
        } else {
            ParsedExchange::ConnectError
        };
    }
    let nested = object.get("authed_user").and_then(Value::as_object);
    let payload: &Map<String, Value> = if non_empty_string(object.get("access_token")).is_some() {
        object
    } else if let Some(nested) = nested
        && non_empty_string(nested.get("access_token")).is_some()
    {
        nested
    } else {
        object
    };
    let Some(access_token) = non_empty_string(payload.get("access_token")) else {
        return ParsedExchange::ConnectError;
    };
    let refresh_token = non_empty_string(payload.get("refresh_token"));
    let expires_at = payload
        .get("expires_in")
        .and_then(json_seconds)
        .map(|seconds| OffsetDateTime::now_utc() + time::Duration::seconds(seconds));
    ParsedExchange::Issued(RotatedOAuthToken {
        access_token,
        refresh_token,
        expires_at,
    })
}

pub(super) fn json_seconds(value: &Value) -> Option<i64> {
    let seconds = value
        .as_i64()
        .or_else(|| value.as_u64().and_then(|value| i64::try_from(value).ok()))?;
    if seconds < 0 {
        return None;
    }
    Some(seconds.min(TEN_YEARS_SECONDS))
}

pub(super) fn token_or_expiry_advanced(
    state: &OAuthCredentialState,
    stale_access_token: Option<&str>,
    stale_expires_at: Option<OffsetDateTime>,
) -> bool {
    if let Some(stale) = stale_access_token {
        if let Some(current) = &state.access_token
            && current != stale
        {
            return true;
        }
        if state.access_token.is_none() && !stale.is_empty() {
            return false;
        }
    }
    match (state.expires_at, stale_expires_at) {
        (Some(current), Some(stale)) => current > stale,
        (Some(_), None) => true,
        _ => false,
    }
}

pub(super) fn scrub_text(text: &str, secrets: &[String]) -> String {
    let mut variants = Vec::new();
    for secret in secrets {
        if secret.is_empty() {
            continue;
        }
        let form = form_encode(secret);
        let percent = form.replace('+', "%20");
        let json_escaped = serde_json::to_string(secret)
            .ok()
            .and_then(|quoted| {
                quoted
                    .strip_prefix('"')
                    .and_then(|value| value.strip_suffix('"'))
                    .map(str::to_owned)
            })
            .unwrap_or_default();
        for variant in [
            secret.clone(),
            form,
            percent,
            BASE64.encode(secret.as_bytes()),
            json_escaped,
        ] {
            if !variant.is_empty() {
                variants.push(variant);
            }
        }
    }
    variants.sort_by_key(|value| std::cmp::Reverse(value.len()));
    variants.dedup();
    let mut scrubbed = text.to_owned();
    for variant in variants {
        if scrubbed.contains(&variant) {
            scrubbed = scrubbed.replace(&variant, "[redacted]");
        }
    }
    scrubbed
}

pub(super) fn form_encode(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).fold(String::new(), |mut out, part| {
        out.push_str(part);
        out
    })
}

pub(super) fn non_empty_string(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
}

pub(super) fn parse_rfc3339(text: &str) -> Option<OffsetDateTime> {
    OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339).ok()
}
