// SPDX-License-Identifier: Apache-2.0

//! Validation for typed `web_fetch` / `web_search` tool configuration entries.

use std::collections::HashSet;

use serde_json::{Map, Value};

use super::common::{invalid, reject_unknown_keys, require_non_empty, require_object};
use crate::error::ApiError;

const MAX_TOOL_CONFIG_DOMAINS: usize = 64;
const MAX_DOMAIN_CHARS: usize = 255;
const MAX_USER_LOCATION_CHARS: usize = 128;

pub(super) fn validate_web_tool_extras(
    entry_object: &Map<String, Value>,
    entry_path: &str,
    tool_name: &str,
) -> Result<(), ApiError> {
    let has_allowed = entry_object
        .get("allowed_domains")
        .is_some_and(|value| !value.is_null());
    let has_blocked = entry_object
        .get("blocked_domains")
        .is_some_and(|value| !value.is_null());
    if has_allowed && has_blocked {
        return Err(invalid(format!(
            "{entry_path} cannot set both allowed_domains and blocked_domains"
        )));
    }
    let allow_path_suffix = tool_name == "web_search";
    if let Some(allowed) = entry_object.get("allowed_domains") {
        validate_domain_list(
            allowed,
            &format!("{entry_path}.allowed_domains"),
            allow_path_suffix,
        )?;
    }
    if let Some(blocked) = entry_object.get("blocked_domains") {
        validate_domain_list(
            blocked,
            &format!("{entry_path}.blocked_domains"),
            allow_path_suffix,
        )?;
    }
    if tool_name == "web_fetch"
        && let Some(max_content_tokens) = entry_object.get("max_content_tokens")
    {
        match max_content_tokens {
            Value::Null => {}
            Value::Number(number)
                if number
                    .as_u64()
                    .is_some_and(|n| n > 0 && n <= u32::MAX as u64) => {}
            _ => {
                return Err(invalid(format!(
                    "{entry_path}.max_content_tokens must be a positive integer or null"
                )));
            }
        }
    }
    if tool_name == "web_search"
        && let Some(location) = entry_object.get("user_location")
    {
        validate_user_location(location, &format!("{entry_path}.user_location"))?;
    }
    Ok(())
}

fn validate_domain_list(
    value: &Value,
    path: &str,
    allow_path_suffix: bool,
) -> Result<(), ApiError> {
    if value.is_null() {
        return Ok(());
    }
    let array = value
        .as_array()
        .ok_or_else(|| invalid(format!("{path} must be an array of domain strings")))?;
    if array.is_empty() || array.len() > MAX_TOOL_CONFIG_DOMAINS {
        return Err(invalid(format!(
            "{path} must contain 1-{MAX_TOOL_CONFIG_DOMAINS} domains"
        )));
    }
    let mut seen = HashSet::with_capacity(array.len());
    for (index, item) in array.iter().enumerate() {
        let item_path = format!("{path}.{index}");
        let Some(raw) = item.as_str() else {
            return Err(invalid(format!("{item_path} must be a string")));
        };
        let normalized = validate_domain_entry(raw, &item_path, allow_path_suffix)?;
        if !seen.insert(normalized) {
            return Err(invalid(format!("{item_path} duplicates another domain")));
        }
    }
    Ok(())
}

fn validate_domain_entry(
    raw: &str,
    path: &str,
    allow_path_suffix: bool,
) -> Result<String, ApiError> {
    if raw.contains(char::is_whitespace) {
        return Err(invalid(format!("{path} must not contain whitespace")));
    }
    let candidate = raw.strip_suffix('/').unwrap_or(raw);
    if candidate.is_empty()
        || candidate.len() > MAX_DOMAIN_CHARS
        || !candidate.is_ascii()
        || candidate.contains("://")
        || candidate.contains(':')
        || candidate.contains('*')
        || candidate.contains('?')
    {
        return Err(invalid(format!(
            "{path} must be a plain ASCII hostname without scheme, port, or wildcard"
        )));
    }
    let (host, suffix) = match candidate.split_once('/') {
        Some((host, suffix)) => {
            if !allow_path_suffix || suffix.is_empty() {
                return Err(invalid(format!(
                    "{path} must be a plain hostname without a path"
                )));
            }
            if suffix
                .chars()
                .any(|ch| matches!(ch, '#' | '$' | ',' | '|' | '^' | '!'))
            {
                return Err(invalid(format!(
                    "{path} contains an unsupported path suffix"
                )));
            }
            (host, Some(suffix))
        }
        None => (candidate, None),
    };
    let host = validate_domain_host(host, path)?;
    Ok(suffix.map_or(host.clone(), |suffix| format!("{host}/{suffix}")))
}

fn validate_domain_host(host: &str, path: &str) -> Result<String, ApiError> {
    if host.is_empty()
        || host.ends_with('.')
        || host.parse::<std::net::IpAddr>().is_ok()
        || host.len() > 253
    {
        return Err(invalid(format!(
            "{path} must be a hostname, not an IP address or trailing-dot host"
        )));
    }
    let lower = host.to_ascii_lowercase();
    let labels: Vec<&str> = lower.split('.').collect();
    if labels.len() < 2 {
        return Err(invalid(format!("{path} must be a multi-label hostname")));
    }
    for label in &labels {
        if label.is_empty()
            || label.len() > 63
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        {
            return Err(invalid(format!(
                "{path} contains an invalid hostname label"
            )));
        }
    }
    const RESERVED_SUFFIXES: [&str; 5] = [
        ".localhost",
        ".local",
        ".internal",
        ".localdomain",
        ".invalid",
    ];
    const REGISTRY_SUFFIXES: [&str; 10] = [
        "co.uk", "org.uk", "ac.uk", "gov.uk", "com.au", "co.jp", "com.cn", "com.br", "co.in",
        "co.nz",
    ];
    if lower == "localhost"
        || RESERVED_SUFFIXES
            .iter()
            .any(|suffix| lower.ends_with(suffix))
        || REGISTRY_SUFFIXES.contains(&lower.as_str())
    {
        return Err(invalid(format!(
            "{path} uses a reserved or registry-only hostname"
        )));
    }
    Ok(lower)
}

fn validate_user_location(value: &Value, path: &str) -> Result<(), ApiError> {
    if value.is_null() {
        return Ok(());
    }
    let object = require_object(value, path)?;
    let kind = require_non_empty(object, "type", path)?;
    if kind != "approximate" {
        return Err(invalid(format!("{path}.type {kind:?} is not supported")));
    }
    reject_unknown_keys(
        object,
        &["type", "city", "region", "country", "timezone"],
        path,
    )?;
    let mut specified = false;
    for field in ["city", "region", "timezone"] {
        match object.get(field) {
            None | Some(Value::Null) => {}
            Some(Value::String(text))
                if !text.is_empty() && text.chars().count() <= MAX_USER_LOCATION_CHARS =>
            {
                specified = true;
            }
            _ => {
                return Err(invalid(format!(
                    "{path}.{field} must be a non-empty string of at most {MAX_USER_LOCATION_CHARS} characters or null"
                )));
            }
        }
    }
    match object.get("country") {
        None | Some(Value::Null) => {}
        Some(Value::String(country))
            if country.len() == 2 && country.bytes().all(|byte| byte.is_ascii_uppercase()) =>
        {
            specified = true;
        }
        Some(_) => {
            return Err(invalid(format!(
                "{path}.country must be a two-letter uppercase ISO 3166-1 code or null"
            )));
        }
    }
    if !specified {
        return Err(invalid(format!(
            "{path} must set at least one of city, region, country, or timezone"
        )));
    }
    Ok(())
}
