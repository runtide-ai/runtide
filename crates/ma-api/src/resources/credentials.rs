// SPDX-License-Identifier: Apache-2.0

//! Credential request bodies and auth validation rules.

use serde::Deserialize;
use serde_json::{Map, Value};
use time::OffsetDateTime;

use crate::error::ApiError;

use super::common::{
    invalid, reject_unknown_keys, require_limited_string, require_non_empty, require_object,
    validate_metadata,
};

/// Request body for creating a credential.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateCredentialRequest {
    /// Authentication payload; secrets are encrypted before storage.
    pub auth: Value,
    /// Optional display name.
    #[serde(default)]
    pub display_name: Option<String>,
    /// Free-form metadata.
    #[serde(default)]
    pub metadata: Map<String, Value>,
}

impl CreateCredentialRequest {
    /// Validates the request body.
    pub fn validate(&self) -> Result<(), ApiError> {
        if let Some(display_name) = &self.display_name
            && display_name.chars().count() > 255
        {
            return Err(invalid("display_name must be at most 255 characters"));
        }
        validate_metadata(&self.metadata, "metadata", false)?;
        validate_credential_auth(&self.auth, true)
    }
}

/// Request body for updating a credential.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateCredentialRequest {
    /// Optional display name.
    #[serde(default)]
    pub display_name: Option<String>,
    /// Optional metadata replacement.
    #[serde(default)]
    pub metadata: Option<Map<String, Value>>,
    /// Optional auth update.
    #[serde(default)]
    pub auth: Option<Value>,
}

impl UpdateCredentialRequest {
    /// Validates the request.
    pub fn validate(&self) -> Result<(), ApiError> {
        if let Some(display_name) = &self.display_name
            && (display_name.is_empty() || display_name.chars().count() > 255)
        {
            return Err(invalid("display_name must be 1-255 characters"));
        }
        if let Some(metadata) = &self.metadata {
            validate_metadata(metadata, "metadata", true)?;
        }
        if let Some(auth) = &self.auth {
            validate_credential_auth(auth, false)?;
        }
        Ok(())
    }
}

fn validate_mcp_server_url(value: Option<&Value>) -> Result<(), ApiError> {
    if let Some(Value::String(url)) = value
        && crate::media::validate_media_url(url).is_err()
    {
        return Err(invalid(
            "auth.mcp_server_url must be an absolute http or https URL",
        ));
    }
    Ok(())
}

/// Validates a credential auth object for create (`create == true`) or update.
pub fn validate_credential_auth(auth: &Value, create: bool) -> Result<(), ApiError> {
    let object = require_object(auth, "auth")?;
    let kind = require_non_empty(object, "type", "auth")?;
    if !create && object.len() == 1 {
        return Err(invalid("auth update must include at least one field"));
    }
    match kind.as_str() {
        "static_bearer" => {
            reject_unknown_keys(object, &["type", "token", "mcp_server_url"], "auth")?;
            if create {
                require_limited_string(object, "token", "auth", 8192, true)?;
                require_limited_string(object, "mcp_server_url", "auth", 2047, true)?;
            } else {
                match object.get("token") {
                    None | Some(Value::Null) => {}
                    Some(Value::String(text))
                        if !text.is_empty() && text.chars().count() <= 8192 => {}
                    Some(_) => {
                        return Err(invalid(
                            "auth.token must be a non-empty string of at most 8192 characters",
                        ));
                    }
                }
                if let Some(url) = object.get("mcp_server_url")
                    && !url
                        .as_str()
                        .is_some_and(|text| !text.is_empty() && text.chars().count() <= 2047)
                {
                    return Err(invalid(
                        "auth.mcp_server_url must be a non-empty string of at most 2047 characters",
                    ));
                }
            }
            validate_mcp_server_url(object.get("mcp_server_url"))?;
            Ok(())
        }
        "mcp_oauth" => {
            reject_unknown_keys(
                object,
                &[
                    "type",
                    "mcp_server_url",
                    "access_token",
                    "expires_at",
                    "refresh",
                ],
                "auth",
            )?;
            if create {
                require_limited_string(object, "access_token", "auth", 8192, true)?;
                require_limited_string(object, "mcp_server_url", "auth", 2047, true)?;
            } else {
                match object.get("access_token") {
                    None | Some(Value::Null) => {}
                    Some(Value::String(text))
                        if !text.is_empty() && text.chars().count() <= 8192 => {}
                    Some(_) => {
                        return Err(invalid(
                            "auth.access_token must be a non-empty string of at most 8192 characters",
                        ));
                    }
                }
                if let Some(url) = object.get("mcp_server_url")
                    && !url
                        .as_str()
                        .is_some_and(|text| !text.is_empty() && text.chars().count() <= 2047)
                {
                    return Err(invalid(
                        "auth.mcp_server_url must be a non-empty string of at most 2047 characters",
                    ));
                }
            }
            validate_mcp_server_url(object.get("mcp_server_url"))?;
            match object.get("expires_at") {
                None | Some(Value::Null) => {}
                Some(Value::String(text))
                    if !text.is_empty()
                        && OffsetDateTime::parse(
                            text,
                            &time::format_description::well_known::Rfc3339,
                        )
                        .is_ok() => {}
                Some(_) => {
                    return Err(invalid(
                        "auth.expires_at must be an RFC 3339 timestamp string or null",
                    ));
                }
            }
            match object.get("refresh") {
                None if create => return Err(invalid("auth.refresh is required")),
                None => {}
                Some(Value::Null) if create => {
                    return Err(invalid("auth.refresh must be an object"));
                }
                Some(Value::Null) => {}
                Some(refresh) => validate_oauth_refresh(refresh, create)?,
            }
            Ok(())
        }
        "environment_variable" => {
            reject_unknown_keys(
                object,
                &[
                    "type",
                    "secret_name",
                    "secret_value",
                    "networking",
                    "injection_location",
                ],
                "auth",
            )?;
            if create {
                require_limited_string(object, "secret_name", "auth", 255, true)?;
                require_limited_string(object, "secret_value", "auth", 4096, true)?;
                let networking = object
                    .get("networking")
                    .ok_or_else(|| invalid("auth.networking is required"))?;
                validate_credential_networking(networking)?;
            } else {
                if let Some(name) = object.get("secret_name")
                    && !name
                        .as_str()
                        .is_some_and(|text| !text.is_empty() && text.chars().count() <= 255)
                {
                    return Err(invalid(
                        "auth.secret_name must be a non-empty string of at most 255 characters",
                    ));
                }
                match object.get("secret_value") {
                    None | Some(Value::Null) => {}
                    Some(Value::String(text))
                        if !text.is_empty() && text.chars().count() <= 4096 => {}
                    Some(_) => {
                        return Err(invalid(
                            "auth.secret_value must be a non-empty string of at most 4096 characters",
                        ));
                    }
                }
                if let Some(networking) = object.get("networking")
                    && !networking.is_null()
                {
                    validate_credential_networking(networking)?;
                }
            }
            if let Some(injection) = object.get("injection_location") {
                validate_injection_location(injection)?;
            }
            Ok(())
        }
        other => Err(invalid(format!("auth.type {other:?} is not supported"))),
    }
}

fn validate_oauth_refresh(refresh: &Value, create: bool) -> Result<(), ApiError> {
    let object = require_object(refresh, "auth.refresh")?;
    reject_unknown_keys(
        object,
        &[
            "refresh_token",
            "token_endpoint",
            "client_id",
            "scope",
            "resource",
            "token_endpoint_auth",
        ],
        "auth.refresh",
    )?;
    for (field, max, required) in [
        ("refresh_token", 4096, true),
        ("token_endpoint", 2047, true),
        ("client_id", 1024, true),
        ("scope", 8192, false),
        ("resource", 2047, false),
    ] {
        match object.get(field) {
            None if create && required => {
                return Err(invalid(format!("auth.refresh.{field} is required")));
            }
            None => {}
            Some(Value::Null) if !create => {}
            Some(Value::String(text)) if !text.is_empty() && text.chars().count() <= max => {}
            Some(_) => {
                return Err(invalid(format!(
                    "auth.refresh.{field} must be a non-empty string of at most {max} characters"
                )));
            }
        }
    }
    match object.get("token_endpoint_auth") {
        None if create => {
            return Err(invalid("auth.refresh.token_endpoint_auth is required"));
        }
        None => {}
        Some(Value::Null) if !create => {}
        Some(auth) => validate_oauth_token_endpoint_auth(auth, create)?,
    }
    Ok(())
}

fn validate_oauth_token_endpoint_auth(auth: &Value, create: bool) -> Result<(), ApiError> {
    let auth_object = require_object(auth, "auth.refresh.token_endpoint_auth")?;
    reject_unknown_keys(
        auth_object,
        &["type", "client_secret"],
        "auth.refresh.token_endpoint_auth",
    )?;
    let kind = match auth_object.get("type") {
        None if create => {
            return Err(invalid("auth.refresh.token_endpoint_auth.type is required"));
        }
        None => None,
        Some(Value::Null) if !create => None,
        Some(Value::String(kind)) if !kind.is_empty() => {
            if !matches!(
                kind.as_str(),
                "none" | "client_secret_basic" | "client_secret_post"
            ) {
                return Err(invalid(format!(
                    "auth.refresh.token_endpoint_auth.type {kind:?} is not supported"
                )));
            }
            Some(kind.clone())
        }
        Some(_) => {
            return Err(invalid(
                "auth.refresh.token_endpoint_auth.type must be a supported string",
            ));
        }
    };
    let secret = match auth_object.get("client_secret") {
        None if create
            && matches!(
                kind.as_deref(),
                Some("client_secret_basic" | "client_secret_post")
            ) =>
        {
            return Err(invalid(
                "auth.refresh.token_endpoint_auth.client_secret is required",
            ));
        }
        None => None,
        Some(Value::Null) if !create => None,
        Some(Value::String(text)) if !text.is_empty() && text.chars().count() <= 512 => Some(text),
        Some(_) => {
            return Err(invalid(
                "auth.refresh.token_endpoint_auth.client_secret must be a non-empty string of at most 512 characters",
            ));
        }
    };
    if create
        && matches!(
            kind.as_deref(),
            Some("client_secret_basic" | "client_secret_post")
        )
        && secret.is_none()
    {
        return Err(invalid(
            "auth.refresh.token_endpoint_auth.client_secret is required",
        ));
    }
    Ok(())
}

fn validate_credential_networking(networking: &Value) -> Result<(), ApiError> {
    let object = require_object(networking, "auth.networking")?;
    reject_unknown_keys(object, &["type", "allowed_hosts"], "auth.networking")?;
    let kind = require_non_empty(object, "type", "auth.networking")?;
    match kind.as_str() {
        "unrestricted" => {
            if object.contains_key("allowed_hosts") {
                return Err(invalid(
                    "auth.networking.allowed_hosts is only valid for limited networking",
                ));
            }
        }
        "limited" => {
            let hosts = object
                .get("allowed_hosts")
                .and_then(Value::as_array)
                .ok_or_else(|| invalid("auth.networking.allowed_hosts must be an array"))?;
            if hosts.len() > 16 {
                return Err(invalid(
                    "auth.networking.allowed_hosts may contain at most 16 entries",
                ));
            }
            for host in hosts {
                if !host.as_str().is_some_and(|text| !text.is_empty()) {
                    return Err(invalid(
                        "auth.networking.allowed_hosts entries must be non-empty strings",
                    ));
                }
            }
        }
        other => {
            return Err(invalid(format!(
                "auth.networking.type {other:?} is not supported"
            )));
        }
    }
    Ok(())
}

fn validate_injection_location(injection: &Value) -> Result<(), ApiError> {
    let object = require_object(injection, "auth.injection_location")?;
    reject_unknown_keys(object, &["header", "body"], "auth.injection_location")?;
    for key in ["header", "body"] {
        if let Some(value) = object.get(key)
            && !value.is_boolean()
        {
            return Err(invalid(format!(
                "auth.injection_location.{key} must be a boolean"
            )));
        }
    }
    Ok(())
}
