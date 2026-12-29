// SPDX-License-Identifier: Apache-2.0

//! Wire request types and validation rules for sessions, events, resources, and threads.
//!
//! This module is the wire surface for session-adjacent bodies: the shared JSON
//! shape helpers and limits live here, while request bodies, resource attachment
//! parameters, and event parsing live in submodules that are re-exported below so
//! callers keep using `ma_api::sessions::*`.

mod agent;
mod content;
mod events;
mod present;
mod requests;
mod resource_params;
#[cfg(test)]
mod tests;

pub use self::agent::{AgentReference, parse_agent_reference};
pub use self::events::{
    ParsedEvent, SendEventsRequest, parse_deployment_initial_events, parse_send_events,
};
pub use self::present::Present;
pub use self::requests::{
    CreateSessionRequest, SessionUpdate, UpdateSessionRequest, UpdateSessionResourceRequest,
};
pub use self::resource_params::SessionResourceParams;

pub(crate) use self::events::parse_event_params;

use serde_json::{Map, Value};

use crate::error::ApiError;

/// Maximum metadata pairs on a session.
pub const MAX_SESSION_METADATA_PAIRS: usize = 16;
/// Maximum metadata key length.
pub const MAX_SESSION_METADATA_KEY: usize = 64;
/// Maximum metadata value length.
pub const MAX_SESSION_METADATA_VALUE: usize = 512;
/// Maximum initial events on session creation.
pub const MAX_INITIAL_EVENTS: usize = 50;
/// Maximum events accepted in one send-events request.
pub const MAX_SEND_EVENTS: usize = 1000;

fn invalid(message: impl Into<String>) -> ApiError {
    ApiError::InvalidRequest(message.into())
}

fn require_object<'a>(value: &'a Value, path: &str) -> Result<&'a Map<String, Value>, ApiError> {
    value
        .as_object()
        .ok_or_else(|| invalid(format!("{path} must be an object")))
}

fn require_string(
    object: &Map<String, Value>,
    field: &str,
    path: &str,
) -> Result<String, ApiError> {
    object
        .get(field)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| invalid(format!("{path}.{field} must be a string")))
}

fn require_non_empty(
    object: &Map<String, Value>,
    field: &str,
    path: &str,
) -> Result<String, ApiError> {
    let value = require_string(object, field, path)?;
    if value.is_empty() {
        return Err(invalid(format!("{path}.{field} must not be empty")));
    }
    Ok(value)
}

fn reject_unknown_keys(
    object: &Map<String, Value>,
    allowed: &[&str],
    path: &str,
) -> Result<(), ApiError> {
    for key in object.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(invalid(format!("{path}.{key} is not supported")));
        }
    }
    Ok(())
}

fn validate_metadata_value(
    metadata: &Map<String, Value>,
    path: &str,
    allow_null: bool,
) -> Result<(), ApiError> {
    if metadata.len() > MAX_SESSION_METADATA_PAIRS {
        return Err(invalid(format!(
            "{path} must contain at most {MAX_SESSION_METADATA_PAIRS} pairs"
        )));
    }
    for (key, value) in metadata {
        if key.is_empty() || key.chars().count() > MAX_SESSION_METADATA_KEY {
            return Err(invalid(format!(
                "{path} keys must be 1-{MAX_SESSION_METADATA_KEY} characters"
            )));
        }
        match value {
            Value::String(text) if text.chars().count() <= MAX_SESSION_METADATA_VALUE => {}
            Value::Null if allow_null => {}
            _ => {
                return Err(invalid(format!(
                    "{path}.{key} must be a string of at most {MAX_SESSION_METADATA_VALUE} characters"
                )));
            }
        }
    }
    Ok(())
}
