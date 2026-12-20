// SPDX-License-Identifier: Apache-2.0

//! Validation helpers for agent toolset configuration objects.

use serde_json::{Map, Value};

use super::common::{
    invalid, reject_unknown_keys, require_limited_string, require_non_empty, require_object,
};
use crate::error::ApiError;

const BUILTIN_TOOL_NAMES: [&str; 8] = [
    "bash",
    "edit",
    "read",
    "write",
    "glob",
    "grep",
    "web_fetch",
    "web_search",
];

fn validate_permission_policy(value: &Value, path: &str) -> Result<(), ApiError> {
    if value.is_null() {
        return Ok(());
    }
    let object = require_object(value, path)?;
    reject_unknown_keys(object, &["type"], path)?;
    let kind = require_non_empty(object, "type", path)?;
    if !matches!(kind.as_str(), "always_allow" | "always_ask") {
        return Err(invalid(format!("{path}.type {kind:?} is not supported")));
    }
    Ok(())
}

pub(super) fn validate_tool_default_config(
    object: &Map<String, Value>,
    path: &str,
) -> Result<(), ApiError> {
    if let Some(enabled) = object.get("enabled")
        && !enabled.is_boolean()
        && !enabled.is_null()
    {
        return Err(invalid(format!("{path}.enabled must be a boolean")));
    }
    if let Some(policy) = object.get("permission_policy") {
        validate_permission_policy(policy, &format!("{path}.permission_policy"))?;
    }
    Ok(())
}

pub(super) fn validate_tool_configs(
    object: &Map<String, Value>,
    path: &str,
    builtin_only: bool,
) -> Result<(), ApiError> {
    let Some(configs) = object.get("configs") else {
        return Ok(());
    };
    let array = configs
        .as_array()
        .ok_or_else(|| invalid(format!("{path}.configs must be an array")))?;
    for (index, entry) in array.iter().enumerate() {
        let entry_path = format!("{path}.configs[{index}]");
        let entry_object = require_object(entry, &entry_path)?;
        reject_unknown_keys(
            entry_object,
            &["name", "enabled", "permission_policy"],
            &entry_path,
        )?;
        require_limited_string(entry_object, "name", &entry_path, 128, true)?;
        if builtin_only
            && !entry_object
                .get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| BUILTIN_TOOL_NAMES.contains(&name))
        {
            return Err(invalid(format!(
                "{entry_path}.name must be a supported built-in tool"
            )));
        }
        if let Some(enabled) = entry_object.get("enabled")
            && !enabled.is_boolean()
            && !enabled.is_null()
        {
            return Err(invalid(format!("{entry_path}.enabled must be a boolean")));
        }
        if let Some(policy) = entry_object.get("permission_policy") {
            validate_permission_policy(policy, &format!("{entry_path}.permission_policy"))?;
        }
    }
    Ok(())
}
