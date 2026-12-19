// SPDX-License-Identifier: Apache-2.0

//! Deployment request bodies, validation rules, and schedule helpers.

use std::collections::HashSet;

use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::error::ApiError;
use crate::schedule::{self, CronSchedule};
use crate::sessions::{Present, SessionResourceParams, parse_deployment_initial_events};

use super::common::{invalid, reject_unknown_keys, require_non_empty, validate_metadata};

/// Maximum number of vault IDs a deployment may reference.
pub const MAX_DEPLOYMENT_VAULT_IDS: usize = 50;
/// Maximum number of resources a deployment may attach.
pub const MAX_DEPLOYMENT_RESOURCES: usize = 500;
/// Maximum number of initial events a deployment may send.
pub const MAX_DEPLOYMENT_INITIAL_EVENTS: usize = 50;

/// Parsed deployment agent selector.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeploymentAgentSelector {
    /// Agent ID.
    pub id: String,
    /// Explicit version, or `None` to pin the latest version.
    pub version: Option<i32>,
}

/// Parses the deployment `agent` union (ID string or `agent` object).
pub fn parse_deployment_agent(value: &Value) -> Result<DeploymentAgentSelector, ApiError> {
    match value {
        Value::String(id) => {
            if id.is_empty() || id.chars().count() > 128 {
                return Err(invalid("agent must be 1-128 characters"));
            }
            Ok(DeploymentAgentSelector {
                id: id.clone(),
                version: None,
            })
        }
        Value::Object(object) => {
            reject_unknown_keys(object, &["type", "id", "version"], "agent")?;
            let kind = require_non_empty(object, "type", "agent")?;
            if kind != "agent" {
                return Err(invalid(format!("agent.type {kind:?} is not supported")));
            }
            let id = require_non_empty(object, "id", "agent")?;
            if id.chars().count() > 128 {
                return Err(invalid("agent.id must be at most 128 characters"));
            }
            let version = match object.get("version") {
                None => None,
                Some(value) => {
                    let version = value
                        .as_i64()
                        .ok_or_else(|| invalid("agent.version must be an integer"))?;
                    if version < 1 || version > i64::from(i32::MAX) {
                        return Err(invalid("agent.version must be >= 1"));
                    }
                    Some(i32::try_from(version).unwrap_or(i32::MAX))
                }
            };
            Ok(DeploymentAgentSelector { id, version })
        }
        _ => Err(invalid("agent must be a string or object")),
    }
}

/// Schedule parameters for deployment create and update.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeploymentScheduleParams {
    /// Discriminator; only `cron` is supported.
    #[serde(rename = "type")]
    pub kind: String,
    /// 5-field POSIX cron expression.
    pub expression: String,
    /// IANA timezone identifier.
    pub timezone: String,
}

impl DeploymentScheduleParams {
    /// Validates the schedule and returns its parsed parser.
    pub fn parse(&self) -> Result<CronSchedule, ApiError> {
        if self.kind != "cron" {
            return Err(invalid(format!(
                "schedule.type {:?} is not supported",
                self.kind
            )));
        }
        schedule::parse_schedule(&self.expression, &self.timezone)
            .map_err(|message| invalid(format!("invalid deployment schedule: {message}")))
    }

    /// Validates the schedule shape and values.
    pub fn validate(&self) -> Result<(), ApiError> {
        self.parse().map(|_| ())
    }
}

/// Request body for creating a deployment.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateDeploymentRequest {
    /// Human-readable name.
    pub name: String,
    /// Optional description.
    #[serde(default)]
    pub description: Option<String>,
    /// Agent ID string or `{type: "agent", id, version?}` object.
    pub agent: Value,
    /// Environment ID.
    pub environment_id: String,
    /// Vault IDs.
    #[serde(default)]
    pub vault_ids: Vec<String>,
    /// Initial events.
    pub initial_events: Vec<Value>,
    /// Session resources.
    #[serde(default)]
    pub resources: Vec<SessionResourceParams>,
    /// Metadata map.
    #[serde(default)]
    pub metadata: Map<String, Value>,
    /// Optional cron schedule.
    #[serde(default)]
    pub schedule: Option<DeploymentScheduleParams>,
}

impl CreateDeploymentRequest {
    /// Validates this request against the pinned wire contract.
    pub fn validate(&self) -> Result<(), ApiError> {
        validate_deployment_name(&self.name)?;
        if let Some(description) = &self.description
            && description.chars().count() > 2048
        {
            return Err(invalid("description must be at most 2048 characters"));
        }
        parse_deployment_agent(&self.agent)?;
        validate_environment_id(&self.environment_id)?;
        validate_vault_ids(&self.vault_ids)?;
        parse_deployment_initial_events(&self.initial_events)?;
        validate_deployment_resources(&self.resources)?;
        validate_metadata(&self.metadata, "metadata", false)?;
        if let Some(schedule) = &self.schedule {
            schedule.validate()?;
        }
        Ok(())
    }

    /// Returns the public resource configuration array (without credentials).
    pub fn resource_configs(&self) -> Vec<Value> {
        self.resources.iter().map(session_resource_config).collect()
    }

    /// Returns `(resource_index, authorization_token)` pairs for write-only credentials.
    pub fn resource_secrets(&self) -> Vec<(i32, String)> {
        resource_secrets(&self.resources)
    }
}

/// Request body for updating a deployment; omitted fields preserve stored values.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateDeploymentRequest {
    /// New name; cannot be cleared.
    #[serde(default)]
    pub name: Present<String>,
    /// Description; `null` or empty string clears.
    #[serde(default)]
    pub description: Present<String>,
    /// New agent; cannot be cleared.
    #[serde(default)]
    pub agent: Present<Value>,
    /// New environment ID; cannot be cleared.
    #[serde(default)]
    pub environment_id: Present<String>,
    /// Full vault ID replacement; `null` or `[]` clears.
    #[serde(default)]
    pub vault_ids: Present<Vec<String>>,
    /// Full initial events replacement; cannot be cleared.
    #[serde(default)]
    pub initial_events: Present<Vec<Value>>,
    /// Full resource replacement; `null` or `[]` clears.
    #[serde(default)]
    pub resources: Present<Vec<SessionResourceParams>>,
    /// Metadata patch; `null` clears all.
    #[serde(default)]
    pub metadata: Present<Map<String, Value>>,
    /// Full schedule replacement; `null` clears.
    #[serde(default)]
    pub schedule: Present<DeploymentScheduleParams>,
}

impl UpdateDeploymentRequest {
    /// Validates every provided update field.
    pub fn validate(&self) -> Result<(), ApiError> {
        if self.name.present {
            let name = self
                .name
                .value
                .as_deref()
                .ok_or_else(|| invalid("name must be a non-empty string"))?;
            validate_deployment_name(name)?;
        }
        if self.description.present
            && let Some(description) = &self.description.value
            && description.chars().count() > 2048
        {
            return Err(invalid("description must be at most 2048 characters"));
        }
        if self.agent.present {
            let agent = self
                .agent
                .value
                .as_ref()
                .ok_or_else(|| invalid("agent must not be null"))?;
            parse_deployment_agent(agent)?;
        }
        if self.environment_id.present {
            let environment_id = self
                .environment_id
                .value
                .as_deref()
                .ok_or_else(|| invalid("environment_id must not be null"))?;
            validate_environment_id(environment_id)?;
        }
        if self.vault_ids.present
            && let Some(vault_ids) = &self.vault_ids.value
        {
            validate_vault_ids(vault_ids)?;
        }
        if self.initial_events.present {
            let events = self
                .initial_events
                .value
                .as_ref()
                .ok_or_else(|| invalid("initial_events must not be null"))?;
            parse_deployment_initial_events(events)?;
        }
        if self.resources.present
            && let Some(resources) = &self.resources.value
        {
            validate_deployment_resources(resources)?;
        }
        if self.metadata.present
            && let Some(metadata) = &self.metadata.value
        {
            validate_metadata(metadata, "metadata", true)?;
        }
        if self.schedule.present
            && let Some(schedule) = &self.schedule.value
        {
            schedule.validate()?;
        }
        Ok(())
    }

    /// Returns public resource configs when `resources` is present.
    pub fn resource_configs(&self) -> Option<Vec<Value>> {
        self.resources
            .value
            .as_ref()
            .map(|resources| resources.iter().map(session_resource_config).collect())
    }

    /// Returns `(resource_index, authorization_token)` pairs when `resources` is present.
    pub fn resource_secrets(&self) -> Vec<(i32, String)> {
        self.resources
            .value
            .as_deref()
            .map(resource_secrets)
            .unwrap_or_default()
    }
}

fn validate_deployment_name(name: &str) -> Result<(), ApiError> {
    if name.trim().is_empty() || name.chars().count() > 256 {
        return Err(invalid("name must be 1-256 characters"));
    }
    Ok(())
}

fn validate_environment_id(value: &str) -> Result<(), ApiError> {
    if value.is_empty() || value.chars().count() > 128 {
        return Err(invalid("environment_id must be 1-128 characters"));
    }
    Ok(())
}

fn validate_vault_ids(vault_ids: &[String]) -> Result<(), ApiError> {
    if vault_ids.len() > MAX_DEPLOYMENT_VAULT_IDS {
        return Err(invalid(format!(
            "vault_ids must contain at most {MAX_DEPLOYMENT_VAULT_IDS} entries"
        )));
    }
    let mut seen = HashSet::with_capacity(vault_ids.len());
    for vault_id in vault_ids {
        if vault_id.is_empty() {
            return Err(invalid("vault_ids entries must not be empty"));
        }
        if !seen.insert(vault_id.as_str()) {
            return Err(invalid(format!(
                "vault_ids contains duplicate entry {vault_id:?}"
            )));
        }
    }
    Ok(())
}

fn validate_deployment_resources(resources: &[SessionResourceParams]) -> Result<(), ApiError> {
    if resources.len() > MAX_DEPLOYMENT_RESOURCES {
        return Err(invalid(format!(
            "resources must contain at most {MAX_DEPLOYMENT_RESOURCES} entries"
        )));
    }
    let mut mount_paths = HashSet::new();
    let mut memory_store_ids = HashSet::new();
    for resource in resources {
        resource.validate()?;
        if let Some(mount_path) = &resource.mount_path
            && !mount_paths.insert(mount_path.as_str())
        {
            return Err(invalid(format!(
                "resource mount_path {mount_path:?} is already in use"
            )));
        }
        if resource.kind == "memory_store"
            && let Some(store_id) = &resource.memory_store_id
            && !memory_store_ids.insert(store_id.as_str())
        {
            return Err(invalid(format!(
                "memory store {store_id:?} is attached more than once"
            )));
        }
    }
    Ok(())
}

fn session_resource_config(resource: &SessionResourceParams) -> Value {
    let mut object = Map::new();
    object.insert("type".to_owned(), Value::String(resource.kind.clone()));
    match resource.kind.as_str() {
        "file" => {
            if let Some(file_id) = &resource.file_id {
                object.insert("file_id".to_owned(), Value::String(file_id.clone()));
            }
            if let Some(mount_path) = &resource.mount_path {
                object.insert("mount_path".to_owned(), Value::String(mount_path.clone()));
            }
        }
        "memory_store" => {
            if let Some(store_id) = &resource.memory_store_id {
                object.insert(
                    "memory_store_id".to_owned(),
                    Value::String(store_id.clone()),
                );
            }
            if let Some(access) = &resource.access {
                object.insert("access".to_owned(), Value::String(access.clone()));
            }
            if let Some(instructions) = &resource.instructions {
                object.insert(
                    "instructions".to_owned(),
                    Value::String(instructions.clone()),
                );
            }
        }
        "github_repository" => {
            if let Some(url) = &resource.url {
                object.insert("url".to_owned(), Value::String(url.clone()));
            }
            if let Some(mount_path) = &resource.mount_path {
                object.insert("mount_path".to_owned(), Value::String(mount_path.clone()));
            }
            if let Some(checkout) = &resource.checkout {
                object.insert("checkout".to_owned(), checkout.clone());
            }
        }
        _ => {}
    }
    Value::Object(object)
}

fn resource_secrets(resources: &[SessionResourceParams]) -> Vec<(i32, String)> {
    resources
        .iter()
        .enumerate()
        .filter_map(|(index, resource)| {
            if resource.kind != "github_repository" {
                return None;
            }
            resource
                .authorization_token
                .as_ref()
                .map(|token| (i32::try_from(index).unwrap_or(i32::MAX), token.clone()))
        })
        .collect()
}

/// Returns whether a deployment run error type auto-pauses a scheduled deployment.
#[must_use]
pub fn run_error_auto_pauses(error_type: &str) -> bool {
    !matches!(
        error_type,
        "session_rate_limited_error" | "session_creation_rejected_error"
    )
}

/// Builds the wire JSON for a run error.
#[must_use]
pub fn run_error_json(error_type: &str, message: &str) -> Value {
    json!({ "type": error_type, "message": message })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_body() -> Value {
        json!({
            "name": "Daily report",
            "agent": "agent_1",
            "environment_id": "env_1",
            "initial_events": [
                {"type": "user.message", "content": [{"type": "text", "text": "run"}]}
            ]
        })
    }

    #[test]
    fn create_request_rejects_unknown_fields_including_budget() {
        let request: CreateDeploymentRequest =
            serde_json::from_value(create_body()).expect("shape");
        assert!(request.validate().is_ok());
        let mut body = create_body();
        body["budget"] = json!({"max_tokens": 100});
        assert!(serde_json::from_value::<CreateDeploymentRequest>(body).is_err());
    }

    #[test]
    fn create_request_validates_limits_and_schedule() {
        let mut body = create_body();
        body["vault_ids"] = json!(vec!["vlt_a"; 51]);
        let request: CreateDeploymentRequest = serde_json::from_value(body).expect("shape");
        assert!(request.validate().is_err());

        let mut body = create_body();
        body["vault_ids"] = json!(["vlt_a", "vlt_a"]);
        let request: CreateDeploymentRequest = serde_json::from_value(body).expect("shape");
        assert!(request.validate().is_err());

        let mut body = create_body();
        body["initial_events"] = json!([]);
        let request: CreateDeploymentRequest = serde_json::from_value(body).expect("shape");
        assert!(request.validate().is_err());

        let mut body = create_body();
        body["schedule"] = json!({
            "type": "cron",
            "expression": "0 9 * * 1-5",
            "timezone": "America/Los_Angeles"
        });
        let request: CreateDeploymentRequest = serde_json::from_value(body).expect("shape");
        assert!(request.validate().is_ok());

        let mut body = create_body();
        body["schedule"] = json!({
            "type": "cron",
            "expression": "bad cron",
            "timezone": "UTC"
        });
        let request: CreateDeploymentRequest = serde_json::from_value(body).expect("shape");
        assert!(request.validate().is_err());
    }

    #[test]
    fn initial_events_allow_system_message_only_after_user_message() {
        let mut body = create_body();
        body["initial_events"] = json!([
            {"type": "user.message", "content": [{"type": "text", "text": "run"}]},
            {"type": "system.message", "content": [{"type": "text", "text": "context"}]}
        ]);
        let request: CreateDeploymentRequest = serde_json::from_value(body).expect("shape");
        assert!(request.validate().is_ok());

        let mut body = create_body();
        body["initial_events"] = json!([
            {"type": "system.message", "content": [{"type": "text", "text": "context"}]}
        ]);
        let request: CreateDeploymentRequest = serde_json::from_value(body).expect("shape");
        assert!(request.validate().is_err());
    }

    #[test]
    fn resources_strip_authorization_token_from_configs() {
        let mut body = create_body();
        body["resources"] = json!([{
            "type": "github_repository",
            "url": "https://github.com/example/repo.git",
            "authorization_token": "ghp_secret",
            "mount_path": "/workspace/repo"
        }]);
        let request: CreateDeploymentRequest = serde_json::from_value(body).expect("shape");
        assert!(request.validate().is_ok());
        let configs = request.resource_configs();
        assert_eq!(configs.len(), 1);
        assert!(configs[0].get("authorization_token").is_none());
        assert_eq!(configs[0]["url"], "https://github.com/example/repo.git");
        assert_eq!(
            request.resource_secrets(),
            vec![(0, "ghp_secret".to_owned())]
        );
    }

    #[test]
    fn update_request_validation_handles_clears_and_nullables() {
        let request: UpdateDeploymentRequest = serde_json::from_value(json!({
            "description": null,
            "vault_ids": null,
            "resources": null,
            "metadata": null,
            "schedule": null
        }))
        .expect("shape");
        assert!(request.validate().is_ok());

        let request: UpdateDeploymentRequest = serde_json::from_value(json!({
            "initial_events": null
        }))
        .expect("shape");
        assert!(request.validate().is_err());

        let request: UpdateDeploymentRequest = serde_json::from_value(json!({
            "name": null
        }))
        .expect("shape");
        assert!(request.validate().is_err());
    }
}
