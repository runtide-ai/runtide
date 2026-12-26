// SPDX-License-Identifier: Apache-2.0

use serde_json::{Value, json};

use crate::resources::{CreateDeploymentRequest, UpdateDeploymentRequest};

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
    let request: CreateDeploymentRequest = serde_json::from_value(create_body()).expect("shape");
    assert!(request.validate().is_ok());
    let mut body = create_body();
    body["budget"] = json!({"max_tokens": 100});
    assert!(serde_json::from_value::<CreateDeploymentRequest>(body).is_err());
}

#[test]
fn create_and_update_validate_async_tools_fail_closed() {
    let mut body = create_body();
    body["async_tools"] = json!({"type": "disabled"});
    let request: CreateDeploymentRequest = serde_json::from_value(body).expect("shape");
    assert!(request.validate().is_ok());

    let mut body = create_body();
    body["async_tools"] = json!({"type": "enabled"});
    let request: CreateDeploymentRequest = serde_json::from_value(body).expect("shape");
    let err = request
        .validate()
        .expect_err("enabled async_tools must fail closed");
    assert!(
        err.message()
            .contains("async_tools.type \"enabled\" is not supported"),
        "{err}"
    );

    let update: UpdateDeploymentRequest =
        serde_json::from_value(json!({"async_tools": {"type": "disabled"}})).expect("shape");
    assert!(update.validate().is_ok());

    let update: UpdateDeploymentRequest =
        serde_json::from_value(json!({"async_tools": {"type": "enabled"}})).expect("shape");
    assert!(update.validate().is_err());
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
