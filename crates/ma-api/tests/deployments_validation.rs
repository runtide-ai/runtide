// SPDX-License-Identifier: Apache-2.0

//! Offline wire-validation tests for deployment request bodies.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use ma_api::resources::{
    CreateDeploymentRequest, MAX_DEPLOYMENT_INITIAL_EVENTS, MAX_DEPLOYMENT_RESOURCES,
    MAX_DEPLOYMENT_VAULT_IDS, UpdateDeploymentRequest, parse_deployment_agent,
    run_error_auto_pauses, run_error_json,
};
use ma_api::schedule::CronSchedule;
use serde_json::{Value, json};
use time::OffsetDateTime;

fn utc(value: &str) -> OffsetDateTime {
    OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).expect("timestamp")
}

#[test]
fn cron_expression_rejects_signed_non_ascii_and_bom_inputs() {
    for bad in [
        "0 9 * * +1",
        "0 9 * * 1/+2",
        "0 9 * * 1\u{85}",
        "\u{feff}0 9 * * *",
    ] {
        assert!(CronSchedule::parse(bad, "UTC").is_err(), "{bad:?}");
    }
    let padded = CronSchedule::parse(" 0 9 * * * ", "UTC").expect("padded schedule");
    assert_eq!(padded.expression(), "0 9 * * *");
    let long_padded = format!("0 9 * * *{}", " ".repeat(250));
    assert!(CronSchedule::parse(&long_padded, "UTC").is_ok());
}

#[test]
fn cron_literal_wall_clock_skips_dst_gap_and_uses_first_fold_occurrence() {
    let gap = CronSchedule::parse("0 2 * * *", "America/New_York").expect("gap schedule");
    let runs = gap.next_runs(utc("2026-03-07T12:00:00Z"), 2);
    assert_eq!(
        runs.iter()
            .map(|run| ma_api::format_timestamp(*run))
            .collect::<Vec<_>>(),
        vec!["2026-03-09T06:00:00.000Z", "2026-03-10T06:00:00.000Z"]
    );

    let fold = CronSchedule::parse("0 * * * *", "America/New_York").expect("fold schedule");
    let runs = fold.next_runs(utc("2026-11-01T04:30:00Z"), 3);
    assert_eq!(
        runs.iter()
            .map(|run| ma_api::format_timestamp(*run))
            .collect::<Vec<_>>(),
        vec![
            "2026-11-01T05:00:00.000Z",
            "2026-11-01T07:00:00.000Z",
            "2026-11-01T08:00:00.000Z",
        ]
    );
}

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
fn agent_selector_accepts_supported_forms_and_rejects_invalid_ones() {
    assert!(parse_deployment_agent(&json!("agent_1")).is_ok());
    let parsed =
        parse_deployment_agent(&json!({"type": "agent", "id": "agent_1"})).expect("object");
    assert_eq!(parsed.version, None);
    let parsed = parse_deployment_agent(&json!({"type": "agent", "id": "agent_1", "version": 3}))
        .expect("versioned");
    assert_eq!(parsed.version, Some(3));
    for bad in [
        json!(""),
        json!("x".repeat(129)),
        json!({"type": "agent", "id": "agent_1", "extra": true}),
        json!({"id": "agent_1"}),
        json!({"type": "other", "id": "agent_1"}),
        json!({"type": "agent", "id": ""}),
        json!({"type": "agent", "id": "x".repeat(129)}),
        json!({"type": "agent", "id": "agent_1", "version": "1"}),
        json!({"type": "agent", "id": "agent_1", "version": 0}),
        json!({"type": "agent", "id": "agent_1", "version": -1}),
        json!(42),
    ] {
        assert!(parse_deployment_agent(&bad).is_err(), "{bad}");
    }
}

#[test]
fn create_validation_covers_limits_and_resource_shapes() {
    let request: CreateDeploymentRequest = serde_json::from_value(create_body()).expect("shape");
    assert!(request.validate().is_ok());

    for (field, value) in [
        ("name", json!("")),
        ("name", json!("x".repeat(257))),
        ("description", json!("x".repeat(2049))),
        ("agent", json!("x".repeat(129))),
        ("environment_id", json!("")),
        ("environment_id", json!("x".repeat(129))),
        ("vault_ids", json!([""])),
        (
            "vault_ids",
            json!(vec!["v".to_owned(); MAX_DEPLOYMENT_VAULT_IDS + 1]),
        ),
        ("vault_ids", json!(["v1", "v1"])),
        ("initial_events", json!([])),
        (
            "initial_events",
            Value::Array(vec![
                json!({"type": "user.message", "content": [{"type": "text", "text": "run"}]});
                MAX_DEPLOYMENT_INITIAL_EVENTS + 1
            ]),
        ),
        (
            "resources",
            Value::Array(vec![
                json!({"type": "file", "file_id": "file_1"});
                MAX_DEPLOYMENT_RESOURCES + 1
            ]),
        ),
        (
            "resources",
            json!([
                {"type": "file", "file_id": "f1", "mount_path": "/workspace/same"},
                {"type": "file", "file_id": "f2", "mount_path": "/workspace/same"}
            ]),
        ),
        (
            "resources",
            json!([
                {"type": "memory_store", "memory_store_id": "m1"},
                {"type": "memory_store", "memory_store_id": "m1"}
            ]),
        ),
        ("resources", json!([{"type": "file"}])),
        ("resources", json!([{"type": "unknown"}])),
        ("metadata", json!({"k": 1})),
        (
            "schedule",
            json!({"type": "interval", "expression": "* * * * *", "timezone": "UTC"}),
        ),
        (
            "schedule",
            json!({"type": "cron", "expression": "bad", "timezone": "UTC"}),
        ),
    ] {
        let mut body = create_body();
        body[field] = value;
        let request: CreateDeploymentRequest = serde_json::from_value(body).expect("shape");
        assert!(request.validate().is_err(), "field {field} should fail");
    }

    let mut body = create_body();
    body["resources"] = json!([
        {"type": "file", "file_id": "file_1", "mount_path": "/workspace/a"},
        {
            "type": "memory_store",
            "memory_store_id": "mem_1",
            "access": "read_write",
            "instructions": "keep notes"
        },
        {
            "type": "github_repository",
            "url": "https://github.com/example/repo.git",
            "mount_path": "/workspace/repo",
            "checkout": {"type": "branch", "name": "main"},
            "authorization_token": "ghp_secret"
        }
    ]);
    let request: CreateDeploymentRequest = serde_json::from_value(body).expect("shape");
    assert!(request.validate().is_ok());
    let configs = request.resource_configs();
    assert_eq!(configs.len(), 3);
    assert_eq!(configs[0]["file_id"], "file_1");
    assert_eq!(configs[0]["mount_path"], "/workspace/a");
    assert_eq!(configs[1]["memory_store_id"], "mem_1");
    assert_eq!(configs[1]["access"], "read_write");
    assert_eq!(configs[1]["instructions"], "keep notes");
    assert_eq!(configs[2]["checkout"]["name"], "main");
    assert!(configs[2].get("authorization_token").is_none());
    assert_eq!(
        request.resource_secrets(),
        vec![(2, "ghp_secret".to_owned())]
    );

    let mut body = create_body();
    body["resources"] = json!([
        {"type": "github_repository", "url": "https://github.com/example/repo.git"}
    ]);
    let request: CreateDeploymentRequest = serde_json::from_value(body).expect("shape");
    assert!(request.validate().is_err());
    assert!(request.resource_secrets().is_empty());

    let mut body = create_body();
    body["resources"] = json!([{"type": "custom_file"}]);
    let request: CreateDeploymentRequest = serde_json::from_value(body).expect("shape");
    assert_eq!(
        request.resource_configs()[0],
        json!({"type": "custom_file"})
    );
}

#[test]
fn update_validation_covers_present_nullable_and_optional_fields() {
    for (body, ok) in [
        (json!({}), true),
        (json!({"name": "Renamed"}), true),
        (json!({"description": "desc"}), true),
        (json!({"description": ""}), true),
        (json!({"description": null}), true),
        (
            json!({"agent": {"type": "agent", "id": "agent_1", "version": 1}}),
            true,
        ),
        (json!({"environment_id": "env_2"}), true),
        (json!({"vault_ids": []}), true),
        (json!({"vault_ids": null}), true),
        (
            json!({"initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "x"}]}]}),
            true,
        ),
        (json!({"resources": []}), true),
        (json!({"resources": null}), true),
        (json!({"metadata": {"a": "b"}}), true),
        (json!({"metadata": null}), true),
        (json!({"schedule": null}), true),
        (
            json!({"schedule": {"type": "cron", "expression": "0 9 * * 1-5", "timezone": "UTC"}}),
            true,
        ),
        (json!({"name": null}), false),
        (json!({"name": ""}), false),
        (json!({"name": "x".repeat(257)}), false),
        (json!({"description": "x".repeat(2049)}), false),
        (json!({"agent": null}), false),
        (json!({"environment_id": null}), false),
        (json!({"environment_id": ""}), false),
        (json!({"environment_id": "x".repeat(129)}), false),
        (json!({"vault_ids": [""]}), false),
        (json!({"initial_events": null}), false),
        (json!({"resources": [{"type": "file"}]}), false),
        (json!({"metadata": {"a": 1.0}}), false),
        (
            json!({"schedule": {"type": "cron", "expression": "bad", "timezone": "UTC"}}),
            false,
        ),
    ] {
        let request: UpdateDeploymentRequest = serde_json::from_value(body.clone()).expect("shape");
        assert_eq!(request.validate().is_ok(), ok, "{body}");
    }

    let request: UpdateDeploymentRequest = serde_json::from_value(json!({
        "resources": [{
            "type": "github_repository",
            "url": "https://github.com/example/repo.git",
            "authorization_token": "token_1"
        }]
    }))
    .expect("shape");
    let configs = request.resource_configs().expect("configs");
    assert_eq!(configs.len(), 1);
    assert!(configs[0].get("authorization_token").is_none());
    assert_eq!(request.resource_secrets(), vec![(0, "token_1".to_owned())]);

    let request: UpdateDeploymentRequest =
        serde_json::from_value(json!({"name": "Only name"})).expect("shape");
    assert!(request.resource_configs().is_none());
    assert!(request.resource_secrets().is_empty());
}

#[test]
fn run_error_classification_and_shape() {
    assert!(!run_error_auto_pauses("session_rate_limited_error"));
    assert!(!run_error_auto_pauses("session_creation_rejected_error"));
    assert!(!run_error_auto_pauses("session_creation_transient_error"));
    assert!(run_error_auto_pauses("agent_archived_error"));
    assert!(run_error_auto_pauses("unknown_error"));
    assert_eq!(
        run_error_json("agent_archived_error", "archived"),
        json!({"type": "agent_archived_error", "message": "archived"})
    );
}
