// SPDX-License-Identifier: Apache-2.0

use ma_store::deployments::DeploymentRow;
use ma_store::sessions::SessionRow;
use serde_json::json;
use time::{Duration, OffsetDateTime};

use crate::render::{deployment, session_at};

fn deployment_row(status: &str, archived_at: Option<OffsetDateTime>) -> DeploymentRow {
    let now = OffsetDateTime::UNIX_EPOCH + Duration::seconds(1_000);
    DeploymentRow {
        id: "depl_render".to_owned(),
        workspace_id: "ws_render".to_owned(),
        name: "Scheduled".to_owned(),
        description: None,
        agent_id: "agt_render".to_owned(),
        agent_version: 1,
        environment_id: "env_render".to_owned(),
        vault_ids: Vec::new(),
        initial_events: json!([]),
        resources: json!([]),
        metadata: json!({}),
        schedule_expression: Some("* * * * *".to_owned()),
        schedule_timezone: Some("UTC".to_owned()),
        schedule_last_run_at: Some(now - Duration::minutes(5)),
        schedule_anchor_at: Some(now - Duration::minutes(10)),
        status: status.to_owned(),
        paused_reason: (status == "paused").then(|| json!({"type": "manual"})),
        revision: 1,
        archived_at,
        created_at: now,
        updated_at: now,
        owner_subject_type: None,
        owner_subject_id: None,
        created_by_principal_id: None,
    }
}

#[test]
fn paused_and_archived_deployments_have_no_upcoming_runs() {
    let active = deployment(&deployment_row("active", None));
    assert!(
        !active["schedule"]["upcoming_runs_at"]
            .as_array()
            .expect("active upcoming")
            .is_empty()
    );

    let paused = deployment(&deployment_row("paused", None));
    assert_eq!(paused["status"], "paused");
    assert_eq!(paused["schedule"]["upcoming_runs_at"], json!([]));
    assert!(paused["schedule"]["last_run_at"].is_string());

    let archived = deployment(&deployment_row("active", Some(OffsetDateTime::UNIX_EPOCH)));
    assert_eq!(archived["schedule"]["upcoming_runs_at"], json!([]));
}

fn session_row(
    status: &str,
    created_at: OffsetDateTime,
    archived_at: Option<OffsetDateTime>,
    active_since: Option<OffsetDateTime>,
    active_seconds: f64,
) -> SessionRow {
    SessionRow {
        id: "sesn_render".to_owned(),
        workspace_id: "ws_render".to_owned(),
        environment_id: "env_render".to_owned(),
        deployment_id: None,
        agent_id: "agt_render".to_owned(),
        agent_version: 1,
        agent_snapshot: json!({"name": "agent"}),
        title: None,
        metadata: json!({}),
        status: status.to_owned(),
        stop_reason: None,
        vault_ids: Vec::new(),
        outcome_evaluations: json!([]),
        usage: json!({}),
        revision: 1,
        archived_at,
        created_at,
        updated_at: created_at,
        harness_id: "native".to_owned(),
        harness_version: 1,
        active_since,
        active_seconds,
    }
}

#[test]
fn live_running_delta_accumulates_and_clamps_to_archived_at() {
    let now = OffsetDateTime::UNIX_EPOCH + Duration::seconds(1_000);
    let created = now - Duration::seconds(100);

    let running = session_row(
        "running",
        created,
        None,
        Some(now - Duration::seconds(20)),
        10.0,
    );
    let value = session_at(&running, &[], now);
    assert_eq!(
        value["stats"]["duration_seconds"].as_f64(),
        Some(100.0),
        "{value}"
    );
    assert_eq!(
        value["stats"]["active_seconds"].as_f64(),
        Some(30.0),
        "{value}"
    );
    let stats = value["stats"].as_object().expect("stats object");
    assert_eq!(stats.len(), 2);
    assert!(stats.contains_key("duration_seconds"));
    assert!(stats.contains_key("active_seconds"));

    let archived = session_row(
        "running",
        created,
        Some(now - Duration::seconds(5)),
        Some(now - Duration::seconds(20)),
        10.0,
    );
    let value = session_at(&archived, &[], now);
    assert_eq!(
        value["stats"]["duration_seconds"].as_f64(),
        Some(95.0),
        "{value}"
    );
    assert_eq!(
        value["stats"]["active_seconds"].as_f64(),
        Some(25.0),
        "{value}"
    );
    assert!(
        value["stats"]["active_seconds"].as_f64().unwrap()
            <= value["stats"]["duration_seconds"].as_f64().unwrap()
    );
    assert!(
        !value
            .as_object()
            .expect("session object")
            .contains_key("active_since")
    );
    assert_eq!(value["async_tools"]["type"], "disabled");
    assert_eq!(
        value["agent"]["execution_identity"]["type"],
        "service_account"
    );
}

#[test]
fn stale_future_archived_and_non_running_deltas_are_clamped() {
    let now = OffsetDateTime::UNIX_EPOCH + Duration::seconds(1_000);
    let created = now - Duration::seconds(50);

    let future = session_row(
        "running",
        created,
        None,
        Some(now + Duration::seconds(30)),
        7.0,
    );
    assert_eq!(
        session_at(&future, &[], now)["stats"]["active_seconds"].as_f64(),
        Some(7.0)
    );

    let archived_before_start = session_row(
        "running",
        created,
        Some(now - Duration::seconds(40)),
        Some(now - Duration::seconds(30)),
        7.0,
    );
    assert_eq!(
        session_at(&archived_before_start, &[], now)["stats"]["active_seconds"].as_f64(),
        Some(7.0)
    );

    let idle = session_row(
        "idle",
        created,
        None,
        Some(now - Duration::seconds(30)),
        7.0,
    );
    assert_eq!(
        session_at(&idle, &[], now)["stats"]["active_seconds"].as_f64(),
        Some(7.0)
    );

    let negative_base = session_row("idle", created, None, None, -3.0);
    assert_eq!(
        session_at(&negative_base, &[], now)["stats"]["active_seconds"].as_f64(),
        Some(0.0)
    );

    let missing_interval = session_row("running", created, None, None, 5.0);
    assert_eq!(
        session_at(&missing_interval, &[], now)["stats"]["active_seconds"].as_f64(),
        Some(5.0)
    );
}
