// SPDX-License-Identifier: Apache-2.0

//! Deployment and deployment-run HTTP, scheduler, and isolation tests against
//! Postgres. `MA_DATABASE_URL` is required; CI sets it.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]
mod common;
#[path = "deployments/equal_created_at_cursor.rs"]
mod equal_created_at_cursor;
#[path = "deployments/scheduler_catchup.rs"]
mod scheduler_catchup;
use axum::http::StatusCode;
use common::{KMS_KEY, SetupOptions, TestServer, srv_key_send};
use ma_api::format_timestamp;
use ma_server::deployment_scheduler::{
    run_deployment_scheduler_tick_for_workspace, scheduled_fire_time,
};
use ma_store::{kms::LocalKms, usage::WorkspaceLimitsUpdate};
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

async fn setup() -> TestServer {
    TestServer::connect(SetupOptions::new(true, 1024 * 1024)).await
}

fn utc(value: &str) -> OffsetDateTime {
    OffsetDateTime::parse(value, &Rfc3339).expect("timestamp")
}

struct Dependencies {
    agent_id: String,
    environment_id: String,
    vault_id: String,
}

async fn seed_dependencies(server: &TestServer) -> Dependencies {
    let key = server.admin_key.as_str();
    let (status, agent) = srv_key_send(
        server,
        "POST",
        "/v1/agents",
        key,
        Some(json!({"name": "deploy-agent", "model": {"id": "claude-sonnet-4-6"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = agent["id"].as_str().expect("agent id").to_owned();
    let (status, environment) = srv_key_send(
        server,
        "POST",
        "/v1/environments",
        key,
        Some(json!({"name": "deploy-env", "config": {"type": "self_hosted"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    let environment_id = environment["id"]
        .as_str()
        .expect("environment id")
        .to_owned();
    let (status, vault) = srv_key_send(
        server,
        "POST",
        "/v1/vaults",
        key,
        Some(json!({"display_name": "deploy-vault"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{vault}");
    let vault_id = vault["id"].as_str().expect("vault id").to_owned();
    Dependencies {
        agent_id,
        environment_id,
        vault_id,
    }
}

fn deployment_body(deps: &Dependencies) -> Value {
    json!({
        "name": "Daily report",
        "description": "Compiles yesterday's orders.",
        "agent": deps.agent_id,
        "environment_id": deps.environment_id,
        "vault_ids": [deps.vault_id],
        "initial_events": [
            {
                "type": "user.message",
                "content": [{"type": "text", "text": "Compile report.md"}]
            },
            {
                "type": "system.message",
                "content": [{"type": "text", "text": "Use the ops format."}]
            }
        ],
        "resources": [{
            "type": "github_repository",
            "url": "https://github.com/example/repo.git",
            "authorization_token": "ghp_secret_deployment_token",
            "mount_path": "/workspace/repo"
        }],
        "metadata": {"team": "ops"}
    })
}

async fn create_deployment(server: &TestServer, body: Value) -> Value {
    let (status, created) = srv_key_send(
        server,
        "POST",
        "/v1/deployments?beta=true",
        &server.admin_key,
        Some(body),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["type"], "deployment");
    created
}

#[tokio::test]
async fn deployments_crud_state_machine_and_validation() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;

    let (status, created) = srv_key_send(
        &server,
        "POST",
        "/v1/deployments",
        &key,
        Some(deployment_body(&deps)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["type"], "deployment");
    let deployment_id = created["id"].as_str().expect("deployment id").to_owned();
    assert!(deployment_id.starts_with("depl_"));
    assert_eq!(created["agent"]["type"], "agent");
    assert_eq!(created["agent"]["id"], deps.agent_id);
    assert_eq!(created["agent"]["version"], 1);
    assert_eq!(created["status"], "active");
    assert!(created["paused_reason"].is_null());
    assert!(created["archived_at"].is_null());
    assert!(created["schedule"].is_null());
    assert_eq!(
        created["initial_events"].as_array().expect("events").len(),
        2
    );
    assert_eq!(created["resources"][0]["type"], "github_repository");
    assert!(created["resources"][0].get("authorization_token").is_none());
    assert!(
        !created.to_string().contains("ghp_secret_deployment_token"),
        "deployment response leaked resource token"
    );

    let (status, fetched) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployments/{deployment_id}?beta=true"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched["id"], deployment_id);

    let (status, updated) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        Some(json!({
            "name": "Renamed report",
            "description": null,
            "vault_ids": null,
            "resources": [{"type": "memory_store", "memory_store_id": "memstore_missing_check"}],
            "metadata": {"team": null, "owner": "ops"},
            "schedule": {
                "type": "cron",
                "expression": "0 9 * * 1-5",
                "timezone": "America/Los_Angeles"
            },
            "agent": {"type": "agent", "id": deps.agent_id, "version": 1}
        })),
    )
    .await;
    // The memory store does not exist, so dependency validation rejects the update.
    assert_eq!(status, StatusCode::NOT_FOUND, "{updated}");

    let (status, updated) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        Some(json!({
            "name": "Renamed report",
            "description": null,
            "vault_ids": null,
            "resources": null,
            "metadata": {"team": null, "owner": "ops"},
            "schedule": {
                "type": "cron",
                "expression": "0 9 * * 1-5",
                "timezone": "America/Los_Angeles"
            },
            "agent": {"type": "agent", "id": deps.agent_id, "version": 1}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["name"], "Renamed report");
    assert!(updated["description"].is_null());
    assert_eq!(updated["vault_ids"], json!([]));
    assert_eq!(updated["resources"], json!([]));
    assert_eq!(updated["metadata"], json!({"owner": "ops"}));
    assert_eq!(updated["schedule"]["type"], "cron");
    assert_eq!(updated["schedule"]["expression"], "0 9 * * 1-5");
    assert_eq!(updated["schedule"]["timezone"], "America/Los_Angeles");
    assert!(updated["schedule"]["last_run_at"].is_null());
    let upcoming = updated["schedule"]["upcoming_runs_at"]
        .as_array()
        .expect("upcoming");
    assert!(!upcoming.is_empty() && upcoming.len() <= 5);

    let (status, rejected) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        Some(json!({"budget": {"max_tokens": 1000}})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");

    let (status, restored) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        Some(json!({"vault_ids": [deps.vault_id]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{restored}");
    assert_eq!(restored["vault_ids"], json!([deps.vault_id]));

    let (status, paused) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/pause"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{paused}");
    assert_eq!(paused["status"], "paused");
    assert_eq!(paused["paused_reason"], json!({"type": "manual"}));

    let (status, again) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/pause"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{again}");

    let (status, unpaused) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/unpause"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{unpaused}");
    assert_eq!(unpaused["status"], "active");
    assert!(unpaused["paused_reason"].is_null());

    let (status, again) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/unpause"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{again}");

    // Pausing and archiving a dependency makes unpause fail readiness.
    let (status, paused) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/pause"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{paused}");
    let (status, _) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/vaults/{}/archive", deps.vault_id),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, not_ready) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/unpause"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{not_ready}");
    assert!(
        not_ready["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("vault_archived_error")),
        "{not_ready}"
    );

    let (status, archived) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert_eq!(archived["status"], "active");
    assert!(archived["paused_reason"].is_null());
    assert!(archived["archived_at"].is_string());
    assert_eq!(
        archived["schedule"]["upcoming_runs_at"],
        json!([]),
        "archived deployments have no upcoming runs"
    );

    let (status, again) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{again}");

    let (status, conflict) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        Some(json!({"name": "Cannot edit"})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");

    let (status, conflict) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/run"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");

    // Validation failures on create.
    let mut invalid = deployment_body(&deps);
    invalid["budget"] = json!({"max_tokens": 5});
    let (status, body) =
        srv_key_send(&server, "POST", "/v1/deployments", &key, Some(invalid)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    let mut invalid = deployment_body(&deps);
    invalid["initial_events"] = json!([
        {"type": "system.message", "content": [{"type": "text", "text": "early"}]}
    ]);
    let (status, body) =
        srv_key_send(&server, "POST", "/v1/deployments", &key, Some(invalid)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    let mut invalid = deployment_body(&deps);
    invalid["schedule"] = json!({"type": "cron", "expression": "0 9 * *", "timezone": "UTC"});
    let (status, body) =
        srv_key_send(&server, "POST", "/v1/deployments", &key, Some(invalid)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    let mut invalid = deployment_body(&deps);
    invalid["schedule"] =
        json!({"type": "cron", "expression": "0 9 * * *", "timezone": "Mars/Base"});
    let (status, body) =
        srv_key_send(&server, "POST", "/v1/deployments", &key, Some(invalid)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
}

#[tokio::test]
async fn deployment_runs_manual_session_and_filters() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;
    let created = create_deployment(&server, deployment_body(&deps)).await;
    let deployment_id = created["id"].as_str().expect("deployment id").to_owned();

    let (status, run) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/run"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{run}");
    assert_eq!(run["type"], "deployment_run");
    let run_id = run["id"].as_str().expect("run id").to_owned();
    assert!(run_id.starts_with("drun_"));
    assert_eq!(run["deployment_id"], deployment_id);
    assert_eq!(run["trigger_context"], json!({"type": "manual"}));
    assert!(run["error"].is_null());
    let session_id = run["session_id"].as_str().expect("session id").to_owned();
    assert!(session_id.starts_with("sesn_"));
    assert_eq!(run["agent"]["id"], deps.agent_id);
    assert_eq!(run["agent"]["version"], 1);
    assert!(run["created_at"].is_string());

    let (status, session) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["deployment_id"], deployment_id);
    assert_eq!(session["title"], "Daily report");
    assert_eq!(session["metadata"], json!({"team": "ops"}));
    assert_eq!(session["resources"][0]["type"], "github_repository");
    assert!(session["resources"][0].get("authorization_token").is_none());
    assert!(!session.to_string().contains("ghp_secret_deployment_token"));

    let (status, events) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{events}");
    let event_types: Vec<&str> = events["data"]
        .as_array()
        .expect("events")
        .iter()
        .filter_map(|event| event["type"].as_str())
        .collect();
    assert!(event_types.contains(&"user.message"), "{events}");
    assert!(event_types.contains(&"system.message"), "{events}");

    let (status, sessions) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/sessions?deployment_id={deployment_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{sessions}");
    assert_eq!(sessions["data"].as_array().expect("data").len(), 1);
    assert_eq!(sessions["data"][0]["id"], session_id);

    let (status, sessions) = srv_key_send(
        &server,
        "GET",
        "/v1/sessions?deployment_id=depl_missing",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{sessions}");
    assert_eq!(sessions["data"], json!([]));

    // Manual run while paused is rejected with 409.
    let (status, _) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/pause"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, paused_run) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/run"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{paused_run}");
    let (status, _) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/unpause"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Archiving a dependency produces a failed run record with HTTP 200.
    let (status, _) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/environments/{}/archive", deps.environment_id),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, failed) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/run"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{failed}");
    assert!(failed["session_id"].is_null());
    assert_eq!(failed["error"]["type"], "environment_archived_error");
    assert!(failed["error"]["message"].is_string());
    // Manual failures do not auto-pause.
    let (status, deployment) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deployment}");
    assert_eq!(deployment["status"], "active");

    let (status, listed) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployment_runs?deployment_id={deployment_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let data = listed["data"].as_array().expect("runs");
    assert_eq!(data.len(), 2);
    assert_eq!(data[0]["id"], failed["id"]);
    assert_eq!(data[1]["id"], run_id);
    assert!(listed["next_page"].is_null());

    let (status, page) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployment_runs?deployment_id={deployment_id}&limit=1"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["data"].as_array().expect("page").len(), 1);
    let next = page["next_page"].as_str().expect("next page").to_owned();
    let (status, page_two) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployment_runs?deployment_id={deployment_id}&limit=1&page={next}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page_two}");
    assert_eq!(page_two["data"].as_array().expect("page").len(), 1);
    assert!(page_two["next_page"].is_null());

    let (status, errors) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployment_runs?deployment_id={deployment_id}&has_error=true"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{errors}");
    let data = errors["data"].as_array().expect("errors");
    assert_eq!(data.len(), 1);
    assert_eq!(data[0]["error"]["type"], "environment_archived_error");

    let (status, successes) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployment_runs?deployment_id={deployment_id}&has_error=false"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{successes}");
    assert_eq!(successes["data"].as_array().expect("successes").len(), 1);

    let (status, scheduled) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployment_runs?deployment_id={deployment_id}&trigger_type=schedule"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{scheduled}");
    assert_eq!(scheduled["data"], json!([]));

    let (status, future) = srv_key_send(
        &server,
        "GET",
        "/v1/deployment_runs?created_at%5Bgte%5D=2999-01-01T00:00:00Z",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{future}");
    assert_eq!(future["data"], json!([]));

    let (status, fetched) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployment_runs/{run_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched["id"], run_id);

    let (status, missing) = srv_key_send(
        &server,
        "GET",
        "/v1/deployment_runs/drun_missing",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing}");

    let (status, unknown_deployment) = srv_key_send(
        &server,
        "GET",
        "/v1/deployment_runs?deployment_id=depl_missing",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{unknown_deployment}");
    assert_eq!(unknown_deployment["data"], json!([]));

    for uri in [
        "/v1/deployment_runs?trigger_type=bogus",
        "/v1/deployment_runs?has_error=maybe",
        "/v1/deployment_runs?limit=0",
        "/v1/deployment_runs?page=not-a-cursor",
        "/v1/deployment_runs?unknown=1",
    ] {
        let (status, body) = srv_key_send(&server, "GET", uri, &key, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
    }
}

#[tokio::test]
async fn deployments_list_filters_pagination_and_workspace_isolation() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;
    let first = create_deployment(&server, deployment_body(&deps)).await;
    let mut second_body = deployment_body(&deps);
    second_body["name"] = json!("Second");
    second_body["schedule"] = json!(null);
    let second = create_deployment(&server, second_body).await;
    let mut third_body = deployment_body(&deps);
    third_body["name"] = json!("Third");
    let third = create_deployment(&server, third_body).await;
    let first_id = first["id"].as_str().expect("id").to_owned();
    let second_id = second["id"].as_str().expect("id").to_owned();
    let third_id = third["id"].as_str().expect("id").to_owned();

    let (status, page) = srv_key_send(
        &server,
        "GET",
        "/v1/deployments?limit=2&beta=true",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["data"].as_array().expect("data").len(), 2);
    let next = page["next_page"].as_str().expect("next page").to_owned();
    let (status, page_two) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployments?limit=2&page={next}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page_two}");
    assert_eq!(page_two["data"].as_array().expect("data").len(), 1);
    assert!(page_two["next_page"].is_null());
    let mut seen: Vec<String> = page["data"]
        .as_array()
        .expect("data")
        .iter()
        .chain(page_two["data"].as_array().expect("data"))
        .map(|deployment| deployment["id"].as_str().expect("id").to_owned())
        .collect();
    seen.sort();
    let mut expected = vec![first_id.clone(), second_id.clone(), third_id.clone()];
    expected.sort();
    assert_eq!(seen, expected);

    let (status, filtered) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployments?agent_id={}", deps.agent_id),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{filtered}");
    assert_eq!(filtered["data"].as_array().expect("data").len(), 3);

    let (status, empty) = srv_key_send(
        &server,
        "GET",
        "/v1/deployments?agent_id=agent_missing",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{empty}");
    assert_eq!(empty["data"], json!([]));

    let (status, active) =
        srv_key_send(&server, "GET", "/v1/deployments?status=active", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{active}");
    assert_eq!(active["data"].as_array().expect("data").len(), 3);

    let (status, conflict) = srv_key_send(
        &server,
        "GET",
        "/v1/deployments?status=active&include_archived=true",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{conflict}");

    let (status, _) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{second_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, without_archived) =
        srv_key_send(&server, "GET", "/v1/deployments", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{without_archived}");
    assert_eq!(without_archived["data"].as_array().expect("data").len(), 2);
    let (status, with_archived) = srv_key_send(
        &server,
        "GET",
        "/v1/deployments?include_archived=true",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{with_archived}");
    let data = with_archived["data"].as_array().expect("data");
    assert_eq!(data.len(), 3);
    let archived = data
        .iter()
        .find(|deployment| deployment["id"] == second_id.as_str())
        .expect("archived deployment");
    assert_eq!(archived["status"], "active");
    assert!(archived["archived_at"].is_string());

    let (status, future) = srv_key_send(
        &server,
        "GET",
        "/v1/deployments?created_at%5Bgte%5D=2999-01-01T00:00:00Z",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{future}");
    assert_eq!(future["data"], json!([]));

    for uri in [
        "/v1/deployments?status=bogus",
        "/v1/deployments?include_archived=maybe",
        "/v1/deployments?limit=0",
        "/v1/deployments?page=not-a-cursor",
        "/v1/deployments?unknown=1",
    ] {
        let (status, body) = srv_key_send(&server, "GET", uri, &key, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
    }

    // Cross-workspace isolation for deployment and run endpoints.
    let other = setup().await;
    let other_key = other.admin_key.clone();
    let (status, body) = srv_key_send(
        &other,
        "GET",
        &format!("/v1/deployments/{first_id}"),
        &other_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = srv_key_send(
        &other,
        "POST",
        &format!("/v1/deployments/{first_id}/run"),
        &other_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = srv_key_send(
        &other,
        "GET",
        &format!("/v1/deployment_runs?deployment_id={first_id}"),
        &other_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"], json!([]));
    let (status, body) = srv_key_send(&other, "GET", "/v1/deployments", &other_key, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"], json!([]));
}

async fn set_schedule_anchor(server: &TestServer, deployment_id: &str, anchor: OffsetDateTime) {
    let workspace_id = server.workspace_id.clone();
    let deployment_id = deployment_id.to_owned();
    server
        .store
        .with_workspace_context(workspace_id.as_str(), async {
            sqlx::query(
                "UPDATE deployments SET schedule_anchor_at = $3, schedule_last_run_at = NULL \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(&workspace_id)
            .bind(&deployment_id)
            .bind(anchor)
            .execute(server.store.pool())
            .await
            .expect("update schedule anchor");
        })
        .await;
}

#[tokio::test]
async fn deployment_scheduler_fires_dedupes_and_auto_pauses() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;
    let kms = LocalKms::new(KMS_KEY);

    let mut scheduled_body = deployment_body(&deps);
    scheduled_body["schedule"] = json!({
        "type": "cron",
        "expression": "0 0 * * *",
        "timezone": "UTC"
    });
    let deployment = create_deployment(&server, scheduled_body).await;
    let deployment_id = deployment["id"].as_str().expect("id").to_owned();
    let anchor = utc("2027-01-01T00:00:00Z");
    let occurrence = utc("2027-01-02T00:00:00Z");
    set_schedule_anchor(&server, &deployment_id, anchor).await;
    let fire_at = scheduled_fire_time(&deployment_id, occurrence) + time::Duration::seconds(1);

    let summary = run_deployment_scheduler_tick_for_workspace(
        &server.store,
        &kms,
        &server.workspace_id,
        fire_at,
    )
    .await
    .expect("scheduler tick");
    assert_eq!(summary.fired, 1, "{summary:?}");
    assert_eq!(summary.failed, 0, "{summary:?}");
    assert_eq!(summary.auto_paused, 0, "{summary:?}");

    let (status, runs) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployment_runs?deployment_id={deployment_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{runs}");
    let data = runs["data"].as_array().expect("runs");
    assert_eq!(data.len(), 1, "{runs}");
    assert_eq!(data[0]["trigger_context"]["type"], "schedule");
    assert_eq!(
        data[0]["trigger_context"]["scheduled_at"],
        format_timestamp(occurrence)
    );
    let session_id = data[0]["session_id"]
        .as_str()
        .expect("session id")
        .to_owned();
    let (status, session) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["deployment_id"], deployment_id);

    let (status, refreshed) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{refreshed}");
    assert_eq!(
        refreshed["schedule"]["last_run_at"],
        format_timestamp(fire_at)
    );
    let last_run_at = refreshed["schedule"]["last_run_at"].clone();
    assert!(
        !refreshed["schedule"]["upcoming_runs_at"]
            .as_array()
            .expect("upcoming")
            .is_empty()
    );

    // A second tick at the same instant dedupes the occurrence.
    let summary = run_deployment_scheduler_tick_for_workspace(
        &server.store,
        &kms,
        &server.workspace_id,
        fire_at,
    )
    .await
    .expect("second tick");
    assert_eq!(summary.fired, 0, "{summary:?}");
    let (status, runs) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployment_runs?deployment_id={deployment_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{runs}");
    assert_eq!(runs["data"].as_array().expect("runs").len(), 1);

    // Archiving preserves last_run_at and empties upcoming runs.
    let (status, archived) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert_eq!(archived["schedule"]["last_run_at"], last_run_at);
    assert_eq!(archived["schedule"]["upcoming_runs_at"], json!([]));

    // Fatal scheduled failures auto-pause the deployment.
    let (status, env) = srv_key_send(
        &server,
        "POST",
        "/v1/environments",
        &key,
        Some(json!({"name": "fatal-env", "config": {"type": "self_hosted"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{env}");
    let env_id = env["id"].as_str().expect("env id").to_owned();
    let (status, vault) = srv_key_send(
        &server,
        "POST",
        "/v1/vaults",
        &key,
        Some(json!({"display_name": "fatal-vault"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{vault}");
    let fatal_deps = Dependencies {
        agent_id: deps.agent_id.clone(),
        environment_id: env_id.clone(),
        vault_id: vault["id"].as_str().expect("vault id").to_owned(),
    };
    let mut fatal_body = deployment_body(&fatal_deps);
    fatal_body["schedule"] = json!({
        "type": "cron",
        "expression": "0 0 * * *",
        "timezone": "UTC"
    });
    let fatal = create_deployment(&server, fatal_body).await;
    let fatal_id = fatal["id"].as_str().expect("fatal id").to_owned();
    let (status, _) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/environments/{env_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    set_schedule_anchor(&server, &fatal_id, anchor).await;
    let fatal_occurrence = occurrence;
    let fatal_fire = scheduled_fire_time(&fatal_id, fatal_occurrence) + time::Duration::seconds(1);
    let summary = run_deployment_scheduler_tick_for_workspace(
        &server.store,
        &kms,
        &server.workspace_id,
        fatal_fire,
    )
    .await
    .expect("fatal tick");
    assert_eq!(summary.failed, 1, "{summary:?}");
    assert_eq!(summary.auto_paused, 1, "{summary:?}");
    let (status, paused) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployments/{fatal_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{paused}");
    assert_eq!(paused["status"], "paused");
    assert_eq!(
        paused["paused_reason"],
        json!({"type": "error", "error": {"type": "environment_archived_error"}})
    );
    // Rate-limited scheduled failures record the error but do not auto-pause.
    let (status, healthy_env) = srv_key_send(
        &server,
        "POST",
        "/v1/environments",
        &key,
        Some(json!({"name": "healthy-env", "config": {"type": "self_hosted"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{healthy_env}");
    let mut rate_deps = Dependencies {
        agent_id: deps.agent_id.clone(),
        environment_id: healthy_env["id"].as_str().expect("env id").to_owned(),
        vault_id: vault["id"].as_str().expect("vault id").to_owned(),
    };
    rate_deps.agent_id = deps.agent_id.clone();
    let mut rate_body = deployment_body(&rate_deps);
    rate_body["schedule"] = json!({
        "type": "cron",
        "expression": "0 0 * * *",
        "timezone": "UTC"
    });
    let rate = create_deployment(&server, rate_body).await;
    let rate_id = rate["id"].as_str().expect("rate id").to_owned();
    set_schedule_anchor(&server, &rate_id, anchor).await;
    server
        .store
        .set_workspace_limits(
            &server.workspace_id,
            WorkspaceLimitsUpdate {
                max_active_sessions: Some(0),
                ..Default::default()
            },
            "test",
        )
        .await
        .expect("set limits");
    let rate_fire = scheduled_fire_time(&rate_id, occurrence) + time::Duration::seconds(1);
    let summary = run_deployment_scheduler_tick_for_workspace(
        &server.store,
        &kms,
        &server.workspace_id,
        rate_fire,
    )
    .await
    .expect("rate-limited tick");
    assert_eq!(summary.failed, 1, "{summary:?}");
    assert_eq!(summary.auto_paused, 0, "{summary:?}");
    let (status, still_active) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployments/{rate_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{still_active}");
    assert_eq!(still_active["status"], "active");
    assert!(still_active["paused_reason"].is_null());
    let (status, runs) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployment_runs?deployment_id={rate_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{runs}");
    let data = runs["data"].as_array().expect("runs");
    assert_eq!(data.len(), 1, "{runs}");
    assert_eq!(data[0]["error"]["type"], "session_rate_limited_error");
}

#[tokio::test]
async fn deployments_dependency_validation_update_branches_and_failure_records() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;

    // Missing file resources are rejected at create/update validation.
    let mut with_file = deployment_body(&deps);
    with_file["resources"] = json!([{"type": "file", "file_id": "file_missing"}]);
    let (status, body) =
        srv_key_send(&server, "POST", "/v1/deployments", &key, Some(with_file)).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    // Existing memory stores are accepted; archived stores are rejected on update.
    let (status, memory_store) = srv_key_send(
        &server,
        "POST",
        "/v1/memory_stores",
        &key,
        Some(json!({"name": "deployment-memory"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memory_store}");
    let memory_store_id = memory_store["id"]
        .as_str()
        .expect("memory store id")
        .to_owned();
    let mut with_memory = deployment_body(&deps);
    with_memory["resources"] = json!([{
        "type": "memory_store",
        "memory_store_id": memory_store_id,
        "access": "read_write",
        "instructions": "keep notes"
    }]);
    let memory_deployment = create_deployment(&server, with_memory).await;
    let memory_deployment_id = memory_deployment["id"]
        .as_str()
        .expect("deployment id")
        .to_owned();
    let (status, _) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/memory_stores/{memory_store_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{memory_deployment_id}"),
        &key,
        Some(json!({"resources": [{"type": "memory_store", "memory_store_id": memory_store_id}]})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // Create a second environment for update coverage.
    let (status, environment) = srv_key_send(
        &server,
        "POST",
        "/v1/environments",
        &key,
        Some(json!({"name": "second-env", "config": {"type": "self_hosted"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    let second_environment_id = environment["id"].as_str().expect("env id").to_owned();

    let deployment = create_deployment(&server, deployment_body(&deps)).await;
    let deployment_id = deployment["id"].as_str().expect("deployment id").to_owned();
    let (status, updated) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        Some(json!({
            "agent": {"type": "agent", "id": deps.agent_id, "version": 1},
            "environment_id": second_environment_id,
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "updated"}]
            }],
            "resources": [{
                "type": "file",
                "file_id": "file_still_missing"
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{updated}");

    let (status, updated) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        Some(json!({
            "agent": {"type": "agent", "id": deps.agent_id, "version": 1},
            "environment_id": second_environment_id,
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "updated"}]
            }],
            "schedule": null
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["environment_id"], second_environment_id);

    let (status, body) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        Some(json!({"agent": null})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let (status, body) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        Some(json!({"agent": "agent_missing"})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        Some(json!({"environment_id": "env_missing"})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    // Archived agents are rejected on create.
    let (status, agent) = srv_key_send(
        &server,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({"name": "archive-me", "model": {"id": "claude-sonnet-4-6"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let archived_agent_id = agent["id"].as_str().expect("agent id").to_owned();
    let (status, _) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/agents/{archived_agent_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let mut archived_agent_body = deployment_body(&deps);
    archived_agent_body["agent"] = json!(archived_agent_id);
    let (status, body) = srv_key_send(
        &server,
        "POST",
        "/v1/deployments",
        &key,
        Some(archived_agent_body),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    for uri in [
        "/v1/deployments?limit=42&include_archived=false&created_at%5Blte%5D=2999-01-01T00:00:00Z",
        "/v1/deployments?limit=not-a-number",
    ] {
        let (status, body) = srv_key_send(&server, "GET", uri, &key, None).await;
        if uri.contains("limit=not") {
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        } else {
            assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        }
    }

    // Failed run records from missing resource secrets and corrupt stored fields.
    let secret_deployment = create_deployment(&server, deployment_body(&deps)).await;
    let secret_deployment_id = secret_deployment["id"]
        .as_str()
        .expect("deployment id")
        .to_owned();
    let workspace_id = server.workspace_id.clone();
    server
        .store
        .with_workspace_context(workspace_id.as_str(), async {
            sqlx::query(
                "DELETE FROM deployment_resource_secrets \
                 WHERE workspace_id = $1 AND deployment_id = $2",
            )
            .bind(&workspace_id)
            .bind(&secret_deployment_id)
            .execute(server.store.pool())
            .await
            .expect("delete secrets");
        })
        .await;
    let (status, failed) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{secret_deployment_id}/run"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{failed}");
    assert_eq!(failed["error"]["type"], "session_resource_not_found_error");

    server
        .store
        .with_workspace_context(workspace_id.as_str(), async {
            sqlx::query(
                "UPDATE deployments SET resources = '[]'::jsonb, initial_events = $3 \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(&workspace_id)
            .bind(&secret_deployment_id)
            .bind(json!([{"type": "not_an_event"}]))
            .execute(server.store.pool())
            .await
            .expect("corrupt events");
        })
        .await;
    let (status, failed) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{secret_deployment_id}/run"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{failed}");
    assert_eq!(failed["error"]["type"], "unknown_error");

    server
        .store
        .with_workspace_context(workspace_id.as_str(), async {
            sqlx::query(
                "UPDATE deployments SET initial_events = $4, resources = $3 \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(&workspace_id)
            .bind(&secret_deployment_id)
            .bind(json!([{"type": "unsupported"}]))
            .bind(json!([{"type": "user.message", "content": [{"type": "text", "text": "run"}]}]))
            .execute(server.store.pool())
            .await
            .expect("corrupt resources");
        })
        .await;
    let (status, failed) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{secret_deployment_id}/run"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{failed}");
    assert_eq!(failed["error"]["type"], "session_resource_not_found_error");

    // Stored invalid schedules are skipped without panicking.
    let scheduled_deployment = create_deployment(&server, {
        let mut body = deployment_body(&deps);
        body["schedule"] = json!({"type": "cron", "expression": "0 0 * * *", "timezone": "UTC"});
        body
    })
    .await;
    let scheduled_id = scheduled_deployment["id"]
        .as_str()
        .expect("scheduled id")
        .to_owned();
    server
        .store
        .with_workspace_context(workspace_id.as_str(), async {
            sqlx::query(
                "UPDATE deployments SET schedule_expression = 'invalid', \
                 schedule_anchor_at = $3, schedule_last_run_at = NULL \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(&workspace_id)
            .bind(&scheduled_id)
            .bind(utc("2020-01-01T00:00:00Z"))
            .execute(server.store.pool())
            .await
            .expect("corrupt schedule");
        })
        .await;
    let kms = LocalKms::new(KMS_KEY);
    let summary = run_deployment_scheduler_tick_for_workspace(
        &server.store,
        &kms,
        &workspace_id,
        utc("2027-01-01T00:00:00Z"),
    )
    .await
    .expect("scheduler tick");
    assert!(summary.scanned >= 1);
}

#[tokio::test]
async fn deployment_archived_dependencies_run_filters_and_global_tick() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;
    let kms = LocalKms::new(KMS_KEY);

    // Archived environment and vault reject create.
    let (status, env) = srv_key_send(
        &server,
        "POST",
        "/v1/environments",
        &key,
        Some(json!({"name": "arch-env", "config": {"type": "self_hosted"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{env}");
    let archived_env_id = env["id"].as_str().expect("env id").to_owned();
    let (status, _) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/environments/{archived_env_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let mut body = deployment_body(&deps);
    body["environment_id"] = json!(archived_env_id);
    let (status, error) = srv_key_send(&server, "POST", "/v1/deployments", &key, Some(body)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");

    let (status, vault) = srv_key_send(
        &server,
        "POST",
        "/v1/vaults",
        &key,
        Some(json!({"display_name": "arch-vault"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{vault}");
    let archived_vault_id = vault["id"].as_str().expect("vault id").to_owned();
    let (status, _) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/vaults/{archived_vault_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let mut body = deployment_body(&deps);
    body["vault_ids"] = json!([archived_vault_id]);
    let (status, error) = srv_key_send(&server, "POST", "/v1/deployments", &key, Some(body)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");

    let deployment = create_deployment(&server, deployment_body(&deps)).await;
    let deployment_id = deployment["id"].as_str().expect("id").to_owned();
    let (status, error) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        Some(json!({"vault_ids": [archived_vault_id]})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    let (status, error) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        Some(json!({"environment_id": archived_env_id})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");

    let (status, memory) = srv_key_send(
        &server,
        "POST",
        "/v1/memory_stores",
        &key,
        Some(json!({"name": "update-resource-memory"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memory}");
    let memory_id = memory["id"].as_str().expect("memory id").to_owned();
    let (status, updated) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        Some(json!({"resources": [{"type": "memory_store", "memory_store_id": memory_id}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["resources"][0]["type"], "memory_store");

    let (status, run) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/run"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{run}");
    let run_id = run["id"].as_str().expect("run id").to_owned();
    let (status, filtered) = srv_key_send(
        &server,
        "GET",
        "/v1/deployment_runs?beta=true&created_at%5Bgt%5D=2000-01-01T00:00:00Z&created_at%5Blt%5D=2999-01-01T00:00:00Z&created_at%5Blte%5D=2999-01-01T00:00:00Z",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{filtered}");
    assert!(
        filtered["data"]
            .as_array()
            .expect("data")
            .iter()
            .any(|item| item["id"] == run_id.as_str()),
        "{filtered}"
    );
    let (status, error) = srv_key_send(
        &server,
        "GET",
        "/v1/deployment_runs?created_at%5Bgt%5D=bad",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    let (status, error) = srv_key_send(
        &server,
        "GET",
        "/v1/deployments?created_at%5Bgte%5D=bad",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");

    // A far-past global tick scans workspaces but cannot fire future schedules.
    let summary = ma_server::deployment_scheduler::run_deployment_scheduler_tick(
        &server.store,
        &kms,
        utc("1970-01-01T00:00:01Z"),
    )
    .await
    .expect("global scheduler tick");
    assert_eq!(summary.fired, 0);
}
