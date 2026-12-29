// SPDX-License-Identifier: Apache-2.0

//! A deployment run creates its session as the deployment: the ownership pair and
//! recording creator are inherited from the Deployment, so neither the scheduler nor
//! the actor that triggered the run takes ownership of what the run writes.

use std::sync::Arc;
use std::time::Instant;

use crate::*;
use common::{Auth, TestContext, create_human_member};
use ma_api::ids::{IdPrefix, new_id};
use ma_domain::authorization::IsolationProfile;
use ma_domain::identity::Role;
use ma_runtime::isolation::IsolationGuard;
use ma_server::build_router;
use ma_store::authority::ActorAuthority;

async fn deployment_attribution(
    server: &TestServer,
    deployment_id: &str,
) -> (Option<String>, Option<String>, Option<String>) {
    sqlx::query_as(
        "SELECT owner_subject_type, owner_subject_id, created_by_principal_id \
         FROM deployments WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&server.workspace_id)
    .bind(deployment_id)
    .fetch_one(server.store.pool())
    .await
    .expect("deployment attribution")
}

async fn session_attribution(
    server: &TestServer,
    session_id: &str,
) -> (Option<String>, Option<String>, Option<String>) {
    sqlx::query_as(
        "SELECT owner_subject_type, owner_subject_id, created_by_principal_id \
         FROM sessions WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&server.workspace_id)
    .bind(session_id)
    .fetch_one(server.store.pool())
    .await
    .expect("session attribution")
}

#[tokio::test]
async fn run_sessions_inherit_the_deployment_owner() {
    let server = setup().await;
    let deps = seed_dependencies(&server).await;
    let created = create_deployment(&server, deployment_body(&deps)).await;
    let deployment_id = created["id"].as_str().expect("deployment id").to_owned();
    let deployment_owner = deployment_attribution(&server, &deployment_id).await;

    let (status, run) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/run"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{run}");
    let session_id = run["session_id"].as_str().expect("session id").to_owned();
    assert_eq!(
        session_attribution(&server, &session_id).await,
        deployment_owner,
        "a manual run session belongs to the deployment owner"
    );
    // The run still carries the deployment snapshot it was configured with.
    let (status, session) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["deployment_id"], deployment_id);

    // A scheduled fire is attributed the same way: the scheduler never owns the run.
    let deps_key = server.admin_key.clone();
    let mut body = deployment_body(&deps);
    body["schedule"] = json!({
        "type": "cron",
        "expression": "0 0 * * *",
        "timezone": "UTC"
    });
    let scheduled = create_deployment(&server, body).await;
    let scheduled_id = scheduled["id"].as_str().expect("deployment id").to_owned();
    let scheduled_owner = deployment_attribution(&server, &scheduled_id).await;
    let anchor = utc("2027-01-01T00:00:00Z");
    let occurrence = utc("2027-01-02T00:00:00Z");
    set_schedule_anchor(&server, &scheduled_id, anchor).await;
    let fire_at = scheduled_fire_time(&scheduled_id, occurrence) + time::Duration::seconds(1);
    let kms = LocalKms::new(KMS_KEY);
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
    let runs = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployment_runs?deployment_id={scheduled_id}&limit=10"),
        &deps_key,
        None,
    )
    .await;
    assert_eq!(runs.0, StatusCode::OK, "{:?}", runs.1);
    let run = runs.1["data"]
        .as_array()
        .expect("runs")
        .first()
        .cloned()
        .expect("run");
    let scheduled_session = run["session_id"].as_str().expect("session id").to_owned();
    assert_eq!(run["trigger_context"]["type"], "schedule");
    assert_eq!(
        session_attribution(&server, &scheduled_session).await,
        scheduled_owner,
        "a scheduled run session belongs to the deployment owner"
    );
}

async fn issue_member_key(context: &TestContext, label: &str, role: Role) -> (String, String) {
    let issuer = format!(
        "https://issuer-{}.authz.test",
        uuid::Uuid::now_v7().simple()
    );
    let subject = format!("{label}-{}", uuid::Uuid::now_v7().simple());
    let principal_id = create_human_member(
        &context.store,
        &context.workspace_id,
        &issuer,
        &subject,
        label,
        role.as_str(),
    )
    .await;
    let auth = context
        .store
        .authenticate_api_key(&context.admin_key)
        .await
        .expect("authenticate admin key")
        .expect("admin context")
        .context;
    let authority = ActorAuthority::from_context(&auth);
    let key = context
        .store
        .create_api_key_for_principal(
            &context.workspace_id,
            &principal_id,
            &new_id(IdPrefix::ApiKey),
            &role.scopes(),
            &authority,
        )
        .await
        .expect("issue member key")
        .key;
    (principal_id, key)
}

/// In an owner-scoped deployment the run session is readable by the Deployment's
/// owner and invisible (404) to another member without a grant.
#[tokio::test]
async fn owner_scoped_run_session_follows_the_deployment_owner() {
    let context = TestContext::connect(SetupOptions::new(true, 1024 * 1024)).await;
    let mut state = context.state();
    state.isolation_guard = Arc::new(IsolationGuard::matched(
        IsolationProfile::OwnerScoped,
        Instant::now(),
    ));
    let router = build_router(state);
    let (owner_id, owner_key) = issue_member_key(&context, "owner", Role::Developer).await;
    let (_peer_id, peer_key) = issue_member_key(&context, "peer", Role::Developer).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let (status, agent) = common::send(
        &router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&context.admin_key),
        Some(json!({"name": format!("owner-run-agent-{suffix}"),
                    "model": {"id": "claude-sonnet-4-6"}})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = agent["id"].as_str().expect("agent id").to_owned();
    let (status, environment) = common::send(
        &router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(&context.admin_key),
        Some(json!({"name": format!("owner-run-env-{suffix}"),
                    "config": {"type": "self_hosted"}})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    let environment_id = environment["id"]
        .as_str()
        .expect("environment id")
        .to_owned();
    let body = json!({
        "name": "owner-run",
        "agent": agent_id,
        "environment_id": environment_id,
        "initial_events": [{
            "type": "user.message",
            "content": [{"type": "text", "text": "start"}]
        }],
        "resources": []
    });
    let (status, deployment) = common::send(
        &router,
        "POST",
        "/v1/deployments?beta=true",
        Auth::ApiKey(&owner_key),
        Some(body),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deployment}");
    let deployment_id = deployment["id"].as_str().expect("deployment id").to_owned();
    let (status, run) = common::send(
        &router,
        "POST",
        &format!("/v1/deployments/{deployment_id}/run"),
        Auth::ApiKey(&owner_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{run}");
    let session_id = run["session_id"].as_str().expect("session id").to_owned();

    let (status, session) = common::send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&owner_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["deployment_id"], deployment_id);
    let (status, denied) = common::send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&peer_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{denied}");
    let attribution: (Option<String>, Option<String>, Option<String>) = sqlx::query_as(
        "SELECT owner_subject_type, owner_subject_id, created_by_principal_id \
         FROM sessions WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&context.workspace_id)
    .bind(&session_id)
    .fetch_one(context.store.pool())
    .await
    .expect("session attribution");
    assert_eq!(
        attribution,
        (
            Some("principal".to_owned()),
            Some(owner_id.clone()),
            Some(owner_id)
        )
    );
}

/// An owner-less Deployment (service-managed or historical) keeps its runs owner-less;
/// inheritance must not invent an owner for them.
#[tokio::test]
async fn owner_null_deployment_runs_stay_owner_null() {
    let server = setup().await;
    let deps = seed_dependencies(&server).await;
    let deployment_id = new_id(IdPrefix::Deployment);
    sqlx::query(
        "INSERT INTO deployments (id, workspace_id, name, agent_id, agent_version, \
         environment_id, vault_ids, initial_events, resources, metadata, status, revision, \
         created_at, updated_at) \
         VALUES ($1, $2, 'historical', $3, 1, $4, '{}'::text[], \
         '[{\"type\":\"user.message\",\"content\":[{\"type\":\"text\",\"text\":\"start\"}]}]'::jsonb, \
         '[]'::jsonb, '{}'::jsonb, 'active', 1, now(), now())",
    )
    .bind(&deployment_id)
    .bind(&server.workspace_id)
    .bind(&deps.agent_id)
    .bind(&deps.environment_id)
    .execute(server.store.pool())
    .await
    .expect("insert owner-less deployment");
    assert_eq!(
        deployment_attribution(&server, &deployment_id).await,
        (None, None, None)
    );

    let (status, run) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/run"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{run}");
    let session_id = run["session_id"]
        .as_str()
        .unwrap_or_else(|| panic!("run without session: {run}"))
        .to_owned();
    assert_eq!(
        session_attribution(&server, &session_id).await,
        (None, None, None),
        "the background actor does not become the owner"
    );
}
