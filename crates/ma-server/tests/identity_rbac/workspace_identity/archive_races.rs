// SPDX-License-Identifier: Apache-2.0

//! Deterministic archive-vs-write concurrency coverage.

use std::time::Duration;

use axum::http::StatusCode;
use ma_domain::ErrorCode;
use ma_domain::identity::Role;
use ma_store::StoreError;
use ma_store::authority::{ActorAuthority, CredentialSource};
use ma_store::kms::LocalKms;
use ma_store::principal::NewPrincipal;
use ma_store::sessions::{AgentSelection, NewSession, NewSessionEvent};
use serde_json::json;

use super::{OidcHarness, assert_coded};
use crate::common::{Auth, create_human_member, send};
use crate::support::db::unique;

fn coded(error: &StoreError) -> Option<&'static str> {
    match error {
        StoreError::InvalidCoded { code, .. }
        | StoreError::ForbiddenCoded { code, .. }
        | StoreError::ConflictCoded { code, .. }
        | StoreError::RateLimitedCoded { code, .. } => Some(code),
        _ => None,
    }
}

fn owner_authority(workspace_id: &str, principal_id: &str) -> ActorAuthority {
    ActorAuthority::new(
        workspace_id,
        Some(principal_id.to_owned()),
        Role::Owner,
        Role::Owner.scopes(),
        CredentialSource::Oidc,
    )
}

async fn create_agent_and_environment(router: &axum::Router, key: &str) -> (String, String) {
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(key),
        Some(json!({"name": "archive-race-agent", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let (status, environment) = send(
        router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(key),
        Some(json!({"name": "archive-race-env", "config": {"type": "self_hosted"}})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    (
        agent["id"].as_str().expect("agent id").to_owned(),
        environment["id"]
            .as_str()
            .expect("environment id")
            .to_owned(),
    )
}

#[tokio::test]
async fn archive_linearizes_with_new_work_turn_session_and_membership_writes() {
    let harness = OidcHarness::new(true).await;
    let router = &harness.router;
    let store = &harness.context.store;
    let admin_key = harness.context.admin_key.clone();
    let workspace_id = harness.context.workspace_id.clone();
    let (agent_id, environment_id) = create_agent_and_environment(router, &admin_key).await;

    let owner_principal = create_human_member(
        store,
        &workspace_id,
        &harness.issuer,
        "race-owner",
        "Race Owner",
        "owner",
    )
    .await;
    let member_principal = create_human_member(
        store,
        &workspace_id,
        &harness.issuer,
        "race-member",
        "Race Member",
        "developer",
    )
    .await;
    let owner = owner_authority(&workspace_id, &owner_principal);
    let service_principal_id = unique("prin_race_service");
    store
        .create_principal(
            &workspace_id,
            &service_principal_id,
            NewPrincipal {
                kind: "service_account",
                display_name: "Race Service",
                identity_provider: None,
                external_subject: None,
                role: Some(Role::Viewer),
            },
            &owner,
        )
        .await
        .expect("service principal");

    let (status, session) = send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({"agent": agent_id, "environment_id": environment_id})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let existing_session = session["id"].as_str().expect("session id").to_owned();
    let before = store
        .get_workspace(&workspace_id)
        .await
        .expect("workspace before race");

    // Hold the Workspace archive update uncommitted so every concurrent write
    // must serialize behind the Workspace row lock and re-read archived_at.
    let mut archive_tx = store.pool().begin().await.expect("archive tx");
    sqlx::query("UPDATE workspaces SET archived_at = now() WHERE id = $1")
        .bind(&workspace_id)
        .execute(&mut *archive_tx)
        .await
        .expect("archive update");

    let race_session_id = unique("sesn_race");
    let race_event_id = unique("sevt_race_init");
    let new_session = NewSession {
        id: race_session_id.clone(),
        primary_thread_id: unique("thrd_race"),
        workspace_id: workspace_id.clone(),
        agent: AgentSelection {
            id: agent_id.clone(),
            version: None,
            overrides: None,
        },
        environment_id: environment_id.clone(),
        deployment_id: None,
        title: None,
        metadata: json!({}),
        vault_ids: Vec::new(),
        resources: Vec::new(),
        initial_events: vec![NewSessionEvent {
            id: race_event_id.clone(),
            event_type: "user.message".to_owned(),
            payload: json!({
                "type": "user.message",
                "id": race_event_id,
                "content": [{"type": "text", "text": "race"}]
            }),
            thread_id: None,
            outcome: None,
        }],
    };
    let turn_event_id = unique("sevt_race_turn");
    let store_session = store.clone();
    let session_handle = tokio::spawn(async move {
        store_session
            .create_session(&new_session, &LocalKms::new("archive-race"), "test")
            .await
    });
    let store_turn = store.clone();
    let ws_turn = workspace_id.clone();
    let session_turn = existing_session.clone();
    let turn_handle = tokio::spawn(async move {
        let event = NewSessionEvent {
            id: turn_event_id.clone(),
            event_type: "user.message".to_owned(),
            payload: json!({
                "type": "user.message",
                "id": turn_event_id,
                "content": [{"type": "text", "text": "turn"}]
            }),
            thread_id: None,
            outcome: None,
        };
        store_turn
            .append_events(&ws_turn, &session_turn, &[event], None, None, "test")
            .await
    });
    let store_work = store.clone();
    let ws_work = workspace_id.clone();
    let session_work = existing_session.clone();
    let env_work = environment_id.clone();
    let work_handle = tokio::spawn(async move {
        store_work
            .ensure_harness_work(&ws_work, &session_work, &env_work)
            .await
    });
    let invitation_id = unique("invt_race");
    let invite_id = invitation_id.clone();
    let owner_invite = owner.clone();
    let store_invite = store.clone();
    let invitation_handle = tokio::spawn(async move {
        store_invite
            .create_invitation(&owner_invite, &invite_id, "developer")
            .await
    });
    let ws_role = workspace_id.clone();
    let role_target = service_principal_id.clone();
    let owner_role = owner.clone();
    let store_role = store.clone();
    let role_handle = tokio::spawn(async move {
        store_role
            .grant_principal_role(&ws_role, &role_target, Role::Developer, &owner_role)
            .await
    });
    let race_principal_id = unique("prin_race_new");
    let principal_id_for_task = race_principal_id.clone();
    let ws_principal = workspace_id.clone();
    let owner_principal_auth = owner.clone();
    let store_principal = store.clone();
    let principal_handle = tokio::spawn(async move {
        store_principal
            .create_principal(
                &ws_principal,
                &principal_id_for_task,
                NewPrincipal {
                    kind: "service_account",
                    display_name: "Race New Service",
                    identity_provider: None,
                    external_subject: None,
                    role: Some(Role::Viewer),
                },
                &owner_principal_auth,
            )
            .await
    });
    let remove_target = member_principal.clone();
    let owner_remove = owner.clone();
    let store_remove = store.clone();
    let remove_handle = tokio::spawn(async move {
        store_remove
            .remove_workspace_member(&owner_remove, &remove_target)
            .await
    });
    let ws_rename = workspace_id.clone();
    let store_rename = store.clone();
    let rename_handle = tokio::spawn(async move {
        store_rename
            .update_workspace_name(&ws_rename, "renamed-during-archive", "test")
            .await
    });
    tokio::task::yield_now().await;
    archive_tx.commit().await.expect("archive commit");

    let (
        session_task,
        turn_task,
        work_task,
        invitation_task,
        role_task,
        principal_task,
        remove_task,
        rename_task,
    ) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(
            session_handle,
            turn_handle,
            work_handle,
            invitation_handle,
            role_handle,
            principal_handle,
            remove_handle,
            rename_handle
        )
    })
    .await
    .expect("archive race must not deadlock");

    let session_result = session_task.expect("session task");
    assert_eq!(
        coded(
            session_result
                .as_ref()
                .expect_err("session must be rejected")
        ),
        Some(ErrorCode::WorkspaceArchived.as_str())
    );
    let turn_result = turn_task.expect("turn task");
    assert_eq!(
        coded(turn_result.as_ref().expect_err("turn must be rejected")),
        Some(ErrorCode::WorkspaceArchived.as_str())
    );
    assert!(
        work_task
            .expect("work task")
            .expect("work result")
            .is_none()
    );
    let invitation_result = invitation_task.expect("invitation task");
    assert_eq!(
        coded(
            invitation_result
                .as_ref()
                .expect_err("invitation must be rejected")
        ),
        Some(ErrorCode::WorkspaceArchived.as_str())
    );
    let role_result = role_task.expect("role task");
    assert_eq!(
        coded(
            role_result
                .as_ref()
                .expect_err("role grant must be rejected")
        ),
        Some(ErrorCode::WorkspaceArchived.as_str())
    );
    let principal_result = principal_task.expect("principal task");
    assert_eq!(
        coded(
            principal_result
                .as_ref()
                .expect_err("principal must be rejected")
        ),
        Some(ErrorCode::WorkspaceArchived.as_str())
    );
    let remove_result = remove_task.expect("remove task");
    assert_eq!(
        coded(
            remove_result
                .as_ref()
                .expect_err("member removal must be rejected")
        ),
        Some(ErrorCode::WorkspaceArchived.as_str())
    );
    let rename_result = rename_task.expect("rename task");
    assert_eq!(
        coded(rename_result.as_ref().expect_err("rename must be rejected")),
        Some(ErrorCode::WorkspaceArchived.as_str())
    );

    let after = store
        .get_workspace(&workspace_id)
        .await
        .expect("workspace after race");
    assert!(after.archived_at.is_some());
    assert_eq!(after.name, before.name);
    let session_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sessions WHERE workspace_id = $1 AND id = $2")
            .bind(&workspace_id)
            .bind(&race_session_id)
            .fetch_one(store.pool())
            .await
            .expect("race session count");
    assert_eq!(session_count, 0, "no session may be stranded after archive");
    let turn_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM session_events WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(&workspace_id)
    .bind(&existing_session)
    .fetch_one(store.pool())
    .await
    .expect("race turn count");
    assert_eq!(turn_count, 0, "no turn may be inserted after archive");
    let work_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM environment_work WHERE workspace_id = $1 AND data_id = $2",
    )
    .bind(&workspace_id)
    .bind(&existing_session)
    .fetch_one(store.pool())
    .await
    .expect("race work count");
    assert_eq!(work_count, 0, "no work may be created after archive");
    let invitation_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM workspace_invitations WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&invitation_id)
    .fetch_one(store.pool())
    .await
    .expect("race invitation count");
    assert_eq!(invitation_count, 0);
    let service_roles: Vec<String> = sqlx::query_scalar(
        "SELECT role FROM principal_roles WHERE workspace_id = $1 AND principal_id = $2",
    )
    .bind(&workspace_id)
    .bind(&service_principal_id)
    .fetch_all(store.pool())
    .await
    .expect("service roles");
    assert_eq!(service_roles, vec!["viewer".to_owned()]);
    let new_principal_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM principals WHERE workspace_id = $1 AND id = $2")
            .bind(&workspace_id)
            .bind(&race_principal_id)
            .fetch_one(store.pool())
            .await
            .expect("race principal count");
    assert_eq!(new_principal_count, 0);
    let member_state: (Option<time::OffsetDateTime>, Option<time::OffsetDateTime>) =
        sqlx::query_as(
            "SELECT m.removed_at, p.disabled_at FROM workspace_memberships m \
             JOIN principals p \
               ON p.workspace_id = m.workspace_id AND p.id = m.principal_id \
             WHERE m.workspace_id = $1 AND m.principal_id = $2",
        )
        .bind(&workspace_id)
        .bind(&member_principal)
        .fetch_one(store.pool())
        .await
        .expect("member state");
    assert_eq!(member_state, (None, None));

    // Existing sessions still resolve but the HTTP gate rejects new work.
    let (status, body) = send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({"agent": agent_id, "environment_id": environment_id})),
        &[],
    )
    .await;
    assert_coded(status, &body, StatusCode::FORBIDDEN, "workspace_archived");
    let (status, body) = send(
        router,
        "POST",
        &format!("/v1/sessions/{existing_session}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "no"}]}]})),
        &[],
    )
    .await;
    assert_coded(status, &body, StatusCode::FORBIDDEN, "workspace_archived");

    harness.stop().await;
}

#[tokio::test]
async fn archive_linearizes_with_environment_poll_and_harness_claim() {
    let harness = OidcHarness::new(true).await;
    let router = &harness.router;
    let store = &harness.context.store;
    let admin_key = harness.context.admin_key.clone();
    let workspace_id = harness.context.workspace_id.clone();
    let (agent_id, environment_id) = create_agent_and_environment(router, &admin_key).await;
    let (status, session) = send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "race"}]
            }]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let queued_work: (String, Option<time::OffsetDateTime>) = sqlx::query_as(
        "SELECT state, claimed_at FROM environment_work \
         WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("queued work");
    assert_eq!(queued_work.0, "queued");
    assert!(queued_work.1.is_none());

    let mut archive_tx = store.pool().begin().await.expect("archive tx");
    sqlx::query("UPDATE workspaces SET archived_at = now() WHERE id = $1")
        .bind(&workspace_id)
        .execute(&mut *archive_tx)
        .await
        .expect("archive update");
    let store_poll = store.clone();
    let ws_poll = workspace_id.clone();
    let env_poll = environment_id.clone();
    let poll_handle = tokio::spawn(async move {
        store_poll
            .poll_environment_work(&ws_poll, &env_poll, Some("race-worker"), 5_000)
            .await
    });
    let store_claim = store.clone();
    let ws_claim = workspace_id.clone();
    let claim_handle = tokio::spawn(async move {
        store_claim
            .claim_harness_runs_batch(Some(&ws_claim), "race-harness", 30, 10)
            .await
    });
    tokio::task::yield_now().await;
    archive_tx.commit().await.expect("archive commit");

    let (poll_task, claim_task) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(poll_handle, claim_handle)
    })
    .await
    .expect("archive race must not deadlock");
    assert!(
        poll_task
            .expect("poll task")
            .expect("poll result")
            .is_none()
    );
    assert!(
        claim_task
            .expect("claim task")
            .expect("claim result")
            .is_empty()
    );

    let work_state: (String, Option<time::OffsetDateTime>, i64) = sqlx::query_as(
        "SELECT state, claimed_at, claim_generation FROM environment_work \
         WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("work state");
    assert_eq!(work_state.0, "queued");
    assert!(work_state.1.is_none());
    assert_eq!(work_state.2, 0);
    let token_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM session_tokens WHERE workspace_id = $1")
            .bind(&workspace_id)
            .fetch_one(store.pool())
            .await
            .expect("token count");
    assert_eq!(token_count, 0);
    let run_state: (String, bool, Option<String>, i64) = sqlx::query_as(
        "SELECT state, runnable, lease_owner, lease_epoch FROM harness_runs \
         WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("run state");
    assert_eq!(run_state.0, "queued");
    assert!(run_state.1);
    assert!(run_state.2.is_none());
    assert_eq!(run_state.3, 0);

    harness.stop().await;
}
