// SPDX-License-Identifier: Apache-2.0

//! Extension route contract for the literal share/transfer/claim routes and the
//! `sharing` capability block advertised by `GET /v1/runtide/context`.

use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use serde_json::{Value, json};

use super::matrix::{expect, expect_ok};
use super::support::{
    EDITOR, Fixture, MANAGER, OPERATOR, VIEWER, active_grants, audit_rows, create_deployment,
    create_dream, create_memory_store, create_session, fixture, upload_file,
};
use crate::common::{Auth, send};

/// Literal route prefix paired with the stored `resource_type` value.
const PREFIXES: [(&str, &str); 5] = [
    ("sessions", "session"),
    ("files", "file"),
    ("memory_stores", "memory_store"),
    ("dreams", "dream"),
    ("deployments", "deployment"),
];

fn shares_uri(prefix: &str, resource_id: &str) -> String {
    format!("/v1/runtide/{prefix}/{resource_id}/shares")
}

fn principal_grant(grantee_id: &str, role_ref: &str) -> Value {
    json!({
        "grantee_type": "principal",
        "grantee_id": grantee_id,
        "role_ref": role_ref
    })
}

async fn create_resource(fixture: &Fixture, prefix: &str, label: &str) -> String {
    match prefix {
        "sessions" => {
            create_session(
                &fixture.router,
                &fixture.owner.key,
                &fixture.agent_id,
                &fixture.environment_id,
            )
            .await
        }
        "files" => upload_file(&fixture.router, &fixture.owner.key, &format!("{label}.txt")).await,
        "memory_stores" => create_memory_store(&fixture.router, &fixture.owner.key, label).await,
        "dreams" => {
            let store =
                create_memory_store(&fixture.router, &fixture.owner.key, &format!("{label}-in"))
                    .await;
            create_dream(&fixture.router, &fixture.owner.key, &store).await
        }
        _ => {
            create_deployment(
                &fixture.router,
                &fixture.owner.key,
                &fixture.agent_id,
                &fixture.environment_id,
                label,
            )
            .await
        }
    }
}

#[tokio::test]
async fn grant_lifecycle_is_idempotent_on_every_literal_prefix() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    for (prefix, resource_type) in PREFIXES {
        let label = format!("{prefix}-lifecycle");
        let id = create_resource(&fixture, prefix, &label).await;
        let shares = shares_uri(prefix, &id);
        let first = expect_ok(
            &fixture.router,
            "PUT",
            &shares,
            &fixture.owner.key,
            Some(principal_grant(&fixture.peer.principal_id, VIEWER)),
        )
        .await;
        let first_id = first["id"].as_str().expect("grant id").to_owned();
        assert!(first_id.starts_with("grnt_"), "{first}");
        assert_eq!(first["grantee_type"], "principal");
        assert_eq!(first["grantee_id"], fixture.peer.principal_id);
        assert_eq!(first["role_ref"], VIEWER);
        assert!(first["expires_at"].is_null(), "{first}");

        let repeat = expect_ok(
            &fixture.router,
            "PUT",
            &shares,
            &fixture.owner.key,
            Some(principal_grant(&fixture.peer.principal_id, VIEWER)),
        )
        .await;
        assert_eq!(repeat["id"], first["id"], "identical PUT is idempotent");

        let view = expect_ok(&fixture.router, "GET", &shares, &fixture.owner.key, None).await;
        assert_eq!(view["resource_type"], resource_type);
        assert_eq!(view["resource_id"], id);
        assert_eq!(view["owner"]["subject_type"], "principal");
        assert_eq!(view["owner"]["subject_id"], fixture.owner.principal_id);
        assert_eq!(view["grants"].as_array().expect("grants").len(), 1);
        assert_eq!(view["capabilities"]["view"], true);
        assert_eq!(view["capabilities"]["delete"], true);
        assert_eq!(view["capabilities"]["share"], true);
        assert_eq!(view["capabilities"]["transfer"], true);
        assert_eq!(
            view["capabilities"]["use"],
            prefix != "files",
            "files support no use or edit action"
        );
        assert_eq!(view["capabilities"]["edit"], prefix != "files");
        assert_eq!(view["capabilities"]["claim"], false, "owned resources");

        let replaced = expect_ok(
            &fixture.router,
            "PUT",
            &shares,
            &fixture.owner.key,
            Some(principal_grant(&fixture.peer.principal_id, EDITOR)),
        )
        .await;
        let replaced_id = replaced["id"].as_str().expect("grant id").to_owned();
        assert_ne!(replaced_id, first_id, "role change mints a new row");
        assert_eq!(replaced["role_ref"], EDITOR);
        let view = expect_ok(&fixture.router, "GET", &shares, &fixture.owner.key, None).await;
        let grants = view["grants"].as_array().expect("grants");
        assert_eq!(grants.len(), 1, "one active role per grantee");
        assert_eq!(grants[0]["id"], replaced_id);

        let revoke = format!("{shares}/{replaced_id}");
        let (status, body) = send(
            &fixture.router,
            "DELETE",
            &revoke,
            Auth::ApiKey(&fixture.owner.key),
            None,
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        let (status, body) = send(
            &fixture.router,
            "DELETE",
            &revoke,
            Auth::ApiKey(&fixture.owner.key),
            None,
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        assert_eq!(
            active_grants(
                &fixture.context.store,
                &fixture.context.workspace_id,
                resource_type,
                &id
            )
            .await,
            0
        );

        // Re-granting after revocation uses a fresh grant id.
        let regranted = expect_ok(
            &fixture.router,
            "PUT",
            &shares,
            &fixture.owner.key,
            Some(principal_grant(&fixture.peer.principal_id, VIEWER)),
        )
        .await;
        assert_ne!(regranted["id"], replaced_id);
        // A manager grantee may manage grants and transfer ownership.
        expect_ok(
            &fixture.router,
            "PUT",
            &shares,
            &fixture.owner.key,
            Some(principal_grant(&fixture.viewer.principal_id, MANAGER)),
        )
        .await;
        // `workspace_members` grantees are accepted outside `owner_scoped_strict`.
        expect_ok(
            &fixture.router,
            "PUT",
            &shares,
            &fixture.owner.key,
            Some(json!({
                "grantee_type": "workspace_members",
                "grantee_id": fixture.context.workspace_id,
                "role_ref": OPERATOR
            })),
        )
        .await;
        let view = expect_ok(&fixture.router, "GET", &shares, &fixture.owner.key, None).await;
        assert_eq!(view["grants"].as_array().expect("grants").len(), 3);

        let created = audit_rows(
            &fixture.context.store,
            &fixture.context.workspace_id,
            "grant.created",
            Some(&id),
        )
        .await;
        assert_eq!(created.len(), 5, "{prefix}: {created:?}");
        assert!(
            created.iter().all(|row| row.outcome == "allow"
                && row.reason.as_deref() == Some("owner")
                && row.isolation_action.as_deref() == Some("grant.created")
                && row.request_id.is_some()),
            "{prefix}: {created:?}"
        );
        let revoked = audit_rows(
            &fixture.context.store,
            &fixture.context.workspace_id,
            "grant.revoked",
            Some(&id),
        )
        .await;
        assert_eq!(revoked.len(), 2, "{prefix}: {revoked:?}");
        assert!(
            revoked
                .iter()
                .all(|row| row.reason.as_deref() == Some("owner")
                    && row.isolation_action.as_deref() == Some("grant.revoked")),
            "{prefix}: {revoked:?}"
        );
        assert!(
            revoked.iter().any(|row| row
                .details
                .as_ref()
                .is_some_and(|details| { details["revocation_reason"] == "replaced" })),
            "role change records the replaced row"
        );
        let (status, body) = send(
            &fixture.router,
            "DELETE",
            &format!("{shares}/grnt_missing"),
            Auth::ApiKey(&fixture.owner.key),
            None,
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    }
}

#[tokio::test]
async fn owner_null_share_view_reports_claim_capability_and_blocks_granting() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let session = create_session(
        &fixture.router,
        &fixture.service_key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let shares = shares_uri("sessions", &session);
    let view = expect_ok(&fixture.router, "GET", &shares, &fixture.service_key, None).await;
    assert_eq!(view["resource_type"], "session");
    assert!(view["owner"].is_null(), "{view}");
    assert!(view["grants"].as_array().expect("grants").is_empty());
    assert_eq!(view["capabilities"]["claim"], true, "creator may claim");
    assert_eq!(view["capabilities"]["share"], false);
    assert_eq!(view["capabilities"]["transfer"], false);

    let member_view = expect_ok(&fixture.router, "GET", &shares, &fixture.peer.key, None).await;
    assert_eq!(
        member_view["capabilities"]["claim"], false,
        "ordinary members cannot claim"
    );

    for (method, uri, body) in [
        (
            "PUT",
            shares.clone(),
            Some(principal_grant(&fixture.peer.principal_id, VIEWER)),
        ),
        (
            "POST",
            format!("/v1/runtide/sessions/{session}/transfer"),
            Some(json!({"target_principal_id": fixture.peer.principal_id})),
        ),
        ("DELETE", format!("{shares}/grnt_missing"), None),
    ] {
        let response = expect(
            &fixture.router,
            method,
            &uri,
            &fixture.owner.key,
            body,
            StatusCode::CONFLICT,
            &[],
        )
        .await;
        assert_eq!(response["error"]["type"], "conflict_error");
        assert_eq!(
            response["error"]["details"]["error_code"], "resource_not_owned",
            "{method} {uri}: {response}"
        );
    }

    let claimed = expect_ok(
        &fixture.router,
        "POST",
        &format!("/v1/runtide/sessions/{session}/claim"),
        &fixture.admin.key,
        Some(json!({})),
    )
    .await;
    assert_eq!(claimed["resource_type"], "session");
    assert_eq!(claimed["owner"]["subject_id"], fixture.admin.principal_id);
    let audit = audit_rows(
        &fixture.context.store,
        &fixture.context.workspace_id,
        "owner.claimed",
        Some(&session),
    )
    .await;
    assert_eq!(audit.len(), 1, "{audit:?}");
    assert_eq!(audit[0].reason.as_deref(), Some("admin_override"));
    assert_eq!(audit[0].isolation_action.as_deref(), Some("owner.claimed"));
    assert_eq!(
        audit[0].subject_id.as_deref(),
        Some(fixture.admin.principal_id.as_str())
    );
    let view = expect_ok(&fixture.router, "GET", &shares, &fixture.admin.key, None).await;
    assert_eq!(view["owner"]["subject_id"], fixture.admin.principal_id);
    assert_eq!(view["capabilities"]["claim"], false);
    let reclaimed = expect(
        &fixture.router,
        "POST",
        &format!("/v1/runtide/sessions/{session}/claim"),
        &fixture.admin.key,
        Some(json!({})),
        StatusCode::CONFLICT,
        &[],
    )
    .await;
    assert_eq!(
        reclaimed["error"]["details"]["error_code"],
        "resource_already_owned"
    );

    // The recorded creator claims an owner-null resource for itself.
    let file = upload_file(&fixture.router, &fixture.service_key, "claim-me.txt").await;
    let claimed = expect_ok(
        &fixture.router,
        "POST",
        &format!("/v1/runtide/files/{file}/claim"),
        &fixture.service_key,
        Some(json!({})),
    )
    .await;
    assert_eq!(claimed["resource_type"], "file");
    let audit = audit_rows(
        &fixture.context.store,
        &fixture.context.workspace_id,
        "owner.claimed",
        Some(&file),
    )
    .await;
    assert_eq!(audit.len(), 1, "{audit:?}");
    assert_eq!(audit[0].reason.as_deref(), Some("owner"));
    assert_eq!(
        audit[0].subject_id, audit[0].principal_id,
        "the claimant is the affected subject"
    );
}

#[tokio::test]
async fn transfer_replaces_owner_and_keeps_creator_and_grants() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let session = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let shares = shares_uri("sessions", &session);
    let grant = expect_ok(
        &fixture.router,
        "PUT",
        &shares,
        &fixture.owner.key,
        Some(principal_grant(&fixture.viewer.principal_id, VIEWER)),
    )
    .await;
    let created_by: Option<String> = sqlx::query_scalar(
        "SELECT created_by_principal_id FROM sessions WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&fixture.context.workspace_id)
    .bind(&session)
    .fetch_one(fixture.context.store.pool())
    .await
    .expect("creator attribution");
    assert_eq!(
        created_by.as_deref(),
        Some(fixture.owner.principal_id.as_str())
    );

    let transferred = expect_ok(
        &fixture.router,
        "POST",
        &format!("/v1/runtide/sessions/{session}/transfer"),
        &fixture.owner.key,
        Some(json!({"target_principal_id": fixture.peer.principal_id})),
    )
    .await;
    assert_eq!(transferred["owner"]["subject_type"], "principal");
    assert_eq!(
        transferred["owner"]["subject_id"],
        fixture.peer.principal_id
    );

    let view = expect_ok(&fixture.router, "GET", &shares, &fixture.peer.key, None).await;
    assert_eq!(
        view["owner"]["subject_id"],
        fixture.peer.principal_id.as_str()
    );
    let grants = view["grants"].as_array().expect("grants");
    assert_eq!(grants.len(), 1, "transfer does not rewrite grants");
    assert_eq!(grants[0]["id"], grant["id"]);
    let created_by: Option<String> = sqlx::query_scalar(
        "SELECT created_by_principal_id FROM sessions WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&fixture.context.workspace_id)
    .bind(&session)
    .fetch_one(fixture.context.store.pool())
    .await
    .expect("creator attribution");
    assert_eq!(
        created_by.as_deref(),
        Some(fixture.owner.principal_id.as_str()),
        "transfer keeps the recorded creator"
    );

    let (status, body) = send(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{session}"),
        Auth::ApiKey(&fixture.owner.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, _) = send(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{session}"),
        Auth::ApiKey(&fixture.viewer.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "grantee keeps access");

    let audit = audit_rows(
        &fixture.context.store,
        &fixture.context.workspace_id,
        "owner.transferred",
        Some(&session),
    )
    .await;
    assert_eq!(audit.len(), 1, "{audit:?}");
    assert_eq!(audit[0].reason.as_deref(), Some("owner"));
    assert_eq!(
        audit[0].isolation_action.as_deref(),
        Some("owner.transferred")
    );
    assert_eq!(
        audit[0].subject_id.as_deref(),
        Some(fixture.peer.principal_id.as_str())
    );
    assert_eq!(
        audit[0].principal_id.as_deref(),
        Some(fixture.owner.principal_id.as_str())
    );
    assert_eq!(
        audit[0]
            .details
            .as_ref()
            .and_then(|details| details["previous_owner_subject_id"].as_str()),
        Some(fixture.owner.principal_id.as_str())
    );
}

#[tokio::test]
async fn context_advertises_sharing_capabilities_per_profile() {
    for (profile, workspace_members_grants) in [
        (IsolationProfile::WorkspaceShared, true),
        (IsolationProfile::OwnerScoped, true),
        (IsolationProfile::OwnerScopedStrict, false),
    ] {
        let fixture = fixture(profile).await;
        let body = expect_ok(
            &fixture.router,
            "GET",
            "/v1/runtide/context",
            &fixture.owner.key,
            None,
        )
        .await;
        let sharing = &body["capabilities"]["sharing"];
        assert_eq!(
            sharing["resource_types"],
            json!(["session", "file", "memory_store", "dream", "deployment"])
        );
        assert_eq!(
            sharing["grantee_types"],
            json!(["principal", "workspace_members"])
        );
        assert_eq!(sharing["roles"], json!([VIEWER, OPERATOR, EDITOR, MANAGER]));
        assert_eq!(
            sharing["workspace_members_grants"],
            workspace_members_grants
        );
        assert_eq!(sharing["max_active_grants_per_resource"], 64);
        assert_eq!(sharing["max_active_grants_per_grantee"], 256);
        assert_eq!(body["capabilities"]["isolation_profile"], profile.as_str());
        assert_eq!(
            body["capabilities"]["sees_others_resources"],
            profile == IsolationProfile::WorkspaceShared
        );
    }
}
