// SPDX-License-Identifier: Apache-2.0

//! Owner-scoped visibility for the session effective-tools extension route.

use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;

use super::matrix::{expect_error, expect_ok};
use super::support::{VIEWER, create_session, fixture, router_for, set_grant};
use crate::common::{SetupOptions, TestContext};

#[tokio::test]
async fn effective_tools_route_follows_owner_scoped_visibility() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let mine = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let theirs = create_session(
        &fixture.router,
        &fixture.peer.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let uri = format!("/v1/runtide/sessions/{mine}/effective-tools");

    let body = expect_ok(&fixture.router, "GET", &uri, &fixture.owner.key, None).await;
    assert_eq!(body["type"], "session_effective_tools");
    assert_eq!(body["session_id"], mine);

    for key in [fixture.peer.key.as_str(), fixture.service_key.as_str()] {
        let denied = expect_error(
            &fixture.router,
            "GET",
            &uri,
            key,
            None,
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
        assert!(!denied.to_string().contains(&mine), "{denied}");
    }
    let other_uri = format!("/v1/runtide/sessions/{theirs}/effective-tools");
    let denied = expect_error(
        &fixture.router,
        "GET",
        &other_uri,
        &fixture.owner.key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
    assert!(!denied.to_string().contains(&theirs), "{denied}");

    let foreign = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let foreign_router = router_for(&foreign, IsolationProfile::OwnerScoped);
    let denied = expect_error(
        &foreign_router,
        "GET",
        &uri,
        &foreign.admin_key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
    assert!(!denied.to_string().contains(&mine), "{denied}");

    set_grant(
        &fixture.context.store,
        &fixture.context.workspace_id,
        "session",
        &mine,
        "principal",
        &fixture.viewer.principal_id,
        VIEWER,
    )
    .await;
    let body = expect_ok(&fixture.router, "GET", &uri, &fixture.viewer.key, None).await;
    assert_eq!(body["session_id"], mine);
}
