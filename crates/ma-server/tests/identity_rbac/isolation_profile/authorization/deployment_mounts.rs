// SPDX-License-Identifier: Apache-2.0

//! Deployment resource configuration target authorization.

use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use serde_json::{Value, json};

use super::support::{
    create_memory_store, file_resource, fixture, github_resource, memory_resource, upload_file,
};
use crate::common::{Auth, send};

#[tokio::test]
async fn deployment_resource_targets_follow_profile_visibility() {
    for profile in IsolationProfile::ALL {
        let fixture = fixture(profile).await;
        let shared = profile == IsolationProfile::WorkspaceShared;
        let ws = fixture.context.workspace_id.clone();
        let file = upload_file(&fixture.router, &fixture.owner.key, "deployment.txt").await;
        let store =
            create_memory_store(&fixture.router, &fixture.owner.key, "deployment-store").await;
        let body = |resources: Vec<Value>| {
            json!({
                "name": "mount-dep",
                "agent": fixture.agent_id,
                "environment_id": fixture.environment_id,
                "initial_events": [{
                    "type": "user.message",
                    "content": [{"type": "text", "text": "start"}]
                }],
                "resources": resources,
            })
        };
        let deployments_before: i64 =
            sqlx::query_scalar("SELECT count(*) FROM deployments WHERE workspace_id = $1")
                .bind(&ws)
                .fetch_one(fixture.context.store.pool())
                .await
                .expect("deployment count");

        let expected = if shared {
            StatusCode::OK
        } else {
            StatusCode::NOT_FOUND
        };
        for resources in [
            vec![file_resource(&file)],
            vec![memory_resource(&store, Some("read_only"))],
            vec![memory_resource(&store, Some("read_write"))],
        ] {
            let (status, response) = send(
                &fixture.router,
                "POST",
                "/v1/deployments",
                Auth::ApiKey(&fixture.peer.key),
                Some(body(resources)),
                &[],
            )
            .await;
            assert_eq!(status, expected, "{profile} peer deployment: {response}");
            if !shared {
                assert_eq!(response["error"]["type"], "not_found_error", "{response}");
                let deployments_after: i64 =
                    sqlx::query_scalar("SELECT count(*) FROM deployments WHERE workspace_id = $1")
                        .bind(&ws)
                        .fetch_one(fixture.context.store.pool())
                        .await
                        .expect("deployment count");
                assert_eq!(deployments_after, deployments_before);
            }
        }

        // Owner configuration succeeds with file + writable memory + GitHub.
        let (status, created) = send(
            &fixture.router,
            "POST",
            "/v1/deployments",
            Auth::ApiKey(&fixture.owner.key),
            Some(body(vec![
                file_resource(&file),
                memory_resource(&store, Some("read_write")),
                github_resource("https://github.com/example/deploy.git", "ghp_deploy"),
            ])),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{created}");
        assert!(!created.to_string().contains("ghp_deploy"));
        let deployment_id = created["id"].as_str().expect("deployment id").to_owned();

        // Updating resources validates the replacement targets as well.
        let replacement_file =
            upload_file(&fixture.router, &fixture.peer.key, "replacement.txt").await;
        let (status, updated) = send(
            &fixture.router,
            "POST",
            &format!("/v1/deployments/{deployment_id}"),
            Auth::ApiKey(&fixture.owner.key),
            Some(json!({"resources": [file_resource(&replacement_file)]})),
            &[],
        )
        .await;
        assert_eq!(
            status, expected,
            "replacement deployment resources: {updated}"
        );
        let stored: Value = sqlx::query_scalar(
            "SELECT resources FROM deployments WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&ws)
        .bind(&deployment_id)
        .fetch_one(fixture.context.store.pool())
        .await
        .expect("stored resources");
        if shared {
            assert_eq!(updated["resources"].as_array().expect("resources").len(), 1);
        } else {
            assert_eq!(
                stored.as_array().expect("stored resources").len(),
                3,
                "rejected replacement must not mutate deployment resources"
            );
        }
    }
}
