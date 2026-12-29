// SPDX-License-Identifier: Apache-2.0

//! Server-side presence-sweep tick: a stale `online` launch moves back to
//! `provisioning` and the presence-expired metric records it.

use axum::Router;
use axum::http::StatusCode;
use serde_json::json;

use crate::common::{Auth, send};
use crate::worker_launch_support::{
    create_environment, get_status, launcher_post, launcher_router, launcher_token, metrics_text,
    put_desired, with_isolated_context,
};

async fn presence_expired_total(router: &Router) -> u64 {
    let text = metrics_text(router).await;
    text.lines()
        .find_map(|line| line.strip_prefix("runtide_worker_launch_presence_expired_total "))
        .map(|value| value.trim().parse().expect("presence expired counter"))
        .expect("presence expired metric line")
}

#[tokio::test]
async fn stale_online_launch_expires_on_sweep_tick_and_reports_metric() {
    with_isolated_context("runtide_wl_sweep_tick", |context| async move {
        let token = launcher_token('T');
        let router = launcher_router(&context, &[&token]);
        let environment_id = create_environment(&router, &context.admin_key).await;
        let (status, body) = put_desired(
            &router,
            &context.admin_key,
            &environment_id,
            json!({"desired_state": "running"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");

        let (status, _, claims) = launcher_post(
            &router,
            "/internal/launcher/claims",
            &token,
            json!({"limit": 1, "lease_owner": "launcher-sweep"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{claims}");
        let launch = &claims["launches"][0];
        let launch_id = launch["launch_request_id"]
            .as_str()
            .expect("launch id")
            .to_owned();
        let lease_token = launch["lease_token"]
            .as_str()
            .expect("lease token")
            .to_owned();

        let (status, _, issued) = launcher_post(
            &router,
            &format!("/internal/launcher/launches/{launch_id}/credentials"),
            &token,
            json!({"lease_token": lease_token}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{issued}");
        let environment_key = issued["environment_key"]
            .as_str()
            .expect("environment key")
            .to_owned();

        let (status, _, started) = launcher_post(
            &router,
            &format!("/internal/launcher/launches/{launch_id}/reports"),
            &token,
            json!({
                "lease_token": lease_token,
                "event": "worker_started",
                "worker_id": "worker-sweep",
                "provider_ref": "prov-sweep"
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{started}");

        let (status, _) = send(
            &router,
            "GET",
            &format!("/v1/environments/{environment_id}/work/poll"),
            Auth::Bearer(&environment_key),
            None,
            &[("anthropic-worker-id", "worker-sweep")],
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, status_body) = get_status(&router, &context.admin_key, &environment_id).await;
        assert_eq!(status, StatusCode::OK, "{status_body}");
        assert_eq!(status_body["launch"]["state"], "online");

        sqlx::query(
            "UPDATE environment_work_workers \
             SET last_polled_at = now() - interval '2 hours' \
             WHERE workspace_id = $1 AND environment_id = $2",
        )
        .bind(&context.workspace_id)
        .bind(&environment_id)
        .execute(context.store.pool())
        .await
        .expect("backdate presence");

        let before = presence_expired_total(&router).await;
        let result = ma_server::worker_launch_sweep::run_worker_launch_presence_sweep_tick(
            &context.store,
            5,
            30,
            50,
        )
        .await
        .expect("presence sweep tick");
        assert_eq!(result.expired, 1, "{result:?}");
        assert_eq!(result.failed, 0, "{result:?}");

        let (status, status_body) = get_status(&router, &context.admin_key, &environment_id).await;
        assert_eq!(status, StatusCode::OK, "{status_body}");
        assert_eq!(status_body["launch"]["state"], "provisioning");
        assert_eq!(presence_expired_total(&router).await, before + 1);
    })
    .await;
}
