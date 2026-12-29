// SPDX-License-Identifier: Apache-2.0

//! Unpause schedule re-anchoring does not replay the paused backlog.

use super::*;

#[tokio::test]
async fn unpause_reanchors_schedule_and_does_not_replay_paused_backlog() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;
    let kms = LocalKms::new(KMS_KEY);
    let deployment_id = create_scheduled_deployment(&server, &deps, "* * * * *").await;
    let base = utc("2020-01-01T00:00:00Z");
    set_schedule_anchor(&server, &deployment_id, base).await;

    let first_now = base + Duration::minutes(1) + Duration::seconds(30);
    let summary = tick(&server, &kms, first_now).await;
    assert_eq!(summary.fired, 1, "{summary:?}");
    let first_occurrence = base + Duration::minutes(1);
    assert_eq!(
        scheduled_times(&runs_for(&server, &key, &deployment_id).await),
        vec![first_occurrence]
    );

    let (status, paused) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/pause"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{paused}");

    // Ten minutes pass while paused: nothing fires and the old cursor stays frozen.
    let paused_now = base + Duration::minutes(10) + Duration::seconds(30);
    let summary = tick(&server, &kms, paused_now).await;
    assert_eq!(summary.fired, 0, "{summary:?}");
    assert_eq!(runs_for(&server, &key, &deployment_id).await.len(), 1);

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
    assert!(unpaused["schedule"]["last_run_at"].is_null());

    let anchor = server
        .store
        .get_deployment(&server.workspace_id, &deployment_id)
        .await
        .expect("deployment")
        .schedule_anchor_at
        .expect("unpause anchor");
    let next_occurrence =
        OffsetDateTime::from_unix_timestamp((anchor.unix_timestamp() / 60 + 1) * 60)
            .expect("next occurrence");
    let summary = tick(&server, &kms, next_occurrence + Duration::seconds(30)).await;
    assert_eq!(summary.fired, 1, "{summary:?}");
    assert_eq!(summary.failed, 0, "{summary:?}");
    let times = scheduled_times(&runs_for(&server, &key, &deployment_id).await);
    assert_eq!(times, vec![first_occurrence, next_occurrence]);
    assert!(next_occurrence > anchor);
    assert!(
        times
            .iter()
            .all(|time| *time <= next_occurrence + Duration::seconds(30)),
        "unpause replayed paused occurrences: {times:?}"
    );
}
