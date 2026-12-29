// SPDX-License-Identifier: Apache-2.0
//! Reconcile cleanup, shutdown, lease-loss, and secret-redaction tests.

use std::collections::BTreeMap;

use ma_domain::{LauncherReportEvent, WorkerLaunchState};
use ma_worker_launcher::config::{DeploymentProfile, ProfileProvider, SandboxProvider};
use ma_worker_launcher::work_root::{self, ensure_launch_dir};
use secrecy::ExposeSecret;

use super::support::{
    Harness, api_error, claim_batch, report_with_ttl, sample_claim, sample_credential,
    sample_snapshot, sample_snapshot_row, start_one, test_profile, utc,
};

#[tokio::test]
async fn cleanup_only_claim_stops_then_reports_stopped() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::new("cleanup");
    ensure_launch_dir(h.work_root(), "launch_abcdef123456")
        .await
        .expect("launch dir");
    work_root::write_launch_credential(
        h.work_root(),
        "launch_abcdef123456",
        &secrecy::SecretString::from("ma_env_old".to_owned()),
    )
    .await
    .expect("credential");
    let mut claim = sample_claim("launch_abcdef123456", "default");
    claim.cleanup_only = true;
    claim.state = WorkerLaunchState::Failed;
    claim.worker_id = Some("worker-old".to_owned());
    claim.provider_ref = Some("old-ref".to_owned());
    h.api.push_claims(Ok(claim_batch(vec![claim])));
    h.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Failed,
        60,
        None,
        false,
    )));
    h.startup(t0).await;
    h.engine().reconcile_once(t0).await;
    let stops = h.provider.stops();
    assert_eq!(stops.len(), 1);
    assert_eq!(stops[0].provider_ref, "old-ref");
    let reports = h.api.reports();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].1, LauncherReportEvent::Stopped);
    assert_eq!(reports[0].2.as_deref(), Some("worker-old"));
    assert_eq!(reports[0].3.as_deref(), Some("old-ref"));
    assert_eq!(h.engine().managed_len(), 0);
    assert!(!h.work_root().join("launch_abcdef123456").exists());

    // A failed stop leaves cleanup unconfirmed so the lease can be retried.
    let mut retry = sample_claim("launch_retry", "default");
    retry.cleanup_only = true;
    retry.state = WorkerLaunchState::Stopped;
    retry.provider_ref = Some("retry-ref".to_owned());
    let mut h2 = Harness::new("cleanup-fail");
    h2.provider.push_stop(Err("runtime unreachable".to_owned()));
    h2.api.push_claims(Ok(claim_batch(vec![retry])));
    h2.startup(t0).await;
    h2.engine()
        .reconcile_once(t0 + time::Duration::seconds(1))
        .await;
    assert_eq!(h2.api.reports().len(), 0);
}

#[tokio::test]
async fn shutdown_stops_external_spec_resources_when_configured() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::with_config("shutdown-stop", |config| {
        let mut profile = test_profile("docker");
        profile.provider = ProfileProvider::ExternalSpec;
        profile.command = Some("/usr/bin/true".into());
        profile.deployment_profile = DeploymentProfile::Production;
        profile.sandbox_provider = SandboxProvider::Container;
        profile.stop_on_release = true;
        config.profiles = BTreeMap::from([("docker".to_owned(), profile.clone())]);
        config.default_profile = "docker".to_owned();
    });
    h.api.push_claims(Ok(claim_batch(vec![sample_claim(
        "launch_abcdef123456",
        "docker",
    )])));
    h.api
        .push_credential(Ok(sample_credential("launch_abcdef123456")));
    h.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Provisioning,
        60,
        None,
        false,
    )));
    h.startup(t0).await;
    h.engine().reconcile_once(t0).await;
    h.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Provisioning,
        60,
        None,
        false,
    )));
    let summary = h.engine().shutdown().await;
    assert_eq!(summary.released, 1);
    assert_eq!(summary.stopped, 1);
    assert_eq!(h.provider.stops().len(), 1);
    assert_eq!(
        h.provider.stops()[0].launch_request_id,
        "launch_abcdef123456"
    );
    assert!(!h.work_root().join("launch_abcdef123456").exists());
}

#[tokio::test]
async fn credential_issue_failure_reports_boot_failure() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::new("cred-fail");
    h.api.push_claims(Ok(claim_batch(vec![sample_claim(
        "launch_abcdef123456",
        "default",
    )])));
    h.api
        .push_credential(Err(api_error(500, "api_error", "launch_state_conflict")));
    h.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Failed,
        60,
        None,
        true,
    )));
    h.startup(t0).await;
    h.engine().reconcile_once(t0).await;
    let reports = h.api.reports();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].1, LauncherReportEvent::WorkerFailed);
    assert_eq!(reports[0].4.as_deref(), Some("boot_failure"));
    assert!(h.provider.starts().is_empty());
    assert_eq!(h.engine().managed_len(), 0);
}

#[tokio::test]
async fn lease_lost_drops_local_lease_without_stopping_adopted_worker() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::new("lease-lost");
    let mut row = sample_snapshot_row("launch_abcdef123456", WorkerLaunchState::Online);
    row.worker_id = Some("existing-worker".to_owned());
    row.provider_ref = Some("existing-ref".to_owned());
    row.presence_last_seen_at = Some(t0);
    h.api.push_snapshot(Ok(sample_snapshot(vec![row], None)));
    h.api.push_claims(Ok(claim_batch(vec![sample_claim(
        "launch_abcdef123456",
        "default",
    )])));
    h.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Provisioning,
        60,
        None,
        false,
    )));
    h.engine().startup(t0).await.expect("startup");
    h.engine().reconcile_once(t0).await;
    h.api
        .push_report(Err(api_error(409, "conflict_error", "launch_lease_lost")));
    h.engine()
        .reconcile_once(t0 + time::Duration::seconds(20))
        .await;
    assert_eq!(h.engine().managed_len(), 0);
    assert_eq!(h.provider.stops().len(), 0);
}

#[tokio::test]
async fn lease_lost_after_worker_online_drops_local_lease_without_stopping_worker() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::new("lease-lost-handoff");
    start_one(&mut h, t0).await;
    let mut row = sample_snapshot_row("launch_abcdef123456", WorkerLaunchState::Online);
    row.worker_id = Some("ma-worker-launcher-abcdef123456".to_owned());
    row.provider_ref = Some("fake-ref".to_owned());
    row.presence_last_seen_at = Some(t0 + time::Duration::seconds(5));
    h.api.push_snapshot(Ok(sample_snapshot(vec![row], None)));
    h.engine()
        .reconcile_once(t0 + time::Duration::seconds(5))
        .await;
    h.api
        .push_report(Err(api_error(409, "conflict_error", "launch_lease_lost")));
    h.engine()
        .reconcile_once(t0 + time::Duration::seconds(20))
        .await;
    assert_eq!(
        h.api.reports().last().expect("progress").1,
        LauncherReportEvent::Progress
    );
    assert_eq!(h.engine().managed_len(), 0);
    assert_eq!(h.provider.stops().len(), 0);
}

#[tokio::test]
async fn lease_lost_after_worker_started_online_handoff_keeps_worker() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::new("started-handoff");
    let mut claim = sample_claim("launch_abcdef123456", "default");
    claim.state = WorkerLaunchState::Online;
    h.api.push_claims(Ok(claim_batch(vec![claim])));
    h.api
        .push_credential(Ok(sample_credential("launch_abcdef123456")));
    h.api
        .push_report(Err(api_error(409, "conflict_error", "launch_lease_lost")));
    h.startup(t0).await;
    h.engine().reconcile_once(t0).await;
    assert_eq!(
        h.api.reports().last().expect("started").1,
        LauncherReportEvent::WorkerStarted
    );
    assert_eq!(h.engine().managed_len(), 0);
    assert_eq!(h.provider.stops().len(), 0);
}

#[tokio::test]
async fn lease_lost_without_online_handoff_stops_started_worker() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::new("lease-lost-stop");
    start_one(&mut h, t0).await;
    h.api
        .push_report(Err(api_error(409, "conflict_error", "launch_lease_lost")));
    h.engine()
        .reconcile_once(t0 + time::Duration::seconds(20))
        .await;
    assert_eq!(h.engine().managed_len(), 0);
    assert_eq!(h.provider.stops().len(), 1);
}

#[tokio::test]
async fn report_request_debug_and_metrics_do_not_leak_secrets() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::new("secrets");
    start_one(&mut h, t0).await;
    let requests = h.api.report_requests();
    let rendered = format!("{requests:?}");
    assert!(!rendered.contains("ltr_test_lease_token"), "{rendered}");
    assert!(!rendered.contains("ma_env_test_secret_value"), "{rendered}");
    for (_, request) in &requests {
        assert_eq!(request.lease_token.expose_secret(), "ltr_test_lease_token");
    }
    let metrics = h.metrics.render();
    assert!(!metrics.contains("ltr_test_lease_token"), "{metrics}");
    assert!(!metrics.contains("ma_env_test_secret_value"), "{metrics}");

    let claim = sample_claim("launch_abcdef123456", "default");
    let debug = format!("{claim:?}");
    assert!(!debug.contains("ltr_test_lease_token"), "{debug}");
}
