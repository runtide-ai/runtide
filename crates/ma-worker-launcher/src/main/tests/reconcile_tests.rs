// SPDX-License-Identifier: Apache-2.0
//! Reconcile loop tests: claims, credential delivery, renewal, adoption,
//! backoff timers, failures, and cleanup claims.

use std::time::Duration;

use ma_domain::{LauncherReportEvent, WorkerLaunchState};
use ma_worker_launcher::provider::{ProviderStatus, provider_labels};
use ma_worker_launcher::work_root;

use super::support::{
    Harness, claim_batch, report_with_ttl, sample_claim, sample_credential, sample_snapshot,
    sample_snapshot_row, start_one, utc,
};

#[tokio::test]
async fn claim_start_credential_renewal_adoption_and_shutdown() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::new("lifecycle");
    h.api.push_claims(Ok(claim_batch(vec![sample_claim(
        "launch_abcdef123456",
        "default",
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
    let wait = h.engine().reconcile_once(t0).await;
    assert_eq!(wait, Duration::from_secs(5));
    assert_eq!(h.api.claims().len(), 1);
    assert_eq!(h.api.claims()[0].limit, 4);
    assert_eq!(h.api.claims()[0].lease_owner, "launcher-test");
    let credentials = h.api.credential_calls();
    assert_eq!(credentials.len(), 1);
    assert_eq!(credentials[0].0, "launch_abcdef123456");
    assert!(credentials[0].1.rotate);
    assert_eq!(
        credentials[0].1.worker_id.as_deref(),
        Some("ma-worker-launcher-abcdef123456")
    );
    let starts = h.provider.starts();
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0].worker_id, "ma-worker-launcher-abcdef123456");
    assert_eq!(starts[0].profile, "default");
    assert!(
        starts[0]
            .credential_file
            .ends_with("launch_abcdef123456/credential")
    );
    let credential_path =
        work_root::credential_path(h.work_root(), "launch_abcdef123456").expect("credential path");
    assert_eq!(
        std::fs::read_to_string(&credential_path).expect("credential"),
        "ma_env_test_secret_value"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&credential_path)
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }
    let reports = h.api.reports();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].1, LauncherReportEvent::WorkerStarted);
    assert_eq!(
        reports[0].2.as_deref(),
        Some("ma-worker-launcher-abcdef123456")
    );
    assert_eq!(reports[0].3.as_deref(), Some("fake-ref"));
    assert_eq!(h.engine().managed_len(), 1);

    let metrics = h.metrics.render();
    assert!(
        metrics.contains("runtide_launcher_claims_total{outcome=\"claimed\"} 1"),
        "{metrics}"
    );
    assert!(
        metrics.contains("runtide_launcher_starts_total{profile=\"default\",outcome=\"ok\"} 1"),
        "{metrics}"
    );
    assert!(
        metrics
            .contains("runtide_launcher_reports_total{event=\"worker_started\",outcome=\"ok\"} 1"),
        "{metrics}"
    );
    assert!(
        metrics.contains("runtide_launcher_managed_launches{state=\"running\"} 1"),
        "{metrics}"
    );
    assert!(
        metrics.contains("runtide_launcher_reconciles_total{outcome=\"ok\"} 1"),
        "{metrics}"
    );
    assert!(
        metrics.contains("runtide_launcher_request_duration_seconds_count{operation=\"claims\"} 1"),
        "{metrics}"
    );

    // Claim limit remains bounded by claim_batch and free local slots.
    let claims_before = h.api.claims().len();
    let wait = h
        .engine()
        .reconcile_once(t0 + time::Duration::seconds(1))
        .await;
    assert_eq!(h.api.claims().len(), claims_before + 1);
    assert_eq!(h.api.claims()[claims_before].limit, 4);
    assert_eq!(wait, Duration::from_secs(5));

    // Lease renewal after max(1s, 60/3) = 20s; response updates cadence
    // from the server-issued TTL (30s -> 10s).
    h.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Provisioning,
        30,
        None,
        false,
    )));
    h.engine()
        .reconcile_once(t0 + time::Duration::seconds(20))
        .await;
    let reports = h.api.reports();
    assert_eq!(reports.len(), 2);
    assert_eq!(reports[1].1, LauncherReportEvent::Progress);
    assert_eq!(
        reports[1].2.as_deref(),
        Some("ma-worker-launcher-abcdef123456")
    );
    assert_eq!(reports[1].3.as_deref(), Some("fake-ref"));
    assert_eq!(h.provider.probe_calls(), 2);

    // Snapshot marks the launch online, clearing the online timer.
    let mut online_row = sample_snapshot_row("launch_abcdef123456", WorkerLaunchState::Online);
    online_row.worker_id = Some("ma-worker-launcher-abcdef123456".to_owned());
    h.api
        .push_snapshot(Ok(sample_snapshot(vec![online_row], None)));
    h.engine()
        .reconcile_once(t0 + time::Duration::seconds(25))
        .await;

    // Shutdown releases the lease, keeps the worker for local-process, and
    // removes the credential file.
    h.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Provisioning,
        60,
        None,
        false,
    )));
    let summary = h.engine().shutdown().await;
    assert_eq!(summary.released, 1);
    assert_eq!(summary.stopped, 0);
    assert_eq!(h.provider.stops().len(), 0);
    let reports = h.api.reports();
    assert_eq!(
        reports.last().expect("release").1,
        LauncherReportEvent::Release
    );
    assert!(!credential_path.exists());
    assert_eq!(h.engine().managed_len(), 0);
}

#[tokio::test]
async fn renew_cadence_derives_from_server_ttl_with_one_second_floor() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::with_config("cadence", |config| {
        config.reconcile_seconds = 60;
    });
    h.api.push_claims(Ok(claim_batch(vec![sample_claim(
        "launch_abcdef123456",
        "default",
    )])));
    h.api
        .push_credential(Ok(sample_credential("launch_abcdef123456")));
    h.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Provisioning,
        3,
        None,
        false,
    )));
    h.startup(t0).await;
    let wait = h.engine().reconcile_once(t0).await;
    assert_eq!(wait, Duration::from_secs(1));

    h.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Provisioning,
        3,
        None,
        false,
    )));
    let wait = h
        .engine()
        .reconcile_once(t0 + time::Duration::seconds(1))
        .await;
    assert_eq!(wait, Duration::from_secs(1));
    let reports = h.api.reports();
    assert_eq!(reports.len(), 2);
    assert_eq!(reports[1].1, LauncherReportEvent::Progress);
}

#[tokio::test]
async fn claim_limit_respects_local_max_concurrent_cap() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::with_config("local-cap", |config| {
        config.max_concurrent = 1;
        config.claim_batch = 8;
    });
    h.api.push_claims(Ok(claim_batch(vec![sample_claim(
        "launch_abcdef123456",
        "default",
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
    assert_eq!(h.api.claims().len(), 1);
    assert_eq!(h.api.claims()[0].limit, 1);
    assert_eq!(h.engine().managed_len(), 1);
    h.engine()
        .reconcile_once(t0 + time::Duration::seconds(1))
        .await;
    assert_eq!(h.api.claims().len(), 1);
}

#[tokio::test]
async fn claim_with_future_next_attempt_waits_renews_then_starts() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::new("claim-backoff");
    let mut claim = sample_claim("launch_abcdef123456", "default");
    claim.next_attempt_at = Some(t0 + time::Duration::seconds(30));
    h.api.push_claims(Ok(claim_batch(vec![claim])));
    h.startup(t0).await;
    let wait = h.engine().reconcile_once(t0).await;
    assert_eq!(wait, Duration::from_secs(5));
    assert!(h.api.credential_calls().is_empty());
    assert!(h.provider.starts().is_empty());
    assert_eq!(h.engine().managed_len(), 1);
    assert!(
        h.metrics
            .render()
            .contains("runtide_launcher_managed_launches{state=\"backoff\"} 1")
    );

    h.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Provisioning,
        60,
        Some(t0 + time::Duration::seconds(30)),
        false,
    )));
    h.engine()
        .reconcile_once(t0 + time::Duration::seconds(20))
        .await;
    assert!(h.api.credential_calls().is_empty());
    assert!(h.provider.starts().is_empty());
    let reports = h.api.reports();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].1, LauncherReportEvent::Progress);

    h.api
        .push_credential(Ok(sample_credential("launch_abcdef123456")));
    h.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Provisioning,
        60,
        None,
        false,
    )));
    h.engine()
        .reconcile_once(t0 + time::Duration::seconds(30))
        .await;
    assert_eq!(h.api.credential_calls().len(), 1);
    assert_eq!(h.provider.starts().len(), 1);
    let reports = h.api.reports();
    assert_eq!(
        reports.last().expect("started").1,
        LauncherReportEvent::WorkerStarted
    );
}

#[tokio::test]
async fn provider_exit_reports_process_exit_and_honors_server_backoff_timer() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::new("process-exit");
    start_one(&mut h, t0).await;
    let credential_path =
        work_root::credential_path(h.work_root(), "launch_abcdef123456").expect("credential path");
    assert!(credential_path.exists());

    h.provider
        .push_probe(ProviderStatus::Exited { code: Some(3) });
    h.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Provisioning,
        60,
        Some(t0 + time::Duration::seconds(40)),
        false,
    )));
    let wait = h
        .engine()
        .reconcile_once(t0 + time::Duration::seconds(10))
        .await;
    assert_eq!(wait, Duration::from_secs(5));
    let reports = h.api.reports();
    let failed = reports.last().expect("failed report");
    assert_eq!(failed.1, LauncherReportEvent::WorkerFailed);
    assert_eq!(failed.4.as_deref(), Some("process_exit"));
    assert!(
        failed
            .5
            .as_deref()
            .is_some_and(|message| message.contains('3')),
        "{failed:?}"
    );
    assert_eq!(h.provider.stops().len(), 1);
    assert!(!credential_path.exists());
    assert!(
        h.metrics
            .render()
            .contains("runtide_launcher_reports_total{event=\"worker_failed\",outcome=\"ok\"} 1")
    );

    // Before the renew cadence and deadline nothing restarts.
    h.engine()
        .reconcile_once(t0 + time::Duration::seconds(15))
        .await;
    assert_eq!(h.api.credential_calls().len(), 1);
    assert_eq!(h.provider.starts().len(), 1);

    // At the renew cadence the backoff timer is renewed with progress.
    h.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Provisioning,
        60,
        Some(t0 + time::Duration::seconds(40)),
        false,
    )));
    h.engine()
        .reconcile_once(t0 + time::Duration::seconds(30))
        .await;
    assert_eq!(h.api.credential_calls().len(), 1);
    assert_eq!(h.provider.starts().len(), 1);
    assert_eq!(
        h.api.reports().last().expect("progress").1,
        LauncherReportEvent::Progress
    );

    // At the server-computed deadline a new attempt starts.
    h.api
        .push_credential(Ok(sample_credential("launch_abcdef123456")));
    h.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Provisioning,
        60,
        None,
        false,
    )));
    h.engine()
        .reconcile_once(t0 + time::Duration::seconds(40))
        .await;
    assert_eq!(h.api.credential_calls().len(), 2);
    assert_eq!(h.provider.starts().len(), 2);
    assert_eq!(
        h.api.reports().last().expect("restarted").1,
        LauncherReportEvent::WorkerStarted
    );
}

#[tokio::test]
async fn missing_provider_and_presence_timeout_report_terminal_failures() {
    let t0 = utc("2026-01-01T00:00:00Z");

    let mut missing = Harness::new("missing-resource");
    start_one(&mut missing, t0).await;
    missing.provider.set_default_probe(ProviderStatus::Missing);
    missing.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Failed,
        60,
        None,
        true,
    )));
    missing
        .engine()
        .reconcile_once(t0 + time::Duration::seconds(5))
        .await;
    let reports = missing.api.reports();
    let failed = reports.last().expect("failed");
    assert_eq!(failed.1, LauncherReportEvent::WorkerFailed);
    assert_eq!(failed.4.as_deref(), Some("provider_error"));
    assert_eq!(missing.engine().managed_len(), 0);
    assert!(
        !work_root::credential_path(missing.work_root(), "launch_abcdef123456")
            .expect("path")
            .exists()
    );

    let mut timeout = Harness::with_config("presence-timeout", |config| {
        config.online_timeout_seconds = 10;
    });
    start_one(&mut timeout, t0).await;
    let reports_before = timeout.api.reports().len();
    timeout
        .engine()
        .reconcile_once(t0 + time::Duration::seconds(5))
        .await;
    assert_eq!(timeout.api.reports().len(), reports_before);
    timeout.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Failed,
        60,
        None,
        true,
    )));
    timeout
        .engine()
        .reconcile_once(t0 + time::Duration::seconds(10))
        .await;
    let reports = timeout.api.reports();
    let failed = reports.last().expect("presence timeout");
    assert_eq!(failed.1, LauncherReportEvent::WorkerFailed);
    assert_eq!(failed.4.as_deref(), Some("presence_timeout"));
    assert_eq!(timeout.provider.stops().len(), 1);
    assert_eq!(timeout.engine().managed_len(), 0);
}

#[tokio::test]
async fn unknown_profile_reports_unknown_profile_and_nothing_else() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::new("unknown-profile");
    h.api.push_claims(Ok(claim_batch(vec![sample_claim(
        "launch_abcdef123456",
        "ghost",
    )])));
    h.api.push_report(Ok(report_with_ttl(
        WorkerLaunchState::Failed,
        60,
        None,
        false,
    )));
    h.startup(t0).await;
    h.engine().reconcile_once(t0).await;
    let reports = h.api.reports();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].1, LauncherReportEvent::WorkerFailed);
    assert_eq!(reports[0].4.as_deref(), Some("unknown_profile"));
    assert_eq!(reports[0].2, None);
    assert_eq!(reports[0].3, None);
    assert!(h.api.credential_calls().is_empty());
    assert!(h.provider.starts().is_empty());
    assert_eq!(h.engine().managed_len(), 0);
}

#[tokio::test]
async fn snapshot_presence_adopts_instead_of_starting_second_worker() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::new("adopt-presence");
    let mut row = sample_snapshot_row("launch_abcdef123456", WorkerLaunchState::Online);
    row.worker_id = Some("existing-worker".to_owned());
    row.provider_ref = Some("existing-ref".to_owned());
    row.presence_last_seen_at = Some(t0 - time::Duration::seconds(5));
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
    let summary = h.engine().startup(t0).await.expect("startup");
    assert_eq!(summary.adopted, 0);
    h.engine().reconcile_once(t0).await;
    let reports = h.api.reports();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].1, LauncherReportEvent::Adopted);
    assert_eq!(reports[0].2.as_deref(), Some("existing-worker"));
    assert_eq!(reports[0].3.as_deref(), Some("existing-ref"));
    assert!(h.api.credential_calls().is_empty());
    assert!(h.provider.starts().is_empty());
    assert_eq!(h.engine().managed_len(), 1);
    assert!(
        h.metrics
            .render()
            .contains("runtide_launcher_managed_launches{state=\"adopted\"} 1")
    );
}

#[tokio::test]
async fn startup_work_root_resource_is_adopted_on_claim() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::new("adopt-work-root");
    let file = work_root::ProviderFile {
        provider_ref: "existing-ref".to_owned(),
        labels: provider_labels("ws_test", "env_test", "launch_abcdef123456", "default"),
        profile: "default".to_owned(),
        worker_id: "existing-worker".to_owned(),
    };
    work_root::write_provider_file(h.work_root(), "launch_abcdef123456", &file)
        .await
        .expect("provider file");
    let row = sample_snapshot_row("launch_abcdef123456", WorkerLaunchState::Provisioning);
    h.api.push_snapshot(Ok(sample_snapshot(vec![row], None)));
    let summary = h.engine().startup(t0).await.expect("startup");
    assert_eq!(summary.adopted, 1);
    assert_eq!(summary.stopped, 0);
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
    h.engine().reconcile_once(t0).await;
    let reports = h.api.reports();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].1, LauncherReportEvent::Adopted);
    assert_eq!(reports[0].2.as_deref(), Some("existing-worker"));
    assert_eq!(reports[0].3.as_deref(), Some("existing-ref"));
    assert!(h.api.credential_calls().is_empty());
    assert!(h.provider.starts().is_empty());
}
