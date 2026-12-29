// SPDX-License-Identifier: Apache-2.0
//! Reaper, snapshot paging, and startup recovery tests.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use ma_domain::{WorkerDesiredState, WorkerLaunchState};
use ma_worker_launcher::client::LauncherApi;
use ma_worker_launcher::metrics::LauncherMetrics;
use ma_worker_launcher::provider::{OwnedResource, Provider, ProviderStatus, provider_labels};
use ma_worker_launcher::reconcile::ReconcileEngine;
use ma_worker_launcher::work_root::{self, ProviderFile};

use super::support::{
    FakeApi, FakeProvider, Harness, TempDir, api_error, sample_snapshot, sample_snapshot_row,
    start_one, test_config, test_profile, utc,
};

fn owned(launch_request_id: &str, provider_ref: &str) -> OwnedResource {
    OwnedResource {
        launch_request_id: launch_request_id.to_owned(),
        provider_ref: provider_ref.to_owned(),
        worker_id: None,
        labels: BTreeMap::from([(
            "runtide-launch-request-id".to_owned(),
            launch_request_id.to_owned(),
        )]),
    }
}

fn engine_for(
    temp: &TempDir,
    api: Arc<FakeApi>,
    providers: BTreeMap<String, Arc<dyn Provider>>,
) -> (ReconcileEngine, Arc<LauncherMetrics>) {
    let metrics = Arc::new(LauncherMetrics::new());
    let config = test_config(temp.path());
    let engine = ReconcileEngine::new(
        config,
        api as Arc<dyn LauncherApi>,
        providers,
        Arc::clone(&metrics),
    );
    (engine, metrics)
}

fn provider_file(profile: &str, provider_ref: &str, launch_id: &str) -> ProviderFile {
    ProviderFile {
        provider_ref: provider_ref.to_owned(),
        labels: provider_labels("ws_test", "env_test", launch_id, profile),
        profile: profile.to_owned(),
        worker_id: format!("worker-{launch_id}"),
    }
}

async fn seed_launch_dir(work_root: &Path, launch_id: &str, profile: &str, provider_ref: &str) {
    let file = provider_file(profile, provider_ref, launch_id);
    work_root::write_provider_file(work_root, launch_id, &file)
        .await
        .expect("provider file");
    work_root::write_launch_credential(
        work_root,
        launch_id,
        &secrecy::SecretString::from("ma_env_secret".to_owned()),
    )
    .await
    .expect("credential");
}

#[tokio::test]
async fn reaper_stops_terminal_then_orphan_bounded_by_reaper_batch() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let temp = TempDir::new("reaper");
    let mut config = test_config(temp.path());
    config.reaper_batch = 1;
    let api = Arc::new(FakeApi::new());
    let provider = Arc::new(FakeProvider::new());
    let metrics = Arc::new(LauncherMetrics::new());
    let providers: BTreeMap<String, Arc<dyn Provider>> = BTreeMap::from([(
        "default".to_owned(),
        Arc::clone(&provider) as Arc<dyn Provider>,
    )]);
    let mut engine = ReconcileEngine::new(
        config,
        Arc::clone(&api) as Arc<dyn LauncherApi>,
        providers,
        Arc::clone(&metrics),
    );
    engine.startup(t0).await.expect("startup");
    seed_launch_dir(temp.path(), "launch_live0001", "default", "live-ref").await;
    seed_launch_dir(temp.path(), "launch_term0001", "default", "term-ref").await;
    seed_launch_dir(temp.path(), "launch_orphan01", "default", "orphan-ref").await;
    let live_row = sample_snapshot_row("launch_live0001", WorkerLaunchState::Provisioning);
    let mut terminal_row = sample_snapshot_row("launch_term0001", WorkerLaunchState::Failed);
    terminal_row.desired_state = WorkerDesiredState::Stopped;
    terminal_row.effective_desired_state = WorkerDesiredState::Stopped;
    api.push_snapshot(Ok(sample_snapshot(
        vec![live_row.clone(), terminal_row.clone()],
        None,
    )));
    provider.set_owned(vec![
        owned("launch_live0001", "live-ref"),
        owned("launch_term0001", "term-ref"),
        owned("launch_orphan01", "orphan-ref"),
    ]);

    engine.reconcile_once(t0).await;
    let stops = provider.stops();
    assert_eq!(stops.len(), 1);
    assert_eq!(stops[0].launch_request_id, "launch_term0001");
    assert!(!temp.path().join("launch_term0001").exists());
    assert!(temp.path().join("launch_orphan01").exists());
    let rendered = metrics.render();
    assert!(
        rendered.contains("runtide_launcher_reaped_total{reason=\"terminal\"} 1"),
        "{rendered}"
    );
    assert!(!rendered.contains("reason=\"orphan\""), "{rendered}");

    provider.set_owned(vec![
        owned("launch_live0001", "live-ref"),
        owned("launch_orphan01", "orphan-ref"),
    ]);
    api.push_snapshot(Ok(sample_snapshot(vec![live_row, terminal_row], None)));
    engine.reconcile_once(t0 + time::Duration::seconds(1)).await;
    let stops = provider.stops();
    assert_eq!(stops.len(), 2);
    assert_eq!(stops[1].launch_request_id, "launch_orphan01");
    assert!(!temp.path().join("launch_orphan01").exists());
    assert!(temp.path().join("launch_live0001").exists());
    let rendered = metrics.render();
    assert!(
        rendered.contains("runtide_launcher_reaped_total{reason=\"orphan\"} 1"),
        "{rendered}"
    );
}

#[tokio::test]
async fn reaper_pages_complete_snapshot_and_protects_active_launch_on_later_page() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let temp = TempDir::new("reaper-pages");
    let mut config = test_config(temp.path());
    config.reaper_batch = 2;
    let api = Arc::new(FakeApi::new());
    let provider = Arc::new(FakeProvider::new());
    let metrics = Arc::new(LauncherMetrics::new());
    let providers: BTreeMap<String, Arc<dyn Provider>> = BTreeMap::from([(
        "default".to_owned(),
        Arc::clone(&provider) as Arc<dyn Provider>,
    )]);
    let mut engine = ReconcileEngine::new(
        config,
        Arc::clone(&api) as Arc<dyn LauncherApi>,
        providers,
        metrics,
    );
    engine.startup(t0).await.expect("startup");
    let live_row = sample_snapshot_row("launch_live0001", WorkerLaunchState::Provisioning);
    let mut terminal_one = sample_snapshot_row("launch_term0001", WorkerLaunchState::Failed);
    terminal_one.effective_desired_state = WorkerDesiredState::Stopped;
    let mut terminal_two = sample_snapshot_row("launch_term0002", WorkerLaunchState::Failed);
    terminal_two.effective_desired_state = WorkerDesiredState::Stopped;
    api.push_snapshot(Ok(sample_snapshot(
        vec![terminal_one, terminal_two],
        Some("cursor-1"),
    )));
    api.push_snapshot(Ok(sample_snapshot(vec![live_row], None)));
    provider.set_owned(vec![
        owned("launch_live0001", "live-ref"),
        owned("launch_term0001", "term-ref-1"),
        owned("launch_term0002", "term-ref-2"),
    ]);
    engine.reconcile_once(t0).await;
    let queries = api.snapshot_queries();
    assert!(
        queries
            .iter()
            .any(|query| query.cursor.as_deref() == Some("cursor-1") && query.limit == 500),
        "{queries:?}"
    );
    let stops: Vec<_> = provider
        .stops()
        .into_iter()
        .map(|stop| stop.launch_request_id)
        .collect();
    assert_eq!(stops.len(), 2);
    assert!(stops.contains(&"launch_term0001".to_owned()));
    assert!(stops.contains(&"launch_term0002".to_owned()));
    assert!(!stops.contains(&"launch_live0001".to_owned()));
}

#[tokio::test]
async fn reaper_pages_beyond_row_budget_and_protects_live_launch_on_later_page() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let temp = TempDir::new("reaper-pages-beyond-budget");
    let mut config = test_config(temp.path());
    config.reaper_batch = 1;
    let api = Arc::new(FakeApi::new());
    let provider = Arc::new(FakeProvider::new());
    let metrics = Arc::new(LauncherMetrics::new());
    let providers: BTreeMap<String, Arc<dyn Provider>> = BTreeMap::from([(
        "default".to_owned(),
        Arc::clone(&provider) as Arc<dyn Provider>,
    )]);
    let mut engine = ReconcileEngine::new(
        config,
        Arc::clone(&api) as Arc<dyn LauncherApi>,
        providers,
        Arc::clone(&metrics),
    );
    engine.startup(t0).await.expect("startup");
    seed_launch_dir(
        temp.path(),
        "launch_live_later",
        "default",
        "live-later-ref",
    )
    .await;
    seed_launch_dir(temp.path(), "launch_hist0001", "default", "hist-ref").await;
    let mut history_one = sample_snapshot_row("launch_hist0001", WorkerLaunchState::Failed);
    history_one.effective_desired_state = WorkerDesiredState::Stopped;
    let mut history_two = sample_snapshot_row("launch_hist0002", WorkerLaunchState::Failed);
    history_two.effective_desired_state = WorkerDesiredState::Stopped;
    let live_row = sample_snapshot_row("launch_live_later", WorkerLaunchState::Provisioning);
    // reaper_batch=1 formerly capped the fetch at two rows, so a live launch on
    // the third row was never seen and the whole reaper pass was skipped.
    api.push_snapshot(Ok(sample_snapshot(
        vec![history_one, history_two],
        Some("cursor-more"),
    )));
    api.push_snapshot(Ok(sample_snapshot(vec![live_row], None)));
    provider.set_owned(vec![
        owned("launch_live_later", "live-later-ref"),
        owned("launch_hist0001", "hist-ref"),
    ]);
    engine.reconcile_once(t0).await;
    let stops: Vec<_> = provider
        .stops()
        .into_iter()
        .map(|stop| stop.launch_request_id)
        .collect();
    assert_eq!(stops, vec!["launch_hist0001".to_owned()]);
    assert!(temp.path().join("launch_live_later").exists());
    assert!(!temp.path().join("launch_hist0001").exists());
}

#[tokio::test]
async fn reaper_skips_locally_managed_launch_absent_from_snapshot() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let mut h = Harness::new("reaper-managed");
    start_one(&mut h, t0).await;
    assert_eq!(h.engine().managed_len(), 1);
    let credential =
        work_root::credential_path(h.work_root(), "launch_abcdef123456").expect("credential path");
    assert!(credential.exists());
    h.provider
        .set_owned(vec![owned("launch_abcdef123456", "fake-ref")]);
    h.engine()
        .reconcile_once(t0 + time::Duration::seconds(1))
        .await;
    assert!(h.provider.stops().is_empty());
    assert!(credential.exists());
}

#[tokio::test]
async fn reaper_skips_stops_when_snapshot_fails() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let temp = TempDir::new("reaper-error");
    let api = Arc::new(FakeApi::new());
    let provider = Arc::new(FakeProvider::new());
    let providers: BTreeMap<String, Arc<dyn Provider>> = BTreeMap::from([(
        "default".to_owned(),
        Arc::clone(&provider) as Arc<dyn Provider>,
    )]);
    let (mut engine, metrics) = engine_for(&temp, Arc::clone(&api), providers);
    engine.startup(t0).await.expect("startup");
    api.push_snapshot(Err(api_error(500, "api_error", "boom")));
    provider.set_owned(vec![owned("launch_orphan01", "orphan-ref")]);
    engine.reconcile_once(t0).await;
    assert!(provider.stops().is_empty());
    let rendered = metrics.render();
    assert!(
        rendered.contains("runtide_launcher_reconciles_total{outcome=\"error\"} 1"),
        "{rendered}"
    );
}

#[tokio::test]
async fn startup_recovery_adopts_live_stops_rest_and_cleans_old_unknown_dirs() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let temp = TempDir::new("recovery");
    let mut config = test_config(temp.path());
    config
        .profiles
        .insert("missing".to_owned(), test_profile("missing"));
    let api = Arc::new(FakeApi::new());
    let running = Arc::new(FakeProvider::new());
    let exited = Arc::new(FakeProvider::new());
    exited.set_default_probe(ProviderStatus::Exited { code: Some(1) });
    let providers: BTreeMap<String, Arc<dyn Provider>> = BTreeMap::from([
        (
            "default".to_owned(),
            Arc::clone(&running) as Arc<dyn Provider>,
        ),
        (
            "missing".to_owned(),
            Arc::clone(&exited) as Arc<dyn Provider>,
        ),
    ]);
    let metrics = Arc::new(LauncherMetrics::new());
    let mut engine = ReconcileEngine::new(
        config,
        Arc::clone(&api) as Arc<dyn LauncherApi>,
        providers,
        metrics,
    );
    api.push_snapshot(Ok(sample_snapshot(
        vec![
            sample_snapshot_row("launch_live0001", WorkerLaunchState::Provisioning),
            {
                let mut row = sample_snapshot_row("launch_nonlive1", WorkerLaunchState::Stopped);
                row.effective_desired_state = WorkerDesiredState::Stopped;
                row
            },
            sample_snapshot_row("launch_missing1", WorkerLaunchState::Provisioning),
        ],
        None,
    )));
    seed_launch_dir(temp.path(), "launch_live0001", "default", "live-ref").await;
    seed_launch_dir(temp.path(), "launch_nonlive1", "default", "nonlive-ref").await;
    seed_launch_dir(temp.path(), "launch_orphan01", "default", "orphan-ref").await;
    seed_launch_dir(temp.path(), "launch_missing1", "missing", "missing-ref").await;
    let old_unknown = temp.path().join("notes-old");
    std::fs::create_dir_all(&old_unknown).expect("old unknown dir");
    let fresh_unknown = temp.path().join("notes-fresh");
    std::fs::create_dir_all(&fresh_unknown).expect("fresh unknown dir");
    let status = std::process::Command::new("touch")
        .args(["-t", "200001010000"])
        .arg(&old_unknown)
        .status()
        .expect("touch");
    assert!(status.success());

    let summary = engine.startup(t0).await.expect("startup");
    assert_eq!(summary.adopted, 1);
    assert_eq!(summary.stopped, 3);
    assert_eq!(summary.removed_unknown, 1);
    assert!(temp.path().join("launch_live0001/credential").exists());
    assert!(!temp.path().join("launch_nonlive1").exists());
    assert!(!temp.path().join("launch_orphan01").exists());
    assert!(!temp.path().join("launch_missing1").exists());
    assert!(!old_unknown.exists());
    assert!(fresh_unknown.exists());
    let running_stops: Vec<_> = running
        .stops()
        .into_iter()
        .map(|stop| stop.launch_request_id)
        .collect();
    assert!(running_stops.contains(&"launch_nonlive1".to_owned()));
    assert!(running_stops.contains(&"launch_orphan01".to_owned()));
    assert_eq!(exited.stops().len(), 1);
    assert_eq!(exited.stops()[0].launch_request_id, "launch_missing1");
    assert_eq!(engine.managed_len(), 0);
}

#[tokio::test]
async fn startup_snapshot_failure_leaves_work_root_untouched() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let temp = TempDir::new("recovery-error");
    let api = Arc::new(FakeApi::new());
    let provider = Arc::new(FakeProvider::new());
    let providers: BTreeMap<String, Arc<dyn Provider>> = BTreeMap::from([(
        "default".to_owned(),
        Arc::clone(&provider) as Arc<dyn Provider>,
    )]);
    let (mut engine, _metrics) = engine_for(&temp, Arc::clone(&api), providers);
    seed_launch_dir(temp.path(), "launch_live0001", "default", "live-ref").await;
    api.push_snapshot(Err(api_error(500, "api_error", "boom")));
    let summary = engine.startup(t0).await.expect("startup degrades");
    assert_eq!(summary, ma_worker_launcher::StartupSummary::default());
    assert!(provider.stops().is_empty());
    assert!(temp.path().join("launch_live0001/credential").exists());
}

#[tokio::test]
async fn startup_pages_beyond_row_budget_and_runs_recovery() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let temp = TempDir::new("recovery-pages-beyond-budget");
    let mut config = test_config(temp.path());
    config.reaper_batch = 1;
    let api = Arc::new(FakeApi::new());
    let provider = Arc::new(FakeProvider::new());
    let metrics = Arc::new(LauncherMetrics::new());
    let providers: BTreeMap<String, Arc<dyn Provider>> = BTreeMap::from([(
        "default".to_owned(),
        Arc::clone(&provider) as Arc<dyn Provider>,
    )]);
    let mut engine = ReconcileEngine::new(
        config,
        Arc::clone(&api) as Arc<dyn LauncherApi>,
        providers,
        metrics,
    );
    seed_launch_dir(temp.path(), "launch_nonlive1", "default", "nonlive-ref").await;
    let mut history_one = sample_snapshot_row("launch_hist0001", WorkerLaunchState::Failed);
    history_one.effective_desired_state = WorkerDesiredState::Stopped;
    let mut history_two = sample_snapshot_row("launch_hist0002", WorkerLaunchState::Failed);
    history_two.effective_desired_state = WorkerDesiredState::Stopped;
    let live_row = sample_snapshot_row("launch_live0001", WorkerLaunchState::Provisioning);
    api.push_snapshot(Ok(sample_snapshot(
        vec![history_one, history_two],
        Some("cursor-more"),
    )));
    api.push_snapshot(Ok(sample_snapshot(vec![live_row], None)));
    let summary = engine.startup(t0).await.expect("startup recovers");
    assert_eq!(summary.stopped, 1, "{summary:?}");
    assert_eq!(provider.stops().len(), 1);
    assert_eq!(provider.stops()[0].launch_request_id, "launch_nonlive1");
    assert!(!temp.path().join("launch_nonlive1").exists());
    let queries = api.snapshot_queries();
    assert!(
        queries
            .iter()
            .any(|query| query.cursor.as_deref() == Some("cursor-more")),
        "{queries:?}"
    );
}

#[tokio::test]
async fn startup_snapshot_error_retries_recovery_once_after_complete_snapshot() {
    let t0 = utc("2026-01-01T00:00:00Z");
    let temp = TempDir::new("recovery-retry");
    let api = Arc::new(FakeApi::new());
    let provider = Arc::new(FakeProvider::new());
    let providers: BTreeMap<String, Arc<dyn Provider>> = BTreeMap::from([(
        "default".to_owned(),
        Arc::clone(&provider) as Arc<dyn Provider>,
    )]);
    let (mut engine, _metrics) = engine_for(&temp, Arc::clone(&api), providers);
    seed_launch_dir(temp.path(), "launch_nonlive1", "default", "nonlive-ref").await;
    api.push_snapshot(Err(api_error(500, "api_error", "boom")));
    let summary = engine.startup(t0).await.expect("startup degrades");
    assert_eq!(summary, ma_worker_launcher::StartupSummary::default());
    assert!(provider.stops().is_empty());
    assert!(temp.path().join("launch_nonlive1/credential").exists());

    api.push_snapshot(Ok(sample_snapshot(Vec::new(), None)));
    engine.reconcile_once(t0).await;
    assert_eq!(provider.stops().len(), 1);
    assert_eq!(provider.stops()[0].launch_request_id, "launch_nonlive1");
    assert!(!temp.path().join("launch_nonlive1").exists());

    seed_launch_dir(temp.path(), "launch_after0001", "default", "after-ref").await;
    engine.reconcile_once(t0 + time::Duration::seconds(1)).await;
    assert_eq!(provider.stops().len(), 1);
    assert!(temp.path().join("launch_after0001").exists());
}
