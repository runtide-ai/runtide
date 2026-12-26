// SPDX-License-Identifier: Apache-2.0
//! Shared helpers for launcher binary tests.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use ma_domain::{LauncherReportEvent, WorkerDesiredState, WorkerLaunchState};
use ma_worker_launcher::client::{
    ClaimBatch, ClaimRequest, ClaimedLaunch, ClientError, CredentialRequest, IssuedCredential,
    LauncherApi, ReportRequest, ReportResponse, Snapshot, SnapshotQuery, SnapshotRow,
    parse_timestamp,
};
use ma_worker_launcher::config::{
    DeploymentProfile, LauncherConfig, ProfileConfig, ProfileProvider, SandboxProvider,
};
use ma_worker_launcher::metrics::LauncherMetrics;
use ma_worker_launcher::provider::{
    OwnedResource, Provider, ProviderError, ProviderResource, ProviderStatus, StartRequest,
    StartedResource, provider_labels,
};
use ma_worker_launcher::reconcile::ReconcileEngine;
use secrecy::SecretString;
use time::OffsetDateTime;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

pub(super) struct TempDir {
    path: PathBuf,
}

impl TempDir {
    pub(super) fn new(label: &str) -> Self {
        let counter = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "ma-worker-launcher-{label}-{}-{counter}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

pub(super) fn utc(value: &str) -> OffsetDateTime {
    parse_timestamp(value).expect("valid test timestamp")
}

pub(super) fn test_profile(name: &str) -> ProfileConfig {
    ProfileConfig {
        name: name.to_owned(),
        provider: ProfileProvider::LocalProcess,
        worker_args: Vec::new(),
        worker_env: BTreeMap::new(),
        command: None,
        run_args: Vec::new(),
        inspect_args: Vec::new(),
        remove_args: Vec::new(),
        list_args: None,
        image: None,
        sandbox_provider: SandboxProvider::Local,
        deployment_profile: DeploymentProfile::Development,
        stop_on_release: false,
    }
}

pub(super) fn test_config(work_root: &Path) -> LauncherConfig {
    let mut profiles = BTreeMap::new();
    profiles.insert("default".to_owned(), test_profile("default"));
    LauncherConfig {
        api_url: "http://127.0.0.1:8080".to_owned(),
        launcher_id: "launcher-test".to_owned(),
        credential_file: work_root.join("launcher.credential"),
        worker_binary: PathBuf::from("/usr/bin/true"),
        work_root: work_root.to_path_buf(),
        default_profile: "default".to_owned(),
        reconcile_seconds: 5,
        claim_batch: 4,
        max_concurrent: 8,
        online_timeout_seconds: 120,
        reaper_batch: 32,
        shutdown_grace_seconds: 30,
        probe_addr: None,
        profiles,
    }
}

pub(super) fn sample_claim(launch_request_id: &str, profile: &str) -> ClaimedLaunch {
    ClaimedLaunch {
        launch_request_id: launch_request_id.to_owned(),
        workspace_id: "ws_test".to_owned(),
        environment_id: "env_test".to_owned(),
        revision: 1,
        profile: profile.to_owned(),
        state: WorkerLaunchState::Provisioning,
        cleanup_only: false,
        worker_id: None,
        provider_ref: None,
        lease_token: SecretString::from("ltr_test_lease_token".to_owned()),
        lease_owner: Some("launcher-test".to_owned()),
        lease_generation: 1,
        lease_ttl_seconds: 60,
        lease_expires_at: Some(utc("2026-01-01T00:01:00Z")),
        next_attempt_at: None,
        attempt_count: 1,
        consecutive_failures: 0,
        last_error_code: None,
        last_error_message: None,
        credential_active: false,
        labels: provider_labels("ws_test", "env_test", launch_request_id, profile),
    }
}

pub(super) fn sample_report_response(state: WorkerLaunchState) -> ReportResponse {
    ReportResponse {
        state,
        attempt_count: 1,
        consecutive_failures: 0,
        next_attempt_at: None,
        lease_ttl_seconds: 60,
        lease_expires_at: Some(utc("2026-01-01T00:01:00Z")),
        lease_generation: 1,
        cleanup_required: false,
        last_error_code: None,
        last_error_message: None,
    }
}

pub(super) fn sample_snapshot_row(
    launch_request_id: &str,
    state: WorkerLaunchState,
) -> SnapshotRow {
    SnapshotRow {
        launch_request_id: launch_request_id.to_owned(),
        workspace_id: "ws_test".to_owned(),
        environment_id: "env_test".to_owned(),
        revision: 1,
        profile: "default".to_owned(),
        state,
        is_current: true,
        desired_state: WorkerDesiredState::Running,
        effective_desired_state: WorkerDesiredState::Running,
        state_gate: "active".to_owned(),
        cleanup_required: false,
        blocked_by_launch_id: None,
        worker_id: None,
        provider_ref: None,
        labels: BTreeMap::new(),
        next_attempt_at: None,
        lease_expires_at: None,
        credential_active: true,
        presence_last_seen_at: None,
        requested_at: utc("2026-01-01T00:00:00Z"),
        updated_at: utc("2026-01-01T00:00:00Z"),
    }
}

pub(super) fn sample_snapshot(rows: Vec<SnapshotRow>, next_cursor: Option<&str>) -> Snapshot {
    Snapshot {
        launches: rows,
        next_cursor: next_cursor.map(str::to_owned),
        server_time: utc("2026-01-01T00:00:00Z"),
    }
}

pub(super) fn sample_credential(launch_request_id: &str) -> IssuedCredential {
    IssuedCredential {
        launch_request_id: launch_request_id.to_owned(),
        credential_id: "envkey_test".to_owned(),
        environment_key: SecretString::from("ma_env_test_secret_value".to_owned()),
        environment_id: "env_test".to_owned(),
        revoked_credential_id: None,
        issued_at: utc("2026-01-01T00:00:00Z"),
    }
}

pub(super) type ReportSummary = (
    String,
    LauncherReportEvent,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

pub(super) fn api_error(status: u16, kind: &str, code: &str) -> ClientError {
    ClientError::Api {
        status,
        kind: kind.to_owned(),
        code: Some(code.to_owned()),
        message: "scripted error".to_owned(),
    }
}

#[derive(Debug, Default)]
struct FakeState {
    claim_responses: VecDeque<Result<ClaimBatch, ClientError>>,
    report_responses: VecDeque<Result<ReportResponse, ClientError>>,
    credential_responses: VecDeque<Result<IssuedCredential, ClientError>>,
    snapshot_responses: VecDeque<Result<Snapshot, ClientError>>,
    claims: Vec<ClaimRequest>,
    reports: Vec<(String, ReportRequest)>,
    credentials: Vec<(String, CredentialRequest)>,
    snapshots: Vec<SnapshotQuery>,
}

#[derive(Debug)]
pub(super) struct FakeApi {
    state: Mutex<FakeState>,
}

impl FakeApi {
    pub(super) fn new() -> Self {
        Self {
            state: Mutex::new(FakeState::default()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, FakeState> {
        self.state.lock().expect("fake api lock")
    }

    pub(super) fn push_claims(&self, response: Result<ClaimBatch, ClientError>) {
        self.lock().claim_responses.push_back(response);
    }

    pub(super) fn push_report(&self, response: Result<ReportResponse, ClientError>) {
        self.lock().report_responses.push_back(response);
    }

    pub(super) fn push_credential(&self, response: Result<IssuedCredential, ClientError>) {
        self.lock().credential_responses.push_back(response);
    }

    pub(super) fn push_snapshot(&self, response: Result<Snapshot, ClientError>) {
        self.lock().snapshot_responses.push_back(response);
    }

    pub(super) fn claims(&self) -> Vec<ClaimRequest> {
        self.lock().claims.clone()
    }

    pub(super) fn reports(&self) -> Vec<ReportSummary> {
        self.lock()
            .reports
            .iter()
            .map(|(id, request)| {
                (
                    id.clone(),
                    request.event,
                    request.worker_id.clone(),
                    request.provider_ref.clone(),
                    request.error_code.clone(),
                    request.error_message.clone(),
                )
            })
            .collect()
    }

    pub(super) fn report_requests(&self) -> Vec<(String, ReportRequest)> {
        self.lock().reports.clone()
    }

    pub(super) fn credential_calls(&self) -> Vec<(String, CredentialRequest)> {
        self.lock().credentials.clone()
    }

    pub(super) fn snapshot_queries(&self) -> Vec<SnapshotQuery> {
        self.lock().snapshots.clone()
    }
}

#[async_trait]
impl LauncherApi for FakeApi {
    async fn claims(&self, request: ClaimRequest) -> Result<ClaimBatch, ClientError> {
        let mut state = self.lock();
        state.claims.push(request);
        state.claim_responses.pop_front().unwrap_or_else(|| {
            Ok(ClaimBatch {
                launches: Vec::new(),
                queue_depth: 0,
                global_active: 0,
                global_cap: 32,
            })
        })
    }

    async fn report(
        &self,
        launch_request_id: &str,
        request: ReportRequest,
    ) -> Result<ReportResponse, ClientError> {
        let mut state = self.lock();
        let event = request.event;
        state.reports.push((launch_request_id.to_owned(), request));
        state.report_responses.pop_front().unwrap_or_else(|| {
            Ok(sample_report_response(match event {
                LauncherReportEvent::WorkerStarted | LauncherReportEvent::Adopted => {
                    WorkerLaunchState::Provisioning
                }
                LauncherReportEvent::Stopped => WorkerLaunchState::Stopped,
                LauncherReportEvent::WorkerFailed => WorkerLaunchState::Provisioning,
                LauncherReportEvent::Progress | LauncherReportEvent::Release => {
                    WorkerLaunchState::Provisioning
                }
            }))
        })
    }

    async fn issue_credential(
        &self,
        launch_request_id: &str,
        request: CredentialRequest,
    ) -> Result<IssuedCredential, ClientError> {
        let mut state = self.lock();
        state
            .credentials
            .push((launch_request_id.to_owned(), request));
        state
            .credential_responses
            .pop_front()
            .unwrap_or_else(|| Err(api_error(500, "api_error", "no_script")))
    }

    async fn snapshot(&self, request: SnapshotQuery) -> Result<Snapshot, ClientError> {
        let mut state = self.lock();
        state.snapshots.push(request);
        state
            .snapshot_responses
            .pop_front()
            .unwrap_or_else(|| Ok(sample_snapshot(Vec::new(), None)))
    }
}

#[derive(Debug)]
struct FakeProviderState {
    start_responses: VecDeque<Result<StartedResource, String>>,
    stop_responses: VecDeque<Result<(), String>>,
    probe_responses: VecDeque<ProviderStatus>,
    default_probe: ProviderStatus,
    owned: Vec<OwnedResource>,
    list_error: Option<String>,
    starts: Vec<StartRequest>,
    stops: Vec<ProviderResource>,
    probe_calls: Vec<ProviderResource>,
    list_calls: usize,
}

#[derive(Debug)]
pub(super) struct FakeProvider {
    state: Mutex<FakeProviderState>,
}

impl FakeProvider {
    pub(super) fn new() -> Self {
        Self {
            state: Mutex::new(FakeProviderState {
                start_responses: VecDeque::new(),
                stop_responses: VecDeque::new(),
                probe_responses: VecDeque::new(),
                default_probe: ProviderStatus::Running,
                owned: Vec::new(),
                list_error: None,
                starts: Vec::new(),
                stops: Vec::new(),
                probe_calls: Vec::new(),
                list_calls: 0,
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, FakeProviderState> {
        self.state.lock().expect("fake provider lock")
    }

    pub(super) fn push_stop(&self, response: Result<(), String>) {
        self.lock().stop_responses.push_back(response);
    }

    pub(super) fn push_probe(&self, status: ProviderStatus) {
        self.lock().probe_responses.push_back(status);
    }

    pub(super) fn set_default_probe(&self, status: ProviderStatus) {
        self.lock().default_probe = status;
    }

    pub(super) fn set_owned(&self, owned: Vec<OwnedResource>) {
        self.lock().owned = owned;
    }

    pub(super) fn starts(&self) -> Vec<StartRequest> {
        self.lock().starts.clone()
    }

    pub(super) fn stops(&self) -> Vec<ProviderResource> {
        self.lock().stops.clone()
    }

    pub(super) fn probe_calls(&self) -> usize {
        self.lock().probe_calls.len()
    }
}

#[async_trait]
impl Provider for FakeProvider {
    async fn start(&self, request: &StartRequest) -> Result<StartedResource, ProviderError> {
        let mut state = self.lock();
        state.starts.push(request.clone());
        state
            .start_responses
            .pop_front()
            .unwrap_or_else(|| {
                Ok(StartedResource {
                    provider_ref: "fake-ref".to_owned(),
                    worker_id: request.worker_id.clone(),
                    labels: provider_labels(
                        &request.workspace_id,
                        &request.environment_id,
                        &request.launch_request_id,
                        &request.profile,
                    ),
                })
            })
            .map_err(|reason| ProviderError::Command {
                program: PathBuf::from("/fake"),
                reason,
            })
    }

    async fn probe(&self, resource: &ProviderResource) -> ProviderStatus {
        let mut state = self.lock();
        state.probe_calls.push(resource.clone());
        state
            .probe_responses
            .pop_front()
            .unwrap_or(state.default_probe)
    }

    async fn stop(&self, resource: &ProviderResource) -> Result<(), ProviderError> {
        let mut state = self.lock();
        state.stops.push(resource.clone());
        state
            .stop_responses
            .pop_front()
            .unwrap_or(Ok(()))
            .map_err(|reason| ProviderError::Command {
                program: PathBuf::from("/fake"),
                reason,
            })
    }

    async fn list_owned(&self) -> Result<Vec<OwnedResource>, ProviderError> {
        let mut state = self.lock();
        state.list_calls += 1;
        if let Some(error) = &state.list_error {
            return Err(ProviderError::Command {
                program: PathBuf::from("/fake"),
                reason: error.clone(),
            });
        }
        Ok(state.owned.clone())
    }
}

pub(super) struct Harness {
    pub(super) temp: TempDir,
    pub(super) api: Arc<FakeApi>,
    pub(super) provider: Arc<FakeProvider>,
    pub(super) metrics: Arc<LauncherMetrics>,
    pub(super) engine: Option<ReconcileEngine>,
}

impl Harness {
    pub(super) fn new(label: &str) -> Self {
        Self::with_config(label, |_config| {})
    }

    pub(super) fn with_config(label: &str, mutate: impl FnOnce(&mut LauncherConfig)) -> Self {
        let temp = TempDir::new(label);
        let mut config = test_config(temp.path());
        mutate(&mut config);
        let api = Arc::new(FakeApi::new());
        let provider = Arc::new(FakeProvider::new());
        let metrics = Arc::new(LauncherMetrics::new());
        let providers = config
            .profiles
            .keys()
            .map(|name| (name.clone(), Arc::clone(&provider) as Arc<dyn Provider>))
            .collect();
        let engine = ReconcileEngine::new(
            config.clone(),
            Arc::clone(&api) as Arc<dyn LauncherApi>,
            providers,
            Arc::clone(&metrics),
        );
        Self {
            temp,
            api,
            provider,
            metrics,
            engine: Some(engine),
        }
    }

    pub(super) fn engine(&mut self) -> &mut ReconcileEngine {
        self.engine.as_mut().expect("engine")
    }

    pub(super) fn work_root(&self) -> &Path {
        self.temp.path()
    }

    pub(super) async fn startup(&mut self, now: OffsetDateTime) {
        let summary = self.engine().startup(now).await.expect("startup");
        assert_eq!(summary.stopped, 0);
    }
}

pub(super) fn claim_batch(claims: Vec<ClaimedLaunch>) -> ClaimBatch {
    let count = claims.len() as i64;
    ClaimBatch {
        launches: claims,
        queue_depth: count,
        global_active: count,
        global_cap: 32,
    }
}

pub(super) fn report_with_ttl(
    state: WorkerLaunchState,
    ttl: i64,
    next_attempt_at: Option<OffsetDateTime>,
    cleanup_required: bool,
) -> ReportResponse {
    let mut response = sample_report_response(state);
    response.lease_ttl_seconds = ttl;
    response.next_attempt_at = next_attempt_at;
    response.cleanup_required = cleanup_required;
    response
}

pub(super) async fn start_one(h: &mut Harness, now: OffsetDateTime) {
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
    h.startup(now).await;
    h.engine().reconcile_once(now).await;
}
