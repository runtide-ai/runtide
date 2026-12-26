// SPDX-License-Identifier: Apache-2.0

//! Reconcile loop: lease renewal, claim processing, provider starts, orphan
//! reaping, startup recovery, and graceful shutdown.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ma_domain::LauncherReportEvent;
use secrecy::SecretString;
use time::OffsetDateTime;

use crate::client::{
    ClaimBatch, ClaimRequest, ClientError, CredentialRequest, IssuedCredential, LauncherApi,
    ReportRequest, ReportResponse, Snapshot, SnapshotQuery, SnapshotRow,
};
use crate::config::LauncherConfig;
use crate::metrics::LauncherMetrics;
use crate::provider::Provider;
use crate::work_root::{self, WorkRootError};

mod claims;
mod reaper;
mod renew;
mod startup;
mod types;

use types::ManagedLaunch;

/// Result of startup work-root recovery.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StartupSummary {
    /// Live launches whose provider resource was still visible.
    pub adopted: usize,
    /// Non-live or stale resources that were stopped.
    pub stopped: usize,
    /// Old unknown work-root directories removed with a warning.
    pub removed_unknown: usize,
}

/// Result of graceful launcher shutdown.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShutdownSummary {
    /// Locally managed launches that received a `release` report.
    pub released: usize,
    /// Provider resources stopped because the launch was terminal or `stop_on_release`.
    pub stopped: usize,
    /// Credential files removed during shutdown.
    pub credentials_removed: usize,
}

/// Result of bounded snapshot paging with a completeness marker.
pub(super) struct SnapshotFetch {
    /// Fetched launch rows in server order.
    pub(super) rows: Vec<SnapshotRow>,
    /// Whether paging reached `next_cursor = null` and therefore covers the full snapshot.
    pub(super) complete: bool,
}

/// Stateful reconcile engine for one launcher process.
pub struct ReconcileEngine {
    config: LauncherConfig,
    work_root: std::path::PathBuf,
    api: Arc<dyn LauncherApi>,
    providers: BTreeMap<String, Arc<dyn Provider>>,
    metrics: Arc<LauncherMetrics>,
    managed: BTreeMap<String, ManagedLaunch>,
    last_snapshot: BTreeMap<String, SnapshotRow>,
    snapshot_loaded: bool,
    recovery_pending: bool,
}

impl std::fmt::Debug for ReconcileEngine {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ReconcileEngine")
            .field("config", &self.config)
            .field("providers", &self.providers.keys().collect::<Vec<_>>())
            .field("managed_launches", &self.managed.len())
            .field("snapshot_loaded", &self.snapshot_loaded)
            .field("recovery_pending", &self.recovery_pending)
            .finish()
    }
}

impl ReconcileEngine {
    /// Creates an engine from validated configuration and injected dependencies.
    #[must_use]
    pub fn new(
        config: LauncherConfig,
        api: Arc<dyn LauncherApi>,
        providers: BTreeMap<String, Arc<dyn Provider>>,
        metrics: Arc<LauncherMetrics>,
    ) -> Self {
        let work_root = config.work_root.clone();
        Self {
            config,
            work_root,
            api,
            providers,
            metrics,
            managed: BTreeMap::new(),
            last_snapshot: BTreeMap::new(),
            snapshot_loaded: false,
            recovery_pending: true,
        }
    }

    /// Number of launches currently managed by this launcher.
    #[must_use]
    pub fn managed_len(&self) -> usize {
        self.managed.len()
    }

    pub(super) fn snapshot_max_rows(&self) -> usize {
        self.config.reaper_batch.saturating_mul(2).max(1)
    }

    /// Prepares the work root, primed snapshot, and startup recovery.
    pub async fn startup(&mut self, now: OffsetDateTime) -> Result<StartupSummary, WorkRootError> {
        work_root::ensure_work_root(&self.work_root).await?;
        match self.fetch_snapshot_rows(self.snapshot_max_rows()).await {
            Ok(fetched) if fetched.complete => {
                self.record_snapshot(&fetched.rows);
                self.try_recovery(now).await
            }
            Ok(_) => {
                tracing::warn!(
                    "startup snapshot incomplete; deferring work-root recovery to a complete snapshot"
                );
                Ok(StartupSummary::default())
            }
            Err(error) => {
                tracing::warn!(%error, "startup snapshot unavailable; deferring work-root recovery");
                Ok(StartupSummary::default())
            }
        }
    }

    async fn try_recovery(&mut self, now: OffsetDateTime) -> Result<StartupSummary, WorkRootError> {
        if !self.recovery_pending || !self.snapshot_loaded {
            return Ok(StartupSummary::default());
        }
        let rows: Vec<SnapshotRow> = self.last_snapshot.values().cloned().collect();
        let protected: BTreeSet<String> = self.managed.keys().cloned().collect();
        let summary =
            startup::recover_work_root(&self.work_root, &self.providers, &rows, &protected, now)
                .await?;
        self.recovery_pending = false;
        tracing::info!(
            adopted = summary.adopted,
            stopped = summary.stopped,
            removed_unknown = summary.removed_unknown,
            "launcher work-root recovery complete"
        );
        Ok(summary)
    }

    async fn maybe_recover(&mut self, now: OffsetDateTime) {
        if !self.recovery_pending || !self.snapshot_loaded {
            return;
        }
        if let Err(error) = self.try_recovery(now).await {
            tracing::warn!(%error, "pending work-root recovery failed; will retry");
        }
    }

    /// Runs one reconcile iteration and returns the next wake delay.
    pub async fn reconcile_once(&mut self, now: OffsetDateTime) -> Duration {
        let mut had_error = false;
        if !self.snapshot_loaded {
            self.prime_snapshot().await;
        }
        self.maybe_recover(now).await;
        self.renew_and_reap(now).await;
        had_error |= self.claim_step(now).await;
        if let Err(error) = self.run_reaper(now).await {
            tracing::warn!(%error, "launcher reaper snapshot failed; skipping reaper pass");
            had_error = true;
        }
        self.maybe_recover(now).await;
        self.finish_iteration(now, had_error)
    }

    fn finish_iteration(&self, now: OffsetDateTime, had_error: bool) -> Duration {
        self.update_managed_gauge();
        self.metrics
            .record_reconcile(if had_error { "error" } else { "ok" });
        self.next_wait(now)
    }

    async fn claim_step(&mut self, now: OffsetDateTime) -> bool {
        let free = self
            .config
            .max_concurrent
            .saturating_sub(self.managed.len());
        if free == 0 {
            return false;
        }
        let limit = self.config.claim_batch.min(free).min(8) as i64;
        match self.fetch_claims(limit).await {
            Ok(batch) => {
                let outcome = if batch.launches.is_empty() {
                    "empty"
                } else {
                    "claimed"
                };
                self.metrics.record_claim(outcome);
                tracing::debug!(
                    outcome,
                    queue_depth = batch.queue_depth,
                    global_active = batch.global_active,
                    global_cap = batch.global_cap,
                    "launcher claim result"
                );
                for claim in batch.launches {
                    self.handle_claim(claim, now).await;
                }
                false
            }
            Err(error) => {
                self.metrics.record_claim("error");
                tracing::warn!(%error, "launcher claims request failed");
                true
            }
        }
    }

    async fn prime_snapshot(&mut self) {
        match self.fetch_snapshot_rows(self.snapshot_max_rows()).await {
            Ok(fetched) if fetched.complete => self.record_snapshot(&fetched.rows),
            Ok(_) => tracing::warn!("launcher snapshot priming returned an incomplete page set"),
            Err(error) => tracing::warn!(%error, "launcher snapshot priming failed"),
        }
    }

    pub(super) fn record_snapshot(&mut self, rows: &[SnapshotRow]) {
        self.last_snapshot = rows
            .iter()
            .cloned()
            .map(|row| (row.launch_request_id.clone(), row))
            .collect();
        self.snapshot_loaded = true;
    }

    pub(super) async fn fetch_claims(&self, limit: i64) -> Result<ClaimBatch, ClientError> {
        let request = ClaimRequest {
            limit,
            lease_owner: self.config.launcher_id.clone(),
        };
        let started = Instant::now();
        let result = self.api.claims(request).await;
        self.metrics
            .observe_request_duration("claims", started.elapsed().as_secs_f64());
        result
    }

    pub(super) async fn fetch_snapshot_page(
        &self,
        query: SnapshotQuery,
    ) -> Result<Snapshot, ClientError> {
        let started = Instant::now();
        let result = self.api.snapshot(query).await;
        self.metrics
            .observe_request_duration("snapshot", started.elapsed().as_secs_f64());
        result
    }

    pub(super) async fn fetch_snapshot_rows(
        &self,
        max_rows: usize,
    ) -> Result<SnapshotFetch, ClientError> {
        if max_rows == 0 {
            return Ok(SnapshotFetch {
                rows: Vec::new(),
                complete: false,
            });
        }
        let mut rows = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let remaining = max_rows.saturating_sub(rows.len());
            if remaining == 0 {
                return Ok(SnapshotFetch {
                    rows,
                    complete: false,
                });
            }
            let limit = i64::try_from(remaining.clamp(1, 500)).unwrap_or(500);
            let page = self
                .fetch_snapshot_page(SnapshotQuery {
                    limit,
                    cursor: cursor.clone(),
                })
                .await?;
            let received = page.launches.len();
            rows.extend(page.launches);
            let Some(next) = page.next_cursor else {
                return Ok(SnapshotFetch {
                    rows,
                    complete: true,
                });
            };
            if rows.len() >= max_rows || received == 0 {
                return Ok(SnapshotFetch {
                    rows,
                    complete: false,
                });
            }
            cursor = Some(next);
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn send_report(
        &self,
        launch_request_id: &str,
        lease_token: &SecretString,
        event: LauncherReportEvent,
        worker_id: Option<&str>,
        provider_ref: Option<&str>,
        error_code: Option<&str>,
        error_message: Option<&str>,
    ) -> Result<ReportResponse, ClientError> {
        let request = ReportRequest {
            lease_token: lease_token.clone(),
            event,
            worker_id: worker_id.map(str::to_owned),
            provider_ref: provider_ref.map(str::to_owned),
            error_code: error_code.map(str::to_owned),
            error_message: error_message.map(truncate_error_message),
        };
        let started = Instant::now();
        let result = self.api.report(launch_request_id, request).await;
        self.metrics
            .observe_request_duration("reports", started.elapsed().as_secs_f64());
        match &result {
            Ok(_) => self.metrics.record_report(event.as_str(), "ok"),
            Err(error) => self
                .metrics
                .record_report(event.as_str(), error.error_code().unwrap_or("error")),
        }
        result
    }

    pub(super) async fn send_credential(
        &self,
        launch_request_id: &str,
        lease_token: &SecretString,
        worker_id: &str,
    ) -> Result<IssuedCredential, ClientError> {
        let request = CredentialRequest {
            lease_token: lease_token.clone(),
            worker_id: Some(worker_id.to_owned()),
            rotate: true,
        };
        let started = Instant::now();
        let result = self.api.issue_credential(launch_request_id, request).await;
        self.metrics
            .observe_request_duration("credentials", started.elapsed().as_secs_f64());
        result
    }

    pub(super) fn update_managed_gauge(&self) {
        let mut backoff = 0;
        let mut running = 0;
        let mut adopted = 0;
        for entry in self.managed.values() {
            match entry.phase {
                types::ManagedPhase::Backoff { .. } => backoff += 1,
                types::ManagedPhase::Running if entry.adopted => adopted += 1,
                types::ManagedPhase::Running => running += 1,
            }
        }
        self.metrics.set_managed(&[
            ("backoff", backoff),
            ("running", running),
            ("adopted", adopted),
        ]);
    }

    fn next_wait(&self, now: OffsetDateTime) -> Duration {
        let mut earliest = Duration::from_secs(self.config.reconcile_seconds.max(1));
        for entry in self.managed.values() {
            let mut consider = |deadline: OffsetDateTime| {
                earliest = earliest.min(types::duration_until(now, deadline));
            };
            consider(entry.renew_at);
            if let types::ManagedPhase::Backoff { next_attempt_at } = entry.phase {
                consider(next_attempt_at);
            }
            if !entry.observed_online
                && let Some(deadline) = entry.online_deadline
            {
                consider(deadline);
            }
        }
        earliest
    }

    /// Releases leases, conditionally stops provider resources, and removes
    /// credential files for a graceful shutdown.
    pub async fn shutdown(&mut self) -> ShutdownSummary {
        let mut summary = ShutdownSummary::default();
        let ids: Vec<String> = self.managed.keys().cloned().collect();
        for launch_id in ids {
            if let Some(entry) = self.managed.remove(&launch_id) {
                self.shutdown_launch(entry, &mut summary).await;
            }
        }
        summary.credentials_removed += work_root::remove_all_credentials(&self.work_root).await;
        self.update_managed_gauge();
        summary
    }

    async fn shutdown_launch(&mut self, entry: ManagedLaunch, summary: &mut ShutdownSummary) {
        let response = self
            .send_report(
                &entry.launch_request_id,
                &entry.lease_token,
                LauncherReportEvent::Release,
                entry.worker_id.as_deref(),
                entry.provider_ref.as_deref(),
                None,
                None,
            )
            .await;
        if let Err(error) = &response {
            tracing::warn!(launch_request_id = %entry.launch_request_id, %error, "launcher release report failed");
        }
        summary.released += 1;
        let terminal = entry.last_state.is_terminal()
            || response
                .as_ref()
                .is_ok_and(|response| response.state.is_terminal());
        let stop_on_release = self
            .config
            .profiles
            .get(&entry.profile)
            .is_none_or(|profile| profile.stop_on_release);
        let stopped = if terminal || stop_on_release {
            self.stop_for_shutdown(&entry).await
        } else {
            false
        };
        if stopped {
            summary.stopped += 1;
        }
        work_root::remove_launch_credential(&self.work_root, &entry.launch_request_id).await;
        summary.credentials_removed += 1;
        if stopped || terminal {
            work_root::remove_launch_dir(&self.work_root, &entry.launch_request_id).await;
        }
        tracing::info!(
            launch_request_id = %entry.launch_request_id,
            profile = %entry.profile,
            stopped,
            "launcher released managed launch"
        );
    }

    async fn stop_for_shutdown(&self, entry: &ManagedLaunch) -> bool {
        let Some(provider) = self.providers.get(&entry.profile) else {
            return false;
        };
        match provider.stop(&entry.provider_resource()).await {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(launch_request_id = %entry.launch_request_id, %error, "launcher shutdown stop failed");
                false
            }
        }
    }
}

fn truncate_error_message(message: &str) -> String {
    ma_domain::worker_launch::truncate_utf8(
        message,
        ma_domain::worker_launch::ERROR_MESSAGE_MAX_BYTES,
    )
    .to_owned()
}
