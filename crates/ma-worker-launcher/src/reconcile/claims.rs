// SPDX-License-Identifier: Apache-2.0

//! Claim handling: cleanup-only confirmation, backoff timers, adoption,
//! credential issuance, and provider starts.

use std::sync::Arc;

use ma_domain::worker_launch::derived_worker_id;
use ma_domain::{LauncherReportEvent, WorkerLaunchState};
use time::OffsetDateTime;

use super::types::{
    ManagedLaunch, ManagedPhase, presence_is_fresh, resource_from_claim, resource_from_file,
};
use super::{ReconcileEngine, work_root};
use crate::client::{ClaimedLaunch, IssuedCredential};
use crate::config::ProfileConfig;
use crate::placeholder::is_label_safe;
use crate::provider::{Provider, ProviderStatus, StartRequest};

struct AdoptionInfo {
    worker_id: Option<String>,
    provider_ref: Option<String>,
    presence_fresh: bool,
}

impl ReconcileEngine {
    pub(super) async fn handle_claim(&mut self, claim: ClaimedLaunch, now: OffsetDateTime) {
        if claim.cleanup_only {
            self.handle_cleanup_claim(claim, now).await;
            return;
        }
        let mut entry = ManagedLaunch::from_claim(&claim, now);
        if let Some(next_attempt_at) = claim.next_attempt_at.filter(|at| *at > now) {
            entry.phase = ManagedPhase::Backoff { next_attempt_at };
            entry.online_deadline = None;
            self.managed.insert(entry.launch_request_id.clone(), entry);
            return;
        }
        if let Some(next) = self.start_attempt(entry, now).await {
            self.managed.insert(next.launch_request_id.clone(), next);
        }
    }

    async fn handle_cleanup_claim(&mut self, claim: ClaimedLaunch, now: OffsetDateTime) {
        let launch_id = claim.launch_request_id.clone();
        if !self.cleanup_existing_resource(&claim).await {
            return;
        }
        match self
            .send_report(
                &launch_id,
                &claim.lease_token,
                LauncherReportEvent::Stopped,
                claim.worker_id.as_deref(),
                claim.provider_ref.as_deref(),
                None,
                None,
            )
            .await
        {
            Ok(_) => {
                self.persist_state(&launch_id, "stopped", now).await;
                work_root::remove_launch_credential(&self.work_root, &launch_id).await;
                work_root::remove_launch_dir(&self.work_root, &launch_id).await;
            }
            Err(error) => {
                tracing::warn!(launch_request_id = %launch_id, %error, "cleanup stopped report failed");
            }
        }
    }

    async fn cleanup_existing_resource(&self, claim: &ClaimedLaunch) -> bool {
        let launch_id = &claim.launch_request_id;
        let Some(provider) = self.providers.get(&claim.profile).cloned() else {
            tracing::warn!(
                launch_request_id = %launch_id,
                profile = %claim.profile,
                "cleanup claim for unconfigured profile"
            );
            return true;
        };
        let mut resource = resource_from_claim(claim);
        if resource.provider_ref.is_empty()
            && let Ok(Some(file)) = work_root::read_provider_file(&self.work_root, launch_id).await
        {
            resource.provider_ref = file.provider_ref;
            if resource.worker_id.is_none() {
                resource.worker_id = Some(file.worker_id);
            }
        }
        if resource.provider_ref.is_empty() {
            return true;
        }
        match provider.stop(&resource).await {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(
                    launch_request_id = %launch_id,
                    %error,
                    "cleanup stop failed; leaving cleanup claim unconfirmed"
                );
                false
            }
        }
    }

    pub(super) async fn start_attempt(
        &mut self,
        entry: ManagedLaunch,
        now: OffsetDateTime,
    ) -> Option<ManagedLaunch> {
        let Some(profile) = self.config.profiles.get(&entry.profile).cloned() else {
            return self.report_unknown_profile(entry, now).await;
        };
        let Some(provider) = self.providers.get(&entry.profile).cloned() else {
            return self.report_unknown_profile(entry, now).await;
        };
        if let Some(adoption) = self
            .detect_adoption(&entry, &profile, provider.as_ref(), now)
            .await
        {
            return self.adopt_launch(entry, adoption, now).await;
        }
        let worker_id = derived_worker_id(&entry.launch_request_id);
        match self
            .send_credential(&entry.launch_request_id, &entry.lease_token)
            .await
        {
            Ok(issued) => {
                self.launch_with_credential(entry, profile, provider, worker_id, issued, now)
                    .await
            }
            Err(error) => self.handle_credential_error(entry, &error, now).await,
        }
    }

    async fn detect_adoption(
        &self,
        entry: &ManagedLaunch,
        _profile: &ProfileConfig,
        provider: &dyn Provider,
        now: OffsetDateTime,
    ) -> Option<AdoptionInfo> {
        if let Some(row) = self.last_snapshot.get(&entry.launch_request_id)
            && presence_is_fresh(row, now)
        {
            return Some(AdoptionInfo {
                worker_id: row.worker_id.clone().or_else(|| entry.worker_id.clone()),
                provider_ref: row
                    .provider_ref
                    .clone()
                    .or_else(|| entry.provider_ref.clone()),
                presence_fresh: true,
            });
        }
        if let Ok(Some(file)) =
            work_root::read_provider_file(&self.work_root, &entry.launch_request_id).await
            && file.profile == entry.profile
            && is_label_safe(&file.provider_ref)
        {
            let resource = resource_from_file(&file, entry);
            if provider.probe(&resource).await == ProviderStatus::Running {
                return Some(AdoptionInfo {
                    worker_id: Some(file.worker_id),
                    provider_ref: Some(file.provider_ref),
                    presence_fresh: false,
                });
            }
        }
        None
    }

    async fn adopt_launch(
        &mut self,
        mut entry: ManagedLaunch,
        adoption: AdoptionInfo,
        now: OffsetDateTime,
    ) -> Option<ManagedLaunch> {
        let worker_id = adoption
            .worker_id
            .filter(|value| is_label_safe(value))
            .or_else(|| Some(derived_worker_id(&entry.launch_request_id)));
        let provider_ref = adoption.provider_ref.filter(|value| is_label_safe(value));
        let response = self
            .send_report(
                &entry.launch_request_id,
                &entry.lease_token,
                LauncherReportEvent::Adopted,
                worker_id.as_deref(),
                provider_ref.as_deref(),
                None,
                None,
            )
            .await;
        match response {
            Ok(response) => {
                entry.update_lease_from_response(&response, now);
                self.persist_state(&entry.launch_request_id, response.state.as_str(), now)
                    .await;
                if response.state.is_terminal() {
                    work_root::remove_launch_credential(&self.work_root, &entry.launch_request_id)
                        .await;
                    return None;
                }
                entry.phase = ManagedPhase::Running;
                entry.adopted = true;
                entry.worker_id = worker_id;
                entry.provider_ref = provider_ref;
                entry.observed_online =
                    adoption.presence_fresh || response.state == WorkerLaunchState::Online;
                entry.online_deadline = if entry.observed_online {
                    None
                } else {
                    Some(now + time::Duration::seconds(self.online_timeout()))
                };
                Some(entry)
            }
            Err(error) if error.is_lease_lost() || error.is_not_claimable() => {
                tracing::warn!(
                    launch_request_id = %entry.launch_request_id,
                    %error,
                    "adopted report rejected; dropping local lease without stopping the worker"
                );
                None
            }
            Err(error) => {
                tracing::warn!(
                    launch_request_id = %entry.launch_request_id,
                    %error,
                    "adopted report failed; keeping adopted worker for progress repair"
                );
                entry.phase = ManagedPhase::Running;
                entry.adopted = true;
                entry.worker_id = worker_id;
                entry.provider_ref = provider_ref;
                entry.observed_online = adoption.presence_fresh;
                entry.online_deadline = if entry.observed_online {
                    None
                } else {
                    Some(now + time::Duration::seconds(self.online_timeout()))
                };
                entry.renew_at = now + time::Duration::from(entry.renew_cadence());
                Some(entry)
            }
        }
    }

    async fn launch_with_credential(
        &mut self,
        entry: ManagedLaunch,
        profile: ProfileConfig,
        provider: Arc<dyn Provider>,
        worker_id: String,
        issued: IssuedCredential,
        now: OffsetDateTime,
    ) -> Option<ManagedLaunch> {
        let credential_file = match work_root::write_launch_credential(
            &self.work_root,
            &entry.launch_request_id,
            &issued.environment_key,
        )
        .await
        {
            Ok(path) => path,
            Err(error) => {
                let message = format!("credential file setup failed: {error}");
                return self
                    .fail_start_attempt(entry, "boot_failure", &message, now)
                    .await;
            }
        };
        let request = StartRequest {
            launch_request_id: entry.launch_request_id.clone(),
            workspace_id: entry.workspace_id.clone(),
            environment_id: entry.environment_id.clone(),
            worker_id: worker_id.clone(),
            profile: profile.name.clone(),
            credential_file,
            api_url: self.config.api_url.clone(),
        };
        match provider.start(&request).await {
            Ok(started) => {
                self.metrics.record_start(&entry.profile, "ok");
                self.finish_started(entry, started.worker_id, started.provider_ref, now)
                    .await
            }
            Err(error) => {
                self.metrics.record_start(&entry.profile, "error");
                let message = format!("provider start failed: {error}");
                self.fail_start_attempt(entry, "provider_error", &message, now)
                    .await
            }
        }
    }

    async fn finish_started(
        &mut self,
        entry: ManagedLaunch,
        worker_id: String,
        provider_ref: String,
        now: OffsetDateTime,
    ) -> Option<ManagedLaunch> {
        let response = self
            .send_report(
                &entry.launch_request_id,
                &entry.lease_token,
                LauncherReportEvent::WorkerStarted,
                Some(&worker_id),
                Some(&provider_ref),
                None,
                None,
            )
            .await;
        match response {
            Ok(response) => {
                self.apply_started_response(entry, response, worker_id, provider_ref, now)
                    .await
            }
            Err(error) => {
                self.handle_started_error(entry, &error, worker_id, provider_ref, now)
                    .await
            }
        }
    }

    async fn apply_started_response(
        &mut self,
        mut entry: ManagedLaunch,
        response: crate::client::ReportResponse,
        worker_id: String,
        provider_ref: String,
        now: OffsetDateTime,
    ) -> Option<ManagedLaunch> {
        entry.update_lease_from_response(&response, now);
        self.persist_state(&entry.launch_request_id, response.state.as_str(), now)
            .await;
        if response.state.is_terminal() {
            self.stop_entry_provider(&entry).await;
            work_root::remove_launch_credential(&self.work_root, &entry.launch_request_id).await;
            return None;
        }
        entry.phase = ManagedPhase::Running;
        entry.adopted = false;
        entry.worker_id = Some(worker_id);
        entry.provider_ref = Some(provider_ref);
        entry.observed_online = response.state == WorkerLaunchState::Online;
        entry.online_deadline = if entry.observed_online {
            None
        } else {
            Some(now + time::Duration::seconds(self.online_timeout()))
        };
        Some(entry)
    }

    async fn handle_started_error(
        &mut self,
        mut entry: ManagedLaunch,
        error: &crate::client::ClientError,
        worker_id: String,
        provider_ref: String,
        now: OffsetDateTime,
    ) -> Option<ManagedLaunch> {
        if error.is_lease_lost() && self.lease_handed_off(&entry, now) {
            tracing::warn!(
                launch_request_id = %entry.launch_request_id,
                %error,
                "worker_started report rejected after online handoff; dropping local lease without stopping the worker"
            );
            return None;
        }
        if error.is_lease_lost() || error.is_not_claimable() {
            tracing::warn!(
                launch_request_id = %entry.launch_request_id,
                %error,
                "worker_started report rejected; stopping the started resource"
            );
            entry.worker_id = Some(worker_id);
            entry.provider_ref = Some(provider_ref);
            self.stop_entry_provider(&entry).await;
            work_root::remove_launch_credential(&self.work_root, &entry.launch_request_id).await;
            return None;
        }
        tracing::warn!(
            launch_request_id = %entry.launch_request_id,
            %error,
            "worker_started report failed; progress will repair attribution"
        );
        entry.phase = ManagedPhase::Running;
        entry.adopted = false;
        entry.worker_id = Some(worker_id);
        entry.provider_ref = Some(provider_ref);
        entry.observed_online = false;
        entry.online_deadline = Some(now + time::Duration::seconds(self.online_timeout()));
        entry.renew_at = now + entry.renew_cadence();
        Some(entry)
    }

    async fn fail_start_attempt(
        &mut self,
        entry: ManagedLaunch,
        error_code: &str,
        error_message: &str,
        now: OffsetDateTime,
    ) -> Option<ManagedLaunch> {
        work_root::remove_launch_credential(&self.work_root, &entry.launch_request_id).await;
        let response = self
            .send_report(
                &entry.launch_request_id,
                &entry.lease_token,
                LauncherReportEvent::WorkerFailed,
                None,
                None,
                Some(error_code),
                Some(error_message),
            )
            .await;
        self.apply_failure_report(entry, response, now).await
    }

    async fn handle_credential_error(
        &mut self,
        entry: ManagedLaunch,
        error: &crate::client::ClientError,
        now: OffsetDateTime,
    ) -> Option<ManagedLaunch> {
        if error.is_lease_lost() || error.is_not_claimable() {
            tracing::warn!(
                launch_request_id = %entry.launch_request_id,
                %error,
                "credential issue rejected; dropping local lease"
            );
            return None;
        }
        let message = format!("credential issue failed: {error}");
        self.fail_start_attempt(entry, "boot_failure", &message, now)
            .await
    }

    async fn report_unknown_profile(
        &mut self,
        entry: ManagedLaunch,
        now: OffsetDateTime,
    ) -> Option<ManagedLaunch> {
        let message = format!("profile {:?} is not configured", entry.profile);
        let result = self
            .send_report(
                &entry.launch_request_id,
                &entry.lease_token,
                LauncherReportEvent::WorkerFailed,
                None,
                None,
                Some("unknown_profile"),
                Some(&message),
            )
            .await;
        work_root::remove_launch_credential(&self.work_root, &entry.launch_request_id).await;
        match result {
            Ok(response) => {
                self.persist_state(&entry.launch_request_id, response.state.as_str(), now)
                    .await;
            }
            Err(error) => {
                tracing::warn!(
                    launch_request_id = %entry.launch_request_id,
                    profile = %entry.profile,
                    %error,
                    "unknown_profile report failed"
                );
            }
        }
        tracing::warn!(
            launch_request_id = %entry.launch_request_id,
            profile = %entry.profile,
            "launch requested an unconfigured profile"
        );
        None
    }

    fn online_timeout(&self) -> i64 {
        i64::try_from(self.config.online_timeout_seconds).unwrap_or(i64::MAX)
    }
}
