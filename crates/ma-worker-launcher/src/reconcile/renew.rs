// SPDX-License-Identifier: Apache-2.0

//! Locally managed launch renewal, provider exit detection, and failure
//! reporting.

use ma_domain::{LauncherReportEvent, WorkerLaunchState};
use time::OffsetDateTime;

use super::types::{ManagedLaunch, ManagedPhase, presence_is_fresh};
use super::{ReconcileEngine, work_root};
use crate::client::{ClientError, ReportResponse};
use crate::provider::ProviderStatus;

impl ReconcileEngine {
    pub(super) async fn renew_and_reap(&mut self, now: OffsetDateTime) {
        let ids: Vec<String> = self.managed.keys().cloned().collect();
        for id in ids {
            let Some(entry) = self.managed.remove(&id) else {
                continue;
            };
            if let Some(next) = self.renew_entry(entry, now).await {
                self.managed.insert(id, next);
            }
        }
    }

    async fn renew_entry(
        &mut self,
        entry: ManagedLaunch,
        now: OffsetDateTime,
    ) -> Option<ManagedLaunch> {
        match entry.phase {
            ManagedPhase::Backoff { next_attempt_at } => {
                self.renew_backoff(entry, next_attempt_at, now).await
            }
            ManagedPhase::Running => self.renew_running(entry, now).await,
        }
    }

    async fn renew_backoff(
        &mut self,
        mut entry: ManagedLaunch,
        next_attempt_at: OffsetDateTime,
        now: OffsetDateTime,
    ) -> Option<ManagedLaunch> {
        if entry.renew_at <= now {
            match self
                .send_report(
                    &entry.launch_request_id,
                    &entry.lease_token,
                    LauncherReportEvent::Progress,
                    None,
                    None,
                    None,
                    None,
                )
                .await
            {
                Ok(response) => {
                    entry.update_lease_from_response(&response, now);
                    self.persist_state(&entry.launch_request_id, response.state.as_str(), now)
                        .await;
                    if response.state.is_terminal() {
                        work_root::remove_launch_credential(
                            &self.work_root,
                            &entry.launch_request_id,
                        )
                        .await;
                        return None;
                    }
                }
                Err(error) => {
                    if let Some(next) = self.handle_renew_error(entry, &error, now).await {
                        return Some(next);
                    }
                    return None;
                }
            }
        }
        if next_attempt_at <= now {
            return self.start_attempt(entry, now).await;
        }
        Some(entry)
    }

    async fn renew_running(
        &mut self,
        mut entry: ManagedLaunch,
        now: OffsetDateTime,
    ) -> Option<ManagedLaunch> {
        let provider = self.providers.get(&entry.profile).cloned();
        let status = match (&provider, entry.provider_ref.as_deref()) {
            (Some(provider), Some(_)) => provider.probe(&entry.provider_resource()).await,
            (Some(_), None) => ProviderStatus::Missing,
            (None, _) => ProviderStatus::Unreachable,
        };
        match status {
            ProviderStatus::Exited { code } => {
                let message = match code {
                    Some(code) => format!("worker exited with status {code}"),
                    None => "worker exited without a status code".to_owned(),
                };
                return self
                    .fail_running(entry, "process_exit", &message, now)
                    .await;
            }
            ProviderStatus::Missing => {
                return self
                    .fail_running(entry, "provider_error", "provider resource is missing", now)
                    .await;
            }
            ProviderStatus::Running | ProviderStatus::Unreachable => {}
        }
        if !entry.observed_online
            && entry
                .online_deadline
                .is_some_and(|deadline| now >= deadline)
        {
            return self
                .fail_running(
                    entry,
                    "presence_timeout",
                    "worker did not poll within the online timeout",
                    now,
                )
                .await;
        }
        if !entry.observed_online
            && self
                .last_snapshot
                .get(&entry.launch_request_id)
                .is_some_and(|row| row.state == WorkerLaunchState::Online)
        {
            entry.observed_online = true;
            entry.online_deadline = None;
        }
        if entry.renew_at <= now {
            let worker_id = entry.worker_id.clone();
            let provider_ref = entry.provider_ref.clone();
            match self
                .send_report(
                    &entry.launch_request_id,
                    &entry.lease_token,
                    LauncherReportEvent::Progress,
                    worker_id.as_deref(),
                    provider_ref.as_deref(),
                    None,
                    None,
                )
                .await
            {
                Ok(response) => {
                    entry.update_lease_from_response(&response, now);
                    self.persist_state(&entry.launch_request_id, response.state.as_str(), now)
                        .await;
                    if response.state == WorkerLaunchState::Online {
                        entry.observed_online = true;
                        entry.online_deadline = None;
                    }
                    if response.state.is_terminal() {
                        self.stop_entry_provider(&entry).await;
                        work_root::remove_launch_credential(
                            &self.work_root,
                            &entry.launch_request_id,
                        )
                        .await;
                        return None;
                    }
                }
                Err(error) => return self.handle_renew_error(entry, &error, now).await,
            }
        }
        Some(entry)
    }

    pub(super) async fn fail_running(
        &mut self,
        entry: ManagedLaunch,
        error_code: &str,
        error_message: &str,
        now: OffsetDateTime,
    ) -> Option<ManagedLaunch> {
        self.stop_entry_provider(&entry).await;
        work_root::remove_launch_credential(&self.work_root, &entry.launch_request_id).await;
        let response = self
            .send_report(
                &entry.launch_request_id,
                &entry.lease_token,
                LauncherReportEvent::WorkerFailed,
                entry.worker_id.as_deref(),
                entry.provider_ref.as_deref(),
                Some(error_code),
                Some(error_message),
            )
            .await;
        self.apply_failure_report(entry, response, now).await
    }

    pub(super) async fn apply_failure_report(
        &mut self,
        mut entry: ManagedLaunch,
        result: Result<ReportResponse, ClientError>,
        now: OffsetDateTime,
    ) -> Option<ManagedLaunch> {
        match result {
            Ok(response) => {
                entry.update_lease_from_response(&response, now);
                self.persist_state(&entry.launch_request_id, response.state.as_str(), now)
                    .await;
                if response.state.is_terminal() {
                    work_root::remove_launch_credential(&self.work_root, &entry.launch_request_id)
                        .await;
                    tracing::info!(
                        launch_request_id = %entry.launch_request_id,
                        profile = %entry.profile,
                        state = response.state.as_str(),
                        "launcher recorded terminal failure"
                    );
                    return None;
                }
                let next_attempt_at = response
                    .next_attempt_at
                    .unwrap_or_else(|| now + entry.renew_cadence());
                entry.phase = ManagedPhase::Backoff { next_attempt_at };
                entry.worker_id = None;
                entry.provider_ref = None;
                entry.observed_online = false;
                entry.online_deadline = None;
                Some(entry)
            }
            Err(error) => {
                if error.is_lease_lost() || error.is_not_claimable() {
                    work_root::remove_launch_credential(&self.work_root, &entry.launch_request_id)
                        .await;
                    tracing::warn!(
                        launch_request_id = %entry.launch_request_id,
                        %error,
                        "launcher failed-report was rejected; dropping local lease"
                    );
                    return None;
                }
                tracing::warn!(
                    launch_request_id = %entry.launch_request_id,
                    %error,
                    "launcher worker_failed report failed; will retry next iteration"
                );
                entry.renew_at = now + entry.renew_cadence();
                entry.online_deadline = None;
                Some(entry)
            }
        }
    }

    /// Whether the lease loss is an online handoff: the worker already polled
    /// (observed online, snapshot online, or fresh presence), so the server
    /// cleared the launch lease and presence now owns liveness.
    pub(super) fn lease_handed_off(&self, entry: &ManagedLaunch, now: OffsetDateTime) -> bool {
        entry.observed_online
            || self
                .last_snapshot
                .get(&entry.launch_request_id)
                .is_some_and(|row| presence_is_fresh(row, now))
    }

    pub(super) async fn handle_renew_error(
        &mut self,
        mut entry: ManagedLaunch,
        error: &ClientError,
        now: OffsetDateTime,
    ) -> Option<ManagedLaunch> {
        if error.is_lease_lost() {
            let handed_off = entry.adopted || self.lease_handed_off(&entry, now);
            tracing::warn!(
                launch_request_id = %entry.launch_request_id,
                %error,
                handed_off,
                "launcher lost the lease"
            );
            if !handed_off {
                self.stop_entry_provider(&entry).await;
                work_root::remove_launch_credential(&self.work_root, &entry.launch_request_id)
                    .await;
            }
            return None;
        }
        if error.is_not_claimable() {
            tracing::warn!(
                launch_request_id = %entry.launch_request_id,
                %error,
                "launch no longer accepts reports"
            );
            self.stop_entry_provider(&entry).await;
            work_root::remove_launch_credential(&self.work_root, &entry.launch_request_id).await;
            return None;
        }
        tracing::warn!(
            launch_request_id = %entry.launch_request_id,
            %error,
            "launcher report failed; retrying at next renew cadence"
        );
        entry.renew_at = now + entry.renew_cadence();
        Some(entry)
    }

    pub(super) async fn stop_entry_provider(&self, entry: &ManagedLaunch) {
        if entry.provider_ref.is_none() {
            return;
        }
        let Some(provider) = self.providers.get(&entry.profile) else {
            return;
        };
        let resource = entry.provider_resource();
        if let Err(error) = provider.stop(&resource).await {
            tracing::warn!(
                launch_request_id = %entry.launch_request_id,
                %error,
                "launcher provider stop failed"
            );
        }
    }

    pub(super) async fn persist_state(&self, launch_id: &str, state: &str, now: OffsetDateTime) {
        if let Err(error) =
            work_root::write_state_file(&self.work_root, launch_id, state, now).await
        {
            tracing::warn!(%launch_id, %error, "could not write launch state file");
        }
    }
}
