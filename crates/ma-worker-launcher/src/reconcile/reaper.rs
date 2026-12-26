// SPDX-License-Identifier: Apache-2.0

//! Bounded orphan reaper: compares provider-owned resources against the live
//! launch set from a bounded snapshot page and stops resources that are no
//! longer live.

use std::collections::BTreeSet;
use std::path::Path;

use time::OffsetDateTime;

use super::types::{ManagedLaunch, is_live_row};
use super::{ReconcileEngine, work_root};
use crate::client::ClientError;
use crate::provider::{
    LABEL_ENVIRONMENT_ID, LABEL_LAUNCH_REQUEST_ID, LABEL_WORKSPACE_ID, OwnedResource, Provider,
    ProviderResource,
};
use crate::work_root::{ProviderFile, read_provider_file};

impl ReconcileEngine {
    pub(super) async fn run_reaper(&mut self, _now: OffsetDateTime) -> Result<(), ClientError> {
        let fetched = self.fetch_snapshot_rows(self.snapshot_max_rows()).await?;
        if !fetched.complete {
            tracing::warn!(
                rows = fetched.rows.len(),
                "launcher snapshot incomplete; skipping reaper stops"
            );
            return Ok(());
        }
        let rows = fetched.rows;
        let live: BTreeSet<String> = rows
            .iter()
            .filter(|row| is_live_row(row))
            .map(|row| row.launch_request_id.clone())
            .collect();
        let known: BTreeSet<String> = rows
            .iter()
            .map(|row| row.launch_request_id.clone())
            .collect();
        self.record_snapshot(&rows);
        let managed: BTreeSet<String> = self.managed.keys().cloned().collect();
        let providers: Vec<_> = self.providers.values().cloned().collect();
        let mut attempts = 0_usize;
        for provider in providers {
            let owned = match provider.list_owned().await {
                Ok(owned) => owned,
                Err(error) => {
                    tracing::warn!(%error, "reaper could not list owned provider resources");
                    continue;
                }
            };
            for resource in owned {
                if attempts >= self.config.reaper_batch {
                    return Ok(());
                }
                if live.contains(&resource.launch_request_id)
                    || managed.contains(&resource.launch_request_id)
                {
                    continue;
                }
                attempts += 1;
                let reason = if known.contains(&resource.launch_request_id) {
                    "terminal"
                } else {
                    "orphan"
                };
                self.reap_resource(provider.as_ref(), &resource, reason)
                    .await;
            }
        }
        Ok(())
    }

    async fn reap_resource(
        &mut self,
        provider: &dyn Provider,
        resource: &OwnedResource,
        reason: &'static str,
    ) {
        let provider_resource = build_reaper_resource(&self.work_root, resource).await;
        match provider.stop(&provider_resource).await {
            Ok(()) => {
                self.metrics.record_reaped(reason);
                work_root::remove_launch_credential(&self.work_root, &resource.launch_request_id)
                    .await;
                work_root::remove_launch_dir(&self.work_root, &resource.launch_request_id).await;
                tracing::info!(
                    launch_request_id = %resource.launch_request_id,
                    provider_ref = %resource.provider_ref,
                    reason,
                    "reaper stopped provider resource"
                );
            }
            Err(error) => {
                self.metrics.record_reaped("error");
                tracing::warn!(
                    launch_request_id = %resource.launch_request_id,
                    provider_ref = %resource.provider_ref,
                    %error,
                    "reaper failed to stop provider resource"
                );
            }
        }
    }
}

async fn build_reaper_resource(work_root: &Path, owned: &OwnedResource) -> ProviderResource {
    let file = read_provider_file(work_root, &owned.launch_request_id)
        .await
        .ok()
        .flatten();
    let mut labels = file
        .as_ref()
        .map(|file| file.labels.clone())
        .unwrap_or_default();
    for (key, value) in &owned.labels {
        labels.entry(key.clone()).or_insert_with(|| value.clone());
    }
    labels.insert(
        LABEL_LAUNCH_REQUEST_ID.to_owned(),
        owned.launch_request_id.clone(),
    );
    let worker_id = owned
        .worker_id
        .clone()
        .or_else(|| file.as_ref().map(|file| file.worker_id.clone()));
    let workspace_id = labels.get(LABEL_WORKSPACE_ID).cloned();
    let environment_id = labels.get(LABEL_ENVIRONMENT_ID).cloned();
    ProviderResource {
        launch_request_id: owned.launch_request_id.clone(),
        provider_ref: owned.provider_ref.clone(),
        workspace_id,
        environment_id,
        worker_id,
        labels,
    }
}

/// Builds a reaper resource from a work-root provider metadata file.
pub(super) fn resource_from_provider_file(
    launch_request_id: &str,
    file: &ProviderFile,
    fallback: Option<&ManagedLaunch>,
) -> ProviderResource {
    let mut labels = file.labels.clone();
    labels.insert(
        LABEL_LAUNCH_REQUEST_ID.to_owned(),
        launch_request_id.to_owned(),
    );
    let workspace_id = labels
        .get(LABEL_WORKSPACE_ID)
        .cloned()
        .or_else(|| fallback.map(|entry| entry.workspace_id.clone()));
    let environment_id = labels
        .get(LABEL_ENVIRONMENT_ID)
        .cloned()
        .or_else(|| fallback.map(|entry| entry.environment_id.clone()));
    ProviderResource {
        launch_request_id: launch_request_id.to_owned(),
        provider_ref: file.provider_ref.clone(),
        workspace_id,
        environment_id,
        worker_id: Some(file.worker_id.clone()),
        labels,
    }
}
