// SPDX-License-Identifier: Apache-2.0

//! Idle reclamation, startup reconciliation, shutdown, and broken-container cleanup.

use std::sync::Arc;

use tracing::{debug, warn};

use super::super::super::contract::{ReapedSandbox, SandboxError};
use super::super::super::session::{
    ObservedContainer, SessionContainerLabels, plan_orphan_cleanup,
};
use super::super::super::shell::ShellUseGuard;
use super::super::provision::{ProvisionCleanup, cleanup_provision};
use super::{
    CREATE_CANCEL_GRACE, ClaimKey, Instant, RuntimeError, SessionContainerManager, key_for,
    labels_equal,
};

impl SessionContainerManager {
    /// Removes a container whose create was cancelled by timeout, then verifies it is gone.
    ///
    /// The daemon may still finish a create that raced the cancelled request, so removal is
    /// retried and confirmed with an inspect; bounded to two attempts.
    pub(super) async fn remove_after_timed_out_create(&self, name: &str) {
        tokio::time::sleep(CREATE_CANCEL_GRACE).await;
        for _ in 0..2 {
            if let Err(error) = self.force_remove(name).await {
                debug!(container = %name, error = %error, "failed to remove timed out session container");
            }
            match self.runtime.inspect(name).await {
                Ok(None) => return,
                Ok(Some(_)) => {}
                Err(error) => {
                    debug!(container = %name, error = %error, "failed to verify removal of timed out session container");
                    return;
                }
            }
        }
        warn!(container = %name, "session container may still exist after create timeout cleanup");
    }

    pub(super) async fn remove_stale_entry(&self, key: &ClaimKey) {
        let removed = {
            let mut state = self.lock_state();
            state.containers.remove(key)
        };
        let Some(entry) = removed else {
            return;
        };
        if let Err(error) = self.force_remove(&entry.name).await {
            debug!(container = %entry.name, error = %error, "failed to remove stale session container");
        }
        if let Some(cleanup) = entry.cleanup {
            cleanup_provision(
                self.runtime.as_ref(),
                cleanup,
                self.lifecycle.cleanup_timeout,
            )
            .await;
        }
    }

    pub(super) async fn force_remove(&self, name: &str) -> Result<(), RuntimeError> {
        match tokio::time::timeout(
            self.lifecycle.cleanup_timeout,
            self.runtime.remove_force(name),
        )
        .await
        {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(RuntimeError::TimedOut(format!(
                "container removal for {name} timed out"
            ))),
        }
    }
    /// Marks one in-flight bash execution and refreshes the container's last-used time.
    pub(crate) fn begin_exec(self: Arc<Self>, labels: &SessionContainerLabels) -> ShellUseGuard {
        let key = key_for(labels);
        let name = {
            let mut state = self.lock_state();
            let Some(entry) = state.containers.get_mut(&key) else {
                return ShellUseGuard::inert();
            };
            entry.active_execs = entry.active_execs.saturating_add(1);
            entry.last_used = Instant::now();
            entry.name.clone()
        };
        ShellUseGuard::new(move || self.end_exec(&key, &name))
    }

    fn end_exec(&self, key: &ClaimKey, name: &str) {
        let mut state = self.lock_state();
        if let Some(entry) = state.containers.get_mut(key)
            && entry.name == name
        {
            entry.active_execs = entry.active_execs.saturating_sub(1);
            entry.last_used = Instant::now();
        }
    }
    /// Removes the container only when inspect proves it is gone, stopped, or no longer ours.
    ///
    /// A transient exec transport failure against a healthy running container keeps the
    /// container and its tracking entry so the next bash call retries exec against it.
    pub(crate) async fn mark_broken_if_unhealthy(&self, name: &str) -> bool {
        let labels = {
            let state = self.lock_state();
            state
                .containers
                .values()
                .find(|entry| entry.name == name)
                .map(|entry| entry.labels.clone())
        };
        let Some(labels) = labels else {
            return false;
        };
        match self.runtime.inspect(name).await {
            Ok(Some(info)) if info.running && labels_equal(&info.labels, &labels) => false,
            Ok(Some(_)) | Ok(None) => {
                self.mark_broken(name).await;
                true
            }
            Err(error) => {
                debug!(
                    container = %name,
                    error = %error,
                    "container inspect after exec start failure failed; keeping container"
                );
                false
            }
        }
    }

    /// Drops tracking and removes a container that failed mid-exec so the next call recreates it.
    pub(crate) async fn mark_broken(&self, name: &str) {
        let removed = {
            let mut state = self.lock_state();
            let key = state
                .containers
                .iter()
                .find(|(_, entry)| entry.name == name)
                .map(|(key, _)| key.clone());
            key.and_then(|key| state.containers.remove(&key))
        };
        if let Some(entry) = removed {
            if let Err(error) = self.force_remove(name).await {
                debug!(container = name, error = %error, "failed to remove broken session container");
            }
            if let Some(cleanup) = entry.cleanup {
                cleanup_provision(
                    self.runtime.as_ref(),
                    cleanup,
                    self.lifecycle.cleanup_timeout,
                )
                .await;
            }
        }
    }

    /// Reclaims containers that have been idle longer than the configured timeout.
    pub(crate) async fn reap_idle(&self, now: Instant) -> Result<Vec<ReapedSandbox>, SandboxError> {
        let timeout = self.lifecycle.idle_timeout;
        let due: Vec<(ClaimKey, String)> = {
            let state = self.lock_state();
            state
                .containers
                .iter()
                .filter(|(_, entry)| {
                    entry.active_execs == 0
                        && now.saturating_duration_since(entry.last_used) >= timeout
                })
                .map(|(key, entry)| (key.clone(), entry.name.clone()))
                .collect()
        };
        let mut reports = Vec::new();
        for (key, name) in due {
            let entry = {
                let mut state = self.lock_state();
                let still_idle = state.containers.get(&key).is_some_and(|entry| {
                    entry.name == name
                        && entry.active_execs == 0
                        && now.saturating_duration_since(entry.last_used) >= timeout
                });
                if still_idle {
                    state.containers.remove(&key)
                } else {
                    None
                }
            };
            let Some(mut entry) = entry else {
                continue;
            };
            match self.force_remove(&name).await {
                Ok(()) => {
                    debug!(container = %name, "reclaimed idle session container");
                    reports.push(ReapedSandbox {
                        work_id: entry.labels.work_id().to_owned(),
                        claim_generation: entry.labels.claim_generation(),
                        session_id: entry.session_id.clone(),
                        instance_identity: entry.identity.clone(),
                    });
                    if let Some(cleanup) = entry.cleanup.take() {
                        cleanup_provision(
                            self.runtime.as_ref(),
                            cleanup,
                            self.lifecycle.cleanup_timeout,
                        )
                        .await;
                    }
                }
                Err(error) => {
                    warn!(
                        container = %name,
                        work_id = entry.labels.work_id(),
                        error = %error,
                        "failed to reclaim idle session container; will retry"
                    );
                    entry.last_used = Instant::now();
                    let mut state = self.lock_state();
                    state.containers.entry(key).or_insert(entry);
                }
            }
        }
        Ok(reports)
    }

    /// Startup orphan reconciliation before claiming new work.
    pub(crate) async fn reconcile_startup(&self, worker_id: &str) -> Result<(), SandboxError> {
        let availability = self.runtime.probe().await;
        if !availability.is_available() {
            return Err(SandboxError::Rejected(format!(
                "container runtime unavailable during orphan reconciliation for worker {worker_id}"
            )));
        }
        let observed = self.runtime.list_managed().await.map_err(|error| {
            SandboxError::Rejected(format!(
                "container runtime list failed during orphan reconciliation: {error}"
            ))
        })?;
        let plan = plan_orphan_cleanup(worker_id, &[], &observed);
        for name in &plan.remove {
            self.remove_with_retry(name).await;
        }
        for name in &plan.foreign {
            warn!(container = %name, "leaving foreign or unmanaged container untouched during reconciliation");
        }
        self.reconcile_networks(worker_id).await
    }

    async fn reconcile_networks(&self, worker_id: &str) -> Result<(), SandboxError> {
        let networks = self
            .runtime
            .list_managed_networks()
            .await
            .map_err(|error| {
                SandboxError::Rejected(format!(
                    "container network list failed during orphan reconciliation: {error}"
                ))
            })?;
        let observed: Vec<ObservedContainer> = networks
            .into_iter()
            .map(|network| ObservedContainer {
                name: network.name,
                labels: network.labels,
            })
            .collect();
        let plan = plan_orphan_cleanup(worker_id, &[], &observed);
        for name in &plan.remove {
            if let Err(error) = self.runtime.remove_network(name).await {
                warn!(network = %name, error = %error, "failed to remove stale session egress network");
            }
        }
        for name in &plan.foreign {
            warn!(network = %name, "leaving foreign or unmanaged network untouched during reconciliation");
        }
        Ok(())
    }

    /// Force-removes every container still tracked by this worker.
    pub(crate) async fn shutdown(&self) -> Result<(), SandboxError> {
        let entries: Vec<(String, Option<ProvisionCleanup>)> = {
            let mut state = self.lock_state();
            let entries = state
                .containers
                .values()
                .map(|entry| (entry.name.clone(), entry.cleanup.clone()))
                .collect();
            state.containers.clear();
            entries
        };
        if entries.is_empty() {
            return Ok(());
        }
        let timeout = self.lifecycle.cleanup_timeout;
        let runtime = Arc::clone(&self.runtime);
        let futures = entries.iter().map(|(name, _)| {
            let runtime = Arc::clone(&runtime);
            let name = name.clone();
            async move {
                let outcome = tokio::time::timeout(timeout, runtime.remove_force(&name)).await;
                (name, outcome)
            }
        });
        let results = futures_util::future::join_all(futures).await;
        let mut failure: Option<String> = None;
        for (name, outcome) in results {
            match outcome {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    warn!(container = %name, error = %error, "session container shutdown removal failed");
                    if failure.is_none() {
                        failure = Some(error.to_string());
                    }
                }
                Err(_) => {
                    warn!(container = %name, "session container shutdown removal timed out");
                    if failure.is_none() {
                        failure = Some(format!("removal of {name} timed out"));
                    }
                }
            }
        }
        for (_, cleanup) in entries {
            if let Some(cleanup) = cleanup {
                cleanup_provision(
                    self.runtime.as_ref(),
                    cleanup,
                    self.lifecycle.cleanup_timeout,
                )
                .await;
            }
        }
        match failure {
            Some(message) => Err(SandboxError::Rejected(format!(
                "session container shutdown failed: {message}"
            ))),
            None => Ok(()),
        }
    }

    pub(super) async fn remove_with_retry(&self, name: &str) {
        let mut last_error: Option<RuntimeError> = None;
        for _ in 0..2 {
            match self.force_remove(name).await {
                Ok(()) => return,
                Err(error) => last_error = Some(error),
            }
        }
        if let Some(error) = last_error {
            warn!(container = %name, error = %error, "failed to remove stale session container");
        }
    }

    /// Inspects one tracked container for worker binding verification.
    pub(crate) async fn inspect_binding(
        &self,
        name: &str,
    ) -> Result<Option<super::super::backend::ContainerInspect>, SandboxError> {
        self.runtime
            .inspect(name)
            .await
            .map_err(|error| SandboxError::Rejected(format!("container inspect failed: {error}")))
    }
}
