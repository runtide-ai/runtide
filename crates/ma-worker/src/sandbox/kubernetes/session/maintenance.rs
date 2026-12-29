// SPDX-License-Identifier: Apache-2.0

//! Pod reaper reports and binding inspection helpers.

use super::super::super::shell::ShellUseGuard;
use super::*;
use tracing::{debug, warn};

impl PodSessionManager {
    /// Removes the Pod only when inspect proves it is gone, stopped, or no longer ours.
    ///
    /// A transient exec transport failure against a healthy running Pod keeps the Pod and its
    /// tracking entry so the next bash call retries exec against it.
    pub(in crate::sandbox::kubernetes) async fn mark_broken_if_unhealthy(
        &self,
        name: &str,
    ) -> bool {
        let labels = {
            let state = self.lock_state();
            state
                .pods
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
                    pod = %name,
                    error = %error,
                    "pod inspect after exec start failure failed; keeping pod"
                );
                false
            }
        }
    }

    /// Removes orphaned NetworkPolicies owned by this worker during startup reconciliation.
    ///
    /// Policies still named by a surviving Pod (foreign, malformed, or failed removal) are kept
    /// so a live Pod never outlives its deny-all policy.
    pub(super) async fn reconcile_network_policies(
        &self,
        worker_id: &str,
        surviving_pods: &[String],
    ) -> Result<(), SandboxError> {
        let observed = self
            .runtime
            .list_managed_network_policies()
            .await
            .map_err(|error| {
                SandboxError::Rejected(format!(
                    "pod runtime network policy list failed during reconciliation: {error}"
                ))
            })?;
        let orphan_candidates: Vec<_> = observed
            .into_iter()
            .filter(|policy| !surviving_pods.contains(&policy.name))
            .collect();
        let plan = plan_orphan_cleanup(worker_id, &[], &orphan_candidates);
        for name in &plan.remove {
            if let Err(error) = self.runtime.remove_network_policy(name).await {
                warn!(
                    network_policy = %name,
                    error = %error,
                    "failed to remove stale sandbox NetworkPolicy during reconciliation"
                );
            }
        }
        for name in &plan.foreign {
            warn!(
                network_policy = %name,
                "leaving foreign or unmanaged NetworkPolicy untouched during reconciliation"
            );
        }
        Ok(())
    }

    /// Drops tracking and removes a Pod that failed mid-exec so the next call recreates it.
    pub(in crate::sandbox::kubernetes) async fn mark_broken(&self, name: &str) {
        let removed = {
            let mut state = self.lock_state();
            let key = state
                .pods
                .iter()
                .find(|(_, entry)| entry.name == name)
                .map(|(key, _)| key.clone());
            key.and_then(|key| state.pods.remove(&key))
        };
        if let Some(entry) = removed
            && let Err(error) = self.force_remove(&entry.name).await
        {
            debug!(pod = %entry.name, error = %error, "failed to remove broken sandbox pod");
        }
    }
    /// Marks one in-flight bash execution and refreshes the Pod's last-used time.
    pub(crate) fn begin_exec(self: Arc<Self>, labels: &SessionContainerLabels) -> ShellUseGuard {
        let key = key_for(labels);
        let name = {
            let mut state = self.lock_state();
            let Some(entry) = state.pods.get_mut(&key) else {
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
        if let Some(entry) = state.pods.get_mut(key)
            && entry.name == name
        {
            entry.active_execs = entry.active_execs.saturating_sub(1);
            entry.last_used = Instant::now();
        }
    }
    /// Inspects one Pod for worker binding verification.
    pub(crate) async fn inspect_binding(
        &self,
        name: &str,
    ) -> Result<Option<PodInspect>, SandboxError> {
        self.runtime
            .inspect(name)
            .await
            .map_err(|error| SandboxError::Rejected(format!("pod inspect failed: {error}")))
    }

    /// Reclaims Pods that have been idle longer than the configured timeout.
    pub(crate) async fn reap_idle(&self, now: Instant) -> Result<Vec<ReapedSandbox>, SandboxError> {
        let timeout = self.lifecycle.idle_timeout;
        let due: Vec<ClaimKey> = {
            let state = self.lock_state();
            state
                .pods
                .iter()
                .filter(|(_, entry)| {
                    entry.active_execs == 0
                        && now.saturating_duration_since(entry.last_used) >= timeout
                })
                .map(|(key, _)| key.clone())
                .collect()
        };
        let mut reports = Vec::new();
        for key in due {
            let removed = { self.lock_state().pods.remove(&key) };
            let Some(entry) = removed else {
                continue;
            };
            match self.force_remove(&entry.name).await {
                Ok(()) => reports.push(ReapedSandbox {
                    work_id: key.1,
                    claim_generation: key.2,
                    session_id: entry.session_id,
                    instance_identity: entry.identity,
                }),
                Err(error) => {
                    warn!(pod = %entry.name, error = %error, "failed to reap idle sandbox pod; will retry");
                    self.lock_state().pods.entry(key).or_insert(entry);
                }
            }
        }
        Ok(reports)
    }
}
