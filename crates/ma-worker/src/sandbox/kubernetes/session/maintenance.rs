// SPDX-License-Identifier: Apache-2.0

//! Pod reaper reports and binding inspection helpers.

use super::*;
use tracing::warn;

impl PodSessionManager {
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
