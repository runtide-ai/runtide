// SPDX-License-Identifier: Apache-2.0

//! Pod session lifecycle manager: admission quotas, reuse, orphan reconciliation, idle
//! reclamation, and bounded cleanup for the Kubernetes Pod sandbox provider.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tracing::{debug, warn};

use super::super::contract::{ReapedSandbox, SandboxError};
use super::super::egress::EgressGatewayState;
use super::super::session::{
    ActiveWorkClaim, SessionContainerAdmission, SessionContainerLabels,
    SessionContainerRejectReason, SessionLifecyclePolicy, admit_session_container,
    plan_orphan_cleanup,
};
use super::runtime::{PodInspect, PodRuntime, PodRuntimeError, PodSpec};
use tokio::time::Instant;

const CREATE_CANCEL_GRACE: Duration = Duration::from_millis(50);
const REMOVE_RETRY_ATTEMPTS: usize = 3;
const REMOVE_RETRY_DELAY: Duration = Duration::from_millis(25);

mod maintenance;

#[derive(Debug, Clone)]
struct ManagedPod {
    name: String,
    labels: SessionContainerLabels,
    session_id: String,
    identity: String,
    last_used: Instant,
    active_execs: usize,
}

impl ManagedPod {
    fn new(name: String, labels: SessionContainerLabels, session_id: String) -> Self {
        Self {
            name,
            labels,
            session_id,
            identity: String::new(),
            last_used: Instant::now(),
            active_execs: 0,
        }
    }
}

fn pod_identity(info: &PodInspect) -> String {
    format!("{}:{}", info.uid, info.generation)
}

#[derive(Debug, Default)]
struct ManagerState {
    pods: BTreeMap<ClaimKey, ManagedPod>,
}

type ClaimKey = (String, String, u64);

fn key_for(labels: &SessionContainerLabels) -> ClaimKey {
    (
        labels.worker_id().to_owned(),
        labels.work_id().to_owned(),
        labels.claim_generation(),
    )
}

fn labels_equal(labels: &BTreeMap<String, String>, expected: &SessionContainerLabels) -> bool {
    SessionContainerLabels::from_labels(labels).ok().as_ref() == Some(expected)
}

fn reject_message(reason: SessionContainerRejectReason) -> String {
    match reason {
        SessionContainerRejectReason::RuntimeUnavailable => {
            "pod runtime unavailable; sandbox pod admission rejected".to_owned()
        }
        SessionContainerRejectReason::EgressProxyUnavailable => {
            "egress proxy unavailable; sandbox pod admission rejected".to_owned()
        }
        SessionContainerRejectReason::ContainerQuotaExceeded => {
            "per-worker sandbox pod quota exceeded; admission rejected".to_owned()
        }
    }
}

/// Coordinates persistent sandbox Pods owned by one worker process.
pub(super) struct PodSessionManager {
    runtime: Arc<dyn PodRuntime>,
    lifecycle: SessionLifecyclePolicy,
    state: Mutex<ManagerState>,
}

impl std::fmt::Debug for PodSessionManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PodSessionManager")
            .field("runtime", &self.runtime)
            .field("lifecycle", &self.lifecycle)
            .finish()
    }
}

impl PodSessionManager {
    pub(super) fn new(runtime: Arc<dyn PodRuntime>, lifecycle: SessionLifecyclePolicy) -> Self {
        Self {
            runtime,
            lifecycle,
            state: Mutex::new(ManagerState::default()),
        }
    }

    pub(super) fn runtime_arc(&self) -> Arc<dyn PodRuntime> {
        Arc::clone(&self.runtime)
    }

    pub(super) fn lifecycle(&self) -> &SessionLifecyclePolicy {
        &self.lifecycle
    }

    pub(super) fn cleanup_timeout(&self) -> Duration {
        self.lifecycle.cleanup_timeout
    }

    fn lock_state(&self) -> MutexGuard<'_, ManagerState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Ensures a live Pod exists for `labels`, adopting or creating as needed.
    ///
    /// Returns the Pod name and its captured `uid:generation` instance identity.
    pub(super) async fn ensure_pod(
        &self,
        labels: &SessionContainerLabels,
        proposed_name: &str,
        session_id: &str,
        spec: &PodSpec,
    ) -> Result<(String, String), SandboxError> {
        let key = key_for(labels);
        if let Some((name, expected)) = self.tracked_binding(&key) {
            match self.runtime.inspect(&name).await {
                Ok(Some(info))
                    if info.running
                        && labels_equal(&info.labels, labels)
                        && pod_identity(&info) == expected =>
                {
                    self.touch(&key);
                    return Ok((name, expected));
                }
                Ok(Some(_)) | Ok(None) => self.remove_stale_entry(&key).await,
                Err(error) => {
                    return Err(SandboxError::Rejected(format!(
                        "pod runtime inspect failed: {error}"
                    )));
                }
            }
        }
        let availability = self.runtime.probe().await;
        if !availability.is_available() {
            return Err(SandboxError::Rejected(
                "pod runtime unavailable; refusing to admit a sandbox pod".to_owned(),
            ));
        }
        {
            let mut state = self.lock_state();
            if let Some(entry) = state.pods.get(&key) {
                return Ok((entry.name.clone(), entry.identity.clone()));
            }
            let active = state.pods.len();
            match admit_session_container(
                availability,
                false,
                EgressGatewayState::Unavailable,
                active,
                &self.lifecycle,
            ) {
                SessionContainerAdmission::Admit => {
                    state.pods.insert(
                        key.clone(),
                        ManagedPod::new(
                            proposed_name.to_owned(),
                            labels.clone(),
                            session_id.to_owned(),
                        ),
                    );
                }
                SessionContainerAdmission::Reject(reason) => {
                    return Err(SandboxError::Rejected(reject_message(reason)));
                }
            }
        }
        if spec.name != proposed_name {
            self.rollback_reservation(&key, proposed_name);
            return Err(SandboxError::Rejected(
                "sandbox pod specification name mismatch".to_owned(),
            ));
        }
        let observed = match self.reconcile_for_admission(labels).await {
            Ok(observed) => observed,
            Err(error) => {
                self.rollback_reservation(&key, proposed_name);
                return Err(error);
            }
        };
        if let Some(adopted) = self
            .adopt_existing(labels, &key, &observed, session_id)
            .await?
        {
            return Ok(adopted);
        }
        let create_timeout = self.runtime.create_timeout();
        let created =
            tokio::time::timeout(create_timeout, self.runtime.create_and_start(spec)).await;
        match created {
            Ok(Ok(())) => match self.runtime.inspect(&spec.name).await {
                Ok(Some(info)) if info.running && labels_equal(&info.labels, labels) => {
                    let identity = pod_identity(&info);
                    if let Some(entry) = self.lock_state().pods.get_mut(&key) {
                        entry.identity = identity.clone();
                    }
                    self.touch(&key);
                    Ok((spec.name.clone(), identity))
                }
                Ok(_) => {
                    self.rollback_reservation(&key, proposed_name);
                    let _ = self.force_remove(&spec.name).await;
                    Err(SandboxError::Rejected(
                        "created sandbox pod could not be verified".to_owned(),
                    ))
                }
                Err(error) => {
                    self.rollback_reservation(&key, proposed_name);
                    let _ = self.force_remove(&spec.name).await;
                    Err(SandboxError::Rejected(format!(
                        "created sandbox pod inspect failed: {error}"
                    )))
                }
            },
            Ok(Err(error)) => {
                self.rollback_reservation(&key, proposed_name);
                let _ = self.force_remove(&spec.name).await;
                Err(SandboxError::Rejected(format!(
                    "sandbox pod create failed: {error}"
                )))
            }
            Err(_) => {
                self.rollback_reservation(&key, proposed_name);
                self.remove_after_timed_out_create(&spec.name).await;
                Err(SandboxError::Rejected(
                    "sandbox pod create timed out".to_owned(),
                ))
            }
        }
    }

    /// Removes a Pod whose create was cancelled by timeout, then verifies it is gone.
    ///
    /// The API server may still finish a create that raced the cancelled request, so removal is
    /// retried and confirmed with an inspect; bounded to two attempts.
    async fn remove_after_timed_out_create(&self, name: &str) {
        tokio::time::sleep(CREATE_CANCEL_GRACE).await;
        for _ in 0..2 {
            if let Err(error) = self.force_remove(name).await {
                debug!(pod = %name, error = %error, "failed to remove timed out sandbox pod");
            }
            match self.runtime.inspect(name).await {
                Ok(None) => return,
                Ok(Some(_)) => {}
                Err(error) => {
                    debug!(pod = %name, error = %error, "failed to verify removal of timed out sandbox pod");
                    return;
                }
            }
        }
        warn!(pod = %name, "sandbox pod may still exist after create timeout cleanup");
    }

    fn tracked_binding(&self, key: &ClaimKey) -> Option<(String, String)> {
        let state = self.lock_state();
        state
            .pods
            .get(key)
            .map(|entry| (entry.name.clone(), entry.identity.clone()))
    }

    async fn remove_stale_entry(&self, key: &ClaimKey) {
        let removed = { self.lock_state().pods.remove(key) };
        let Some(entry) = removed else {
            return;
        };
        if let Err(error) = self.force_remove(&entry.name).await {
            debug!(pod = %entry.name, error = %error, "failed to remove stale sandbox pod");
        }
    }

    async fn reconcile_for_admission(
        &self,
        labels: &SessionContainerLabels,
    ) -> Result<Vec<super::super::session::ObservedContainer>, SandboxError> {
        let observed = self.runtime.list_managed().await.map_err(|error| {
            SandboxError::Rejected(format!(
                "pod runtime list failed during session admission: {error}"
            ))
        })?;
        let active_claims: Vec<ActiveWorkClaim> = {
            let state = self.lock_state();
            state
                .pods
                .keys()
                .filter(|key| key.0 == labels.worker_id())
                .map(|key| ActiveWorkClaim {
                    work_id: key.1.clone(),
                    claim_generation: key.2,
                })
                .collect()
        };
        let plan = plan_orphan_cleanup(labels.worker_id(), &active_claims, &observed);
        for name in &plan.remove {
            if let Err(error) = self.remove_with_retry(name).await {
                debug!(pod = %name, error = %error, "failed to remove stale sandbox pod during admission");
            }
        }
        for name in &plan.foreign {
            warn!(pod = %name, "leaving foreign or unmanaged pod untouched during session admission");
        }
        Ok(observed)
    }

    async fn adopt_existing(
        &self,
        labels: &SessionContainerLabels,
        key: &ClaimKey,
        observed: &[super::super::session::ObservedContainer],
        session_id: &str,
    ) -> Result<Option<(String, String)>, SandboxError> {
        let mut matching: Vec<String> = observed
            .iter()
            .filter(|pod| {
                SessionContainerLabels::from_labels(&pod.labels)
                    .ok()
                    .as_ref()
                    == Some(labels)
            })
            .map(|pod| pod.name.clone())
            .collect();
        matching.sort();
        for name in matching {
            match self.runtime.inspect(&name).await {
                Ok(Some(info)) if info.running && labels_equal(&info.labels, labels) => {
                    let identity = pod_identity(&info);
                    if let Some(entry) = self.lock_state().pods.get_mut(key) {
                        entry.name = name.clone();
                        entry.session_id = session_id.to_owned();
                        entry.identity = identity.clone();
                        entry.last_used = Instant::now();
                    }
                    return Ok(Some((name, identity)));
                }
                Ok(Some(_)) => {
                    let _ = self.force_remove(&name).await;
                }
                Ok(None) => {}
                Err(error) => {
                    return Err(SandboxError::Rejected(format!(
                        "pod runtime inspect failed during adoption: {error}"
                    )));
                }
            }
        }
        Ok(None)
    }

    /// Removes the Pod owned by one sandbox (idempotent).
    pub(super) async fn remove_for_sandbox(
        &self,
        labels: &SessionContainerLabels,
        name: Option<&str>,
    ) -> Result<(), SandboxError> {
        let key = key_for(labels);
        let entry = { self.lock_state().pods.remove(&key) };
        let entry_name = entry.as_ref().map(|entry| entry.name.clone());
        let target = name.map(str::to_owned).or(entry_name);
        if let Some(target_name) = target
            && let Err(error) = self.force_remove(&target_name).await
        {
            if let Some(entry) = entry {
                self.lock_state().pods.entry(key).or_insert(entry);
            }
            return Err(SandboxError::Rejected(error.to_string()));
        }
        Ok(())
    }

    fn touch(&self, key: &ClaimKey) {
        if let Some(entry) = self.lock_state().pods.get_mut(key) {
            entry.last_used = Instant::now();
        }
    }

    fn rollback_reservation(&self, key: &ClaimKey, reserved_name: &str) {
        let mut state = self.lock_state();
        if state
            .pods
            .get(key)
            .is_some_and(|entry| entry.name == reserved_name)
        {
            state.pods.remove(key);
        }
    }

    async fn force_remove(&self, name: &str) -> Result<(), PodRuntimeError> {
        match tokio::time::timeout(
            self.lifecycle.cleanup_timeout,
            self.runtime.remove_force(name),
        )
        .await
        {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(PodRuntimeError::TimedOut(format!(
                "sandbox pod removal for {name} timed out"
            ))),
        }
    }

    /// Startup orphan reconciliation before claiming new work.
    pub(super) async fn reconcile_startup(&self, worker_id: &str) -> Result<(), SandboxError> {
        let availability = self.runtime.probe().await;
        if !availability.is_available() {
            return Err(SandboxError::Rejected(
                "pod runtime unavailable during startup reconciliation; failing closed".to_owned(),
            ));
        }
        let observed = self.runtime.list_managed().await.map_err(|error| {
            SandboxError::Rejected(format!(
                "pod runtime list failed during reconciliation: {error}"
            ))
        })?;
        let plan = plan_orphan_cleanup(worker_id, &[], &observed);
        let mut surviving_pods: Vec<String> = plan.foreign.clone();
        surviving_pods.extend(plan.keep.iter().cloned());
        for name in &plan.remove {
            if let Err(error) = self.remove_with_retry(name).await {
                warn!(pod = %name, error = %error, "failed to remove stale sandbox pod during reconciliation");
                surviving_pods.push(name.clone());
            }
        }
        for name in &plan.foreign {
            warn!(pod = %name, "leaving foreign or unmanaged pod untouched during reconciliation");
        }
        self.reconcile_network_policies(worker_id, &surviving_pods)
            .await
    }

    /// Force-removes every Pod still tracked by this worker.
    pub(super) async fn shutdown(&self) -> Result<(), SandboxError> {
        let names: Vec<String> = {
            let mut state = self.lock_state();
            let pods = std::mem::take(&mut state.pods);
            pods.into_values().map(|entry| entry.name).collect()
        };
        let mut error: Option<PodRuntimeError> = None;
        for name in names {
            if let Err(remove_error) = self.remove_with_retry(&name).await {
                error = Some(remove_error);
            }
        }
        match error {
            Some(error) => Err(SandboxError::Rejected(error.to_string())),
            None => Ok(()),
        }
    }

    async fn remove_with_retry(&self, name: &str) -> Result<(), PodRuntimeError> {
        let mut last_error = None;
        for attempt in 0..REMOVE_RETRY_ATTEMPTS {
            match self.force_remove(name).await {
                Ok(()) => return Ok(()),
                Err(error) => {
                    last_error = Some(error);
                    if attempt + 1 < REMOVE_RETRY_ATTEMPTS {
                        tokio::time::sleep(REMOVE_RETRY_DELAY).await;
                    }
                }
            }
        }
        let error = last_error.unwrap_or_else(|| {
            PodRuntimeError::Message(format!("failed to remove sandbox pod {name}"))
        });
        warn!(pod = %name, error = %error, "failed to remove sandbox pod after retries");
        Err(error)
    }
}
