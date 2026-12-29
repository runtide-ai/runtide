// SPDX-License-Identifier: Apache-2.0

//! Session container lifecycle manager: admission quotas, reuse, orphan reconciliation,
//! idle reclamation, and bounded cleanup across concurrent attachments.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tracing::warn;

use super::super::contract::SandboxError;
use super::super::egress::EgressGatewayState;
use super::super::session::{
    ActiveWorkClaim, SessionContainerAdmission, SessionContainerLabels, SessionLifecyclePolicy,
    admit_session_container, plan_orphan_cleanup,
};
use super::backend::{ContainerRuntime, ContainerSpec, RuntimeError};
use super::guard::{ClaimKey, key_for, labels_equal, reject_message};
use super::provision::{
    ContainerProvision, ContainerProvisioner, ProvisionCleanup, cleanup_provision,
};
use tokio::time::Instant;

mod maintenance;

/// Upper bound for creating and starting one session container after its image is present.
const SESSION_CREATE_TIMEOUT: Duration = Duration::from_secs(120);
/// Brief grace period before confirming cleanup of a create that raced a timeout cancel.
const CREATE_CANCEL_GRACE: Duration = Duration::from_millis(50);

#[derive(Debug, Clone)]
struct ManagedContainer {
    name: String,
    labels: SessionContainerLabels,
    session_id: String,
    identity: String,
    last_used: Instant,
    active_execs: usize,
    cleanup: Option<ProvisionCleanup>,
}

impl ManagedContainer {
    fn new(
        name: String,
        labels: SessionContainerLabels,
        session_id: String,
        identity: String,
    ) -> Self {
        Self {
            name,
            labels,
            session_id,
            identity,
            last_used: Instant::now(),
            active_execs: 0,
            cleanup: None,
        }
    }
}

#[derive(Debug, Default)]
struct ManagerState {
    containers: BTreeMap<ClaimKey, ManagedContainer>,
}

/// Coordinates persistent session containers owned by one worker process.
pub(super) struct SessionContainerManager {
    runtime: Arc<dyn ContainerRuntime>,
    lifecycle: SessionLifecyclePolicy,
    egress_required: bool,
    state: Mutex<ManagerState>,
}

impl std::fmt::Debug for SessionContainerManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionContainerManager")
            .field("runtime", &self.runtime)
            .field("lifecycle", &self.lifecycle)
            .field("egress_required", &self.egress_required)
            .finish()
    }
}

impl SessionContainerManager {
    pub(super) fn new(
        runtime: Arc<dyn ContainerRuntime>,
        lifecycle: SessionLifecyclePolicy,
        egress_required: bool,
    ) -> Self {
        Self {
            runtime,
            lifecycle,
            egress_required,
            state: Mutex::new(ManagerState::default()),
        }
    }

    pub(super) fn runtime_arc(&self) -> Arc<dyn ContainerRuntime> {
        Arc::clone(&self.runtime)
    }

    pub(super) fn cleanup_timeout(&self) -> Duration {
        self.lifecycle.cleanup_timeout
    }

    pub(super) fn lifecycle(&self) -> &SessionLifecyclePolicy {
        &self.lifecycle
    }

    fn lock_state(&self) -> MutexGuard<'_, ManagerState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Ensures a live container exists for `labels`, adopting or creating as needed.
    ///
    /// Returns the container name and its captured provider instance identity.
    pub(super) async fn ensure_container(
        &self,
        labels: &SessionContainerLabels,
        proposed_name: &str,
        session_id: &str,
        spec: Option<ContainerSpec>,
        provisioner: Option<&dyn ContainerProvisioner>,
    ) -> Result<(String, String), SandboxError> {
        let key = key_for(labels);
        if let Some(binding) = self.reuse_tracked_container(&key, labels).await? {
            return Ok(binding);
        }
        let availability = self.runtime.probe().await;
        if !availability.is_available() {
            return Err(SandboxError::Rejected(
                "container runtime unavailable; refusing to admit a session container".to_owned(),
            ));
        }
        if let Some(binding) = self.reserve_session_slot(
            &key,
            labels,
            proposed_name,
            session_id,
            availability,
            provisioner,
        )? {
            return Ok(binding);
        }
        if let Some(adopted) = self
            .reconcile_and_adopt_container(&key, labels, proposed_name, session_id)
            .await?
        {
            return Ok(adopted);
        }
        self.provision_and_start_container(&key, labels, proposed_name, spec, provisioner)
            .await
    }

    async fn reuse_tracked_container(
        &self,
        key: &ClaimKey,
        labels: &SessionContainerLabels,
    ) -> Result<Option<(String, String)>, SandboxError> {
        let existing = {
            let state = self.lock_state();
            state.containers.get(key).map(|entry| {
                let proxy_alive = entry
                    .cleanup
                    .as_ref()
                    .and_then(|cleanup| cleanup.proxy.as_ref())
                    .map(|proxy| proxy.is_running());
                (entry.name.clone(), entry.identity.clone(), proxy_alive)
            })
        };
        let Some((name, expected, proxy_alive)) = existing else {
            return Ok(None);
        };
        if expected.is_empty() {
            return Ok(None);
        }
        if self.egress_required && proxy_alive != Some(true) {
            self.remove_stale_entry(key).await;
            return Ok(None);
        }
        match self.runtime.inspect(&name).await {
            Ok(Some(info))
                if info.running && labels_equal(&info.labels, labels) && info.id == expected =>
            {
                self.touch(key);
                Ok(Some((name, expected)))
            }
            Ok(Some(_)) | Ok(None) => {
                self.remove_stale_entry(key).await;
                Ok(None)
            }
            Err(error) => Err(SandboxError::Rejected(format!(
                "container runtime inspect failed: {error}"
            ))),
        }
    }

    fn reserve_session_slot(
        &self,
        key: &ClaimKey,
        labels: &SessionContainerLabels,
        proposed_name: &str,
        session_id: &str,
        availability: super::super::runtime::ContainerRuntimeAvailability,
        provisioner: Option<&dyn ContainerProvisioner>,
    ) -> Result<Option<(String, String)>, SandboxError> {
        let gateway = if self.egress_required && provisioner.is_some() {
            EgressGatewayState::Available
        } else {
            EgressGatewayState::Unavailable
        };
        let mut state = self.lock_state();
        if let Some(entry) = state.containers.get(key) {
            return Ok(Some((entry.name.clone(), entry.identity.clone())));
        }
        let active = state.containers.len();
        match admit_session_container(
            availability,
            self.egress_required,
            gateway,
            active,
            &self.lifecycle,
        ) {
            SessionContainerAdmission::Admit => {
                state.containers.insert(
                    key.clone(),
                    ManagedContainer::new(
                        proposed_name.to_owned(),
                        labels.clone(),
                        session_id.to_owned(),
                        String::new(),
                    ),
                );
                Ok(None)
            }
            SessionContainerAdmission::Reject(reason) => {
                Err(SandboxError::Rejected(reject_message(reason)))
            }
        }
    }

    async fn reconcile_and_adopt_container(
        &self,
        key: &ClaimKey,
        labels: &SessionContainerLabels,
        proposed_name: &str,
        session_id: &str,
    ) -> Result<Option<(String, String)>, SandboxError> {
        let observed = match self.runtime.list_managed().await {
            Ok(observed) => observed,
            Err(error) => {
                self.rollback_reservation(key, proposed_name);
                return Err(SandboxError::Rejected(format!(
                    "container runtime list failed during session admission: {error}"
                )));
            }
        };
        let active_claims: Vec<ActiveWorkClaim> = {
            let state = self.lock_state();
            state
                .containers
                .keys()
                .filter(|container_key| container_key.0 == labels.worker_id())
                .map(|container_key| ActiveWorkClaim {
                    work_id: container_key.1.clone(),
                    claim_generation: container_key.2,
                })
                .collect()
        };
        let plan = plan_orphan_cleanup(labels.worker_id(), &active_claims, &observed);
        for name in &plan.remove {
            self.remove_with_retry(name).await;
        }
        for name in &plan.foreign {
            warn!(container = %name, "leaving foreign or unmanaged container untouched during session admission");
        }
        let mut matching: Vec<String> = observed
            .iter()
            .filter(|container| {
                SessionContainerLabels::from_labels(&container.labels)
                    .ok()
                    .as_ref()
                    == Some(labels)
            })
            .map(|container| container.name.clone())
            .collect();
        matching.sort();
        for name in matching {
            if self.egress_required {
                let _ = self.force_remove(&name).await;
                continue;
            }
            match self.runtime.inspect(&name).await {
                Ok(Some(info)) if info.running && labels_equal(&info.labels, labels) => {
                    let identity = info.id;
                    let mut state = self.lock_state();
                    if let Some(entry) = state.containers.get_mut(key) {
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
                    self.rollback_reservation(key, proposed_name);
                    return Err(SandboxError::Rejected(format!(
                        "container runtime inspect failed during adoption: {error}"
                    )));
                }
            }
        }
        Ok(None)
    }

    async fn provision_and_start_container(
        &self,
        key: &ClaimKey,
        labels: &SessionContainerLabels,
        proposed_name: &str,
        spec: Option<ContainerSpec>,
        provisioner: Option<&dyn ContainerProvisioner>,
    ) -> Result<(String, String), SandboxError> {
        let provision = match (spec, provisioner) {
            (Some(spec), None) => ContainerProvision::plain(spec),
            (None, Some(provisioner)) => {
                match provisioner
                    .provision(proposed_name, labels, self.runtime.as_ref())
                    .await
                {
                    Ok(provision) => provision,
                    Err(error) => {
                        self.rollback_reservation(key, proposed_name);
                        return Err(error);
                    }
                }
            }
            _ => {
                self.rollback_reservation(key, proposed_name);
                return Err(SandboxError::Rejected(
                    "invalid session container provisioning source".to_owned(),
                ));
            }
        };
        let (spec, cleanup) = (provision.spec, provision.cleanup);
        let cleanup_timeout = self.lifecycle.cleanup_timeout;
        if spec.name != proposed_name {
            self.rollback_reservation(key, proposed_name);
            cleanup_provision(self.runtime.as_ref(), cleanup, cleanup_timeout).await;
            return Err(SandboxError::Rejected(
                "provisioned container name mismatch".to_owned(),
            ));
        }
        if let Err(error) = self.runtime.ensure_image(&spec.image).await {
            self.rollback_reservation(key, proposed_name);
            cleanup_provision(self.runtime.as_ref(), cleanup, cleanup_timeout).await;
            return Err(SandboxError::Rejected(format!(
                "session container image unavailable: {error}"
            )));
        }
        let created =
            tokio::time::timeout(SESSION_CREATE_TIMEOUT, self.runtime.create_and_start(&spec))
                .await;
        match created {
            Ok(Ok(())) => match self.runtime.inspect(&spec.name).await {
                Ok(Some(info)) if info.running && labels_equal(&info.labels, labels) => {
                    let identity = info.id;
                    if identity.is_empty() {
                        self.rollback_reservation(key, proposed_name);
                        let _ = self.force_remove(&spec.name).await;
                        cleanup_provision(self.runtime.as_ref(), cleanup, cleanup_timeout).await;
                        return Err(SandboxError::Rejected(
                            "session container identity unavailable after create".to_owned(),
                        ));
                    }
                    {
                        let mut state = self.lock_state();
                        if let Some(entry) = state.containers.get_mut(key) {
                            entry.cleanup = Some(cleanup);
                            entry.identity = identity.clone();
                        }
                    }
                    self.touch(key);
                    Ok((spec.name, identity))
                }
                Ok(_) => {
                    self.rollback_reservation(key, proposed_name);
                    let _ = self.force_remove(&spec.name).await;
                    cleanup_provision(self.runtime.as_ref(), cleanup, cleanup_timeout).await;
                    Err(SandboxError::Rejected(
                        "created session container could not be verified".to_owned(),
                    ))
                }
                Err(error) => {
                    self.rollback_reservation(key, proposed_name);
                    let _ = self.force_remove(&spec.name).await;
                    cleanup_provision(self.runtime.as_ref(), cleanup, cleanup_timeout).await;
                    Err(SandboxError::Rejected(format!(
                        "created session container inspect failed: {error}"
                    )))
                }
            },
            Ok(Err(error)) => {
                self.rollback_reservation(key, proposed_name);
                let _ = self.force_remove(&spec.name).await;
                cleanup_provision(self.runtime.as_ref(), cleanup, cleanup_timeout).await;
                Err(SandboxError::Rejected(format!(
                    "session container create failed: {error}"
                )))
            }
            Err(_) => {
                self.rollback_reservation(key, proposed_name);
                self.remove_after_timed_out_create(&spec.name).await;
                cleanup_provision(self.runtime.as_ref(), cleanup, cleanup_timeout).await;
                Err(SandboxError::Rejected(
                    "session container create timed out".to_owned(),
                ))
            }
        }
    }

    /// Removes the container owned by one sandbox (idempotent).
    pub(super) async fn remove_for_sandbox(
        &self,
        labels: &SessionContainerLabels,
        name: Option<&str>,
    ) -> Result<(), SandboxError> {
        let key = key_for(labels);
        let entry = {
            let mut state = self.lock_state();
            state.containers.remove(&key)
        };
        let entry_name = entry.as_ref().map(|entry| entry.name.clone());
        let cleanup = entry.as_ref().and_then(|entry| entry.cleanup.clone());
        let target = name.map(str::to_owned).or(entry_name);
        if let Some(target_name) = target
            && let Err(error) = self.force_remove(&target_name).await
        {
            if let Some(entry) = entry {
                let mut state = self.lock_state();
                state.containers.entry(key).or_insert(entry);
            }
            return Err(SandboxError::Rejected(error.to_string()));
        }
        if let Some(cleanup) = cleanup {
            cleanup_provision(
                self.runtime.as_ref(),
                cleanup,
                self.lifecycle.cleanup_timeout,
            )
            .await;
        }
        Ok(())
    }

    fn touch(&self, key: &ClaimKey) {
        let mut state = self.lock_state();
        if let Some(entry) = state.containers.get_mut(key) {
            entry.last_used = Instant::now();
        }
    }

    fn rollback_reservation(&self, key: &ClaimKey, reserved_name: &str) {
        let mut state = self.lock_state();
        if state
            .containers
            .get(key)
            .is_some_and(|entry| entry.name == reserved_name)
        {
            state.containers.remove(key);
        }
    }
}
