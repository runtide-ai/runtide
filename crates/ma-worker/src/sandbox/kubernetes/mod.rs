// SPDX-License-Identifier: Apache-2.0

//! Kubernetes Pod sandbox provider (ADR 0043).
//!
//! Built-in file tools and read-only mirror bookkeeping run on the host through the confined
//! [`LocalSandbox`]. `bash` commands execute inside one persistent Pod per claimed work item.
//! Pods carry the ADR 0040 claim labels, run hardened under a dedicated sandbox namespace with
//! a deny-all NetworkPolicy, mount only their own workdir and sealed read-only mirrors by
//! `subPath`, and are removed with bounded retry on completion, stop, lease loss, idle
//! reclamation, and shutdown. Startup reconciliation removes only this worker's stale Pods and
//! orphaned NetworkPolicies.

pub(in crate::sandbox) mod api;
pub(in crate::sandbox) mod exec_transport;
mod factory;
mod impl_sandbox;
mod mounts;
pub(in crate::sandbox) mod options;
mod render;
pub(in crate::sandbox) mod runtime;
mod session;
mod shell;
pub(in crate::sandbox) mod ws;

pub use factory::KubernetesPodSandboxFactory;
pub use options::{
    DEFAULT_KUBERNETES_API_URL, DEFAULT_KUBERNETES_CA_CERT_FILE, DEFAULT_KUBERNETES_TOKEN_FILE,
    KubernetesPodSandboxOptions, KubernetesWorkVolume,
};
pub(crate) use options::{
    validate_namespace as validate_kubernetes_namespace,
    validate_node_name as validate_kubernetes_node_name,
};
pub use runtime::{
    PodExecChunk, PodExecProcess, PodExecSpec, PodExitFuture, PodInspect, PodOutputStream,
    PodReadOnlyMount, PodRuntime, PodRuntimeError, PodSpec,
};

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use super::contract::{Sandbox, SandboxError};
use super::local::LocalSandbox;
use super::mounts::{copy_read_only_tree, prepare_private_dir, remove_directory_if_exists};
use super::session::{SessionContainerLabels, SessionLifecyclePolicy};
use api::KubernetesApiRuntime;
use mounts::{mirror_root, relative_sub_path, runtime_user_ids};
use render::{sandbox_environment, validate_kubernetes_labels};
use session::PodSessionManager;

const POD_WORKDIR: &str = "/workspace";

#[derive(Debug, Clone)]
struct ReadOnlyMirror {
    display: String,
    sub_path: String,
}

/// Kubernetes Pod sandbox: host-confined file tools plus one persistent Pod for bash.
#[derive(Debug)]
pub struct KubernetesPodSandbox {
    local: LocalSandbox,
    options: KubernetesPodSandboxOptions,
    shell: super::shell::PersistentShell,
    labels: SessionContainerLabels,
    session_id: String,
    manager: Arc<PodSessionManager>,
    runtime_user: (u32, u32),
    pod_identity: Mutex<Option<String>>,
    work_root: PathBuf,
    work_sub_path: String,
    mirror_root: PathBuf,
    lifecycle_lock: tokio::sync::Mutex<()>,
    pod_name: Mutex<Option<String>>,
    read_only_mounts: Mutex<Vec<ReadOnlyMirror>>,
}

impl KubernetesPodSandbox {
    /// Creates a sandbox rooted at `root` with a standalone Pod identity.
    pub async fn create(
        root: PathBuf,
        options: KubernetesPodSandboxOptions,
    ) -> Result<Self, SandboxError> {
        options.validate().map_err(SandboxError::Rejected)?;
        let lifecycle = SessionLifecyclePolicy::default();
        lifecycle.validate().map_err(SandboxError::Rejected)?;
        let runtime: Arc<dyn PodRuntime> = match options.runtime.clone() {
            Some(runtime) => runtime,
            None => Arc::new(KubernetesApiRuntime::new(&options)),
        };
        let manager = Arc::new(PodSessionManager::new(runtime, lifecycle));
        let labels = SessionContainerLabels::new(
            "standalone",
            format!("work-{}", uuid::Uuid::now_v7().simple()),
            1,
        )
        .map_err(|error| SandboxError::Rejected(error.to_string()))?;
        Self::create_with_manager(root, options, labels, "standalone", manager).await
    }

    async fn create_with_manager(
        root: PathBuf,
        options: KubernetesPodSandboxOptions,
        labels: SessionContainerLabels,
        session_id: &str,
        manager: Arc<PodSessionManager>,
    ) -> Result<Self, SandboxError> {
        options.validate().map_err(SandboxError::Rejected)?;
        let local = LocalSandbox::create(root, options.local.clone()).await?;
        let canonical_work_root = match options.work_root.canonicalize() {
            Ok(root) if root.is_dir() => root,
            _ => {
                let _ = <LocalSandbox as Sandbox>::cleanup(&local).await;
                return Err(SandboxError::Rejected(
                    "kubernetes work_root must be an existing directory".to_owned(),
                ));
            }
        };
        let runtime_user = match runtime_user_ids(local.workdir()) {
            Ok(user) => user,
            Err(error) => {
                let _ = <LocalSandbox as Sandbox>::cleanup(&local).await;
                return Err(error);
            }
        };
        let work_sub_path = match relative_sub_path(&canonical_work_root, local.workdir()) {
            Ok(path) => path,
            Err(error) => {
                let _ = <LocalSandbox as Sandbox>::cleanup(&local).await;
                return Err(error);
            }
        };
        let mirror_root = mirror_root(&canonical_work_root);
        if let Err(error) = prepare_private_dir(&mirror_root).await {
            let _ = <LocalSandbox as Sandbox>::cleanup(&local).await;
            return Err(error);
        }
        Ok(Self {
            shell: super::shell::PersistentShell::new(
                local.workdir().to_path_buf(),
                options.local.max_output_bytes,
            ),
            local,
            options,
            labels,
            session_id: session_id.to_owned(),
            manager,
            runtime_user,
            pod_identity: Mutex::new(None),
            work_root: canonical_work_root,
            work_sub_path,
            mirror_root,
            lifecycle_lock: tokio::sync::Mutex::new(()),
            pod_name: Mutex::new(None),
            read_only_mounts: Mutex::new(Vec::new()),
        })
    }

    fn pod_name(&self) -> Option<String> {
        self.pod_name.lock().ok().and_then(|slot| slot.clone())
    }

    fn set_pod_name(&self, name: Option<String>) {
        match self.pod_name.lock() {
            Ok(mut slot) => *slot = name,
            Err(_) => tracing::debug!("pod name registry unavailable"),
        }
    }

    fn clear_pod_if(&self, name: &str) {
        if let Ok(mut slot) = self.pod_name.lock()
            && slot.as_deref() == Some(name)
        {
            *slot = None;
        }
        if let Ok(mut identity) = self.pod_identity.lock() {
            identity.take();
        }
    }

    fn build_spec(&self, name: &str) -> Result<PodSpec, SandboxError> {
        let labels = self.labels.to_labels();
        validate_kubernetes_labels(&labels).map_err(SandboxError::Rejected)?;
        let mirrors = self
            .read_only_mounts
            .lock()
            .map_err(|_| {
                SandboxError::Rejected("read-only mount registry is unavailable".to_owned())
            })?
            .clone();
        let read_only_mounts = mirrors
            .into_iter()
            .map(|mirror| PodReadOnlyMount {
                sub_path: mirror.sub_path,
                mount_path: format!("{POD_WORKDIR}/{}", mirror.display),
            })
            .collect();
        Ok(PodSpec {
            name: name.to_owned(),
            image: self.options.image.clone(),
            labels,
            env: sandbox_environment(POD_WORKDIR),
            workdir: POD_WORKDIR.to_owned(),
            work_sub_path: self.work_sub_path.clone(),
            read_only_mounts,
            work_volume: self.options.work_volume.clone(),
            node_name: self.options.node_name.clone(),
            run_as_user: self.runtime_user.0,
            run_as_group: self.runtime_user.1,
            cpus: self.options.cpus,
            memory_mb: self.options.memory_mb,
            disk_mb: self.options.disk_mb,
        })
    }

    async fn ensure_pod(&self) -> Result<String, SandboxError> {
        let _lifecycle = self.lifecycle_lock.lock().await;
        let proposed_name = format!("ma-worker-{}", uuid::Uuid::now_v7().simple());
        let spec = self.build_spec(&proposed_name)?;
        let (name, identity) = self
            .manager
            .ensure_pod(&self.labels, &proposed_name, &self.session_id, &spec)
            .await?;
        self.set_pod_name(Some(name.clone()));
        if let Ok(mut slot) = self.pod_identity.lock() {
            *slot = Some(identity);
        }
        Ok(name)
    }

    async fn rollback_read_only_root(&self, raw: &str, mirror: &Path) {
        if let Err(error) = remove_directory_if_exists(mirror).await {
            tracing::warn!(%error, "failed to remove read-only mirror during rollback");
        }
        if let Err(error) = self.local.unregister_read_only_root(raw).await {
            tracing::warn!(%error, "failed to roll back local read-only root registration");
        }
    }

    async fn release_pod(&self) -> Result<(), SandboxError> {
        self.shell.close().await;
        let _lifecycle = self.lifecycle_lock.lock().await;
        let name = self.pod_name();
        let result = self
            .manager
            .remove_for_sandbox(&self.labels, name.as_deref())
            .await;
        if result.is_ok() {
            self.set_pod_name(None);
            if let Ok(mut identity) = self.pod_identity.lock() {
                identity.take();
            }
        }
        result
    }

    async fn register_pod_read_only_root(&self, raw: &str) -> Result<(), SandboxError> {
        let (source, display) = self.local.register_read_only_root_with_source(raw).await?;
        let mirror = self
            .mirror_root
            .join(format!("mount-{}", uuid::Uuid::now_v7().simple()));
        if let Err(error) = copy_read_only_tree(&source, &mirror).await {
            self.rollback_read_only_root(raw, &mirror).await;
            return Err(error);
        }
        let sub_path = match relative_sub_path(&self.work_root, &mirror) {
            Ok(sub_path) => sub_path,
            Err(error) => {
                self.rollback_read_only_root(raw, &mirror).await;
                return Err(error);
            }
        };
        {
            let _lifecycle = self.lifecycle_lock.lock().await;
            if let Some(name) = self.pod_name() {
                if let Err(error) = self
                    .manager
                    .remove_for_sandbox(&self.labels, Some(&name))
                    .await
                {
                    self.rollback_read_only_root(raw, &mirror).await;
                    return Err(error);
                }
                self.set_pod_name(None);
            }
        }
        self.shell.reset().await;
        if let Ok(mut mounts) = self.read_only_mounts.lock() {
            mounts.push(ReadOnlyMirror { display, sub_path });
            return Ok(());
        }
        self.rollback_read_only_root(raw, &mirror).await;
        Err(SandboxError::InvalidPath(
            "read-only mount registry is unavailable".to_owned(),
        ))
    }
}
