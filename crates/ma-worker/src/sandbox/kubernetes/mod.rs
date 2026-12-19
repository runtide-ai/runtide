// SPDX-License-Identifier: Apache-2.0

//! Kubernetes Pod sandbox provider (ADR 0043).
//!
//! Built-in file tools and read-only mirror bookkeeping run on the host through the confined
//! [`LocalSandbox`]. `bash` commands execute inside one persistent Pod per claimed work item.
//! Pods carry the ADR 0040 claim labels, run hardened under a dedicated sandbox namespace with
//! a deny-all NetworkPolicy, mount only their own workdir and sealed read-only mirrors by
//! `subPath`, and are removed with bounded retry on completion, stop, lease loss, idle
//! reclamation, and shutdown. Startup reconciliation removes only this worker's stale Pods.

pub(in crate::sandbox) mod api;
mod exec;
pub(in crate::sandbox) mod exec_transport;
mod factory;
mod impl_sandbox;
mod mounts;
pub(in crate::sandbox) mod options;
mod render;
pub(in crate::sandbox) mod runtime;
mod session;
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
use std::time::Duration;

use tokio::sync::watch;

use super::contract::{Sandbox, SandboxError, ToolExecution};
use super::local::LocalSandbox;
use super::session::{SessionContainerLabels, SessionLifecyclePolicy};
use api::KubernetesApiRuntime;
use exec::{bash_result, bash_timeout_ms, combine_stream_text, run_pod_exec};
use mounts::{
    copy_read_only_tree, mirror_root, prepare_private_dir, relative_sub_path,
    remove_directory_if_exists, runtime_user_ids,
};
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
    labels: SessionContainerLabels,
    manager: Arc<PodSessionManager>,
    runtime_user: (u32, u32),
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
        Self::create_with_manager(root, options, labels, manager).await
    }

    async fn create_with_manager(
        root: PathBuf,
        options: KubernetesPodSandboxOptions,
        labels: SessionContainerLabels,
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
            local,
            options,
            labels,
            manager,
            runtime_user,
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
        let name = self
            .manager
            .ensure_pod(&self.labels, &proposed_name, &spec)
            .await?;
        self.set_pod_name(Some(name.clone()));
        Ok(name)
    }

    async fn bash_tool(
        &self,
        input: &serde_json::Value,
        stop: &mut watch::Receiver<bool>,
    ) -> ToolExecution {
        let Some(command) = input.get("command").and_then(serde_json::Value::as_str) else {
            return ToolExecution::error("bash requires a string command");
        };
        if command.trim().is_empty() {
            return ToolExecution::error("bash command must not be empty");
        }
        let timeout_ms = match bash_timeout_ms(self.options.local.bash_timeout_ms, input) {
            Ok(timeout_ms) => timeout_ms,
            Err(message) => return ToolExecution::error(message),
        };
        if *stop.borrow() {
            return ToolExecution::error("command cancelled");
        }
        if let Err(error) = tokio::fs::create_dir_all(self.local.workdir().join(".tmp")).await {
            return ToolExecution::error(format!("failed to prepare sandbox tmp: {error}"));
        }
        let name = match self.ensure_pod().await {
            Ok(name) => name,
            Err(error) => {
                return ToolExecution::error(format!("sandbox pod setup failed: {error}"));
            }
        };
        let _activity = ExecActivityGuard::new(Arc::clone(&self.manager), name.clone());
        let env: Vec<String> = sandbox_environment(POD_WORKDIR)
            .into_iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect();
        let exec_spec = PodExecSpec::tool(name.clone(), POD_WORKDIR, env, command);
        let pid_file = exec_spec.pid_file.clone();
        let runtime_arc = self.manager.runtime_arc();
        let cleanup_timeout = self.manager.cleanup_timeout();
        let mut cancel_guard = CancelPodOnDrop {
            runtime: Arc::clone(&runtime_arc),
            pod: name.clone(),
            pid_file,
            cleanup_timeout,
            armed: true,
        };
        let capture_limit =
            super::truncate::bash_capture_limit(self.options.local.max_output_bytes);
        let outcome = run_pod_exec(
            self.manager.runtime(),
            exec_spec,
            timeout_ms,
            stop,
            capture_limit,
            cleanup_timeout,
        )
        .await;
        cancel_guard.armed = false;
        let captured = match outcome {
            Ok(captured) => captured,
            Err(error) => {
                self.manager.mark_broken(&name).await;
                self.clear_pod_if(&name);
                return ToolExecution::error(format!("sandbox exec failed: {error}"));
            }
        };
        let capture_truncated = captured.capture_truncated(capture_limit);
        let text = self
            .local
            .truncate_bash_output(
                combine_stream_text(&captured.stdout, &captured.stderr),
                captured.stdout_total + captured.stderr_total,
                capture_truncated,
            )
            .await;
        bash_result(captured.completion, text, timeout_ms)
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
        let _lifecycle = self.lifecycle_lock.lock().await;
        let name = self.pod_name();
        let result = self
            .manager
            .remove_for_sandbox(&self.labels, name.as_deref())
            .await;
        if result.is_ok() {
            self.set_pod_name(None);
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

struct ExecActivityGuard {
    manager: Arc<PodSessionManager>,
    name: String,
}

impl ExecActivityGuard {
    fn new(manager: Arc<PodSessionManager>, name: String) -> Self {
        manager.begin_exec(&name);
        Self { manager, name }
    }
}

impl Drop for ExecActivityGuard {
    fn drop(&mut self) {
        self.manager.end_exec(&self.name);
    }
}

struct CancelPodOnDrop {
    runtime: Arc<dyn PodRuntime>,
    pod: String,
    pid_file: String,
    cleanup_timeout: Duration,
    armed: bool,
}

impl Drop for CancelPodOnDrop {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let runtime = Arc::clone(&self.runtime);
        let pod = self.pod.clone();
        let pid_file = self.pid_file.clone();
        let timeout = self.cleanup_timeout;
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = tokio::time::timeout(timeout, runtime.kill_exec(&pod, &pid_file, timeout))
                    .await;
            });
        }
    }
}
