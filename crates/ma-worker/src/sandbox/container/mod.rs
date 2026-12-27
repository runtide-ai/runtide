// SPDX-License-Identifier: Apache-2.0

//! Container sandbox implementation.
//!
//! Built-in file tools (read/write/edit/glob/grep) and mount bookkeeping run on the host through
//! the confined [`LocalSandbox`] implementation. Bash commands execute inside one persistent
//! session container per claimed work item:
//!
//! - managed containers carry `runtide.managed`, `runtide.worker_id`, `runtide.work_id`, and
//!   `runtide.claim_generation` labels; only an exact active claim match is reused;
//! - the workspace is bind-mounted read-write at `/workspace`, and registered read-only roots are
//!   copied to a sealed mirror outside the workdir and bind-mounted read-only;
//! - `none` egress uses `--network none`; `proxied` attaches a per-session internal network with
//!   only the session egress proxy environment and read-only public CA trust file;
//! - CPU, memory, PID, and disk limits are passed to the runtime;
//! - the container runs as the worker UID/GID with all capabilities dropped,
//!   `no-new-privileges`, a read-only root filesystem, and a fixed environment;
//! - each tool command runs through `docker exec` or the Docker API exec endpoint; timeout or
//!   cancellation terminates only the in-container process tree and keeps the healthy container;
//! - work completion, stop, lease loss, idle reclamation, and shutdown force-remove containers
//!   within the bounded cleanup timeout; startup reconciliation removes only this worker's stale
//!   labeled containers and leaves foreign or unmanaged containers untouched.
//!
//! When the runtime is `docker` and a local Docker daemon socket is reachable, commands run
//! through the Docker HTTP API (`bollard`); `podman`, absolute runtime paths, and hosts without a
//! reachable daemon keep using the runtime CLI.

mod api;
mod backend;
mod cli;
mod factory;
mod guard;
mod mounts;
mod options;
mod provision;
mod runtime;
mod session;
mod shell;
mod spec;
#[cfg(test)]
mod tests;

pub use factory::ContainerSandboxFactory;
pub use options::ContainerSandboxOptions;

use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::Value;
use tokio::sync::watch;

use super::contract::{
    Sandbox, SandboxBindingState, SandboxCapabilities, SandboxError, ToolExecution,
};
use super::egress::{CredentialBinding, EgressCredentialStore, EgressProxyIdentity};
use super::local::LocalSandbox;
use super::mounts::{copy_read_only_tree, prepare_private_dir, remove_directory_if_exists};
use super::proxy_process::SessionProxyHandle;
use super::session::{SessionContainerLabels, SessionLifecyclePolicy};
use session::SessionContainerManager;

pub(crate) use spec::{
    validate_container_cpus, validate_container_disk_mb, validate_container_image,
    validate_container_memory_mb, validate_container_pids_limit, validate_container_runtime,
};

use mounts::{read_only_mirror_root, sandbox_runtime_user};

/// Default container CPU limit in cores.
pub const DEFAULT_CONTAINER_CPUS: f64 = 1.0;
/// Default container memory limit in MiB.
pub const DEFAULT_CONTAINER_MEMORY_MB: u64 = 512;
/// Default container PID limit.
pub const DEFAULT_CONTAINER_PIDS_LIMIT: u64 = 256;
/// Default container runtime binary.
pub const DEFAULT_CONTAINER_RUNTIME: &str = "docker";

/// Network egress policy for container sandboxes.
///
/// `none` runs with `--network none` and no network path. `proxied` attaches the container to a
/// per-session internal network whose only configured destination is the session egress proxy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SandboxEgressMode {
    /// No network access (the container has only loopback inside its own network namespace).
    #[default]
    None,
    /// Per-session internal network with a host-side credential-injecting HTTP(S) egress proxy.
    Proxied,
}

impl SandboxEgressMode {
    /// Parses an egress mode value.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "none" => Ok(Self::None),
            "proxied" => Ok(Self::Proxied),
            other => Err(format!(
                "invalid container egress mode {other:?}: expected none or proxied"
            )),
        }
    }

    /// Whether this mode requires the session egress proxy and internal network.
    #[must_use]
    pub const fn is_proxied(self) -> bool {
        matches!(self, Self::Proxied)
    }

    /// Returns the configuration spelling of this egress mode.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Proxied => "proxied",
        }
    }
}

impl FromStr for SandboxEgressMode {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

/// Session container sandbox: host-confined file tools plus one persistent container for bash.
#[derive(Debug)]
pub struct ContainerSandbox {
    local: LocalSandbox,
    options: ContainerSandboxOptions,
    shell: super::shell::PersistentShell,
    runtime_user: String,
    labels: SessionContainerLabels,
    session_id: String,
    manager: Arc<SessionContainerManager>,
    lifecycle_lock: tokio::sync::Mutex<()>,
    container_name: Mutex<Option<String>>,
    instance_identity: Mutex<Option<String>>,
    read_only_mounts: Mutex<Vec<(PathBuf, String)>>,
    mirror_root: PathBuf,
    egress_identity: Option<EgressProxyIdentity>,
    egress_credentials: Option<Arc<EgressCredentialStore>>,
    egress_bindings: Mutex<Vec<(String, u16, CredentialBinding)>>,
    active_proxy: Mutex<Option<Arc<dyn SessionProxyHandle>>>,
}

impl ContainerSandbox {
    /// Creates a sandbox rooted at `root` using `options` with a standalone container identity.
    pub async fn create(
        root: PathBuf,
        options: ContainerSandboxOptions,
    ) -> Result<Self, SandboxError> {
        let manager = Arc::new(SessionContainerManager::new(
            runtime::build_runtime(options.clone()),
            SessionLifecyclePolicy::default(),
            options.egress.is_proxied(),
        ));
        let labels = SessionContainerLabels::new(
            "standalone",
            format!("work-{}", uuid::Uuid::now_v7().simple()),
            1,
        )
        .map_err(|error| SandboxError::Rejected(error.to_string()))?;
        Self::create_inner(root, options, labels, "standalone", manager).await
    }

    async fn create_inner(
        root: PathBuf,
        options: ContainerSandboxOptions,
        labels: SessionContainerLabels,
        session_id: &str,
        manager: Arc<SessionContainerManager>,
    ) -> Result<Self, SandboxError> {
        options.validate().map_err(|error| {
            SandboxError::Rejected(format!("invalid container sandbox options: {error}"))
        })?;
        let local = LocalSandbox::create(root, options.local.clone()).await?;
        let runtime_user = sandbox_runtime_user(local.workdir())?;
        let mirror_root = read_only_mirror_root(local.workdir())?;
        if let Err(error) = prepare_private_dir(&mirror_root).await {
            let _ = <LocalSandbox as Sandbox>::cleanup(&local).await;
            return Err(error);
        }
        let claim_egress = provision::build_claim_egress(&options, &labels, session_id);
        let egress_identity = claim_egress.as_ref().map(|claim| claim.identity.clone());
        let egress_credentials = claim_egress.map(|claim| claim.credentials);
        Ok(Self {
            shell: super::shell::PersistentShell::new(
                local.workdir().to_path_buf(),
                options.local.max_output_bytes,
            ),
            local,
            options,
            runtime_user,
            labels,
            session_id: session_id.to_owned(),
            manager,
            lifecycle_lock: tokio::sync::Mutex::new(()),
            container_name: Mutex::new(None),
            instance_identity: Mutex::new(None),
            read_only_mounts: Mutex::new(Vec::new()),
            mirror_root,
            egress_identity,
            egress_credentials,
            egress_bindings: Mutex::new(Vec::new()),
            active_proxy: Mutex::new(None),
        })
    }

    /// Returns the options used by this sandbox.
    #[must_use]
    pub fn options(&self) -> &ContainerSandboxOptions {
        &self.options
    }

    fn container_name(&self) -> Option<String> {
        self.container_name
            .lock()
            .map(|slot| slot.clone())
            .unwrap_or_default()
    }

    fn set_container_name(&self, name: Option<String>) {
        match self.container_name.lock() {
            Ok(mut slot) => *slot = name,
            Err(_) => tracing::debug!("container name registry unavailable"),
        }
    }

    fn clear_container_if(&self, name: &str) {
        if let Ok(mut slot) = self.container_name.lock()
            && slot.as_deref() == Some(name)
        {
            *slot = None;
        }
        if let Ok(mut identity) = self.instance_identity.lock() {
            identity.take();
        }
    }

    fn container_read_only_mounts(&self) -> Result<Vec<(PathBuf, String)>, String> {
        self.read_only_mounts
            .lock()
            .map(|mounts| mounts.clone())
            .map_err(|_| "read-only mount registry is unavailable".to_owned())
    }

    async fn rollback_read_only_root(&self, raw: &str, mirror: &Path) {
        if let Err(error) = remove_directory_if_exists(mirror).await {
            tracing::warn!(%error, "failed to remove read-only mirror during rollback");
        }
        if let Err(error) = self.local.unregister_read_only_root(raw).await {
            tracing::warn!(%error, "failed to roll back local read-only root registration");
        }
    }

    async fn release_container(&self) -> Result<(), SandboxError> {
        self.shell.close().await;
        let _lifecycle = self.lifecycle_lock.lock().await;
        let name = self.container_name();
        let result = self
            .manager
            .remove_for_sandbox(&self.labels, name.as_deref())
            .await;
        if result.is_ok() {
            self.set_container_name(None);
            if let Ok(mut identity) = self.instance_identity.lock() {
                identity.take();
            }
            self.shutdown_egress_proxy().await;
        }
        result
    }

    async fn ensure_session_container(&self) -> Result<String, SandboxError> {
        let _lifecycle = self.lifecycle_lock.lock().await;
        let proposed_name = format!("ma-worker-{}", uuid::Uuid::now_v7().simple());
        let binding = if self.options.egress.is_proxied() {
            self.manager
                .ensure_container(
                    &self.labels,
                    &proposed_name,
                    &self.session_id,
                    None,
                    Some(self),
                )
                .await?
        } else {
            let mounts = self
                .container_read_only_mounts()
                .map_err(SandboxError::Rejected)?;
            let spec = spec::build_session_spec(
                &self.options,
                &proposed_name,
                self.local.workdir(),
                &self.runtime_user,
                &mounts,
                &self.labels,
            )
            .map_err(SandboxError::Rejected)?;
            self.manager
                .ensure_container(
                    &self.labels,
                    &proposed_name,
                    &self.session_id,
                    Some(spec),
                    None,
                )
                .await?
        };
        let (name, identity) = binding;
        self.set_container_name(Some(name.clone()));
        if let Ok(mut slot) = self.instance_identity.lock() {
            *slot = Some(identity);
        }
        Ok(name)
    }
}

#[async_trait]
impl Sandbox for ContainerSandbox {
    async fn write_file(&self, path: &str, bytes: &[u8]) -> Result<(), SandboxError> {
        <LocalSandbox as Sandbox>::write_file(&self.local, path, bytes).await
    }

    async fn execute(
        &self,
        tool: &str,
        input: &Value,
        stop: &mut watch::Receiver<bool>,
    ) -> ToolExecution {
        if *stop.borrow() {
            return ToolExecution::error("tool execution cancelled");
        }
        if tool == "bash" {
            self.bash_tool(input, stop).await
        } else {
            self.local.execute_tool(tool, input, stop).await
        }
    }

    async fn cleanup_containers(&self) -> Result<(), SandboxError> {
        self.release_container().await
    }

    async fn cleanup(&self) -> Result<(), SandboxError> {
        let container_result = self.release_container().await;
        self.shutdown_egress_proxy().await;
        let local_result = <LocalSandbox as Sandbox>::cleanup(&self.local).await;
        let mirror_result = remove_directory_if_exists(&self.mirror_root).await;
        container_result?;
        local_result?;
        mirror_result
    }

    fn workdir(&self) -> &Path {
        self.local.workdir()
    }

    fn instance_identity(&self) -> Option<String> {
        self.instance_identity
            .lock()
            .ok()
            .and_then(|identity| identity.clone())
    }

    async fn verify_binding(&self) -> Result<SandboxBindingState, SandboxError> {
        let workspace = self.local.verify_binding().await?;
        if !matches!(workspace, SandboxBindingState::Ready { .. }) {
            return Ok(workspace);
        }
        let binding = {
            let name = self.container_name();
            let identity = self
                .instance_identity
                .lock()
                .ok()
                .and_then(|identity| identity.clone());
            name.zip(identity)
        };
        let Some((name, expected)) = binding else {
            return Ok(SandboxBindingState::Ready {
                identity: self.local.instance_identity().unwrap_or_default(),
            });
        };
        match self.manager.inspect_binding(&name).await? {
            None => Ok(SandboxBindingState::Missing),
            Some(info)
                if info.running
                    && SessionContainerLabels::from_labels(&info.labels)
                        .ok()
                        .as_ref()
                        == Some(&self.labels) =>
            {
                if info.id == expected {
                    Ok(SandboxBindingState::Ready { identity: expected })
                } else {
                    Ok(SandboxBindingState::Replaced {
                        expected,
                        actual: info.id,
                    })
                }
            }
            Some(_) => Ok(SandboxBindingState::Missing),
        }
    }

    fn egress_proxy_enabled(&self) -> bool {
        self.options.egress.is_proxied()
    }

    async fn register_egress_credential(
        &self,
        host: &str,
        port: u16,
        credential_id: &str,
        secret: secrecy::SecretString,
    ) -> Result<(), SandboxError> {
        self.register_proxied_credential(host, port, credential_id, secret)
            .await
    }

    fn capabilities(&self) -> SandboxCapabilities {
        SandboxCapabilities::container()
    }

    async fn prepare_mount_target(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        LocalSandbox::prepare_mount_target(&self.local, raw).await
    }

    async fn register_read_only_root(&self, raw: &str) -> Result<(), SandboxError> {
        let (source, display) = self.local.register_read_only_root_with_source(raw).await?;
        let mirror = self
            .mirror_root
            .join(format!("mount-{}", uuid::Uuid::now_v7().simple()));
        if let Err(error) = copy_read_only_tree(&source, &mirror).await {
            self.rollback_read_only_root(raw, &mirror).await;
            return Err(error);
        }
        {
            let _lifecycle = self.lifecycle_lock.lock().await;
            let existing = self.container_name();
            if let Some(name) = existing.as_deref() {
                if let Err(error) = self
                    .manager
                    .remove_for_sandbox(&self.labels, Some(name))
                    .await
                {
                    self.rollback_read_only_root(raw, &mirror).await;
                    return Err(error);
                }
                self.set_container_name(None);
            }
        }
        self.shell.reset().await;
        if let Ok(mut mounts) = self.read_only_mounts.lock() {
            mounts.push((mirror, display));
            return Ok(());
        }
        self.rollback_read_only_root(raw, &mirror).await;
        Err(SandboxError::InvalidPath(
            "read-only mount registry is unavailable".to_owned(),
        ))
    }

    async fn resolve_mount_root(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        LocalSandbox::resolve_mount_root(&self.local, raw).await
    }

    async fn ensure_mount_root(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        LocalSandbox::ensure_mount_root(&self.local, raw).await
    }

    fn list_memory_files(&self, root: &Path) -> Result<Vec<(String, PathBuf)>, SandboxError> {
        <LocalSandbox as Sandbox>::list_memory_files(&self.local, root)
    }

    async fn read_file_no_follow(&self, path: &Path, max_bytes: usize) -> std::io::Result<Vec<u8>> {
        LocalSandbox::read_file_no_follow(path, max_bytes).await
    }

    async fn remove_mount_target(&self, target: &Path) -> Result<(), SandboxError> {
        LocalSandbox::remove_mount_target(&self.local, target).await
    }

    fn resolve_logical_path(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        LocalSandbox::resolve_logical_path(&self.local, raw)
    }
}
