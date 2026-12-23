// SPDX-License-Identifier: Apache-2.0

//! Sandbox contract and shared option/error types.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use thiserror::Error;
use tokio::sync::watch;

use super::session::SessionClaim;

pub(crate) const MAX_TOOL_TIMEOUT_MS: u64 = 600_000;
/// Marker written by the worker after a complete initial or re-admission hydration pass.
pub(crate) const HYDRATION_MARKER_PATH: &str = ".tmp/.runtide-hydrated";

/// Provider-specific verification result for one claim-bound sandbox handle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SandboxBindingState {
    /// The expected provider instance exists and required hydration markers are present.
    Ready {
        /// Provider instance identity observed for the binding.
        identity: String,
    },
    /// No provider instance exists for the claim; full re-admission and rehydration is required.
    Missing,
    /// A provider instance exists but does not match the captured binding identity.
    Replaced {
        /// Identity captured at admission/re-admission.
        expected: String,
        /// Identity observed now.
        actual: String,
    },
    /// The sandbox exists but its required hydration state is incomplete.
    Incomplete,
}

/// One idle sandbox reclaimed by a provider idle reaper.
///
/// Reports are matched by the worker against the live attachment's work id, claim generation,
/// session id, and captured provider instance identity; unmatched reports are ignored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReapedSandbox {
    /// Claimed work item id.
    pub work_id: String,
    /// Claim generation that owned the reclaimed sandbox.
    pub claim_generation: u64,
    /// Bound session id.
    pub session_id: String,
    /// Provider-specific instance identity of the reclaimed sandbox.
    pub instance_identity: String,
}

/// Result of one sandbox tool execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolExecution {
    /// Text content returned to the model or event log.
    pub content: String,
    /// Whether the tool failed.
    pub is_error: bool,
}

impl ToolExecution {
    /// Successful execution.
    #[must_use]
    pub fn ok(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            is_error: false,
        }
    }

    /// Failed execution.
    #[must_use]
    pub fn error(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            is_error: true,
        }
    }
}

/// Fatal sandbox infrastructure error.
#[derive(Debug, Error)]
pub enum SandboxError {
    /// Filesystem operation failed.
    #[error("sandbox filesystem error: {0}")]
    Io(#[from] std::io::Error),
    /// A path escaped the sandbox root.
    #[error("invalid sandbox path: {0}")]
    InvalidPath(String),
    /// The provider does not implement this sandbox operation.
    #[error("unsupported sandbox operation: {0}")]
    Unsupported(String),
    /// The sandbox provider is not admitted for the deployment profile.
    #[error("sandbox provider rejected: {0}")]
    Rejected(String),
}

/// Execution options for [`crate::sandbox::LocalSandbox`].
#[derive(Debug, Clone)]
pub struct LocalSandboxOptions {
    /// Default bash timeout when the tool call omits `timeout_ms`.
    pub bash_timeout_ms: u64,
    /// Maximum tool output bytes kept before truncation.
    pub max_output_bytes: usize,
    /// Maximum `glob`/`grep` result count.
    pub max_search_results: usize,
}

impl Default for LocalSandboxOptions {
    fn default() -> Self {
        Self {
            bash_timeout_ms: 120_000,
            max_output_bytes: 64 * 1024,
            max_search_results: 200,
        }
    }
}

/// Isolation level a sandbox provider can actually enforce.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum SandboxIsolation {
    /// No isolation guarantee is declared.
    ///
    /// This is the default for implementors that do not override
    /// [`Sandbox::capabilities`], so production admission can reject them.
    #[default]
    None,
    /// Same-host subprocess sharing the worker's UID and namespaces.
    ///
    /// Local development and tests only; this is not a security boundary.
    LocalProcess,
    /// Container or namespace isolation with a restricted filesystem and network.
    Container,
    /// Hardware-virtualized isolation.
    VirtualMachine,
}

/// Capabilities a sandbox provider declares to the worker and admission layer.
///
/// Providers override [`Sandbox::capabilities`] to declare only what they enforce. The default
/// declaration claims nothing, which prevents a new provider from silently inheriting local
/// subprocess capabilities. Production admission must reject any provider for which
/// [`SandboxCapabilities::is_production_ready`] is false.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SandboxCapabilities {
    /// Strongest isolation level the provider enforces.
    pub isolation: SandboxIsolation,
    /// Read-only resource mounts cannot be modified by any tool process the provider runs.
    pub read_only_mounts: bool,
    /// CPU, memory, disk, and process-count limits are enforced outside the tool harness.
    pub resource_limits: bool,
    /// Outbound network access can be restricted or blocked.
    pub egress_control: bool,
    /// Timed-out or cancelled commands have their process tree terminated and reaped.
    pub process_tree_cleanup: bool,
}

impl SandboxCapabilities {
    /// Capabilities declared by the local development subprocess sandbox.
    ///
    /// Read-only mounts are enforced only for built-in file tools via a registry and file modes;
    /// a same-UID shell can `chmod` them. There are no resource quotas or network egress controls.
    #[must_use]
    pub const fn local() -> Self {
        Self {
            isolation: SandboxIsolation::LocalProcess,
            read_only_mounts: false,
            resource_limits: false,
            egress_control: false,
            process_tree_cleanup: true,
        }
    }

    /// Capabilities declared by the container sandbox provider.
    ///
    /// Commands execute in a per-command container with no network namespace, CPU/memory/PID
    /// limits, read-only resource mounts isolated from the writable workdir, and container
    /// removal on timeout or cancellation.
    #[must_use]
    pub const fn container() -> Self {
        Self {
            isolation: SandboxIsolation::Container,
            read_only_mounts: true,
            resource_limits: true,
            egress_control: true,
            process_tree_cleanup: true,
        }
    }

    /// Whether a provider satisfies the production isolation baseline.
    ///
    /// Local subprocess sandboxes intentionally fail this check: they share the worker UID and
    /// cannot enforce read-only mounts, resource quotas, or egress policy.
    #[must_use]
    pub fn is_production_ready(&self) -> bool {
        matches!(
            self.isolation,
            SandboxIsolation::Container | SandboxIsolation::VirtualMachine
        ) && self.read_only_mounts
            && self.resource_limits
            && self.egress_control
            && self.process_tree_cleanup
    }
}

/// Sandbox contract used by the reference worker.
///
/// The resource and mount operations default to failing closed so a provider that only
/// implements tool execution cannot silently accept resources it does not isolate.
#[async_trait]
pub trait Sandbox: Send + Sync {
    /// Writes a file relative to the sandbox root, creating parent directories.
    async fn write_file(&self, path: &str, bytes: &[u8]) -> Result<(), SandboxError>;
    /// Provider-specific instance identity captured for this claim binding, when one exists.
    fn instance_identity(&self) -> Option<String> {
        None
    }
    /// Verifies the provider instance identity/presence and hydration marker before execution.
    async fn verify_binding(&self) -> Result<SandboxBindingState, SandboxError> {
        Ok(SandboxBindingState::Ready {
            identity: self.instance_identity().unwrap_or_default(),
        })
    }
    /// Executes one built-in tool.
    async fn execute(
        &self,
        tool: &str,
        input: &Value,
        stop: &mut watch::Receiver<bool>,
    ) -> ToolExecution;
    /// Removes sandbox resources.
    async fn cleanup(&self) -> Result<(), SandboxError>;
    /// Releases persistent execution containers while keeping the work root.
    ///
    /// Providers without persistent containers keep the default no-op; cleanup removes
    /// everything. Workers call this even when workdirs are kept for debugging.
    async fn cleanup_containers(&self) -> Result<(), SandboxError> {
        Ok(())
    }
    /// Returns the sandbox work root.
    fn workdir(&self) -> &Path;
    /// Whether this sandbox routes outbound traffic through a credential-injecting egress proxy.
    fn egress_proxy_enabled(&self) -> bool {
        false
    }
    /// Registers one host-side credential for an allowlisted egress destination.
    ///
    /// The secret stays in the host-side proxy and never enters the sandbox filesystem or
    /// environment. Providers without proxied egress reject the operation.
    async fn register_egress_credential(
        &self,
        host: &str,
        port: u16,
        credential_id: &str,
        secret: secrecy::SecretString,
    ) -> Result<(), SandboxError> {
        let _ = (host, port, credential_id, secret);
        Err(SandboxError::Unsupported(
            "register_egress_credential".to_owned(),
        ))
    }
    /// Declares the isolation capabilities this provider enforces.
    ///
    /// The default claims no isolation or enforcement so existing implementors keep compiling
    /// without gaining production capabilities implicitly.
    fn capabilities(&self) -> SandboxCapabilities {
        SandboxCapabilities::default()
    }
    /// Resolves and prepares the parent directory for a resource mount target.
    ///
    /// The target itself must not already exist. Returns the absolute target path and its path
    /// relative to the sandbox root.
    async fn prepare_mount_target(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        Err(SandboxError::Unsupported(format!(
            "prepare_mount_target({raw})"
        )))
    }
    /// Registers an existing directory under the sandbox root as read-only for file tools.
    async fn register_read_only_root(&self, raw: &str) -> Result<(), SandboxError> {
        Err(SandboxError::Unsupported(format!(
            "register_read_only_root({raw})"
        )))
    }
    /// Resolves an existing directory under the sandbox root, rejecting symlinks.
    async fn resolve_mount_root(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        Err(SandboxError::Unsupported(format!(
            "resolve_mount_root({raw})"
        )))
    }
    /// Ensures a directory exists under the sandbox root without following symlinks.
    async fn ensure_mount_root(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        Err(SandboxError::Unsupported(format!(
            "ensure_mount_root({raw})"
        )))
    }
    /// Lists regular files beneath an already verified mount root without following symlinks.
    fn list_memory_files(&self, root: &Path) -> Result<Vec<(String, PathBuf)>, SandboxError> {
        let _ = root;
        Err(SandboxError::Unsupported("list_memory_files".to_owned()))
    }
    /// Reads a regular file with no-follow semantics, bounded to `max_bytes + 1` bytes.
    async fn read_file_no_follow(&self, path: &Path, max_bytes: usize) -> std::io::Result<Vec<u8>> {
        let _ = (path, max_bytes);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "sandbox provider does not support bounded no-follow file reads",
        ))
    }
    /// Removes a mount target inside the sandbox root.
    async fn remove_mount_target(&self, target: &Path) -> Result<(), SandboxError> {
        let _ = target;
        Err(SandboxError::Unsupported("remove_mount_target".to_owned()))
    }
    /// Resolves a sandbox-relative or absolute logical path to an absolute path.
    fn resolve_logical_path(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        Err(SandboxError::Unsupported(format!(
            "resolve_logical_path({raw})"
        )))
    }
}

/// Creates sandboxes for claimed work items.
#[async_trait]
pub trait SandboxFactory: Send + Sync {
    /// Creates a fresh sandbox rooted at `root`.
    async fn create(&self, root: PathBuf) -> Result<Arc<dyn Sandbox>, SandboxError>;

    /// Creates a sandbox bound to one active work claim.
    ///
    /// Providers with persistent session containers label and scope containers by the claim.
    /// The default delegates to [`SandboxFactory::create`] for providers without session state.
    async fn create_for_claim(
        &self,
        root: PathBuf,
        claim: &SessionClaim,
    ) -> Result<Arc<dyn Sandbox>, SandboxError> {
        let _ = claim;
        self.create(root).await
    }

    /// Reconciles leftover managed containers before the worker claims new work.
    ///
    /// The default is a no-op for providers without managed containers.
    async fn reconcile_startup(&self, worker_id: &str) -> Result<(), SandboxError> {
        let _ = worker_id;
        Ok(())
    }

    /// Reclaims idle managed containers owned by this worker and reports what was removed.
    async fn reap_idle(&self) -> Result<Vec<ReapedSandbox>, SandboxError> {
        Ok(Vec::new())
    }

    /// Removes all containers still owned by this worker within the cleanup timeout.
    async fn shutdown(&self) -> Result<(), SandboxError> {
        Ok(())
    }

    /// Interval for periodic idle reclamation, or `None` when unsupported.
    fn idle_reap_interval(&self) -> Option<Duration> {
        None
    }
}

/// Factory for the local development subprocess sandbox.
#[derive(Debug, Clone)]
pub struct LocalSandboxFactory {
    options: LocalSandboxOptions,
}

impl LocalSandboxFactory {
    /// Creates a factory that applies `options` to every sandbox it creates.
    #[must_use]
    pub fn new(options: LocalSandboxOptions) -> Self {
        Self { options }
    }

    /// Returns the options applied to created sandboxes.
    #[must_use]
    pub fn options(&self) -> &LocalSandboxOptions {
        &self.options
    }
}

impl Default for LocalSandboxFactory {
    fn default() -> Self {
        Self::new(LocalSandboxOptions::default())
    }
}

#[async_trait]
impl SandboxFactory for LocalSandboxFactory {
    async fn create(&self, root: PathBuf) -> Result<Arc<dyn Sandbox>, SandboxError> {
        let sandbox = crate::sandbox::LocalSandbox::create(root, self.options.clone()).await?;
        Ok(Arc::new(sandbox))
    }
}
