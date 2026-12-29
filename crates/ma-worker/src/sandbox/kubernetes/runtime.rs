// SPDX-License-Identifier: Apache-2.0

//! Kubernetes Pod runtime seam used by the Pod sandbox provider.
//!
//! The production implementation talks to the Kubernetes API server. Offline conformance tests
//! inject a fake [`PodRuntime`] so lifecycle, exec, timeout/cancellation, and orphan-cleanup
//! behavior run without a cluster.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{Stream, StreamExt};
use thiserror::Error;
use tokio::io::AsyncWrite;

use super::super::runtime::ContainerRuntimeAvailability;
use super::super::runtime_shell::{kill_argv, shell_argv};
use super::super::session::ObservedContainer;
use super::options::KubernetesWorkVolume;

/// Kubernetes Pod runtime error.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum PodRuntimeError {
    /// The API server, runtime, or exec transport rejected the operation.
    #[error("{0}")]
    Message(String),
    /// An operation did not finish within its bound.
    #[error("{0}")]
    TimedOut(String),
}

/// One read-only mount inside the sandbox Pod.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PodReadOnlyMount {
    /// Path of the sealed mirror relative to the shared work volume root.
    pub sub_path: String,
    /// Container mount path (`/workspace/<logical path>`).
    pub mount_path: String,
}

/// Validated persistent Pod specification rendered by a [`PodRuntime`].
#[derive(Debug, Clone, PartialEq)]
pub struct PodSpec {
    /// Pod name (not an identity; labels prove ownership).
    pub name: String,
    /// Container image for the `sandbox` container.
    pub image: String,
    /// Managed identity labels attached to the Pod and its NetworkPolicy.
    pub labels: BTreeMap<String, String>,
    /// Fixed Pod environment (no host environment is inherited).
    pub env: Vec<(String, String)>,
    /// Container working directory (`/workspace`).
    pub workdir: String,
    /// Sandbox workdir relative to the shared work volume root.
    pub work_sub_path: String,
    /// Sealed read-only mount mirrors (`subPath` mounts from the same volume).
    pub read_only_mounts: Vec<PodReadOnlyMount>,
    /// Shared volume backing the workspace and read-only mirrors.
    pub work_volume: KubernetesWorkVolume,
    /// Node name pinning for node-local `hostPath` volumes.
    pub node_name: Option<String>,
    /// Non-root runtime UID (owner of the sandbox workdir).
    pub run_as_user: u32,
    /// Non-root runtime GID (group of the sandbox workdir).
    pub run_as_group: u32,
    /// CPU limit in cores.
    pub cpus: f64,
    /// Memory limit in MiB.
    pub memory_mb: u64,
    /// Disk quota in MiB (rendered as an `ephemeral-storage` limit).
    pub disk_mb: u64,
}

/// One exec request inside a running sandbox Pod.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PodExecSpec {
    /// Target Pod name.
    pub pod: String,
    /// Command argv.
    pub command: Vec<String>,
    /// Optional exec working directory.
    pub working_dir: Option<String>,
    /// Optional explicit exec environment.
    pub env: Option<Vec<String>>,
    /// Pod-local pid file for the command process tree.
    pub pid_file: String,
    /// Whether the exec requests the `stdin` WebSocket channel.
    pub stdin: bool,
}

impl PodExecSpec {
    /// Persistent shell spec running an interactive `/bin/bash` via the pid-file launcher.
    pub(crate) fn shell(
        pod: impl Into<String>,
        working_dir: impl Into<String>,
        env: Vec<String>,
        pid_file: &str,
    ) -> Self {
        Self {
            pod: pod.into(),
            command: shell_argv(pid_file),
            working_dir: Some(working_dir.into()),
            env: Some(env),
            pid_file: pid_file.to_owned(),
            stdin: true,
        }
    }

    /// Kill spec terminating the process tree recorded in `pid_file`.
    pub(crate) fn kill(pod: &str, pid_file: &str) -> Self {
        Self {
            pod: pod.to_owned(),
            command: kill_argv(pid_file),
            working_dir: None,
            env: None,
            pid_file: pid_file.to_owned(),
            stdin: false,
        }
    }
}

/// Captured stdout/stderr chunk from a Pod exec stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PodExecChunk {
    /// Stdout bytes.
    Stdout(Vec<u8>),
    /// Stderr bytes.
    Stderr(Vec<u8>),
}

/// Boxed Pod exec output stream.
pub type PodOutputStream =
    Pin<Box<dyn Stream<Item = Result<PodExecChunk, PodRuntimeError>> + Send>>;
/// Boxed Pod exec exit-code future.
pub type PodExitFuture = Pin<Box<dyn Future<Output = Result<i64, PodRuntimeError>> + Send>>;

/// Started Pod exec process handle.
pub struct PodExecProcess {
    /// Multiplexed stdout/stderr stream.
    pub output: PodOutputStream,
    /// Future resolving to the process exit code.
    pub exit: PodExitFuture,
    /// Writable stdin stream when the exec requested `stdin`.
    pub stdin: Option<Pin<Box<dyn AsyncWrite + Send>>>,
}

impl Debug for PodExecProcess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PodExecProcess").finish_non_exhaustive()
    }
}

/// Pod metadata observed by inspect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PodInspect {
    /// Whether the Pod and its sandbox container are running and ready.
    pub running: bool,
    /// Kubernetes metadata.uid (unique per created Pod).
    pub uid: String,
    /// Kubernetes metadata.generation.
    pub generation: i64,
    /// Pod labels.
    pub labels: BTreeMap<String, String>,
}

/// Default bound for one Pod create attempt, including image pull and readiness wait.
const DEFAULT_POD_CREATE_TIMEOUT: Duration = Duration::from_secs(120);

/// Backend operations used by Kubernetes Pod sandbox lifecycle management.
#[async_trait]
pub trait PodRuntime: Send + Sync + Debug {
    /// Probes runtime availability.
    async fn probe(&self) -> ContainerRuntimeAvailability;
    /// Upper bound for one create-and-start attempt, including image pull.
    fn create_timeout(&self) -> Duration {
        DEFAULT_POD_CREATE_TIMEOUT
    }
    /// Creates the deny-all NetworkPolicy and starts the sandbox Pod, waiting until it is ready.
    async fn create_and_start(&self, spec: &PodSpec) -> Result<(), PodRuntimeError>;
    /// Inspects a Pod; `Ok(None)` means it does not exist.
    async fn inspect(&self, name: &str) -> Result<Option<PodInspect>, PodRuntimeError>;
    /// Lists Pods carrying the managed label.
    async fn list_managed(&self) -> Result<Vec<ObservedContainer>, PodRuntimeError>;
    /// Lists NetworkPolicies carrying the managed label.
    async fn list_managed_network_policies(
        &self,
    ) -> Result<Vec<ObservedContainer>, PodRuntimeError>;
    /// Removes one NetworkPolicy; missing policies are already removed.
    async fn remove_network_policy(&self, name: &str) -> Result<(), PodRuntimeError>;
    /// Starts one exec process.
    async fn start_exec(&self, spec: &PodExecSpec) -> Result<PodExecProcess, PodRuntimeError>;
    /// Force-removes a Pod and its NetworkPolicy; missing resources are already removed.
    async fn remove_force(&self, name: &str) -> Result<(), PodRuntimeError>;
    /// Runs the process-tree kill script in a separate exec and waits briefly for it.
    async fn kill_exec(
        &self,
        pod: &str,
        pid_file: &str,
        timeout: Duration,
    ) -> Result<(), PodRuntimeError> {
        let spec = PodExecSpec::kill(pod, pid_file);
        let process = self.start_exec(&spec).await?;
        let drained = async {
            let PodExecProcess {
                mut output,
                exit,
                stdin: _,
            } = process;
            let drain = async { while output.next().await.is_some() {} };
            let ((), status) = tokio::join!(drain, exit);
            status.map(|_| ())
        };
        match tokio::time::timeout(timeout, drained).await {
            Ok(result) => result,
            Err(_) => Err(PodRuntimeError::TimedOut(
                "pod process tree kill timed out".to_owned(),
            )),
        }
    }
}
