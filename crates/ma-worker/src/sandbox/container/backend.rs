// SPDX-License-Identifier: Apache-2.0

//! Container runtime backend abstraction: Docker API and CLI fallback exec transports.
//!
//! Both backends implement [`ContainerRuntime`] and run commands through a pid-file launcher so
//! timeout, cancellation, shell restart, and cleanup can kill exactly that process tree while the
//! persistent session container stays healthy.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{Stream, StreamExt};
use thiserror::Error;
use tokio::io::AsyncWrite;

use crate::sandbox::runtime::ContainerRuntimeAvailability;
use crate::sandbox::session::{ObservedContainer, ObservedNetwork};

/// Launcher that records the persistent shell pid and execs `/bin/bash --noprofile --norc`.
pub(super) const SHELL_LAUNCHER: &str =
    r#"printf '%s\n' "$$" > "$1"; shift; exec /bin/bash --noprofile --norc"#;

/// Kills the process tree rooted at the pid recorded in `$1` (TERM then KILL).
///
/// Uses `ps` when present (Linux images with procps and the host fake runtime) and falls back to
/// `/proc/<pid>/status` so minimal Linux images need no extra tools.
pub(super) const KILL_TREE_SCRIPT: &str = r#"
pidfile="$1"
root=$(cat "$pidfile" 2>/dev/null)
rm -f "$pidfile"
case "$root" in ''|*[!0-9]*) exit 0 ;; esac
list=""
if [ -d /proc ]; then
  for status in /proc/[0-9]*/status; do
    [ -r "$status" ] || continue
    p=${status#/proc/}
    p=${p%/status}
    parent=""
    while IFS=$' \t' read -r key value _; do
      if [ "$key" = "PPid:" ]; then parent="$value"; break; fi
    done < "$status" 2>/dev/null
    if [ -n "$parent" ]; then
      list="$list$p $parent
"
    fi
  done
fi
if [ -z "$list" ] && command -v ps >/dev/null 2>&1; then
  list=$(ps -ax -o pid=,ppid= 2>/dev/null || true)
fi
collect() {
  local parent="$1" pid ppid
  while read -r pid ppid; do
    case "$pid$ppid" in ''|*[!0-9]*) continue ;; esac
    if [ "$ppid" = "$parent" ]; then
      collect "$pid"
      printf '%s\n' "$pid"
    fi
  done <<EOF
$list
EOF
}
victims=$(collect "$root"; printf '%s\n' "$root")
for victim in $victims; do kill -TERM "$victim" 2>/dev/null || true; done
for victim in $victims; do kill -KILL "$victim" 2>/dev/null || true; done
exit 0
"#;

/// Runtime backend error.
#[derive(Debug, Error)]
pub(super) enum RuntimeError {
    /// The runtime or daemon rejected an operation.
    #[error("{0}")]
    Message(String),
    /// An operation did not finish within its bound.
    #[error("{0}")]
    TimedOut(String),
}

/// Validated persistent session container configuration shared by both backends.
#[derive(Debug, Clone)]
pub(super) struct ContainerSpec {
    /// Container name (not an identity; labels prove ownership).
    pub name: String,
    /// Container image.
    pub image: String,
    /// Long-running entry command that keeps the container alive between tool calls.
    pub entry_cmd: Vec<String>,
    /// Container working directory.
    pub workdir: String,
    /// Fixed container environment.
    pub env: Vec<String>,
    /// Non-root runtime user (`uid:gid`).
    pub user: String,
    /// Bind mounts (`host:container:mode`).
    pub binds: Vec<String>,
    /// Network mode (`none` or the per-session internal network name).
    pub network: String,
    /// Pinned container DNS servers (proxy session containers pin DNS to loopback so external
    /// resolution cannot bypass the proxy).
    pub dns_servers: Vec<String>,
    /// Docker API `NanoCpus` limit.
    pub nano_cpus: i64,
    /// Memory limit in bytes.
    pub memory_bytes: i64,
    /// PID limit.
    pub pids_limit: i64,
    /// Disk quota in MiB passed as the runtime storage quota.
    pub disk_mb: u64,
    /// Validated identity labels.
    pub labels: BTreeMap<String, String>,
}

/// One exec request inside a running session container.
#[derive(Debug, Clone)]
pub(super) struct ExecSpec {
    /// Target container name.
    pub container: String,
    /// Command argv.
    pub command: Vec<String>,
    /// Optional exec user override; `None` inherits the container user.
    pub user: Option<String>,
    /// Optional exec working directory; `None` inherits the container workdir.
    pub working_dir: Option<String>,
    /// Optional explicit exec environment; `None` inherits the container environment.
    pub env: Option<Vec<String>>,
    /// Whether the exec keeps its stdin stream attached for interactive input.
    pub attach_stdin: bool,
}

impl ExecSpec {
    /// Persistent shell spec running an interactive `/bin/bash` via the pid-file launcher.
    pub(super) fn shell(
        container: impl Into<String>,
        user: impl Into<String>,
        working_dir: impl Into<String>,
        env: Vec<String>,
        pid_file: &str,
    ) -> Self {
        Self {
            container: container.into(),
            command: vec![
                "/bin/bash".to_owned(),
                "-c".to_owned(),
                SHELL_LAUNCHER.to_owned(),
                "runtide-shell".to_owned(),
                pid_file.to_owned(),
            ],
            user: Some(user.into()),
            working_dir: Some(working_dir.into()),
            env: Some(env),
            attach_stdin: true,
        }
    }

    /// Kill spec terminating the process tree recorded in `pid_file`.
    fn kill(container: &str, pid_file: &str) -> Self {
        Self {
            container: container.to_owned(),
            command: vec![
                "/bin/bash".to_owned(),
                "-lc".to_owned(),
                KILL_TREE_SCRIPT.to_owned(),
                "runtide-kill".to_owned(),
                pid_file.to_owned(),
            ],
            user: None,
            working_dir: None,
            env: None,
            attach_stdin: false,
        }
    }
}

/// Captured stdout/stderr chunk from an exec stream.
#[derive(Debug)]
pub(super) enum ExecChunk {
    /// Stdout bytes.
    Stdout(Vec<u8>),
    /// Stderr bytes.
    Stderr(Vec<u8>),
}

/// Boxed exec output stream.
pub(super) type OutputStream = Pin<Box<dyn Stream<Item = Result<ExecChunk, RuntimeError>> + Send>>;
/// Boxed exec exit-code future.
pub(super) type ExitFuture = Pin<Box<dyn Future<Output = Result<i64, RuntimeError>> + Send>>;

/// Started exec process handle.
pub(super) struct ExecProcess {
    /// Multiplexed stdout/stderr stream.
    pub output: OutputStream,
    /// Future resolving to the process exit code.
    pub exit: ExitFuture,
    /// Writable stdin stream when the exec requested `attach_stdin`.
    pub stdin: Option<Pin<Box<dyn AsyncWrite + Send>>>,
}

/// Container metadata observed by inspect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ContainerInspect {
    /// Whether the container is running.
    pub running: bool,
    /// Provider instance identity (Docker container id).
    pub id: String,
    /// Container labels.
    pub labels: BTreeMap<String, String>,
}

/// Backend operations used by session container lifecycle management.
#[async_trait]
pub(super) trait ContainerRuntime: Send + Sync + Debug {
    /// Probes runtime availability.
    async fn probe(&self) -> ContainerRuntimeAvailability;
    /// Creates and starts a long-lived container.
    async fn create_and_start(&self, spec: &ContainerSpec) -> Result<(), RuntimeError>;
    /// Inspects a container; `Ok(None)` means it does not exist.
    async fn inspect(&self, name: &str) -> Result<Option<ContainerInspect>, RuntimeError>;
    /// Lists containers carrying the managed label.
    async fn list_managed(&self) -> Result<Vec<ObservedContainer>, RuntimeError>;
    /// Starts one exec process.
    async fn start_exec(&self, spec: &ExecSpec) -> Result<ExecProcess, RuntimeError>;
    /// Force-removes a container; missing containers are already removed.
    async fn remove_force(&self, name: &str) -> Result<(), RuntimeError>;

    /// Ensures an internal per-session network exists and returns its host gateway address.
    async fn ensure_internal_network(
        &self,
        name: &str,
        labels: &BTreeMap<String, String>,
    ) -> Result<std::net::IpAddr, RuntimeError>;

    /// Removes one internal network; missing networks are already removed.
    async fn remove_network(&self, name: &str) -> Result<(), RuntimeError>;

    /// Lists networks carrying managed labels for startup orphan reconciliation.
    async fn list_managed_networks(&self) -> Result<Vec<ObservedNetwork>, RuntimeError>;

    /// Runs the process-tree kill script in a separate exec and waits briefly for it.
    async fn kill_exec(
        &self,
        container: &str,
        pid_file: &str,
        timeout: Duration,
    ) -> Result<(), RuntimeError> {
        let spec = ExecSpec::kill(container, pid_file);
        let process = self.start_exec(&spec).await?;
        let drained = async {
            let ExecProcess {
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
            Err(_) => Err(RuntimeError::TimedOut(
                "container process tree kill timed out".to_owned(),
            )),
        }
    }
}
