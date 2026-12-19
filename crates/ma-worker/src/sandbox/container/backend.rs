// SPDX-License-Identifier: Apache-2.0

//! Container runtime backend abstraction plus shared exec timeout/cancel orchestration.
//!
//! Both the Docker API backend and the runtime CLI fallback implement [`ContainerRuntime`].
//! A tool command runs through a wrapper that records its process-tree root pid in a
//! container-local pid file. Timeout and cancellation run a separate kill exec that walks the
//! process table and terminates only that tree; the persistent container itself stays healthy.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{Stream, StreamExt};
use thiserror::Error;
use tokio::sync::watch;

use crate::sandbox::runtime::ContainerRuntimeAvailability;
use crate::sandbox::session::{ObservedContainer, ObservedNetwork};
use crate::sandbox::tools::wait_for_stop;

/// Wrapper that records the exec root pid, runs the user command, and removes the pid file.
const EXEC_WRAPPER: &str =
    r#"printf '%s\n' "$$" > "$1"; /bin/bash -lc "$2"; status=$?; rm -f "$1"; exit "$status""#;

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
    /// Container-local pid file for the command process tree.
    pub pid_file: String,
}

impl ExecSpec {
    /// Tool execution spec running `command` through the process-tree wrapper.
    pub(super) fn tool(
        container: impl Into<String>,
        user: impl Into<String>,
        working_dir: impl Into<String>,
        env: Vec<String>,
        command: &str,
    ) -> Self {
        let pid_file = format!("/tmp/.runtide-exec-{}.pid", uuid::Uuid::now_v7().simple());
        Self {
            container: container.into(),
            command: vec![
                "/bin/bash".to_owned(),
                "-lc".to_owned(),
                EXEC_WRAPPER.to_owned(),
                "runtide-exec".to_owned(),
                pid_file.clone(),
                command.to_owned(),
            ],
            user: Some(user.into()),
            working_dir: Some(working_dir.into()),
            env: Some(env),
            pid_file,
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
            pid_file: pid_file.to_owned(),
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
}

/// Container metadata observed by inspect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ContainerInspect {
    /// Whether the container is running.
    pub running: bool,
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
            let ExecProcess { mut output, exit } = process;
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

/// Result of one tool exec after timeout/cancel handling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ExecCompletion {
    /// Command exited with the given code.
    Exited(i32),
    /// Command exceeded its timeout; its process tree was killed.
    TimedOut,
    /// Execution was cancelled; its process tree was killed.
    Cancelled,
    /// The runtime failed while the command was running.
    Failed(String),
}

/// Bounded captured output plus completion outcome.
#[derive(Debug)]
pub(super) struct CapturedExec {
    /// Captured stdout prefix.
    pub stdout: Vec<u8>,
    /// Captured stderr prefix.
    pub stderr: Vec<u8>,
    /// Total stdout bytes produced.
    pub stdout_total: u64,
    /// Total stderr bytes produced.
    pub stderr_total: u64,
    /// Exit/timeout/cancel/failure outcome.
    pub completion: ExecCompletion,
}

impl CapturedExec {
    /// Whether either stream exceeded the capture limit.
    pub(super) fn capture_truncated(&self, limit: usize) -> bool {
        self.stdout_total > limit as u64 || self.stderr_total > limit as u64
    }
}

#[derive(Default)]
struct Capture {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    stdout_total: u64,
    stderr_total: u64,
}

impl Capture {
    fn push(&mut self, chunk: ExecChunk, limit: usize) {
        match chunk {
            ExecChunk::Stdout(bytes) => {
                self.stdout_total = self.stdout_total.saturating_add(bytes.len() as u64);
                append_bounded(&mut self.stdout, &bytes, limit);
            }
            ExecChunk::Stderr(bytes) => {
                self.stderr_total = self.stderr_total.saturating_add(bytes.len() as u64);
                append_bounded(&mut self.stderr, &bytes, limit);
            }
        }
    }
}

fn append_bounded(buffer: &mut Vec<u8>, chunk: &[u8], limit: usize) {
    if buffer.len() >= limit {
        return;
    }
    let remaining = limit - buffer.len();
    buffer.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
}

/// Runs one tool exec, killing only the in-container process tree on timeout/cancel.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_exec(
    runtime: &dyn ContainerRuntime,
    spec: ExecSpec,
    timeout_ms: u64,
    stop: &mut watch::Receiver<bool>,
    capture_limit: usize,
    cleanup_timeout: Duration,
) -> Result<CapturedExec, RuntimeError> {
    if *stop.borrow() {
        return Ok(CapturedExec {
            stdout: Vec::new(),
            stderr: Vec::new(),
            stdout_total: 0,
            stderr_total: 0,
            completion: ExecCompletion::Cancelled,
        });
    }
    let ExecProcess {
        mut output,
        mut exit,
    } = runtime.start_exec(&spec).await?;
    let deadline_at = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
    let deadline = tokio::time::sleep_until(deadline_at);
    tokio::pin!(deadline);
    let mut stop_wait = stop.clone();
    let mut capture = Capture::default();
    let mut output_open = true;
    let mut exit_code: Option<Result<i64, RuntimeError>> = None;
    let mut outcome: Option<ExecCompletion> = None;
    loop {
        if exit_code.is_some() && !output_open {
            break;
        }
        tokio::select! {
            biased;
            chunk = output.next(), if output_open => {
                match chunk {
                    Some(Ok(chunk)) => capture.push(chunk, capture_limit),
                    Some(Err(error)) => {
                        outcome = Some(ExecCompletion::Failed(error.to_string()));
                        break;
                    }
                    None => output_open = false,
                }
            }
            result = exit.as_mut(), if exit_code.is_none() => {
                exit_code = Some(result);
            }
            () = &mut deadline => {
                outcome = Some(ExecCompletion::TimedOut);
                break;
            }
            () = wait_for_stop(&mut stop_wait) => {
                outcome = Some(ExecCompletion::Cancelled);
                break;
            }
        }
    }
    if outcome.is_none() {
        outcome = Some(match exit_code {
            Some(Ok(code)) => ExecCompletion::Exited(i32::try_from(code).unwrap_or(-1)),
            Some(Err(error)) => ExecCompletion::Failed(error.to_string()),
            None => ExecCompletion::Failed("exec ended without an exit status".to_owned()),
        });
    }
    let completion = outcome.unwrap_or(ExecCompletion::Failed("exec status missing".to_owned()));
    if matches!(
        completion,
        ExecCompletion::TimedOut | ExecCompletion::Cancelled
    ) {
        let kill = runtime.kill_exec(&spec.container, &spec.pid_file, cleanup_timeout);
        let _ = tokio::time::timeout(cleanup_timeout, kill).await;
    }
    Ok(CapturedExec {
        stdout: capture.stdout,
        stderr: capture.stderr,
        stdout_total: capture.stdout_total,
        stderr_total: capture.stderr_total,
        completion,
    })
}
