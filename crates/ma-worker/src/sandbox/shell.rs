// SPDX-License-Identifier: Apache-2.0

//! Shared persistent bash session protocol used by every sandbox provider.
//!
//! A persistent `/bin/bash --noprofile --norc` process runs with pipes (never a PTY) for the
//! lifetime of one sandbox/claim. Commands are framed with a per-call random sentinel on file
//! descriptors 30/31 so state (cwd, environment, background jobs) survives across tool calls
//! while each call still gets its exact exit status and output. A shell that times out, is
//! cancelled, exits, or loses its transport is *gone*: calls are rejected until one passes
//! `restart: true`, which kills the old shell/background jobs and starts a fresh shell from the
//! original workdir and environment.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::Stream;
use serde_json::Value;

use super::contract::MAX_TOOL_TIMEOUT_MS;

mod driver;
mod parser;
mod session;

pub(crate) use driver::PersistentShell;

/// Shell setup: saves the output pipes on fds 30/31, detaches shell noise, and reports readiness
/// with a NUL byte on stderr so callers can ignore startup diagnostics.
pub(crate) const BASH_SETUP: &str = "exec 10>&- 11>&-; { exec 30>&10 31>&11; } >/dev/null 2>&1; exec >/dev/null 2>&1; command printf '\\0' >&31\n";
pub(super) const SHELL_GONE: &str = "[The shell is gone. Call bash with restart set to true to start a new one. It starts in the original working directory, without the old shell's variables, activated environments and background jobs.]";
pub(super) const COMMAND_NOT_RUN: &str = "[This command did not run, because the shell is gone. Call bash with restart set to true to start a new one. It starts in the original working directory, without the old shell's variables, activated environments and background jobs.]";
pub(super) const RESTARTED: &str = "bash session restarted";
pub(super) const EXIT_DRAIN_TIMEOUT: Duration = Duration::from_millis(200);
pub(super) const SETUP_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

/// One chunk of shell output stream data.
#[derive(Debug)]
pub(crate) enum ShellChunk {
    /// Standard output bytes.
    Stdout(Vec<u8>),
    /// Standard error bytes.
    Stderr(Vec<u8>),
}

/// Boxed shell output stream.
pub(crate) type ShellOutput = Pin<Box<dyn Stream<Item = Result<ShellChunk, String>> + Send>>;
/// Boxed shell exit-status future.
pub(crate) type ShellExitFuture = Pin<Box<dyn Future<Output = Result<i32, String>> + Send>>;

/// Spawned persistent shell transport.
pub(crate) struct ShellProcess {
    /// Interactive stdin writer.
    pub(crate) stdin: Pin<Box<dyn tokio::io::AsyncWrite + Send>>,
    /// Multiplexed stdout/stderr stream.
    pub(crate) output: ShellOutput,
    /// Process exit future.
    pub(crate) exit: ShellExitFuture,
}

/// Spawned shell plus its backend kill handle.
pub(crate) struct ShellSpawned {
    pub(crate) process: ShellProcess,
    pub(crate) killer: Arc<dyn ShellKiller>,
}

/// Backend-specific shell termination.
#[async_trait]
pub(crate) trait ShellKiller: Send + Sync {
    /// Kills the shell process and its background jobs.
    async fn kill(&self);
    /// Non-async best-effort kill used from drop paths without a runtime.
    fn kill_now(&self) {}
}

/// Backend runtime used by the shared persistent shell killer.
///
/// Implementors run the provider's bounded process-tree kill exec. The shared killer owns the
/// timeout and drop-path spawn semantics so every provider kills shells identically.
#[async_trait]
pub(super) trait ShellKillRuntime: Send + Sync {
    /// Runs the provider process-tree kill exec for `target` and `pid_file`.
    async fn kill_exec(&self, target: &str, pid_file: &str, timeout: Duration);
}

/// Shared persistent shell killer backed by a provider runtime.
pub(super) struct RuntimeShellKiller<R: ShellKillRuntime + ?Sized> {
    runtime: Arc<R>,
    target: String,
    pid_file: String,
    timeout: Duration,
}

impl<R: ShellKillRuntime + ?Sized> RuntimeShellKiller<R> {
    /// Creates a killer for `target`'s shell process tree recorded in `pid_file`.
    pub(super) fn new(
        runtime: Arc<R>,
        target: impl Into<String>,
        pid_file: String,
        timeout: Duration,
    ) -> Self {
        Self {
            runtime,
            target: target.into(),
            pid_file,
            timeout,
        }
    }
}

/// Runs a best-effort process-tree kill bounded by `timeout`.
pub(super) async fn kill_failed_shell_exec<R: ShellKillRuntime + ?Sized>(
    runtime: &Arc<R>,
    target: &str,
    pid_file: &str,
    timeout: Duration,
) {
    let _ = tokio::time::timeout(timeout, runtime.kill_exec(target, pid_file, timeout)).await;
}

#[async_trait]
impl<R: ShellKillRuntime + ?Sized + 'static> ShellKiller for RuntimeShellKiller<R> {
    async fn kill(&self) {
        kill_failed_shell_exec(&self.runtime, &self.target, &self.pid_file, self.timeout).await;
    }

    fn kill_now(&self) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let runtime = Arc::clone(&self.runtime);
        let target = self.target.clone();
        let pid_file = self.pid_file.clone();
        let timeout = self.timeout;
        handle.spawn(async move {
            kill_failed_shell_exec(&runtime, &target, &pid_file, timeout).await;
        });
    }
}

/// Backend-specific persistent shell creation.
#[async_trait]
pub(crate) trait ShellSpawner: Send + Sync {
    /// Starts one fresh persistent shell at the backend's original workdir and environment.
    async fn spawn_shell(&self) -> Result<ShellSpawned, String>;

    /// Marks one in-flight bash execution on the backend session container/Pod until dropped.
    ///
    /// Providers without persistent session containers return an inert guard.
    fn begin_exec(&self) -> ShellUseGuard {
        ShellUseGuard::inert()
    }
}

/// Releases an active bash execution lease when dropped, including cancellation and future drop.
pub(crate) struct ShellUseGuard {
    release: Option<Box<dyn FnOnce() + Send>>,
}

impl ShellUseGuard {
    /// Creates an inert guard that releases nothing.
    pub(crate) fn inert() -> Self {
        Self { release: None }
    }

    /// Creates a guard that runs `release` once on drop.
    pub(crate) fn new(release: impl FnOnce() + Send + 'static) -> Self {
        Self {
            release: Some(Box::new(release)),
        }
    }
}

impl Drop for ShellUseGuard {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            release();
        }
    }
}

pub(super) struct BashRequest {
    pub(super) command: Option<String>,
    pub(super) restart: bool,
    pub(super) timeout_ms: u64,
}

fn parse_timeout(input: &Value, default_timeout_ms: u64) -> Result<u64, String> {
    let default_timeout_ms = default_timeout_ms.clamp(1, MAX_TOOL_TIMEOUT_MS);
    match input.get("timeout_ms") {
        None | Some(Value::Null) => Ok(default_timeout_ms),
        Some(Value::Number(number)) => match number.as_u64() {
            Some(0) => Ok(default_timeout_ms),
            Some(ms) => Ok(ms.clamp(1, MAX_TOOL_TIMEOUT_MS)),
            None => Err("timeout_ms must be an integer".to_owned()),
        },
        Some(_) => Err("timeout_ms must be an integer".to_owned()),
    }
}

pub(super) fn parse_bash_request(
    input: &Value,
    default_timeout_ms: u64,
) -> Result<BashRequest, String> {
    let restart = match input.get("restart") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => return Err("restart must be a boolean".to_owned()),
    };
    let command = match input.get("command") {
        None | Some(Value::Null) => {
            if restart {
                None
            } else {
                return Err("bash requires a string command".to_owned());
            }
        }
        Some(Value::String(text)) => {
            if text.trim().is_empty() {
                if restart {
                    None
                } else {
                    return Err("bash command must not be empty".to_owned());
                }
            } else {
                Some(text.clone())
            }
        }
        Some(_) => return Err("bash requires a string command".to_owned()),
    };
    let timeout_ms = parse_timeout(input, default_timeout_ms)?;
    Ok(BashRequest {
        command,
        restart,
        timeout_ms,
    })
}

pub(super) fn command_script(nonce: &str, command: &str) -> String {
    let quoted = command.replace('\'', "'\\''");
    let (prefix, suffix) = nonce.split_at(nonce.len().min(8));
    let mut script = String::with_capacity(command.len() + nonce.len() * 2 + 512);
    script.push_str("\\builtin unset __ant_status; { \\builtin eval '{ :\n");
    script.push_str(&quoted);
    script.push_str(
        "\n\n}\n__ant_status=$?'; } </dev/null >&30 2>&31; ! \\builtin : \"${__ant_status=$?}\"\n",
    );
    script.push_str("__ant_status=${__ant_status-$?} && \\builtin printf '\\n%s%s%d\\n' ");
    script.push_str(prefix);
    script.push(' ');
    script.push_str(suffix);
    script.push_str(" \"$__ant_status\" >&31 && \\builtin printf '\\n%s%s%d\\n' ");
    script.push_str(prefix);
    script.push(' ');
    script.push_str(suffix);
    script.push_str(" 0 >&30 || \\builtin exit\n");
    script
}
