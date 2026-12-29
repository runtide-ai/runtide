// SPDX-License-Identifier: Apache-2.0

//! Local persistent bash shell: process-group lifetime, anchor/watchdog guards, and kill path.

use std::process::Stdio;
use std::sync::Arc;

use async_trait::async_trait;
use futures_util::stream;
use serde_json::Value;
use tokio::process::Command;
use tokio::sync::{Mutex, mpsc, oneshot, watch};

use super::contract::ToolExecution;
use super::local::LocalSandbox;
use super::paths::rewrite_workspace_paths;
use super::shell::{
    ShellChunk, ShellExitFuture, ShellKiller, ShellOutput, ShellProcess, ShellSpawned, ShellSpawner,
};
use super::tools::{collect_descendants, kill_tracked_descendants};

const DEFAULT_PATH: &str = "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin";

pub(super) async fn set_private_dir(path: &std::path::Path) -> Result<(), super::SandboxError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).await?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

impl LocalSandbox {
    pub(super) async fn bash_tool(
        &self,
        input: &Value,
        stop: &mut watch::Receiver<bool>,
    ) -> ToolExecution {
        if let Some(command) = input.get("command").and_then(Value::as_str) {
            match rewrite_workspace_paths(command, &self.root) {
                Ok(Some(rewritten)) => {
                    let mut rewritten_input = input.clone();
                    rewritten_input["command"] = Value::String(rewritten);
                    return self
                        .shell
                        .bash(self, &rewritten_input, self.options.bash_timeout_ms, stop)
                        .await;
                }
                Ok(None) => {}
                Err(error) => return ToolExecution::error(error),
            }
        }
        self.shell
            .bash(self, input, self.options.bash_timeout_ms, stop)
            .await
    }
}

struct LocalGuard {
    pgid: Option<i32>,
    shell_pid: i32,
    anchor: Option<tokio::process::Child>,
    anchor_stdin: Option<tokio::process::ChildStdin>,
    watchdog: Option<tokio::process::Child>,
    watchdog_stdin: Option<tokio::process::ChildStdin>,
}

impl LocalGuard {
    fn signal_group(&self) {
        #[cfg(unix)]
        if let Some(pgid) = self.pgid {
            let _ = nix::sys::signal::killpg(
                nix::unistd::Pid::from_raw(pgid),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
        #[cfg(not(unix))]
        let _ = self.pgid;
    }

    async fn terminate(mut self) {
        let descendants = collect_descendants(Some(self.shell_pid)).await;
        self.signal_group();
        kill_tracked_descendants(&descendants);
        self.signal_group();
        disarm_watchdog(self.watchdog.take(), self.watchdog_stdin.take()).await;
        self.anchor_stdin.take();
        if let Some(mut anchor) = self.anchor.take() {
            let _ = anchor.start_kill();
            let _ = anchor.wait().await;
        }
        self.pgid = None;
    }
}

impl Drop for LocalGuard {
    fn drop(&mut self) {
        self.signal_group();
        if let Some(mut watchdog) = self.watchdog.take() {
            let _ = watchdog.start_kill();
        }
        drop(self.watchdog_stdin.take());
    }
}

/// Stops the watchdog guard before its stdin closes. The watchdog kills the shell process group
/// with a pgid captured at spawn time when stdin reaches EOF, so it is killed and reaped while
/// stdin is still open; closing stdin first would let it race teardown and signal a stale
/// process-group id the kernel may have already recycled.
pub(super) async fn disarm_watchdog(
    watchdog: Option<tokio::process::Child>,
    watchdog_stdin: Option<tokio::process::ChildStdin>,
) {
    if let Some(mut watchdog) = watchdog {
        let _ = watchdog.start_kill();
        let _ = watchdog.wait().await;
    }
    drop(watchdog_stdin);
}

struct LocalShellKiller {
    guard: Mutex<Option<LocalGuard>>,
}

#[async_trait]
impl ShellKiller for LocalShellKiller {
    async fn kill(&self) {
        let state = self.guard.lock().await.take();
        if let Some(state) = state {
            state.terminate().await;
        }
    }

    fn kill_now(&self) {
        if let Ok(mut state) = self.guard.try_lock()
            && let Some(state) = state.as_mut()
        {
            state.signal_group();
        }
    }
}

struct SpawnedLocal {
    child: tokio::process::Child,
    anchor: Option<tokio::process::Child>,
    anchor_stdin: Option<tokio::process::ChildStdin>,
    watchdog: tokio::process::Child,
    watchdog_stdin: Option<tokio::process::ChildStdin>,
    pgid: i32,
}

async fn spawn_local_processes(sandbox: &LocalSandbox) -> Result<SpawnedLocal, String> {
    tokio::fs::create_dir_all(sandbox.root.join(".tmp"))
        .await
        .map_err(|error| format!("failed to prepare sandbox tmp: {error}"))?;
    let mut anchor = Command::new("/bin/bash");
    anchor
        .arg("-c")
        .arg("read -r _")
        .current_dir(&sandbox.root)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .env_clear()
        .env("PATH", DEFAULT_PATH)
        .kill_on_drop(true);
    #[cfg(unix)]
    anchor.process_group(0);
    let mut anchor = anchor
        .spawn()
        .map_err(|error| format!("failed to start sandbox process guard: {error}"))?;
    let anchor_stdin = anchor.stdin.take();
    let pgid = anchor
        .id()
        .map(|id| id as i32)
        .ok_or_else(|| "sandbox process guard has no PID".to_owned())?;
    let mut watchdog_command = Command::new("/bin/bash");
    watchdog_command
        .args([
            "--noprofile",
            "--norc",
            "-c",
            &format!("read; kill -KILL -- -{pgid}"),
        ])
        .current_dir("/")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .env_clear()
        .kill_on_drop(true);
    #[cfg(unix)]
    watchdog_command.process_group(0);
    let mut watchdog = match watchdog_command.spawn() {
        Ok(child) => child,
        Err(error) => {
            signal_pgid(pgid);
            let _ = anchor.start_kill();
            let _ = anchor.wait().await;
            return Err(format!("failed to start sandbox watchdog: {error}"));
        }
    };
    let watchdog_stdin = watchdog.stdin.take();
    let mut command = Command::new("/bin/bash");
    command
        .args(["--noprofile", "--norc"])
        .current_dir(&sandbox.root)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env_clear()
        .env("PATH", DEFAULT_PATH)
        .env("HOME", &sandbox.root)
        .env("PWD", &sandbox.root)
        .env("TMPDIR", sandbox.root.join(".tmp"))
        .env("TERM", "dumb")
        .env("PS1", "")
        .env("PS2", "")
        .env("HISTFILE", "")
        .kill_on_drop(false);
    #[cfg(unix)]
    command.process_group(pgid);
    match command.spawn() {
        Ok(child) => Ok(SpawnedLocal {
            child,
            anchor: Some(anchor),
            anchor_stdin,
            watchdog,
            watchdog_stdin,
            pgid,
        }),
        Err(error) => {
            signal_pgid(pgid);
            let _ = anchor.start_kill();
            let _ = anchor.wait().await;
            disarm_watchdog(Some(watchdog), watchdog_stdin).await;
            Err(format!("failed to start bash: {error}"))
        }
    }
}

fn signal_pgid(pgid: i32) {
    #[cfg(unix)]
    let _ = nix::sys::signal::killpg(
        nix::unistd::Pid::from_raw(pgid),
        nix::sys::signal::Signal::SIGKILL,
    );
    #[cfg(not(unix))]
    let _ = pgid;
}

fn spawn_reader<R>(
    pipe: Option<R>,
    wrap: fn(Vec<u8>) -> ShellChunk,
    sender: mpsc::Sender<Result<ShellChunk, String>>,
) -> tokio::task::JoinHandle<()>
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let Some(mut pipe) = pipe else {
            return;
        };
        let mut buffer = [0u8; 8192];
        loop {
            match tokio::io::AsyncReadExt::read(&mut pipe, &mut buffer).await {
                Ok(0) => return,
                Ok(read) => {
                    if sender
                        .send(Ok(wrap(buffer[..read].to_vec())))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                Err(error) => {
                    let _ = sender
                        .send(Err(format!("bash output read failed: {error}")))
                        .await;
                    return;
                }
            }
        }
    })
}

#[async_trait]
impl ShellSpawner for LocalSandbox {
    async fn spawn_shell(&self) -> Result<ShellSpawned, String> {
        let SpawnedLocal {
            mut child,
            anchor,
            anchor_stdin,
            watchdog,
            watchdog_stdin,
            pgid,
        } = spawn_local_processes(self).await?;
        let shell_pid = child.id().map(|id| id as i32).unwrap_or(pgid);
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| "bash shell stdin pipe unavailable".to_owned())?;
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let (sender, receiver) = mpsc::channel::<Result<ShellChunk, String>>(64);
        let stdout_tx = sender.clone();
        let stderr_tx = sender.clone();
        drop(sender);
        let stdout_reader = spawn_reader(stdout, ShellChunk::Stdout, stdout_tx);
        let stderr_reader = spawn_reader(stderr, ShellChunk::Stderr, stderr_tx);
        let output: ShellOutput = Box::pin(stream::unfold(receiver, |mut receiver| async move {
            let item = receiver.recv().await?;
            Some((item, receiver))
        }));
        let (exit_tx, exit_rx) = oneshot::channel();
        tokio::spawn(async move {
            let result = match child.wait().await {
                Ok(status) => Ok(status.code().unwrap_or(-1)),
                Err(error) => Err(format!("bash wait failed: {error}")),
            };
            let _ = exit_tx.send(result);
            let _ = stdout_reader.await;
            let _ = stderr_reader.await;
        });
        let exit: ShellExitFuture = Box::pin(async move {
            exit_rx
                .await
                .unwrap_or_else(|_| Err("bash shell exit monitor ended".to_owned()))
        });
        let killer = Arc::new(LocalShellKiller {
            guard: Mutex::new(Some(LocalGuard {
                pgid: Some(pgid),
                shell_pid,
                anchor,
                anchor_stdin,
                watchdog: Some(watchdog),
                watchdog_stdin,
            })),
        });
        Ok(ShellSpawned {
            process: ShellProcess {
                stdin: Box::pin(stdin),
                output,
                exit,
            },
            killer,
        })
    }
}
