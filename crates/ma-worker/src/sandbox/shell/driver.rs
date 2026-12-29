// SPDX-License-Identifier: Apache-2.0

//! Persistent shell state machine, command driving, restart/Gone handling, and result format.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::io::AsyncWriteExt;
use tokio::sync::{Mutex, watch};
use tokio::time::Instant;

use super::super::contract::ToolExecution;
use super::super::tools::wait_for_stop;
use super::super::truncate;
use super::parser::{CommandCapture, CommandSnapshot};
use super::session::{RunGuard, ShellSession};
use super::{
    COMMAND_NOT_RUN, RESTARTED, SHELL_GONE, ShellSpawner, command_script, parse_bash_request,
};

enum SessionSlot {
    Alive(ShellSession),
    Gone,
}

#[derive(Default)]
struct ShellState {
    slot: Option<SessionSlot>,
}

enum WriteOutcome {
    Written,
    Failed(String),
    TimedOut,
    Cancelled,
    Gone,
}

enum WaitOutcome {
    Completed,
    TimedOut,
    Cancelled,
    TransportLost(String),
    Exited(Result<i32, String>),
}

enum BashOutcome {
    Completed,
    TimedOut,
    Cancelled,
    Exited,
    TransportLost(String),
}

/// Persistent bash session bound to one sandbox/claim.
pub(crate) struct PersistentShell {
    state: Mutex<ShellState>,
    workdir: PathBuf,
    max_output_bytes: usize,
}

impl std::fmt::Debug for PersistentShell {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PersistentShell")
            .field("workdir", &self.workdir)
            .field("max_output_bytes", &self.max_output_bytes)
            .finish_non_exhaustive()
    }
}

impl PersistentShell {
    /// Creates an idle shell holder. The shell process spawns lazily on the first command.
    pub(crate) fn new(workdir: PathBuf, max_output_bytes: usize) -> Self {
        Self {
            state: Mutex::new(ShellState::default()),
            workdir,
            max_output_bytes,
        }
    }

    /// Executes one `bash` tool request against this persistent shell.
    pub(crate) async fn bash(
        &self,
        spawner: &dyn ShellSpawner,
        input: &Value,
        default_timeout_ms: u64,
        stop: &mut watch::Receiver<bool>,
    ) -> ToolExecution {
        let request = match parse_bash_request(input, default_timeout_ms) {
            Ok(request) => request,
            Err(message) => return ToolExecution::error(message),
        };
        if *stop.borrow() {
            return ToolExecution::error("command cancelled");
        }
        let mut state = self.state.lock().await;
        if request.restart {
            self.close_slot(&mut state).await;
            if request.command.is_none() {
                return ToolExecution::ok(RESTARTED);
            }
        } else if let Some(result) = self.reject_if_gone(&mut state).await {
            return result;
        }
        let Some(command) = request.command.as_deref() else {
            return ToolExecution::error("bash command must not be empty");
        };
        if let Some(error) = self.ensure_session(&mut state, spawner).await {
            return ToolExecution::error(error);
        }
        let _active_exec = spawner.begin_exec();
        let outcome = {
            let Some(SessionSlot::Alive(session)) = state.slot.as_mut() else {
                return ToolExecution::error(COMMAND_NOT_RUN);
            };
            self.run_command(session, command, request.timeout_ms, stop)
                .await
        };
        if !matches!(outcome.outcome, BashOutcome::Completed) {
            state.slot = Some(SessionSlot::Gone);
        }
        format_result(
            &self.workdir,
            self.max_output_bytes,
            outcome.snapshot,
            outcome.outcome,
            request.timeout_ms,
        )
        .await
    }

    /// Closes a live shell and marks it permanently gone (used by sandbox cleanup).
    pub(crate) async fn close(&self) {
        let mut state = self.state.lock().await;
        self.close_slot(&mut state).await;
        state.slot = Some(SessionSlot::Gone);
    }

    /// Closes a live shell and forgets it so the next command lazily spawns a fresh shell
    /// (used only when the sandbox container/Pod itself is replaced administratively).
    pub(crate) async fn reset(&self) {
        let mut state = self.state.lock().await;
        self.close_slot(&mut state).await;
    }

    async fn close_slot(&self, state: &mut ShellState) {
        if let Some(SessionSlot::Alive(mut session)) = state.slot.take() {
            session.close().await;
        }
    }

    async fn reject_if_gone(&self, state: &mut ShellState) -> Option<ToolExecution> {
        let dead = match state.slot.as_ref() {
            Some(SessionSlot::Gone) => return Some(ToolExecution::error(COMMAND_NOT_RUN)),
            Some(SessionSlot::Alive(session)) => session.shared.gone(),
            None => false,
        };
        if dead {
            self.close_slot(state).await;
            state.slot = Some(SessionSlot::Gone);
            return Some(ToolExecution::error(COMMAND_NOT_RUN));
        }
        None
    }

    async fn ensure_session(
        &self,
        state: &mut ShellState,
        spawner: &dyn ShellSpawner,
    ) -> Option<String> {
        if matches!(state.slot, Some(SessionSlot::Alive(_))) {
            return None;
        }
        match spawner.spawn_shell().await {
            Ok(spawned) => match ShellSession::start(spawned).await {
                Ok(session) => {
                    state.slot = Some(SessionSlot::Alive(session));
                    None
                }
                Err(error) => Some(format!("bash shell setup failed: {error}")),
            },
            Err(error) => Some(format!("bash shell start failed: {error}")),
        }
    }

    async fn run_command(
        &self,
        session: &mut ShellSession,
        command: &str,
        timeout_ms: u64,
        stop: &mut watch::Receiver<bool>,
    ) -> CommandOutcome {
        let nonce = format!("__ANT_CMD_{}_DONE__", uuid::Uuid::now_v7().simple());
        let capture_limit = truncate::bash_capture_limit(self.max_output_bytes);
        session
            .shared
            .install_command(CommandCapture::new(&nonce, capture_limit));
        let mut guard = RunGuard {
            shared: Arc::clone(&session.shared),
            killer: Arc::clone(&session.killer),
            armed: true,
        };
        let script = command_script(&nonce, command);
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        let write = write_script(session, script.as_bytes(), deadline, stop).await;
        match write {
            WriteOutcome::Written => {}
            WriteOutcome::Failed(error) => {
                let snapshot = self.close_and_snapshot(session).await;
                guard.armed = false;
                return CommandOutcome {
                    snapshot: attach_transport_error(snapshot, error),
                    outcome: BashOutcome::TransportLost("bash shell input write failed".to_owned()),
                };
            }
            WriteOutcome::TimedOut => {
                let snapshot = self.close_and_snapshot(session).await;
                guard.armed = false;
                return CommandOutcome {
                    snapshot,
                    outcome: BashOutcome::TimedOut,
                };
            }
            WriteOutcome::Cancelled => {
                let snapshot = self.close_and_snapshot(session).await;
                guard.armed = false;
                return CommandOutcome {
                    snapshot,
                    outcome: BashOutcome::Cancelled,
                };
            }
            WriteOutcome::Gone => {
                let snapshot = self.close_and_snapshot(session).await;
                guard.armed = false;
                return CommandOutcome {
                    snapshot,
                    outcome: BashOutcome::Exited,
                };
            }
        }
        let wait = wait_for_command(&session.shared, deadline, stop).await;
        let outcome = match wait {
            WaitOutcome::Completed => {
                let snapshot = session.shared.take_snapshot();
                guard.armed = false;
                return CommandOutcome {
                    snapshot,
                    outcome: BashOutcome::Completed,
                };
            }
            WaitOutcome::TimedOut => BashOutcome::TimedOut,
            WaitOutcome::Cancelled => BashOutcome::Cancelled,
            WaitOutcome::TransportLost(error) => {
                let snapshot = self.close_and_snapshot(session).await;
                guard.armed = false;
                return CommandOutcome {
                    snapshot: attach_transport_error(snapshot, error.clone()),
                    outcome: BashOutcome::TransportLost(error),
                };
            }
            WaitOutcome::Exited(result) => {
                let snapshot = self.close_and_snapshot(session).await;
                guard.armed = false;
                let outcome = match &snapshot.transport_error {
                    Some(error) => BashOutcome::TransportLost(error.clone()),
                    None => {
                        let _ = result;
                        BashOutcome::Exited
                    }
                };
                return CommandOutcome { snapshot, outcome };
            }
        };
        let snapshot = self.close_and_snapshot(session).await;
        guard.armed = false;
        CommandOutcome { snapshot, outcome }
    }

    async fn close_and_snapshot(&self, session: &mut ShellSession) -> CommandSnapshot {
        let shared = Arc::clone(&session.shared);
        session.close().await;
        shared.take_snapshot()
    }
}

struct CommandOutcome {
    snapshot: CommandSnapshot,
    outcome: BashOutcome,
}

fn attach_transport_error(mut snapshot: CommandSnapshot, error: String) -> CommandSnapshot {
    if snapshot.transport_error.is_none() {
        snapshot.transport_error = Some(error);
    }
    snapshot
}

async fn write_script(
    session: &mut ShellSession,
    script: &[u8],
    deadline: Instant,
    stop: &mut watch::Receiver<bool>,
) -> WriteOutcome {
    let shared = Arc::clone(&session.shared);
    let stdin = &mut session.stdin;
    let write = async {
        stdin.write_all(script).await?;
        stdin.flush().await
    };
    tokio::pin!(write);
    let gone = super::session::ShellShared::wait_for_gone(shared);
    tokio::pin!(gone);
    let mut stop_wait = stop.clone();
    tokio::select! {
        result = &mut write => match result {
            Ok(()) => WriteOutcome::Written,
            Err(error) => WriteOutcome::Failed(error.to_string()),
        },
        () = &mut gone => WriteOutcome::Gone,
        () = tokio::time::sleep_until(deadline) => WriteOutcome::TimedOut,
        () = wait_for_stop(&mut stop_wait) => WriteOutcome::Cancelled,
    }
}

async fn wait_for_command(
    shared: &Arc<super::session::ShellShared>,
    deadline: Instant,
    stop: &mut watch::Receiver<bool>,
) -> WaitOutcome {
    let mut changes = shared.subscribe();
    let mut stop_wait = stop.clone();
    let deadline_sleep = tokio::time::sleep_until(deadline);
    tokio::pin!(deadline_sleep);
    loop {
        if shared.is_complete() {
            return WaitOutcome::Completed;
        }
        if let Some(error) = shared.transport_error() {
            return WaitOutcome::TransportLost(error);
        }
        if let Some(exit) = shared.exit_result()
            && shared.settled()
        {
            return WaitOutcome::Exited(exit);
        }
        tokio::select! {
            result = changes.changed() => {
                if result.is_err() {
                    let error = shared
                        .transport_error()
                        .unwrap_or_else(|| "bash shell session closed".to_owned());
                    return WaitOutcome::TransportLost(error);
                }
            }
            () = &mut deadline_sleep => return WaitOutcome::TimedOut,
            () = wait_for_stop(&mut stop_wait) => return WaitOutcome::Cancelled,
        }
    }
}

fn combine_streams(stdout: &[u8], stderr: &[u8]) -> String {
    let mut text = String::new();
    if !stdout.is_empty() {
        text.push_str(&String::from_utf8_lossy(stdout));
    }
    if !stderr.is_empty() {
        if !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
        text.push_str(&String::from_utf8_lossy(stderr));
    }
    text
}

async fn format_result(
    workdir: &Path,
    max_output_bytes: usize,
    snapshot: CommandSnapshot,
    outcome: BashOutcome,
    timeout_ms: u64,
) -> ToolExecution {
    let capture_limit = truncate::bash_capture_limit(max_output_bytes);
    let capture_truncated = snapshot.stdout_total > capture_limit as u64
        || snapshot.stderr_total > capture_limit as u64;
    let total_bytes = snapshot.stdout_total.saturating_add(snapshot.stderr_total);
    let text = truncate::bash_output(
        workdir,
        max_output_bytes,
        combine_streams(&snapshot.stdout, &snapshot.stderr),
        &snapshot.stdout,
        &snapshot.stderr,
        total_bytes,
        capture_truncated,
    )
    .await;
    match outcome {
        BashOutcome::Completed => {
            let code = snapshot.exit_code.unwrap_or(-1);
            if code == 0 {
                ToolExecution::ok(text)
            } else if text.is_empty() {
                ToolExecution::error(format!("command failed with exit code {code}"))
            } else {
                ToolExecution::error(format!("{text}\nexit code {code}"))
            }
        }
        BashOutcome::TimedOut => ToolExecution::error(if text.is_empty() {
            format!("command timed out after {timeout_ms} ms")
        } else {
            format!("command timed out after {timeout_ms} ms\n{text}")
        }),
        BashOutcome::Cancelled => ToolExecution::error(if text.is_empty() {
            "command cancelled".to_owned()
        } else {
            format!("command cancelled\n{text}")
        }),
        BashOutcome::Exited => {
            let code = snapshot.exit_code.unwrap_or(-1);
            let mut body = if text.is_empty() {
                "(no output)".to_owned()
            } else {
                text
            };
            body.push('\n');
            body.push_str(SHELL_GONE);
            if code == 0 {
                ToolExecution::ok(body)
            } else {
                ToolExecution::error(format!("{body}\nexit code {code}"))
            }
        }
        BashOutcome::TransportLost(error) => {
            let mut body = String::new();
            if !text.is_empty() {
                body.push_str(&text);
                body.push('\n');
            }
            body.push_str("bash shell transport failed: ");
            body.push_str(&error);
            body.push('\n');
            body.push_str(COMMAND_NOT_RUN);
            ToolExecution::error(body)
        }
    }
}
