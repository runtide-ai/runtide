// SPDX-License-Identifier: Apache-2.0

//! Shared shell capture state, live session tasks, and drop/cancel guard.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures_util::StreamExt;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use super::parser::{CommandCapture, CommandSnapshot};
use super::{
    BASH_SETUP, EXIT_DRAIN_TIMEOUT, SETUP_WRITE_TIMEOUT, ShellChunk, ShellKiller, ShellProcess,
    ShellSpawned,
};

struct SharedState {
    active: Option<CommandCapture>,
    exit: Option<Result<i32, String>>,
    transport_error: Option<String>,
    output_closed: bool,
    settled: bool,
    setup_pending: bool,
}

pub(super) struct ShellShared {
    state: std::sync::Mutex<SharedState>,
    changed: watch::Sender<u64>,
    gone: AtomicBool,
}

impl ShellShared {
    fn new() -> Self {
        let (changed, _) = watch::channel(0u64);
        Self {
            state: std::sync::Mutex::new(SharedState {
                active: None,
                exit: None,
                transport_error: None,
                output_closed: false,
                settled: false,
                setup_pending: true,
            }),
            changed,
            gone: AtomicBool::new(false),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, SharedState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn notify(&self) {
        self.changed
            .send_modify(|value| *value = value.wrapping_add(1));
    }

    pub(super) fn subscribe(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    pub(super) fn gone(&self) -> bool {
        self.gone.load(Ordering::SeqCst)
    }

    pub(super) fn mark_gone(&self) {
        self.gone.store(true, Ordering::SeqCst);
        self.notify();
    }

    pub(super) fn install_command(&self, capture: CommandCapture) {
        self.lock().active = Some(capture);
        self.notify();
    }

    fn push_chunk(&self, chunk: ShellChunk) {
        let mut state = self.lock();
        match chunk {
            ShellChunk::Stdout(bytes) => {
                if let Some(active) = state.active.as_mut() {
                    active.stdout.push(&bytes);
                }
            }
            ShellChunk::Stderr(mut bytes) => {
                if state.setup_pending {
                    match bytes.iter().position(|byte| *byte == 0) {
                        Some(index) => {
                            state.setup_pending = false;
                            bytes.drain(..=index);
                        }
                        None => bytes.clear(),
                    }
                }
                if !bytes.is_empty()
                    && let Some(active) = state.active.as_mut()
                {
                    active.stderr.push(&bytes);
                }
            }
        }
        drop(state);
        self.notify();
    }

    fn output_closed(&self) {
        self.lock().output_closed = true;
        self.notify();
    }

    fn output_error(&self, error: String) {
        let mut state = self.lock();
        if state.transport_error.is_none() {
            state.transport_error = Some(error);
        }
        state.output_closed = true;
        state.settled = true;
        self.gone.store(true, Ordering::SeqCst);
        drop(state);
        self.notify();
    }

    fn set_exit(&self, result: Result<i32, String>) {
        self.lock().exit = Some(result);
        self.gone.store(true, Ordering::SeqCst);
        self.notify();
    }

    fn set_settled(&self) {
        self.lock().settled = true;
        self.notify();
    }

    pub(super) fn is_complete(&self) -> bool {
        self.lock()
            .active
            .as_ref()
            .is_some_and(CommandCapture::complete)
    }

    pub(super) fn transport_error(&self) -> Option<String> {
        self.lock().transport_error.clone()
    }

    pub(super) fn exit_result(&self) -> Option<Result<i32, String>> {
        self.lock().exit.clone()
    }

    pub(super) fn settled(&self) -> bool {
        self.lock().settled
    }

    fn output_is_closed(&self) -> bool {
        self.lock().output_closed
    }

    pub(super) fn take_snapshot(&self) -> CommandSnapshot {
        let mut state = self.lock();
        let mut snapshot = state
            .active
            .take()
            .map(CommandCapture::into_snapshot)
            .unwrap_or_else(CommandSnapshot::empty);
        snapshot.transport_error = state.transport_error.clone();
        if snapshot.exit_code.is_none()
            && let Some(exit) = state.exit.clone()
        {
            match exit {
                Ok(code) => snapshot.exit_code = Some(code),
                Err(error) => {
                    if snapshot.transport_error.is_none() {
                        snapshot.transport_error = Some(error);
                    }
                }
            }
        }
        snapshot
    }

    pub(super) async fn wait_for_gone(shared: Arc<ShellShared>) {
        let mut changes = shared.subscribe();
        loop {
            if shared.gone() {
                return;
            }
            if changes.changed().await.is_err() {
                return;
            }
        }
    }

    async fn wait_output_closed(&self) {
        let mut changes = self.subscribe();
        loop {
            if self.output_is_closed() {
                return;
            }
            if changes.changed().await.is_err() {
                return;
            }
        }
    }
}

pub(super) struct ShellSession {
    pub(super) stdin: Pin<Box<dyn AsyncWrite + Send>>,
    pub(super) killer: Arc<dyn ShellKiller>,
    pub(super) shared: Arc<ShellShared>,
    tasks: Vec<JoinHandle<()>>,
    closed: bool,
}

impl ShellSession {
    pub(super) async fn start(spawned: ShellSpawned) -> Result<Self, String> {
        let ShellSpawned {
            process:
                ShellProcess {
                    stdin,
                    output,
                    exit,
                },
            killer,
        } = spawned;
        let shared = Arc::new(ShellShared::new());
        let pump_shared = Arc::clone(&shared);
        let pump = tokio::spawn(async move {
            let mut output = output;
            loop {
                match output.next().await {
                    Some(Ok(chunk)) => pump_shared.push_chunk(chunk),
                    Some(Err(error)) => {
                        pump_shared.output_error(error);
                        return;
                    }
                    None => {
                        pump_shared.output_closed();
                        return;
                    }
                }
            }
        });
        let monitor_shared = Arc::clone(&shared);
        let monitor_killer = Arc::clone(&killer);
        let monitor = tokio::spawn(async move {
            let result = exit.await;
            monitor_shared.set_exit(result);
            let _ =
                tokio::time::timeout(EXIT_DRAIN_TIMEOUT, monitor_shared.wait_output_closed()).await;
            monitor_killer.kill().await;
            let _ =
                tokio::time::timeout(EXIT_DRAIN_TIMEOUT, monitor_shared.wait_output_closed()).await;
            monitor_shared.set_settled();
        });
        let mut session = Self {
            stdin,
            killer,
            shared,
            tasks: vec![pump, monitor],
            closed: false,
        };
        let setup = tokio::time::timeout(SETUP_WRITE_TIMEOUT, async {
            session.stdin.write_all(BASH_SETUP.as_bytes()).await?;
            session.stdin.flush().await
        })
        .await;
        match setup {
            Ok(Ok(())) => Ok(session),
            Ok(Err(error)) => {
                session.close().await;
                Err(format!("failed to initialize bash shell: {error}"))
            }
            Err(_) => {
                session.close().await;
                Err("timed out initializing bash shell".to_owned())
            }
        }
    }

    pub(super) async fn close(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.shared.mark_gone();
        self.killer.kill().await;
        self.abort_tasks();
    }

    fn abort_tasks(&mut self) {
        for handle in self.tasks.drain(..) {
            handle.abort();
        }
    }
}

impl Drop for ShellSession {
    fn drop(&mut self) {
        if !self.closed {
            self.shared.mark_gone();
            self.killer.kill_now();
            self.abort_tasks();
        }
    }
}

pub(super) struct RunGuard {
    pub(super) shared: Arc<ShellShared>,
    pub(super) killer: Arc<dyn ShellKiller>,
    pub(super) armed: bool,
}

impl Drop for RunGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.shared.mark_gone();
        self.killer.kill_now();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let killer = Arc::clone(&self.killer);
            handle.spawn(async move { killer.kill().await });
        }
    }
}
