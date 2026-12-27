// SPDX-License-Identifier: Apache-2.0

//! Structured background task supervision for the long-running server.

use std::future::Future;
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use ma_harness::registry::HarnessRegistry;
use tokio::sync::watch;
use tokio::task::{JoinError, JoinHandle};

use crate::harness::registry_loader;
use crate::serve_runtime::error::TaskExitError;

/// Stable task name for the supervised harness dispatcher.
pub(crate) const HARNESS_DISPATCHER_TASK: &str = "harness_dispatcher";

/// A tracked background task that finished while the server was running.
#[derive(Debug)]
pub struct BackgroundTaskExit {
    /// Stable task name.
    pub name: &'static str,
    /// Join result; panics and normal early returns are both unexpected.
    pub result: Result<(), JoinError>,
}

impl BackgroundTaskExit {
    /// Converts an unexpected task exit into the server error returned before
    /// remaining infrastructure is torn down.
    #[must_use]
    pub fn into_error(self) -> TaskExitError {
        match self.result {
            Ok(()) => TaskExitError::Exited { name: self.name },
            Err(error) if error.is_panic() => TaskExitError::Panicked {
                name: self.name,
                source: error,
            },
            Err(error) => TaskExitError::Failed {
                name: self.name,
                source: error,
            },
        }
    }
}

/// Tracks every background task registered with the server supervisor so a
/// premature exit stops the server and shutdown aborts and joins all handles.
/// The harness dispatcher is tracked separately so shutdown drains it
/// gracefully before aborting the remaining background tasks.
#[derive(Debug)]
pub struct BackgroundTasks {
    shutdown: watch::Receiver<bool>,
    handles: Vec<(&'static str, JoinHandle<()>)>,
    dispatcher: Option<SupervisedDispatcher>,
}

#[derive(Debug)]
struct SupervisedDispatcher {
    name: &'static str,
    state: DispatcherState,
}

#[derive(Debug)]
enum DispatcherState {
    Running(JoinHandle<()>),
    Exited,
}

impl BackgroundTasks {
    /// Creates a supervisor whose tasks observe `shutdown`.
    #[must_use]
    pub fn new(shutdown: watch::Receiver<bool>) -> Self {
        Self {
            shutdown,
            handles: Vec::new(),
            dispatcher: None,
        }
    }

    /// Registers the harness dispatcher task under the stable `harness_dispatcher` name.
    pub fn track_dispatcher(&mut self, handle: JoinHandle<()>) {
        self.dispatcher = Some(SupervisedDispatcher {
            name: HARNESS_DISPATCHER_TASK,
            state: DispatcherState::Running(handle),
        });
    }

    /// Spawns a future and tracks its handle under `name`.
    pub fn spawn<F>(&mut self, name: &'static str, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.handles.push((name, tokio::spawn(future)));
    }

    /// Resolves when any tracked task finishes during normal server operation.
    ///
    /// Tracks finished handles out of the set so shutdown only aborts and
    /// joins tasks that are still running. The harness dispatcher is polled
    /// once and its completed state is retained so shutdown does not poll it
    /// again.
    pub async fn next_exit(&mut self) -> BackgroundTaskExit {
        std::future::poll_fn(|cx| {
            for index in 0..self.handles.len() {
                let (_, handle) = &mut self.handles[index];
                if let Poll::Ready(result) = Pin::new(handle).poll(cx) {
                    let (name, _) = self.handles.swap_remove(index);
                    return Poll::Ready(BackgroundTaskExit { name, result });
                }
            }
            if let Some(dispatcher) = &mut self.dispatcher {
                let ready = match &mut dispatcher.state {
                    DispatcherState::Running(handle) => match Pin::new(handle).poll(cx) {
                        Poll::Ready(result) => Some(result),
                        Poll::Pending => None,
                    },
                    DispatcherState::Exited => None,
                };
                if let Some(result) = ready {
                    let name = dispatcher.name;
                    dispatcher.state = DispatcherState::Exited;
                    return Poll::Ready(BackgroundTaskExit { name, result });
                }
            }
            Poll::Pending
        })
        .await
    }

    /// Spawns a shutdown-aware periodic loop with `MissedTickBehavior::Delay`.
    pub fn spawn_periodic<F, Fut>(&mut self, name: &'static str, interval: Duration, mut tick: F)
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let mut shutdown = self.shutdown.clone();
        self.spawn(name, async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                if *shutdown.borrow() {
                    break;
                }
                tokio::select! {
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        tick().await;
                    }
                }
            }
        });
    }

    /// Gracefully drains the harness dispatcher (when still running) and shuts
    /// down every registered harness driver.
    pub async fn shutdown_dispatcher(&mut self, registry: &HarnessRegistry) {
        match self.dispatcher.take() {
            Some(SupervisedDispatcher {
                state: DispatcherState::Running(mut handle),
                ..
            }) => {
                registry_loader::shutdown_harness(&mut handle, registry).await;
            }
            Some(SupervisedDispatcher {
                state: DispatcherState::Exited,
                ..
            }) => {
                registry_loader::shutdown_registry(registry).await;
            }
            None => {}
        }
    }

    /// Aborts every remaining background task and joins it, logging panics.
    ///
    /// A dispatcher that was not drained through [`Self::shutdown_dispatcher`]
    /// is aborted here so no task is left detached.
    pub async fn shutdown_all(&mut self) {
        if let Some(dispatcher) = self.dispatcher.take()
            && let DispatcherState::Running(handle) = dispatcher.state
        {
            handle.abort();
            if let Err(error) = handle.await {
                log_join_failure(dispatcher.name, &error);
            }
        }
        let handles = std::mem::take(&mut self.handles);
        for (_, handle) in &handles {
            handle.abort();
        }
        for (name, handle) in handles {
            if let Err(error) = handle.await {
                log_join_failure(name, &error);
            }
        }
    }
}

fn log_join_failure(name: &'static str, error: &JoinError) {
    if error.is_panic() {
        tracing::error!(task = name, %error, "background task panicked");
    } else if !error.is_cancelled() {
        tracing::warn!(task = name, %error, "background task join failed");
    }
}
