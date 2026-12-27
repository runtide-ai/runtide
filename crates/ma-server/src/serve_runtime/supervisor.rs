// SPDX-License-Identifier: Apache-2.0

//! Supervision and ordered teardown of a running server.

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use ma_harness::registry::HarnessRegistry;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::observability;
use crate::serve_runtime::error::ServeRuntimeError;
use crate::serve_runtime::tasks::BackgroundTasks;

const HTTP_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
const OBSERVABILITY_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// Supervises the running HTTP server, background tasks, and harness dispatcher.
///
/// The dispatcher is registered with [`BackgroundTasks`] so a premature exit
/// (panic or early return) is fatal while the server is serving. Shutdown
/// signals and fatal exits follow the same ordered teardown: signal the watch
/// channel, wait for the HTTP server, gracefully drain the dispatcher, abort
/// and join the remaining background tasks, then flush observability.
pub struct RunningServer {
    server: JoinHandle<std::io::Result<()>>,
    shutdown_tx: watch::Sender<bool>,
    background_tasks: BackgroundTasks,
    registry: Arc<HarnessRegistry>,
}

impl fmt::Debug for RunningServer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RunningServer")
            .field("background_tasks", &self.background_tasks)
            .finish_non_exhaustive()
    }
}

impl RunningServer {
    /// Creates a supervised server from already-started components and
    /// registers `dispatcher` under the `harness_dispatcher` task name.
    #[must_use]
    pub fn new(
        server: JoinHandle<std::io::Result<()>>,
        mut background_tasks: BackgroundTasks,
        shutdown_tx: watch::Sender<bool>,
        dispatcher: JoinHandle<()>,
        registry: Arc<HarnessRegistry>,
    ) -> Self {
        background_tasks.track_dispatcher(dispatcher);
        Self {
            server,
            shutdown_tx,
            background_tasks,
            registry,
        }
    }

    /// Waits for the HTTP server, a background task (including the harness
    /// dispatcher), or `shutdown_signal`, then performs ordered teardown.
    ///
    /// A background or dispatcher exit returns the task error naming the task.
    /// An intentional shutdown returns `Ok(())` when the HTTP server stops
    /// cleanly, even though the dispatcher exits as part of teardown.
    pub async fn run_until<F>(mut self, shutdown_signal: F) -> Result<(), ServeRuntimeError>
    where
        F: Future<Output = ()> + Send,
    {
        let result = self.await_server_or_shutdown(shutdown_signal).await;
        self.teardown().await;
        result
    }

    async fn await_server_or_shutdown<F>(
        &mut self,
        shutdown_signal: F,
    ) -> Result<(), ServeRuntimeError>
    where
        F: Future<Output = ()> + Send,
    {
        tokio::pin!(shutdown_signal);
        tokio::select! {
            result = &mut self.server => join_server(result),
            () = &mut shutdown_signal => {
                let _ = self.shutdown_tx.send(true);
                finish_server_shutdown(&mut self.server).await
            }
            exit = self.background_tasks.next_exit() => {
                let _ = self.shutdown_tx.send(true);
                let task_error = exit.into_error();
                match finish_server_shutdown(&mut self.server).await {
                    Ok(()) => Err(ServeRuntimeError::TaskExit(task_error)),
                    Err(error) => Err(ServeRuntimeError::TaskExitAndHttpShutdown {
                        task: task_error,
                        http: Box::new(error),
                    }),
                }
            }
        }
    }

    async fn teardown(&mut self) {
        let _ = self.shutdown_tx.send(true);
        self.background_tasks
            .shutdown_dispatcher(&self.registry)
            .await;
        self.background_tasks.shutdown_all().await;
        observability::shutdown(OBSERVABILITY_SHUTDOWN_TIMEOUT).await;
    }
}

async fn finish_server_shutdown(
    server: &mut JoinHandle<std::io::Result<()>>,
) -> Result<(), ServeRuntimeError> {
    match tokio::time::timeout(HTTP_SHUTDOWN_TIMEOUT, &mut *server).await {
        Ok(result) => join_server(result),
        Err(_) => {
            tracing::warn!(
                "graceful shutdown timed out after {}s; aborting open connections",
                HTTP_SHUTDOWN_TIMEOUT.as_secs()
            );
            server.abort();
            let _ = server.await;
            Ok(())
        }
    }
}

fn join_server(
    result: Result<Result<(), std::io::Error>, tokio::task::JoinError>,
) -> Result<(), ServeRuntimeError> {
    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(ServeRuntimeError::HttpServe(error)),
        Err(error) => Err(ServeRuntimeError::HttpJoin(error)),
    }
}
