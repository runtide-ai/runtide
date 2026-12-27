// SPDX-License-Identifier: Apache-2.0

//! Typed errors returned by server runtime assembly and supervision.

use thiserror::Error;

use crate::serve_runtime::isolation::IsolationError;
use crate::wiring::BackendConfigError;

/// A tracked background task exited while the server was still serving.
#[derive(Debug, Error)]
pub enum TaskExitError {
    /// The task returned normally without a shutdown request.
    #[error("background task {name} exited unexpectedly")]
    Exited {
        /// Stable task name.
        name: &'static str,
    },
    /// The task panicked.
    #[error("background task {name} panicked: {source}")]
    Panicked {
        /// Stable task name.
        name: &'static str,
        /// Join error carrying the panic payload.
        #[source]
        source: tokio::task::JoinError,
    },
    /// The task failed to join for a non-panic reason.
    #[error("background task {name} failed: {source}")]
    Failed {
        /// Stable task name.
        name: &'static str,
        /// Join error reported by the task.
        #[source]
        source: tokio::task::JoinError,
    },
}

/// Errors returned while assembling or supervising the long-running server.
#[derive(Debug, Error)]
pub enum ServeRuntimeError {
    /// Isolation startup marker reconciliation failed.
    #[error(transparent)]
    Isolation(#[from] IsolationError),
    /// Harness registry assembly failed.
    #[error("{0}")]
    Registry(String),
    /// Backend adapter or application state configuration failed.
    #[error(transparent)]
    Backend(#[from] BackendConfigError),
    /// A tracked background task (including the harness dispatcher) exited while serving.
    #[error(transparent)]
    TaskExit(#[from] TaskExitError),
    /// The HTTP server returned an I/O error.
    #[error("serve HTTP: {0}")]
    HttpServe(#[source] std::io::Error),
    /// The HTTP server task failed to join.
    #[error("server task failed: {0}")]
    HttpJoin(tokio::task::JoinError),
    /// A background task exit was followed by an HTTP shutdown failure.
    #[error("{task}; HTTP shutdown also failed after background task exit: {http}")]
    TaskExitAndHttpShutdown {
        /// The original background task failure.
        task: TaskExitError,
        /// The HTTP shutdown failure that followed.
        http: Box<ServeRuntimeError>,
    },
}
