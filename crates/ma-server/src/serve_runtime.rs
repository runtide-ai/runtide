// SPDX-License-Identifier: Apache-2.0

//! Long-running server assembly, supervised background workers, and shutdown handling.

mod assembly;
mod error;
mod http_listener;
pub mod isolation;
mod supervisor;
mod tasks;
mod workers;

pub use assembly::ServerAssembly;
pub use error::{ServeRuntimeError, TaskExitError};
pub use supervisor::RunningServer;
pub use tasks::{BackgroundTaskExit, BackgroundTasks};
