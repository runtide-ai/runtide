// SPDX-License-Identifier: Apache-2.0

//! Pure domain state machines for Managed Agents sessions and work items.
//!
//! Every rule here is a function of inputs alone: no I/O, no clock, no
//! database. The storage and HTTP layers translate their outcomes into
//! transactions and responses.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

pub mod authorization;
pub mod identity;
pub mod net;
pub mod outcome;
pub mod session;
pub mod work;
pub mod worker_launch;

pub use identity::{
    AuthContext, AuthSource, Binding, ErrorCode, Principal, Scope, UserAuthContext, WorkspaceId,
};
pub use net::is_global_ip;
pub use session::SessionStatus;
pub use work::WorkState;
pub use worker_launch::{
    LaunchBackoffConfig, LaunchTerminalReason, LauncherReportEvent, WorkerDesiredState,
    WorkerLaunchState,
};
