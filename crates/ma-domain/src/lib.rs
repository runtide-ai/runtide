// SPDX-License-Identifier: Apache-2.0

//! Pure domain state machines for Managed Agents sessions and work items.
//!
//! Every rule here is a function of inputs alone: no I/O, no clock, no
//! database. The storage and HTTP layers translate their outcomes into
//! transactions and responses.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

pub mod authorization;
pub mod digest;
pub mod identity;
pub mod multiagent;
pub mod net;
pub mod outcome;
pub mod session;
pub mod skills;
pub mod work;
pub mod worker_contract;
pub mod worker_launch;

pub use digest::sha256_hex;
pub use identity::{
    AuthContext, AuthSource, Binding, ErrorCode, Principal, Scope, UserAuthContext, WorkspaceId,
};
pub use net::is_global_ip;
pub use session::SessionStatus;
pub use skills::sanitize_skill_directory;
pub use work::WorkState;
pub use worker_contract::{
    DeploymentProfile, SandboxProvider, WorkerInvocation, is_valid_launcher_credential_plaintext,
    mode_allows_only_owner,
};
pub use worker_launch::{
    LaunchBackoffConfig, LaunchTerminalReason, LauncherReportEvent, WorkerDesiredState,
    WorkerLaunchState,
};
