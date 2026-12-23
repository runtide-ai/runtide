// SPDX-License-Identifier: Apache-2.0

//! Embedded Rust harness base for local tools, durable replay, and HITL confirmation.

pub(crate) mod confirmation;
pub(crate) mod host;
pub(crate) mod recovery;
mod runner;
mod thinking;

pub use self::host::{CancelToken, InMemoryHost, PreviewFrame, RecordedUsage, UsageKind};
pub use self::runner::{
    AgentRunner, ConfirmationDecision, ConfirmationHandler, RunOutcome, RunnerError,
    ToolConfirmationRequest, ToolExecutionResult, ToolExecutor,
};
