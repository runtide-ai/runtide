// SPDX-License-Identifier: Apache-2.0

//! Deterministic server-side agent harness core.
//!
//! The crate owns canonical event construction, model context projection,
//! tool permission evaluation, retry classification, and the provider port.
//! Persistence and worker transport live outside this crate.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

#[cfg(feature = "acp")]
pub mod acp;
pub mod budget;
pub mod cache;
pub mod compaction;
pub mod content;
pub mod context;
pub mod driver;
pub mod events;
#[cfg(feature = "local-runner")]
pub mod local_runner;
pub mod loop_guard;
pub mod manifest;
#[cfg(feature = "mcp")]
pub mod mcp;
pub mod mcp_types;
pub mod media;
pub mod model;
mod model_usage;
pub mod native;
#[cfg(feature = "mcp")]
pub mod outbound;
pub mod outcome;
pub mod policy;
pub mod provider;
pub mod registry;
pub mod retry;
pub mod step_commit;
pub mod thinking;
pub mod truncation;

pub use thinking::{ThinkingContentBlock, ThinkingContentPolicy};

use serde_json::Value;
use thiserror::Error;

/// A persisted canonical session event, as read from the event store.
#[derive(Debug, Clone)]
pub struct StoredEvent {
    /// Per-session monotonic sequence.
    pub seq: i64,
    /// Event id.
    pub id: String,
    /// Thread association.
    pub thread_id: Option<String>,
    /// Event type (`user.message`, `agent.tool_use`, ...).
    pub event_type: String,
    /// Canonical wire payload.
    pub data: Value,
}

/// A canonical event ready to append.
#[derive(Debug, Clone)]
pub struct EventDraft {
    /// Event id.
    pub id: String,
    /// Event type.
    pub event_type: String,
    /// Canonical wire payload including `type`, `id`, and `processed_at`.
    pub payload: Value,
    /// Optional explicit thread association.
    pub thread_id: Option<String>,
}

/// Errors produced by the harness core.
#[derive(Debug, Error)]
pub enum HarnessError {
    /// Invalid persisted event or agent snapshot.
    #[error("invalid harness data: {0}")]
    InvalidData(String),
    /// Model context cannot be assembled because a tool call lacks a result.
    #[error("tool call {0} has no canonical result")]
    MissingToolResult(String),
    /// Unsupported content block for the current harness implementation.
    #[error("unsupported content block: {0}")]
    UnsupportedContent(String),
}

/// Converts a stored event into the harness view.
#[must_use]
pub fn stored_event(
    seq: i64,
    id: String,
    thread_id: Option<String>,
    event_type: String,
    data: Value,
) -> StoredEvent {
    StoredEvent {
        seq,
        id,
        thread_id,
        event_type,
        data,
    }
}

#[cfg(test)]
mod tests;
