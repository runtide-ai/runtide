// SPDX-License-Identifier: Apache-2.0

//! Self-hosted work queue, worker claims, heartbeats, and session credentials.

mod access;
mod auth;
mod fence;
mod heartbeat;
mod manage;
mod poll;
mod queue;
mod reaper;
mod types;

pub use fence::{
    SessionFenceToken, SessionFenceWork, heartbeat_lease_live, session_fence_live,
    session_fence_state_allowed,
};
pub(crate) use fence::{check_session_fence_tx, check_session_memory_fence_tx};
pub use reaper::DEFAULT_EXPIRED_STOPPING_BATCH;
pub use types::{
    DEFAULT_HEARTBEAT_TTL_SECONDS, EnvironmentWorkRow, STOPPING_GRACE_SECONDS, SessionFence,
    SessionTokenAuth, WorkHeartbeat, WorkQueueStats,
};

pub(super) const WORK_COLUMNS: &str = "id, workspace_id, environment_id, data_type, data_id, state, \
    metadata, claim_generation, claim_worker_id, claimed_at, acknowledged_at, started_at, \
    latest_heartbeat_at, stop_requested_at, stopped_at, heartbeat_ttl_seconds, revision, \
    created_at, updated_at";

// Keep the interval literal aligned with STOPPING_GRACE_SECONDS; the unit tests
// assert the two stay in sync.
pub(crate) const STOPPING_ACTIVE_PREDICATE: &str = "state = 'stopping' AND \
    (stop_requested_at IS NULL OR stop_requested_at + interval '300 seconds' > now())";

pub(super) const HEARTBEAT_PREDICATE: &str = "(state IN ('starting', 'active') \
    AND COALESCE(latest_heartbeat_at, acknowledged_at, claimed_at) IS NOT NULL \
    AND COALESCE(latest_heartbeat_at, acknowledged_at, claimed_at) \
        + (heartbeat_ttl_seconds * interval '1 second') <= $4)";

#[cfg(test)]
mod tests;
