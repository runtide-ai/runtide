// SPDX-License-Identifier: Apache-2.0

//! Public work queue row, heartbeat, stats, and session credential types.

use ma_domain::{AuthContext, Binding, Principal, Scope, WorkState, WorkspaceId};
use time::OffsetDateTime;

use super::fence::{heartbeat_lease_live, session_fence_state_allowed};

/// Default heartbeat TTL issued on a new claim.
pub const DEFAULT_HEARTBEAT_TTL_SECONDS: i32 = 90;
/// Grace period before an abandoned `stopping` work item becomes `stopped`.
pub const STOPPING_GRACE_SECONDS: i64 = 300;

/// Stored environment work item.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct EnvironmentWorkRow {
    /// Work identifier (`work_...`).
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Target environment.
    pub environment_id: String,
    /// Queue item data type (`session`).
    pub data_type: String,
    /// Queue item data identifier.
    pub data_id: String,
    /// Lifecycle state.
    pub state: String,
    /// Free-form metadata map.
    pub metadata: serde_json::Value,
    /// Claim generation; rotates each time a claim is issued.
    pub claim_generation: i64,
    /// Worker id currently holding the claim.
    pub claim_worker_id: Option<String>,
    /// Claim timestamp.
    pub claimed_at: Option<OffsetDateTime>,
    /// Acknowledgement timestamp.
    pub acknowledged_at: Option<OffsetDateTime>,
    /// Start timestamp.
    pub started_at: Option<OffsetDateTime>,
    /// Latest heartbeat timestamp.
    pub latest_heartbeat_at: Option<OffsetDateTime>,
    /// Stop request timestamp.
    pub stop_requested_at: Option<OffsetDateTime>,
    /// Stop completion timestamp.
    pub stopped_at: Option<OffsetDateTime>,
    /// Heartbeat TTL in seconds.
    pub heartbeat_ttl_seconds: i32,
    /// Optimistic revision counter.
    pub revision: i64,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Result of a heartbeat transition.
#[derive(Debug, Clone, Copy)]
pub struct WorkHeartbeat {
    /// Server timestamp of the accepted heartbeat.
    pub last_heartbeat: OffsetDateTime,
    /// Whether the heartbeat extended an active/starting lease.
    pub lease_extended: bool,
    /// Current work state (`starting`, `active`, `stopping`, or `stopped`).
    pub state: &'static str,
    /// Effective heartbeat TTL in seconds.
    pub ttl_seconds: i32,
}

/// Work queue statistics for an environment.
#[derive(Debug, Clone, Copy)]
pub struct WorkQueueStats {
    /// Queued items without a worker claim.
    pub depth: i64,
    /// Queued items holding an outstanding worker claim.
    pub pending: i64,
    /// Oldest queued item creation timestamp.
    pub oldest_queued_at: Option<OffsetDateTime>,
    /// Total workers seen in the last 5 minutes.
    pub workers_total: i64,
    /// Workers seen in the last 30 seconds.
    pub workers_active: i64,
}

/// Authenticated session token projection joined with its work claim.
#[derive(Debug, Clone)]
pub struct SessionTokenAuth {
    /// Token record id.
    pub token_id: String,
    /// Workspace id.
    pub workspace_id: String,
    /// Bound session id.
    pub session_id: String,
    /// Bound work item id.
    pub work_id: String,
    /// Token claim generation.
    pub claim_generation: i64,
    /// Token revocation timestamp.
    pub revoked_at: Option<OffsetDateTime>,
    /// Environment of the bound work item.
    pub work_environment_id: String,
    /// Current work state.
    pub work_state: String,
    /// Current work claim generation.
    pub work_claim_generation: i64,
    /// Work claim timestamp.
    pub claimed_at: Option<OffsetDateTime>,
    /// Acknowledgement timestamp.
    pub acknowledged_at: Option<OffsetDateTime>,
    /// Latest heartbeat timestamp.
    pub latest_heartbeat_at: Option<OffsetDateTime>,
    /// Heartbeat TTL in seconds.
    pub heartbeat_ttl_seconds: i32,
    /// Stop completion timestamp.
    pub stopped_at: Option<OffsetDateTime>,
}

impl SessionTokenAuth {
    fn active(&self) -> bool {
        self.revoked_at.is_none() && self.claim_generation == self.work_claim_generation
    }

    fn allowed(&self, allow_stopping: bool, now: OffsetDateTime) -> bool {
        self.active()
            && session_fence_state_allowed(&self.work_state, allow_stopping)
            && heartbeat_lease_live(
                self.latest_heartbeat_at,
                self.acknowledged_at,
                self.claimed_at,
                self.heartbeat_ttl_seconds,
                now,
            )
    }

    /// Whether session-scoped API access is allowed: claim active, token
    /// current, and lease unexpired.
    pub fn session_access_allowed(&self, now: OffsetDateTime) -> bool {
        self.allowed(false, now)
    }

    /// Whether a session token may acknowledge its claimed work. The claim is
    /// still `queued` before acknowledgement, so it is allowed from `queued`
    /// through `active` while the issued lease is live.
    pub fn session_ack_allowed(&self, now: OffsetDateTime) -> bool {
        self.active()
            && matches!(
                WorkState::parse(&self.work_state),
                Some(WorkState::Queued | WorkState::Starting | WorkState::Active)
            )
            && heartbeat_lease_live(
                self.latest_heartbeat_at,
                self.acknowledged_at,
                self.claimed_at,
                self.heartbeat_ttl_seconds,
                now,
            )
    }

    /// Whether a session token may heartbeat its work claim. A graceful stop
    /// keeps heartbeating while the lease is live; the claim must still be active.
    pub fn session_heartbeat_allowed(&self, now: OffsetDateTime) -> bool {
        self.allowed(true, now)
    }

    /// Whether a session token may stop its work claim. Forced stop must remain
    /// possible after a graceful stop request moved the work to `stopping`.
    pub fn session_stop_allowed(&self, now: OffsetDateTime) -> bool {
        self.allowed(true, now)
    }

    /// Whether memory write-back is allowed. A graceful stop still permits the
    /// worker's bounded final memory sync before cleanup.
    pub fn session_memory_access_allowed(&self, now: OffsetDateTime) -> bool {
        self.allowed(true, now)
    }

    /// Converts an authenticated session token into an auth context.
    #[must_use]
    pub fn into_auth_context(self) -> AuthContext {
        AuthContext {
            workspace_id: WorkspaceId::new(self.workspace_id),
            principal: Principal::SessionClaim {
                work_id: self.work_id.clone(),
            },
            scopes: vec![Scope::SessionClaimed],
            binding: Binding::Session {
                session_id: self.session_id,
                work_id: self.work_id.clone(),
                token_id: self.token_id,
                claim_generation: self.claim_generation,
            },
        }
    }
}

/// Claim fence carried by authenticated session-token requests so writes can
/// re-check the token and claim generation inside their own transaction.
#[derive(Debug, Clone)]
pub struct SessionFence {
    /// Workspace id.
    pub workspace_id: String,
    /// Bound session id.
    pub session_id: String,
    /// Bound work item id.
    pub work_id: String,
    /// Token record id.
    pub token_id: String,
    /// Claim generation the token was issued for.
    pub claim_generation: i64,
}

impl SessionFence {
    /// Returns the fence for a session-claim auth context.
    #[must_use]
    pub fn from_auth(context: &AuthContext) -> Option<Self> {
        if !matches!(context.principal, Principal::SessionClaim { .. }) {
            return None;
        }
        match &context.binding {
            Binding::Session {
                session_id,
                work_id,
                token_id,
                claim_generation,
            } => Some(Self {
                workspace_id: context.workspace_id.as_str().to_owned(),
                session_id: session_id.clone(),
                work_id: work_id.clone(),
                token_id: token_id.clone(),
                claim_generation: *claim_generation,
            }),
            _ => None,
        }
    }
}
