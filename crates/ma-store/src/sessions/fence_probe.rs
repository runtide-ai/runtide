// SPDX-License-Identifier: Apache-2.0

//! Bounded cross-workspace read-only probes for session claim fences.
//!
//! The fence monitor evaluates the same claim-fence predicates used by
//! single-workspace batch checks, but combines requested workspaces into one
//! query when the active database role can observe them. Forced workspace RLS
//! hides every workspace outside the active context, so this module detects an
//! RLS-scoped role and reports [`MultiWorkspaceFenceProbe::RlsScoped`] instead
//! of mistaking hidden rows for dead fences; callers then fall back to one
//! scoped check per workspace.

use sqlx::FromRow;
use time::OffsetDateTime;

use crate::work::{SessionFence, SessionFenceToken, SessionFenceWork, session_fence_live};
use crate::{Store, StoreError};

/// Maximum number of workspaces sent to one cross-workspace fence query.
pub const FENCE_PROBE_MAX_WORKSPACES_PER_BATCH: usize = 32;

/// One workspace's fences in a multi-workspace liveness probe.
#[derive(Debug, Clone, Copy)]
pub struct WorkspaceFenceProbe<'a> {
    /// Workspace that owns every fence in `fences`.
    pub workspace_id: &'a str,
    /// Claim fences to evaluate for the workspace.
    pub fences: &'a [SessionFence],
}

/// Result of a multi-workspace fence probe.
#[derive(Debug)]
pub enum MultiWorkspaceFenceProbe {
    /// Alive booleans for every requested workspace, in input order.
    Checked(Vec<Vec<bool>>),
    /// The active role is subject to forced workspace RLS, so a single
    /// cross-workspace query cannot observe the requested workspaces.
    RlsScoped,
}

const MULTI_WORKSPACE_FENCE_SQL: &str = "\
SELECT u.idx, \
       (row_security_active('environment_work'::regclass) \
        OR row_security_active('session_tokens'::regclass)) AS rls_active, \
       w.state AS work_state, \
       w.claim_generation AS work_claim_generation, \
       w.data_id AS work_data_id, \
       w.latest_heartbeat_at, \
       w.acknowledged_at, \
       w.claimed_at, \
       w.heartbeat_ttl_seconds, \
       (t.id IS NOT NULL) AS token_exists, \
       t.revoked_at \
FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY \
     AS u(workspace_id, work_id, token_id, idx) \
LEFT JOIN environment_work w \
       ON w.workspace_id = u.workspace_id AND w.id = u.work_id \
LEFT JOIN session_tokens t \
       ON t.workspace_id = u.workspace_id AND t.id = u.token_id AND t.work_id = u.work_id";

#[derive(Debug, FromRow)]
struct MultiWorkspaceFenceRow {
    idx: i64,
    rls_active: bool,
    work_state: Option<String>,
    work_claim_generation: Option<i64>,
    work_data_id: Option<String>,
    latest_heartbeat_at: Option<OffsetDateTime>,
    acknowledged_at: Option<OffsetDateTime>,
    claimed_at: Option<OffsetDateTime>,
    heartbeat_ttl_seconds: Option<i32>,
    token_exists: bool,
    revoked_at: Option<OffsetDateTime>,
}

fn multi_workspace_row_alive(
    fence: &SessionFence,
    row: &MultiWorkspaceFenceRow,
    now: OffsetDateTime,
) -> bool {
    let (Some(state), Some(claim_generation), Some(data_id), Some(heartbeat_ttl_seconds)) = (
        row.work_state.as_deref(),
        row.work_claim_generation,
        row.work_data_id.as_deref(),
        row.heartbeat_ttl_seconds,
    ) else {
        return false;
    };
    let work = SessionFenceWork {
        state,
        claim_generation,
        data_id,
        latest_heartbeat_at: row.latest_heartbeat_at,
        acknowledged_at: row.acknowledged_at,
        claimed_at: row.claimed_at,
        heartbeat_ttl_seconds,
    };
    let token = if row.token_exists {
        SessionFenceToken::Present {
            revoked_at: row.revoked_at,
        }
    } else {
        SessionFenceToken::Missing
    };
    session_fence_live(
        &work,
        fence.claim_generation,
        &fence.session_id,
        token,
        false,
        now,
    )
}

impl Store {
    /// Evaluates fences for several workspaces in one cross-workspace query.
    ///
    /// Callers bound the number of workspaces per call (see
    /// [`FENCE_PROBE_MAX_WORKSPACES_PER_BATCH`]). Only the requested workspace
    /// ids are joined, so unrelated workspaces are never read. When the active
    /// role is subject to forced workspace RLS, no rows outside the active
    /// context are visible and the method returns
    /// [`MultiWorkspaceFenceProbe::RlsScoped`] so the caller can run scoped
    /// per-workspace checks instead.
    pub async fn check_session_fences_multi_workspace(
        &self,
        probes: &[WorkspaceFenceProbe<'_>],
    ) -> Result<MultiWorkspaceFenceProbe, StoreError> {
        let total: usize = probes.iter().map(|probe| probe.fences.len()).sum();
        if total == 0 {
            return Ok(MultiWorkspaceFenceProbe::Checked(
                probes.iter().map(|_| Vec::new()).collect(),
            ));
        }
        let mut workspace_ids: Vec<&str> = Vec::with_capacity(total);
        let mut work_ids: Vec<&str> = Vec::with_capacity(total);
        let mut token_ids: Vec<&str> = Vec::with_capacity(total);
        let mut fences: Vec<&SessionFence> = Vec::with_capacity(total);
        for probe in probes {
            for fence in probe.fences {
                workspace_ids.push(probe.workspace_id);
                work_ids.push(fence.work_id.as_str());
                token_ids.push(fence.token_id.as_str());
                fences.push(fence);
            }
        }
        let mut conn = self.acquire_primary_conn().await?;
        let rows = sqlx::query_as::<_, MultiWorkspaceFenceRow>(MULTI_WORKSPACE_FENCE_SQL)
            .bind(&workspace_ids)
            .bind(&work_ids)
            .bind(&token_ids)
            .fetch_all(&mut *conn)
            .await?;
        if rows.iter().any(|row| row.rls_active) {
            return Ok(MultiWorkspaceFenceProbe::RlsScoped);
        }
        let now = OffsetDateTime::now_utc();
        let mut flat_alive = vec![false; fences.len()];
        for row in rows {
            let Some(index) = row
                .idx
                .checked_sub(1)
                .and_then(|index| usize::try_from(index).ok())
                .filter(|index| *index < fences.len())
            else {
                continue;
            };
            flat_alive[index] = multi_workspace_row_alive(fences[index], &row, now);
        }
        let mut checked = Vec::with_capacity(probes.len());
        let mut offset = 0;
        for probe in probes {
            let end = offset + probe.fences.len();
            checked.push(flat_alive[offset..end].to_vec());
            offset = end;
        }
        Ok(MultiWorkspaceFenceProbe::Checked(checked))
    }
}
