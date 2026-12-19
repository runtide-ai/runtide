// SPDX-License-Identifier: Apache-2.0

//! Session token authentication and claim fence liveness queries.

use time::OffsetDateTime;

use super::types::SessionTokenAuth;
use super::{SessionFence, SessionFenceToken, SessionFenceWork, session_fence_live};

use crate::{Store, StoreError};

const FENCE_BATCH_SQL: &str = "\
SELECT u.idx, \
       w.state AS work_state, \
       w.claim_generation AS work_claim_generation, \
       w.data_id AS work_data_id, \
       w.latest_heartbeat_at, \
       w.acknowledged_at, \
       w.claimed_at, \
       w.heartbeat_ttl_seconds, \
       (t.id IS NOT NULL) AS token_exists, \
       t.revoked_at \
FROM unnest($2::text[], $3::text[]) WITH ORDINALITY AS u(work_id, token_id, idx) \
LEFT JOIN environment_work w \
       ON w.workspace_id = $1 AND w.id = u.work_id \
LEFT JOIN session_tokens t \
       ON t.workspace_id = $1 AND t.id = u.token_id AND t.work_id = u.work_id";

#[derive(Debug, sqlx::FromRow)]
struct SessionFenceRow {
    state: String,
    claim_generation: i64,
    data_id: String,
    latest_heartbeat_at: Option<OffsetDateTime>,
    acknowledged_at: Option<OffsetDateTime>,
    claimed_at: Option<OffsetDateTime>,
    heartbeat_ttl_seconds: i32,
}

#[derive(Debug, sqlx::FromRow)]
struct BatchFenceRow {
    idx: i64,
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

fn batch_fence_row_alive(fence: &SessionFence, row: &BatchFenceRow, now: OffsetDateTime) -> bool {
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
    /// Authenticates a session token (`ma_st_...`) and joins claim state.
    ///
    /// Uses the pre-context security-definer lookup so it works under
    /// non-superuser RLS roles before a workspace context is established.
    pub async fn authenticate_session_token(
        &self,
        presented: &str,
    ) -> Result<Option<SessionTokenAuth>, StoreError> {
        self.authenticate_session_token_scoped(presented).await
    }

    /// Returns whether a session-token claim fence is still live (claim,
    /// generation, revocation, and lease expiry).
    pub async fn is_session_fence_alive(&self, fence: &SessionFence) -> Result<bool, StoreError> {
        let mut conn = self.scoped_conn(&fence.workspace_id).await?;
        let row = sqlx::query_as::<_, SessionFenceRow>(
            "SELECT state, claim_generation, data_id, latest_heartbeat_at, \
                    acknowledged_at, claimed_at, heartbeat_ttl_seconds \
             FROM environment_work WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&fence.workspace_id)
        .bind(&fence.work_id)
        .fetch_optional(&mut *conn)
        .await?;
        let Some(row) = row else {
            return Ok(false);
        };
        let work = SessionFenceWork {
            state: &row.state,
            claim_generation: row.claim_generation,
            data_id: &row.data_id,
            latest_heartbeat_at: row.latest_heartbeat_at,
            acknowledged_at: row.acknowledged_at,
            claimed_at: row.claimed_at,
            heartbeat_ttl_seconds: row.heartbeat_ttl_seconds,
        };
        let revoked: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
            "SELECT revoked_at FROM session_tokens \
             WHERE workspace_id = $1 AND id = $2 AND work_id = $3",
        )
        .bind(&fence.workspace_id)
        .bind(&fence.token_id)
        .bind(&fence.work_id)
        .fetch_optional(&mut *conn)
        .await?;
        let token = match revoked {
            None => SessionFenceToken::Missing,
            Some(revoked_at) => SessionFenceToken::Present { revoked_at },
        };
        let now = OffsetDateTime::now_utc();
        Ok(session_fence_live(
            &work,
            fence.claim_generation,
            &fence.session_id,
            token,
            false,
            now,
        ))
    }

    /// Evaluates a batch of session-token claim fences for one workspace in a
    /// single scoped query. Returns one boolean per fence in input order.
    pub async fn check_session_fences_batch(
        &self,
        workspace_id: &str,
        fences: &[SessionFence],
    ) -> Result<Vec<bool>, StoreError> {
        if fences.is_empty() {
            return Ok(Vec::new());
        }
        let work_ids: Vec<&str> = fences.iter().map(|fence| fence.work_id.as_str()).collect();
        let token_ids: Vec<&str> = fences.iter().map(|fence| fence.token_id.as_str()).collect();
        let mut conn = self.scoped_conn(workspace_id).await?;
        let rows = sqlx::query_as::<_, BatchFenceRow>(FENCE_BATCH_SQL)
            .bind(workspace_id)
            .bind(&work_ids)
            .bind(&token_ids)
            .fetch_all(&mut *conn)
            .await?;
        let now = OffsetDateTime::now_utc();
        let mut alive = vec![false; fences.len()];
        for row in rows {
            let Some(index) = row
                .idx
                .checked_sub(1)
                .and_then(|index| usize::try_from(index).ok())
                .filter(|index| *index < fences.len())
            else {
                continue;
            };
            alive[index] = batch_fence_row_alive(&fences[index], &row, now);
        }
        Ok(alive)
    }
}
