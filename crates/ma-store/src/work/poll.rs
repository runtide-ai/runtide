// SPDX-License-Identifier: Apache-2.0

//! Work polling, launch presence attribution, and claim issuance.

use base64::Engine;
use ma_domain::WorkState;
use sqlx::PgConnection;
use time::OffsetDateTime;

use super::types::EnvironmentWorkRow;
use super::{DEFAULT_HEARTBEAT_TTL_SECONDS, HEARTBEAT_PREDICATE, WORK_COLUMNS};
use crate::identity::generate_bearer;
use crate::worker_launch::{WorkerPollAttribution, sanitize_worker_label};
use crate::{Store, StoreError};

fn poll_work_sql() -> String {
    let queued = WorkState::Queued.as_str();
    let starting = WorkState::Starting.as_str();
    let active = WorkState::Active.as_str();
    format!(
        "WITH launch AS ( \
             SELECT k.launch_request_id FROM environment_keys k \
             WHERE $3::text IS NOT NULL \
               AND $9::text IS NOT NULL \
               AND k.id = $9 \
               AND k.workspace_id = $1 \
               AND k.environment_id = $2 \
               AND k.revoked_at IS NULL \
               AND k.launch_request_id IS NOT NULL \
         ), polled AS ( \
             INSERT INTO environment_work_workers \
                 (workspace_id, environment_id, worker_id, last_polled_at, \
                  launch_request_id, worker_type, sandbox_provider, runtime_version) \
             SELECT $1, $2, $3, $4, \
                    (SELECT launch_request_id FROM launch), $10, $11, $12 \
             WHERE $3::text IS NOT NULL \
             ON CONFLICT (workspace_id, environment_id, worker_id) \
             DO UPDATE SET \
                 last_polled_at = CASE \
                     WHEN environment_work_workers.last_polled_at >= $4 - interval '5 seconds' \
                     THEN environment_work_workers.last_polled_at \
                     ELSE EXCLUDED.last_polled_at END, \
                 launch_request_id = COALESCE(EXCLUDED.launch_request_id, \
                                              environment_work_workers.launch_request_id), \
                 worker_type = COALESCE(EXCLUDED.worker_type, \
                                        environment_work_workers.worker_type), \
                 sandbox_provider = COALESCE(EXCLUDED.sandbox_provider, \
                                             environment_work_workers.sandbox_provider), \
                 runtime_version = COALESCE(EXCLUDED.runtime_version, \
                                            environment_work_workers.runtime_version) \
         ), marked AS ( \
             UPDATE environment_worker_launches l \
             SET state = 'online', \
                 consecutive_failures = 0, \
                 first_online_at = COALESCE(l.first_online_at, $4), \
                 last_online_at = $4, \
                 last_error_code = NULL, \
                 last_error_message = NULL, \
                 terminal_reason = NULL, \
                 finished_at = NULL, \
                 cleanup_required = false, \
                 lease_owner = NULL, \
                 lease_token_hash = NULL, \
                 lease_expires_at = NULL, \
                 lease_generation = l.lease_generation + 1, \
                 updated_at = $4 \
             FROM ( \
                 SELECT id FROM environment_worker_launches \
                 WHERE workspace_id = $1 AND environment_id = $2 \
                   AND id = (SELECT launch_request_id FROM launch) \
                   AND is_current \
                   AND state IN ('provisioning','online','failed') \
                 FOR UPDATE SKIP LOCKED \
             ) s \
             WHERE l.id = s.id \
             RETURNING l.id \
         ), claim AS ( \
             UPDATE environment_work SET \
                 state = '{queued}', \
                 claim_generation = claim_generation + 1, \
                 claim_worker_id = $3, \
                 claimed_at = $4, \
                 acknowledged_at = NULL, \
                 started_at = NULL, \
                 latest_heartbeat_at = NULL, \
                 heartbeat_ttl_seconds = $5, \
                 revision = revision + 1, \
                 updated_at = $4 \
             WHERE workspace_id = $1 AND environment_id = $2 \
               AND id = ( \
                 SELECT ew.id FROM environment_work ew \
                   JOIN sessions s \
                     ON s.workspace_id = ew.workspace_id AND s.id = ew.data_id \
                  WHERE ew.workspace_id = $1 AND ew.environment_id = $2 \
                    AND ew.state IN ('{queued}', '{starting}', '{active}') \
                    AND ( \
                      (ew.state = '{queued}' \
                       AND (ew.claimed_at IS NULL OR ew.claimed_at <= $6)) \
                      OR {HEARTBEAT_PREDICATE} \
                    ) \
                 ORDER BY COALESCE(ew.claimed_at, ew.created_at) ASC, \
                          ew.created_at ASC, ew.id ASC \
                 LIMIT 1 \
                 FOR UPDATE OF ew SKIP LOCKED \
                 FOR NO KEY UPDATE OF s SKIP LOCKED \
               ) \
               AND ( \
                 (state = '{queued}' AND (claimed_at IS NULL OR claimed_at <= $6)) \
                 OR {HEARTBEAT_PREDICATE} \
               ) \
             RETURNING {WORK_COLUMNS} \
         ), revoked AS ( \
             UPDATE session_tokens SET revoked_at = $4 \
             WHERE workspace_id = $1 AND work_id IN (SELECT id FROM claim) \
               AND revoked_at IS NULL \
         ), issued AS ( \
             INSERT INTO session_tokens \
                 (id, workspace_id, session_id, work_id, claim_generation, token_hash) \
             SELECT $7, $1, data_id, id, claim_generation, $8 FROM claim \
         ) \
         SELECT {WORK_COLUMNS} FROM claim"
    )
}

async fn log_attribution_mismatch(
    conn: &mut PgConnection,
    workspace_id: &str,
    environment_id: &str,
    worker_id: Option<&str>,
    attribution: &WorkerPollAttribution<'_>,
) -> Result<(), StoreError> {
    let Some(key_id) = attribution.environment_key_id else {
        return Ok(());
    };
    if worker_id.is_some() && attribution.launch_request_id_header.is_none() {
        return Ok(());
    }
    let launch_id: Option<Option<String>> = sqlx::query_scalar(
        "SELECT launch_request_id FROM environment_keys \
         WHERE workspace_id = $1 AND environment_id = $2 AND id = $3 \
           AND revoked_at IS NULL",
    )
    .bind(workspace_id)
    .bind(environment_id)
    .bind(key_id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(Some(launch_id)) = launch_id else {
        return Ok(());
    };
    if worker_id.is_none() {
        tracing::warn!(
            workspace_id,
            environment_id,
            launch_request_id = %launch_id,
            "launch credential poll without anthropic-worker-id"
        );
    }
    if let Some(presented) = attribution.launch_request_id_header
        && presented != launch_id
    {
        tracing::warn!(
            workspace_id,
            environment_id,
            launch_request_id = %launch_id,
            presented_len = presented.len(),
            "x-runtide-launch-request-id does not match credential metadata"
        );
    }
    Ok(())
}

impl Store {
    /// Polls for a claimable work item and issues a fresh session token on claim.
    ///
    /// This manual-poll entry point carries no launch credential attribution.
    pub async fn poll_environment_work(
        &self,
        workspace_id: &str,
        environment_id: &str,
        worker_id: Option<&str>,
        reclaim_older_than_ms: i64,
    ) -> Result<Option<(EnvironmentWorkRow, String)>, StoreError> {
        let attribution = WorkerPollAttribution::default();
        self.poll_environment_work_attributed(
            workspace_id,
            environment_id,
            worker_id,
            &attribution,
            reclaim_older_than_ms,
        )
        .await
    }

    /// Polls for a claimable work item with launch credential attribution and
    /// optional self-reported worker label headers.
    pub async fn poll_environment_work_attributed(
        &self,
        workspace_id: &str,
        environment_id: &str,
        worker_id: Option<&str>,
        attribution: &WorkerPollAttribution<'_>,
        reclaim_older_than_ms: i64,
    ) -> Result<Option<(EnvironmentWorkRow, String)>, StoreError> {
        let worker_id = worker_id.filter(|value| !value.is_empty());
        let worker_type = sanitize_worker_label(attribution.worker_type);
        let sandbox_provider = sanitize_worker_label(attribution.sandbox_provider);
        let runtime_version = sanitize_worker_label(attribution.runtime_version);
        if reclaim_older_than_ms < 1 {
            return Err(StoreError::Invalid(
                "reclaim_older_than_ms must be positive".to_owned(),
            ));
        }
        let now = OffsetDateTime::now_utc();
        let reclaim_before = now
            .checked_sub(time::Duration::milliseconds(reclaim_older_than_ms))
            .ok_or_else(|| {
                StoreError::Invalid("reclaim_older_than_ms is out of range".to_owned())
            })?;
        let (token, hash, _prefix) = generate_bearer("ma_st_")?;
        let token_id = format!("stok_{}", uuid::Uuid::now_v7().simple());
        let sql = poll_work_sql();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let Some(archived) =
            crate::mutation_guard::lock_workspace_archived_share(&mut tx, workspace_id).await?
        else {
            return Err(StoreError::NotFound);
        };
        if archived {
            tx.commit().await?;
            return Ok(None);
        }
        let environment: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
            "SELECT archived_at FROM environments \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(environment_id)
        .fetch_optional(&mut *tx)
        .await?;
        if !matches!(environment, Some(None)) {
            return Err(StoreError::NotFound);
        }
        log_attribution_mismatch(
            &mut tx,
            workspace_id,
            environment_id,
            worker_id,
            attribution,
        )
        .await?;
        let row = sqlx::query_as::<_, EnvironmentWorkRow>(&sql)
            .bind(workspace_id)
            .bind(environment_id)
            .bind(worker_id)
            .bind(now)
            .bind(DEFAULT_HEARTBEAT_TTL_SECONDS)
            .bind(reclaim_before)
            .bind(&token_id)
            .bind(&hash)
            .bind(attribution.environment_key_id)
            .bind(worker_type.as_deref())
            .bind(sandbox_provider.as_deref())
            .bind(runtime_version.as_deref())
            .fetch_optional(&mut *tx)
            .await?;
        tx.commit().await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let secret = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            serde_json::json!({
                "sessions_token": token,
                "claim_generation": row.claim_generation,
            })
            .to_string(),
        );
        Ok(Some((row, secret)))
    }
}
