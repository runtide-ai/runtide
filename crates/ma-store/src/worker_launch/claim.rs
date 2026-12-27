// SPDX-License-Identifier: Apache-2.0

//! Launcher claim semantics: cleanup-first selection under one admission lock.

use std::collections::{HashMap, HashSet};

use ma_domain::WorkerLaunchState;
use ma_domain::worker_launch::{claim_batch_limit, claim_state, claim_work_batch};
use serde_json::json;
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::admission::{lock_admission_section, map_admission_error};
use super::types::{RawWorkerLaunchRow, now_plus_seconds};
use super::{
    WorkerLaunch, audit_launch_action, generate_lease_token, launch_actor, validate_launcher_id,
    validate_lease_ttl,
};
use crate::{Store, StoreError, is_database_code};

const PREVIOUS_STATE_INVALID: &str = "missing or invalid previous launch state";

fn validate_claim_request(request: &ClaimWorkerLaunches<'_>) -> Result<i64, StoreError> {
    validate_launcher_id(request.launcher_id)?;
    validate_lease_ttl(request.lease_ttl_seconds)?;
    if request.lease_owner.trim().is_empty() || request.lease_owner.len() > 128 {
        return Err(StoreError::Invalid(
            "lease owner must be 1-128 characters".to_owned(),
        ));
    }
    if request.global_cap < 0 {
        return Err(StoreError::Invalid(
            "global cap must be zero or greater".to_owned(),
        ));
    }
    Ok(claim_batch_limit(request.limit))
}

fn parse_previous_state(state: &str) -> Result<WorkerLaunchState, StoreError> {
    WorkerLaunchState::parse(state)
        .ok_or_else(|| StoreError::Invalid(PREVIOUS_STATE_INVALID.to_owned()))
}

struct ClaimSelection {
    ordered_ids: Vec<String>,
    previous_states: HashMap<String, WorkerLaunchState>,
    cleanup_set: HashSet<String>,
}

async fn select_claim_candidates(
    tx: &mut Transaction<'_, Postgres>,
    now: OffsetDateTime,
    limit: i64,
    global_cap: i64,
) -> Result<ClaimSelection, StoreError> {
    let cleanup_rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT l.id, l.state FROM environment_worker_launches l \
         WHERE l.state IN ('stopped','failed') AND l.cleanup_required \
         ORDER BY l.finished_at, l.id LIMIT $1 \
         FOR UPDATE OF l SKIP LOCKED",
    )
    .bind(limit)
    .fetch_all(&mut **tx)
    .await?;
    let mut cleanup_ids = Vec::with_capacity(cleanup_rows.len());
    let mut previous_states = HashMap::with_capacity(cleanup_rows.len());
    let mut cleanup_set = HashSet::with_capacity(cleanup_rows.len());
    for (id, state) in cleanup_rows {
        let parsed = parse_previous_state(&state)?;
        previous_states.insert(id.clone(), parsed);
        cleanup_set.insert(id.clone());
        cleanup_ids.push(id);
    }
    let active: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM environment_worker_launches \
         WHERE is_current AND state IN ('provisioning','online')",
    )
    .fetch_one(&mut **tx)
    .await?;
    let work_batch = claim_work_batch(limit, cleanup_ids.len() as i64, global_cap, active);
    let work_rows = select_work_claim_ids(tx, now, work_batch).await?;
    let mut ordered_ids = cleanup_ids;
    for (id, state) in work_rows {
        let parsed = parse_previous_state(&state)?;
        previous_states.insert(id.clone(), parsed);
        ordered_ids.push(id);
    }
    Ok(ClaimSelection {
        ordered_ids,
        previous_states,
        cleanup_set,
    })
}

async fn credential_active_map(
    tx: &mut Transaction<'_, Postgres>,
    ids: &[String],
) -> Result<HashMap<String, bool>, StoreError> {
    let rows: Vec<(String, bool)> = sqlx::query_as(
        "SELECT l.id, EXISTS ( \
             SELECT 1 FROM environment_keys k \
             WHERE k.workspace_id = l.workspace_id \
               AND k.launch_request_id = l.id \
               AND k.revoked_at IS NULL) \
         FROM environment_worker_launches l WHERE l.id = ANY($1)",
    )
    .bind(ids)
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows.into_iter().collect())
}

/// Input for claiming launch requests.
#[derive(Debug, Clone, Copy)]
pub struct ClaimWorkerLaunches<'a> {
    /// Launcher identity label (`default`, `credential-2`, ...).
    pub launcher_id: &'a str,
    /// Lease owner label supplied by the launcher.
    pub lease_owner: &'a str,
    /// Requested batch size, clamped to `1..=8`.
    pub limit: i64,
    /// Deployment-wide active launch cap.
    pub global_cap: i64,
    /// Server-issued lease TTL in seconds.
    pub lease_ttl_seconds: i64,
}

/// One claimed launch and its one-time lease token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedWorkerLaunch {
    /// Claimed launch row.
    pub launch: WorkerLaunch,
    /// Launch state before this claim's lease update.
    pub previous_state: WorkerLaunchState,
    /// Whether this claim is only for terminal cleanup.
    pub cleanup_only: bool,
    /// Whether an active launch-bound worker credential exists for this launch.
    pub credential_active: bool,
    /// Plaintext lease token (only the SHA-256 hash is stored).
    pub lease_token: String,
    /// Server-issued lease TTL in seconds.
    pub lease_ttl_seconds: i64,
}

/// Result of one claim transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerLaunchClaimBatch {
    /// Claimed launches ordered cleanup-first.
    pub launches: Vec<ClaimedWorkerLaunch>,
    /// Current `requested` backlog across the deployment.
    pub queue_depth: i64,
    /// Current `provisioning`/`online` count across the deployment after the claim.
    pub global_active: i64,
    /// Deployment-wide active launch cap.
    pub global_cap: i64,
    /// Server-issued lease TTL in seconds.
    pub lease_ttl_seconds: i64,
}

async fn select_work_claim_ids(
    tx: &mut Transaction<'_, Postgres>,
    now: OffsetDateTime,
    work_batch: i64,
) -> Result<Vec<(String, String)>, StoreError> {
    if work_batch <= 0 {
        return Ok(Vec::new());
    }
    sqlx::query_as::<_, (String, String)>(
        "SELECT l.id, l.state FROM environment_worker_launches l \
         LEFT JOIN environment_worker_desired_state d \
           ON d.workspace_id = l.workspace_id \
          AND d.environment_id = l.environment_id \
         WHERE l.is_current \
           AND coalesce(d.desired_state, 'stopped') = 'running' \
           AND coalesce(d.state_gate, 'active') = 'active' \
           AND (l.blocked_by_launch_id IS NULL \
                OR NOT EXISTS ( \
                    SELECT 1 FROM environment_worker_launches b \
                    WHERE b.id = l.blocked_by_launch_id AND b.cleanup_required)) \
           AND (l.next_attempt_at IS NULL OR l.next_attempt_at <= $1) \
           AND (l.state = 'requested' \
                OR (l.state IN ('provisioning','online') \
                    AND (l.lease_expires_at IS NULL OR l.lease_expires_at <= $1))) \
         ORDER BY l.requested_at, l.id LIMIT $2 \
         FOR UPDATE OF l SKIP LOCKED",
    )
    .bind(now)
    .bind(work_batch)
    .fetch_all(&mut **tx)
    .await
    .map_err(Into::into)
}

/// Deployment-wide `requested` backlog and `provisioning`/`online` active count in
/// one statement over a shared snapshot.
async fn launch_counts(tx: &mut Transaction<'_, Postgres>) -> Result<(i64, i64), StoreError> {
    Ok(sqlx::query_as::<_, (i64, i64)>(
        "SELECT count(*) FILTER (WHERE state = 'requested')::bigint, \
                count(*) FILTER (WHERE state IN ('provisioning','online'))::bigint \
         FROM environment_worker_launches WHERE is_current",
    )
    .fetch_one(&mut **tx)
    .await?)
}

async fn launcher_counts(store: &Store, launcher_id: &str) -> Result<(i64, i64), StoreError> {
    let mut tx = store.begin_launcher_tx(launcher_id).await?;
    let counts = launch_counts(&mut tx).await?;
    tx.commit().await?;
    Ok(counts)
}

impl Store {
    /// Claims the next eligible launch requests under per-row leases.
    pub async fn claim_worker_launches(
        &self,
        request: ClaimWorkerLaunches<'_>,
    ) -> Result<WorkerLaunchClaimBatch, StoreError> {
        let limit = validate_claim_request(&request)?;
        let mut tx = self.begin_launcher_tx(request.launcher_id).await?;
        if let Err(error) = lock_admission_section(&mut tx).await {
            if is_database_code(&error, "55P03") {
                tx.rollback().await?;
                let (queue_depth, global_active) =
                    launcher_counts(self, request.launcher_id).await?;
                return Ok(WorkerLaunchClaimBatch {
                    launches: Vec::new(),
                    queue_depth,
                    global_active,
                    global_cap: request.global_cap,
                    lease_ttl_seconds: request.lease_ttl_seconds,
                });
            }
            return Err(map_admission_error(error));
        }
        let now = OffsetDateTime::now_utc();
        let ClaimSelection {
            ordered_ids,
            previous_states,
            cleanup_set,
        } = select_claim_candidates(&mut tx, now, limit, request.global_cap).await?;
        let mut tokens = HashMap::new();
        let mut hashes = Vec::with_capacity(ordered_ids.len());
        for id in &ordered_ids {
            let (token, hash) = generate_lease_token()?;
            tokens.insert(id.clone(), token);
            hashes.push(hash);
        }
        let mut launches = Vec::new();
        if !ordered_ids.is_empty() {
            let next_states: Vec<&'static str> = ordered_ids
                .iter()
                .map(|id| {
                    previous_states
                        .get(id)
                        .copied()
                        .map(claim_state)
                        .map(WorkerLaunchState::as_str)
                })
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| StoreError::Invalid(PREVIOUS_STATE_INVALID.to_owned()))?;
            let lease_expires_at = now_plus_seconds(now, request.lease_ttl_seconds);
            let sql = "UPDATE environment_worker_launches l \
                 SET lease_owner = $4, \
                     lease_token_hash = t.lease_hash, \
                     lease_expires_at = $5, \
                     lease_generation = l.lease_generation + 1, \
                     state = t.next_state, \
                     claimed_at = COALESCE(l.claimed_at, $6), \
                     updated_at = $6 \
                 FROM unnest($1::text[], $2::bytea[], $3::text[]) \
                     AS t(id, lease_hash, next_state) \
                 WHERE l.id = t.id \
                 RETURNING l.*";
            let rows = sqlx::query_as::<_, RawWorkerLaunchRow>(sql)
                .bind(&ordered_ids)
                .bind(&hashes)
                .bind(&next_states)
                .bind(request.lease_owner)
                .bind(lease_expires_at)
                .bind(now)
                .fetch_all(&mut *tx)
                .await?;
            let mut by_id: HashMap<String, RawWorkerLaunchRow> =
                rows.into_iter().map(|row| (row.id.clone(), row)).collect();
            let credential_active = credential_active_map(&mut tx, &ordered_ids).await?;
            let actor = launch_actor(request.launcher_id);
            for id in &ordered_ids {
                let Some(raw) = by_id.remove(id) else {
                    return Err(StoreError::Conflict(
                        "claimed launch row disappeared".to_owned(),
                    ));
                };
                let cleanup_only = cleanup_set.contains(id);
                let launch_active = credential_active.get(id).copied().unwrap_or(false);
                let previous_state = previous_states
                    .get(id)
                    .copied()
                    .ok_or_else(|| StoreError::Invalid(PREVIOUS_STATE_INVALID.to_owned()))?;
                let launch = raw.into_public()?;
                let details = json!({
                    "cleanup_only": cleanup_only,
                    "lease_generation": launch.lease_generation,
                });
                audit_launch_action(
                    self,
                    &mut tx,
                    &launch.workspace_id,
                    &actor,
                    "worker_launch.claimed",
                    &launch.launch_request_id,
                    Some(&details),
                )
                .await?;
                let token = tokens.remove(id).ok_or_else(|| {
                    StoreError::Invalid("missing generated lease token".to_owned())
                })?;
                launches.push(ClaimedWorkerLaunch {
                    launch,
                    previous_state,
                    cleanup_only,
                    credential_active: launch_active,
                    lease_token: token,
                    lease_ttl_seconds: request.lease_ttl_seconds,
                });
            }
        }
        let (queue_depth, global_active) = launch_counts(&mut tx).await?;
        tx.commit().await?;
        Ok(WorkerLaunchClaimBatch {
            launches,
            queue_depth,
            global_active,
            global_cap: request.global_cap,
            lease_ttl_seconds: request.lease_ttl_seconds,
        })
    }
}
