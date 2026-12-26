// SPDX-License-Identifier: Apache-2.0

//! Dream execution leases, fenced terminal writes, and output memory-store creation.

use serde_json::{Value, json};
use sqlx::FromRow;
use time::{Duration, OffsetDateTime};

use crate::attribution::{InheritedOwnership, ResourceAttribution};
use crate::memory_tx::{insert_memory, insert_memory_store};
use crate::{Store, StoreError};

mod recheck;

pub use recheck::{DreamCreatorDenial, DreamRecheckCause};

/// Maximum claim attempts before an expired running dream fails closed.
pub const MAX_DREAM_CLAIM_ATTEMPTS: i32 = 3;
/// Stable audit actor for executor-driven dream transitions.
pub const DREAM_EXECUTOR_ACTOR: &str = "system:dream_executor";
/// Stable error type for a dream that exhausted claim attempts.
pub const DREAM_EXECUTION_EXHAUSTED: &str = "dream_execution_exhausted";
/// Stable error type for a dream whose recorded creator lost access to its inputs.
pub const DREAM_AUTHORIZATION_FAILED: &str = "dream_authorization_failed";
/// Stable error message paired with [`DREAM_AUTHORIZATION_FAILED`].
pub const DREAM_AUTHORIZATION_REVOKED_MESSAGE: &str =
    "dream creator no longer has access to its inputs";
/// Memory path written inside a dream output store.
pub const DREAM_OUTPUT_MEMORY_PATH: &str = "/dream.md";

/// Fenced ownership handle for one claimed dream execution.
#[derive(Debug, Clone)]
pub struct DreamLease {
    /// Owning workspace.
    pub workspace_id: String,
    /// Owned dream identifier.
    pub dream_id: String,
    /// Owning executor identifier.
    pub owner: String,
    /// Monotonic claim generation for fencing.
    pub generation: i64,
    /// Number of claims including this one.
    pub attempt_count: i32,
    /// Normalized input array captured at claim time.
    pub inputs: Value,
    /// Model configuration captured at claim time.
    pub model: Value,
    /// Optional steering instructions captured at claim time.
    pub instructions: Option<String>,
    /// Recorded creator used for the execution-time re-check.
    pub created_by_principal_id: Option<String>,
}

/// Identifiers for a dream's new output memory store, memory, and initial version.
#[derive(Debug, Clone, Copy)]
pub struct DreamOutputIds<'a> {
    /// New memory store identifier.
    pub memory_store_id: &'a str,
    /// New memory identifier.
    pub memory_id: &'a str,
    /// New initial memory version identifier.
    pub memory_version_id: &'a str,
}

#[derive(Debug, FromRow)]
struct ClaimedDreamRow {
    id: String,
    workspace_id: String,
    inputs: Value,
    model: Value,
    instructions: Option<String>,
    claim_generation: i64,
    attempt_count: i32,
    created_by_principal_id: Option<String>,
}

fn dream_error_value(kind: &str, message: &str) -> Value {
    json!({"type": kind, "message": message})
}

fn lease_expiry(now: OffsetDateTime, ttl_seconds: i64) -> Result<OffsetDateTime, StoreError> {
    if ttl_seconds <= 0 {
        return Err(StoreError::Invalid(
            "lease_ttl_seconds must be positive".to_owned(),
        ));
    }
    now.checked_add(Duration::seconds(ttl_seconds))
        .ok_or_else(|| StoreError::Invalid("lease ttl is out of range".to_owned()))
}

impl Store {
    /// Claims runnable dreams across every unarchived workspace, up to `limit`.
    pub async fn claim_dreams(
        &self,
        owner: &str,
        lease_ttl_seconds: i64,
        now: OffsetDateTime,
        limit: usize,
    ) -> Result<Vec<DreamLease>, StoreError> {
        let _ = lease_expiry(now, lease_ttl_seconds)?;
        let mut leases = Vec::new();
        for workspace_id in self.list_workspace_ids().await? {
            if leases.len() >= limit {
                break;
            }
            let remaining = limit.saturating_sub(leases.len());
            let mut claimed = self
                .with_workspace_context(workspace_id.as_str(), async {
                    self.claim_dreams_for_workspace(
                        &workspace_id,
                        owner,
                        lease_ttl_seconds,
                        now,
                        remaining,
                    )
                    .await
                })
                .await?;
            leases.append(&mut claimed);
        }
        Ok(leases)
    }

    /// Claims runnable dreams in one workspace, oldest-first, with row locking.
    pub async fn claim_dreams_for_workspace(
        &self,
        workspace_id: &str,
        owner: &str,
        lease_ttl_seconds: i64,
        now: OffsetDateTime,
        limit: usize,
    ) -> Result<Vec<DreamLease>, StoreError> {
        let expires = lease_expiry(now, lease_ttl_seconds)?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let Some(archived) =
            crate::mutation_guard::lock_workspace_archived_share(&mut tx, workspace_id).await?
        else {
            tx.commit().await?;
            return Ok(Vec::new());
        };
        if archived {
            tx.commit().await?;
            return Ok(Vec::new());
        }
        let exhausted: Vec<String> = sqlx::query_scalar(
            "UPDATE dreams SET status = 'failed', ended_at = now(), outputs = '[]'::jsonb, \
                    error = $4, lease_owner = NULL, lease_expires_at = NULL \
             WHERE workspace_id = $1 AND status = 'running' AND archived_at IS NULL \
               AND (lease_expires_at IS NULL OR lease_expires_at <= $2) \
               AND attempt_count >= $3 \
             RETURNING id",
        )
        .bind(workspace_id)
        .bind(now)
        .bind(MAX_DREAM_CLAIM_ATTEMPTS)
        .bind(dream_error_value(
            DREAM_EXECUTION_EXHAUSTED,
            "dream execution attempts exhausted",
        ))
        .fetch_all(&mut *tx)
        .await?;
        for dream_id in &exhausted {
            self.append_audit(
                &mut tx,
                workspace_id,
                DREAM_EXECUTOR_ACTOR,
                "dream.fail",
                Some("dream"),
                Some(dream_id.as_str()),
                "success",
                None,
            )
            .await?;
        }
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = sqlx::query_as::<_, ClaimedDreamRow>(
            "WITH candidates AS ( \
                 SELECT id FROM dreams \
                 WHERE workspace_id = $1 AND archived_at IS NULL \
                   AND attempt_count < $6 \
                   AND (status = 'pending' \
                        OR (status = 'running' \
                            AND (lease_expires_at IS NULL OR lease_expires_at <= $2))) \
                 ORDER BY created_at ASC, id ASC \
                 LIMIT $5 \
                 FOR UPDATE SKIP LOCKED \
             ) \
             UPDATE dreams d \
             SET status = 'running', lease_owner = $3, lease_expires_at = $4, \
                 claim_generation = d.claim_generation + 1, \
                 attempt_count = d.attempt_count + 1, \
                 started_at = COALESCE(d.started_at, $2) \
             FROM candidates c \
             WHERE d.workspace_id = $1 AND d.id = c.id \
             RETURNING d.id, d.workspace_id, d.inputs, d.model, d.instructions, \
                       d.claim_generation, d.attempt_count, d.created_by_principal_id",
        )
        .bind(workspace_id)
        .bind(now)
        .bind(owner)
        .bind(expires)
        .bind(limit_i64)
        .bind(MAX_DREAM_CLAIM_ATTEMPTS)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(rows
            .into_iter()
            .map(|row| DreamLease {
                workspace_id: row.workspace_id,
                dream_id: row.id,
                owner: owner.to_owned(),
                generation: row.claim_generation,
                attempt_count: row.attempt_count,
                inputs: row.inputs,
                model: row.model,
                instructions: row.instructions,
                created_by_principal_id: row.created_by_principal_id,
            })
            .collect())
    }

    /// Renews an active dream lease; returns `false` when ownership is lost or expired.
    pub async fn renew_dream_lease(
        &self,
        lease: &DreamLease,
        lease_ttl_seconds: i64,
        now: OffsetDateTime,
    ) -> Result<bool, StoreError> {
        let expires = lease_expiry(now, lease_ttl_seconds)?;
        let mut conn = self.scoped_conn(&lease.workspace_id).await?;
        let result = sqlx::query(
            "UPDATE dreams SET lease_expires_at = $6 \
             WHERE workspace_id = $1 AND id = $2 AND status = 'running' \
               AND lease_owner = $3 AND claim_generation = $4 \
               AND lease_expires_at IS NOT NULL AND lease_expires_at > $5",
        )
        .bind(&lease.workspace_id)
        .bind(&lease.dream_id)
        .bind(&lease.owner)
        .bind(lease.generation)
        .bind(now)
        .bind(expires)
        .execute(&mut *conn)
        .await?;
        conn.finish().await?;
        Ok(result.rows_affected() == 1)
    }

    /// Reports whether `lease` still owns a running dream.
    pub async fn dream_lease_active(&self, lease: &DreamLease) -> Result<bool, StoreError> {
        let mut conn = self.scoped_conn(&lease.workspace_id).await?;
        let active: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM dreams \
                 WHERE workspace_id = $1 AND id = $2 AND status = 'running' \
                   AND lease_owner = $3 AND claim_generation = $4 \
             )",
        )
        .bind(&lease.workspace_id)
        .bind(&lease.dream_id)
        .bind(&lease.owner)
        .bind(lease.generation)
        .fetch_one(&mut *conn)
        .await?;
        conn.finish().await?;
        Ok(active)
    }

    /// Fenced completion that creates the output memory store in the same transaction.
    pub async fn complete_dream(
        &self,
        lease: &DreamLease,
        output: DreamOutputIds<'_>,
        content: &str,
        usage: &Value,
    ) -> Result<(), StoreError> {
        let mut tx = self.begin_scoped_tx(&lease.workspace_id).await?;
        // Lock the fenced dream row and read its current ownership so the output
        // store follows the Dream owner at completion, even after a transfer.
        let ownership: Option<(Option<String>, Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT owner_subject_type, owner_subject_id, created_by_principal_id \
             FROM dreams \
             WHERE workspace_id = $1 AND id = $2 AND status = 'running' \
               AND lease_owner = $3 AND claim_generation = $4 \
             FOR UPDATE",
        )
        .bind(&lease.workspace_id)
        .bind(&lease.dream_id)
        .bind(&lease.owner)
        .bind(lease.generation)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((owner_subject_type, owner_subject_id, created_by_principal_id)) = ownership
        else {
            return Err(StoreError::DreamLeaseLost);
        };
        let metadata = json!({"dream_id": lease.dream_id});
        let name = format!("Dream {}", lease.dream_id);
        let description = format!("Consolidated output of dream {}", lease.dream_id);
        let executor_attribution = ResourceAttribution::inherited(
            DREAM_EXECUTOR_ACTOR,
            InheritedOwnership {
                owner_subject_type,
                owner_subject_id,
                created_by_principal_id,
            },
        );
        insert_memory_store(
            self,
            &mut tx,
            output.memory_store_id,
            &lease.workspace_id,
            &name,
            &description,
            &metadata,
            &executor_attribution,
        )
        .await?;
        insert_memory(
            self,
            &mut tx,
            output.memory_id,
            output.memory_version_id,
            &lease.workspace_id,
            output.memory_store_id,
            DREAM_OUTPUT_MEMORY_PATH,
            content,
            DREAM_EXECUTOR_ACTOR,
        )
        .await?;
        let outputs = json!([{
            "type": "memory_store",
            "memory_store_id": output.memory_store_id,
        }]);
        let result = sqlx::query(
            "UPDATE dreams SET status = 'completed', ended_at = now(), outputs = $3, \
                    error = NULL, usage = $4, lease_owner = NULL, lease_expires_at = NULL \
             WHERE workspace_id = $1 AND id = $2 AND status = 'running' \
               AND lease_owner = $5 AND claim_generation = $6",
        )
        .bind(&lease.workspace_id)
        .bind(&lease.dream_id)
        .bind(&outputs)
        .bind(usage)
        .bind(&lease.owner)
        .bind(lease.generation)
        .execute(&mut *tx)
        .await?;
        if result.rows_affected() != 1 {
            return Err(StoreError::DreamLeaseLost);
        }
        self.append_audit(
            &mut tx,
            &lease.workspace_id,
            DREAM_EXECUTOR_ACTOR,
            "dream.complete",
            Some("dream"),
            Some(&lease.dream_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Fenced failure that records a stable error and accumulated usage.
    pub async fn fail_dream(
        &self,
        lease: &DreamLease,
        error_type: &str,
        message: &str,
        usage: &Value,
    ) -> Result<(), StoreError> {
        self.fail_dream_inner(lease, error_type, message, usage, None)
            .await
    }

    /// Fenced failure for a failed creator re-check: the dream records the stable
    /// authorization error with zero usage and the mandatory `authorization_revoked`
    /// denial audit in the same fenced transaction. No input content, output, or
    /// usage is written.
    pub async fn fail_dream_authorization_revoked(
        &self,
        lease: &DreamLease,
        denial: &DreamCreatorDenial,
    ) -> Result<(), StoreError> {
        self.fail_dream_inner(
            lease,
            DREAM_AUTHORIZATION_FAILED,
            DREAM_AUTHORIZATION_REVOKED_MESSAGE,
            &crate::dreams::initial_usage(),
            Some(denial),
        )
        .await
    }

    async fn fail_dream_inner(
        &self,
        lease: &DreamLease,
        error_type: &str,
        message: &str,
        usage: &Value,
        denial: Option<&DreamCreatorDenial>,
    ) -> Result<(), StoreError> {
        let mut tx = self.begin_scoped_tx(&lease.workspace_id).await?;
        self.lock_dream_lease_tx(&mut tx, lease).await?;
        let error = dream_error_value(error_type, message);
        let result = sqlx::query(
            "UPDATE dreams SET status = 'failed', ended_at = now(), outputs = '[]'::jsonb, \
                    error = $3, usage = $4, lease_owner = NULL, lease_expires_at = NULL \
             WHERE workspace_id = $1 AND id = $2 AND status = 'running' \
               AND lease_owner = $5 AND claim_generation = $6",
        )
        .bind(&lease.workspace_id)
        .bind(&lease.dream_id)
        .bind(&error)
        .bind(usage)
        .bind(&lease.owner)
        .bind(lease.generation)
        .execute(&mut *tx)
        .await?;
        if result.rows_affected() != 1 {
            return Err(StoreError::DreamLeaseLost);
        }
        if let Some(denial) = denial {
            self.append_dream_revoked_audit(&mut tx, lease, denial)
                .await?;
        }
        self.append_audit(
            &mut tx,
            &lease.workspace_id,
            DREAM_EXECUTOR_ACTOR,
            "dream.fail",
            Some("dream"),
            Some(&lease.dream_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn lock_dream_lease_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        lease: &DreamLease,
    ) -> Result<(), StoreError> {
        let id: Option<String> = sqlx::query_scalar(
            "SELECT id FROM dreams \
             WHERE workspace_id = $1 AND id = $2 AND status = 'running' \
               AND lease_owner = $3 AND claim_generation = $4 \
             FOR UPDATE",
        )
        .bind(&lease.workspace_id)
        .bind(&lease.dream_id)
        .bind(&lease.owner)
        .bind(lease.generation)
        .fetch_optional(&mut **tx)
        .await?;
        id.map(|_| ()).ok_or(StoreError::DreamLeaseLost)
    }
}
