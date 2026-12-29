// SPDX-License-Identifier: Apache-2.0

//! Idempotency records, short claim leases, and advisory-lock serialization.

use std::time::Duration;

use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, Postgres, Transaction};

use crate::{Store, StoreError};

/// Default batch size for deleting expired idempotency records.
pub const DEFAULT_IDEMPOTENCY_CLEANUP_BATCH: i64 = 500;

/// Lease duration for an in-progress idempotency claim.
pub const IDEMPOTENCY_CLAIM_LEASE_SECONDS: u32 = 60;

/// Interval at which an in-flight request renews its idempotency claim lease.
pub const IDEMPOTENCY_CLAIM_RENEW_INTERVAL: Duration = Duration::from_secs(15);

const IDEMPOTENCY_CLAIM_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const IDEMPOTENCY_CLAIM_POLL_INTERVAL: Duration = Duration::from_millis(25);
const IN_PROGRESS_STATUS_CODE: i16 = 0;

/// Stored response for a previously completed keyed request.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct IdempotencyRecord {
    /// Hash of the original request.
    pub request_hash: Vec<u8>,
    /// Stored HTTP status code.
    pub status_code: i16,
    /// Stored JSON response body.
    pub response_body: Value,
    /// Stored replay-safe response headers.
    pub response_headers: Value,
}

/// Outcome of claiming an idempotency key before executing a write handler.
#[derive(Debug)]
pub enum IdempotencyClaim {
    /// A live completed record matches the request hash and should be replayed.
    Replay(IdempotencyRecord),
    /// A live record for the same key carries a different request hash.
    Mismatch,
    /// The caller owns a short-lived in-progress row and may execute the handler.
    Claimed(IdempotencyLease),
}

#[derive(Debug, Clone)]
struct ClaimScope {
    workspace: String,
    principal: String,
    key: String,
    method: String,
    path: String,
}
impl ClaimScope {
    async fn lock(&self, store: &Store) -> Result<Transaction<'static, Postgres>, StoreError> {
        store
            .lock_idempotency(
                &self.workspace,
                &self.principal,
                &self.key,
                &self.method,
                &self.path,
            )
            .await
    }
}
/// Short-lived ownership of an in-progress idempotency row.
///
/// Dropping an active lease spawns a best-effort release so a canceled request
/// does not block retries until the lease expires.
#[derive(Debug)]
pub struct IdempotencyLease {
    store: Store,
    scope: ClaimScope,
    token: String,
    armed: bool,
}

impl IdempotencyLease {
    /// Runs `handler` while renewing the claim lease until it completes.
    pub async fn drive<F: Future>(&self, handler: F) -> F::Output {
        tokio::pin!(handler);
        let mut renew = tokio::time::interval_at(
            tokio::time::Instant::now() + IDEMPOTENCY_CLAIM_RENEW_INTERVAL,
            IDEMPOTENCY_CLAIM_RENEW_INTERVAL,
        );
        renew.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut lease_live = true;
        loop {
            tokio::select! {
                output = &mut handler => return output,
                _ = renew.tick(), if lease_live => {
                    match self.renew().await {
                        Ok(true) => {}
                        Ok(false) => {
                            lease_live = false;
                            tracing::warn!("idempotency claim lease is no longer live");
                        }
                        Err(error) => tracing::warn!(%error, "failed to renew idempotency claim"),
                    }
                }
            }
        }
    }

    /// Extends the lease while this request still owns the row by claim token,
    /// even if the lease lapsed during a stall.
    pub async fn renew(&self) -> Result<bool, StoreError> {
        let mut transaction = self.scope.lock(&self.store).await?;
        let result = sqlx::query(
            "UPDATE idempotency_keys \
             SET expires_at = now() + make_interval(secs => $7) \
             WHERE workspace_id = $1 AND principal_key = $2 AND key = $3 AND method = $4 AND path = $5 \
               AND status_code = 0 AND response_body = to_jsonb($6::text)",
        )
        .bind(&self.scope.workspace)
        .bind(&self.scope.principal)
        .bind(&self.scope.key)
        .bind(&self.scope.method)
        .bind(&self.scope.path)
        .bind(&self.token)
        .bind(f64::from(IDEMPOTENCY_CLAIM_LEASE_SECONDS))
        .execute(&mut *transaction)
        .await?;
        let renewed = result.rows_affected() == 1;
        transaction.commit().await?;
        Ok(renewed)
    }

    /// Stores the completed response on this claim with a 24-hour expiry.
    ///
    /// Returns `false` when the claim was lost and the row was left untouched.
    pub async fn finalize(
        &mut self,
        request_hash: &[u8],
        status_code: u16,
        response_body: &Value,
        response_headers: &Value,
    ) -> Result<bool, StoreError> {
        let status = i16::try_from(status_code)
            .map_err(|_| StoreError::Invalid("status code out of range".to_owned()))?;
        let mut transaction = self.scope.lock(&self.store).await?;
        let result = sqlx::query(
            "UPDATE idempotency_keys SET \
               request_hash = $6, status_code = $7, response_body = $8, response_headers = $9, \
               created_at = now(), expires_at = now() + interval '24 hours' \
             WHERE workspace_id = $1 AND principal_key = $2 AND key = $3 AND method = $4 AND path = $5 \
               AND status_code = 0 AND response_body = to_jsonb($10::text)",
        )
        .bind(&self.scope.workspace)
        .bind(&self.scope.principal)
        .bind(&self.scope.key)
        .bind(&self.scope.method)
        .bind(&self.scope.path)
        .bind(request_hash)
        .bind(status)
        .bind(response_body)
        .bind(response_headers)
        .bind(&self.token)
        .execute(&mut *transaction)
        .await?;
        let finalized = result.rows_affected() == 1;
        transaction.commit().await?;
        self.armed = false;
        Ok(finalized)
    }

    /// Removes the in-progress row so a failed request can be retried.
    pub async fn release(mut self) -> Result<bool, StoreError> {
        let result = release_claim_row(&self.store, &self.scope, &self.token).await;
        if result.is_ok() {
            self.armed = false;
        }
        result
    }
}

impl Drop for IdempotencyLease {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let store = self.store.clone();
            let scope = self.scope.clone();
            let token = self.token.clone();
            handle.spawn(async move {
                if let Err(error) = release_claim_row(&store, &scope, &token).await {
                    tracing::warn!(%error, "failed to release abandoned idempotency claim");
                }
            });
        }
    }
}

async fn release_claim_row(
    store: &Store,
    scope: &ClaimScope,
    token: &str,
) -> Result<bool, StoreError> {
    let mut transaction = scope.lock(store).await?;
    let result = sqlx::query(
        "DELETE FROM idempotency_keys \
         WHERE workspace_id = $1 AND principal_key = $2 AND key = $3 AND method = $4 AND path = $5 \
           AND status_code = 0 AND response_body = to_jsonb($6::text)",
    )
    .bind(&scope.workspace)
    .bind(&scope.principal)
    .bind(&scope.key)
    .bind(&scope.method)
    .bind(&scope.path)
    .bind(token)
    .execute(&mut *transaction)
    .await?;
    let released = result.rows_affected() == 1;
    transaction.commit().await?;
    Ok(released)
}

/// Computes the canonical request hash: method, path, sorted query pairs, raw body.
#[must_use]
pub fn request_hash(method: &str, path: &str, query: &str, body: &[u8]) -> Vec<u8> {
    let mut hasher = Sha256::new();
    hasher.update(method.as_bytes());
    hasher.update(b"\n");
    hasher.update(path.as_bytes());
    hasher.update(b"\n");
    let mut pairs: Vec<&str> = query.split('&').filter(|pair| !pair.is_empty()).collect();
    pairs.sort_unstable();
    hasher.update(pairs.join("&").as_bytes());
    hasher.update(b"\n");
    hasher.update(body);
    hasher.finalize().to_vec()
}

impl Store {
    /// Acquires the short-lived idempotency advisory lock on the dedicated lock pool.
    ///
    /// Callers must release the transaction around the handler: it may only span
    /// claim, lease-renewal, finalization, and release record operations.
    pub async fn lock_idempotency(
        &self,
        workspace_id: &str,
        principal_key: &str,
        key: &str,
        method: &str,
        path: &str,
    ) -> Result<Transaction<'static, Postgres>, StoreError> {
        let mut transaction = self.begin_lock_tx().await?;
        sqlx::query(
            "SELECT set_config('lock_timeout', '5s', true), \
                    set_config('app.workspace_id', $1, true)",
        )
        .bind(workspace_id)
        .execute(&mut *transaction)
        .await?;
        let lock_key = format!("{workspace_id}\n{principal_key}\n{key}\n{method}\n{path}");
        let locked = sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(lock_key)
            .execute(&mut *transaction)
            .await;
        if let Err(error) = locked {
            if let sqlx::Error::Database(database_error) = &error
                && database_error.code().as_deref() == Some("55P03")
            {
                return Err(StoreError::Conflict(
                    "idempotent request in progress".to_owned(),
                ));
            }
            return Err(error.into());
        }
        Ok(transaction)
    }

    /// Claims an idempotency key, replaying completed records and waiting boundedly
    /// on a concurrent in-progress claim.
    pub async fn claim_idempotency(
        &self,
        workspace_id: &str,
        principal_key: &str,
        key: &str,
        method: &str,
        path: &str,
        request_hash: &[u8],
    ) -> Result<IdempotencyClaim, StoreError> {
        let deadline = tokio::time::Instant::now() + IDEMPOTENCY_CLAIM_WAIT_TIMEOUT;
        loop {
            let mut transaction = self
                .lock_idempotency(workspace_id, principal_key, key, method, path)
                .await?;
            let record = self
                .load_idempotency(
                    &mut transaction,
                    workspace_id,
                    principal_key,
                    key,
                    method,
                    path,
                )
                .await?;
            if let Some(record) = record {
                let in_progress = record.status_code == IN_PROGRESS_STATUS_CODE;
                if record.request_hash != request_hash {
                    release_lock(transaction).await;
                    return Ok(IdempotencyClaim::Mismatch);
                }
                if !in_progress {
                    release_lock(transaction).await;
                    return Ok(IdempotencyClaim::Replay(record));
                }
                release_lock(transaction).await;
                if tokio::time::Instant::now() >= deadline {
                    return Err(StoreError::Conflict(
                        "idempotent request in progress".to_owned(),
                    ));
                }
                tokio::time::sleep(IDEMPOTENCY_CLAIM_POLL_INTERVAL).await;
                continue;
            }
            let token = format!("idem_claim_{}", uuid::Uuid::now_v7().simple());
            let claimed = self
                .insert_idempotency_claim(
                    &mut transaction,
                    workspace_id,
                    principal_key,
                    key,
                    method,
                    path,
                    request_hash,
                    &token,
                )
                .await?;
            transaction.commit().await?;
            if claimed {
                return Ok(IdempotencyClaim::Claimed(IdempotencyLease {
                    store: self.clone(),
                    scope: ClaimScope {
                        workspace: workspace_id.to_owned(),
                        principal: principal_key.to_owned(),
                        key: key.to_owned(),
                        method: method.to_owned(),
                        path: path.to_owned(),
                    },
                    token,
                    armed: true,
                }));
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn insert_idempotency_claim(
        &self,
        conn: &mut PgConnection,
        workspace_id: &str,
        principal_key: &str,
        key: &str,
        method: &str,
        path: &str,
        request_hash: &[u8],
        token: &str,
    ) -> Result<bool, StoreError> {
        let result = sqlx::query(
            "INSERT INTO idempotency_keys \
             (workspace_id, principal_key, key, method, path, request_hash, status_code, response_body, expires_at) \
             VALUES ($1, $2, $3, $4, $5, $6, 0, $7, now() + make_interval(secs => $8)) \
             ON CONFLICT (workspace_id, principal_key, key, method, path) DO UPDATE SET \
               request_hash = EXCLUDED.request_hash, \
               status_code = EXCLUDED.status_code, \
               response_body = EXCLUDED.response_body, \
               response_headers = '{}'::jsonb, \
               created_at = now(), \
               expires_at = EXCLUDED.expires_at \
             WHERE idempotency_keys.expires_at <= now()",
        )
        .bind(workspace_id)
        .bind(principal_key)
        .bind(key)
        .bind(method)
        .bind(path)
        .bind(request_hash)
        .bind(Value::String(token.to_owned()))
        .bind(f64::from(IDEMPOTENCY_CLAIM_LEASE_SECONDS))
        .execute(conn)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Loads a live idempotency row for the key, if one exists and has not expired.
    ///
    /// In-progress claim rows use status code `0` and a JSON string token as body.
    pub async fn load_idempotency(
        &self,
        conn: &mut PgConnection,
        workspace_id: &str,
        principal_key: &str,
        key: &str,
        method: &str,
        path: &str,
    ) -> Result<Option<IdempotencyRecord>, StoreError> {
        sqlx::query_as::<_, IdempotencyRecord>(
            "SELECT request_hash, status_code, response_body, response_headers \
             FROM idempotency_keys \
             WHERE workspace_id = $1 AND principal_key = $2 AND key = $3 AND method = $4 AND path = $5 \
               AND expires_at > now()",
        )
        .bind(workspace_id)
        .bind(principal_key)
        .bind(key)
        .bind(method)
        .bind(path)
        .fetch_optional(conn)
        .await
        .map_err(Into::into)
    }

    /// Deletes up to `batch_limit` expired idempotency records and returns how
    /// many rows were removed.
    ///
    /// Rows are selected with `FOR UPDATE SKIP LOCKED`, so concurrent maintenance
    /// tasks on multiple server replicas can prune without blocking each other.
    pub async fn delete_expired_idempotency(&self, batch_limit: i64) -> Result<u64, StoreError> {
        if batch_limit <= 0 {
            return Err(StoreError::Invalid(
                "idempotency cleanup batch limit must be greater than zero".to_owned(),
            ));
        }
        let result = sqlx::query(
            "WITH expired AS ( \
               SELECT workspace_id, principal_key, key, method, path FROM idempotency_keys \
               WHERE expires_at <= now() \
               ORDER BY expires_at \
               LIMIT $1 \
               FOR UPDATE SKIP LOCKED \
             ) \
             DELETE FROM idempotency_keys AS target \
             USING expired \
             WHERE target.workspace_id = expired.workspace_id \
               AND target.principal_key = expired.principal_key \
               AND target.key = expired.key \
               AND target.method = expired.method \
               AND target.path = expired.path",
        )
        .bind(batch_limit)
        .execute(&mut *self.acquire_primary_conn().await?)
        .await?;
        Ok(result.rows_affected())
    }

    /// Stores or replaces the idempotency record with a 24-hour expiry.
    #[allow(clippy::too_many_arguments)]
    pub async fn store_idempotency(
        &self,
        conn: &mut PgConnection,
        workspace_id: &str,
        principal_key: &str,
        key: &str,
        method: &str,
        path: &str,
        request_hash: &[u8],
        status_code: u16,
        response_body: &Value,
    ) -> Result<(), StoreError> {
        let status = i16::try_from(status_code)
            .map_err(|_| StoreError::Invalid("status code out of range".to_owned()))?;
        sqlx::query(
            "INSERT INTO idempotency_keys \
             (workspace_id, principal_key, key, method, path, request_hash, status_code, response_body, expires_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now() + interval '24 hours') \
             ON CONFLICT (workspace_id, principal_key, key, method, path) DO UPDATE SET \
               request_hash = EXCLUDED.request_hash, \
               status_code = EXCLUDED.status_code, \
               response_body = EXCLUDED.response_body, \
               created_at = now(), \
               expires_at = EXCLUDED.expires_at",
        )
        .bind(workspace_id)
        .bind(principal_key)
        .bind(key)
        .bind(method)
        .bind(path)
        .bind(request_hash)
        .bind(status)
        .bind(response_body)
        .execute(conn)
        .await?;
        Ok(())
    }
}

async fn release_lock(transaction: Transaction<'static, Postgres>) {
    if let Err(error) = transaction.commit().await {
        tracing::warn!(%error, "failed to release idempotency lock");
    }
}
