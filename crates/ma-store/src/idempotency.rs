// SPDX-License-Identifier: Apache-2.0

//! Idempotency records and advisory-lock serialization.

use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, Postgres, Transaction};

use crate::{Store, StoreError};

/// Default batch size for deleting expired idempotency records.
pub const DEFAULT_IDEMPOTENCY_CLEANUP_BATCH: i64 = 500;

/// Stored response for a previously completed keyed request.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct IdempotencyRecord {
    /// Hash of the original request.
    pub request_hash: Vec<u8>,
    /// Stored HTTP status code.
    pub status_code: i16,
    /// Stored JSON response body.
    pub response_body: Value,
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
    /// Acquires the idempotency advisory lock on the dedicated lock pool.
    ///
    /// The lock is transaction-scoped and released when the transaction commits or drops.
    pub async fn lock_idempotency(
        &self,
        workspace_id: &str,
        key: &str,
        method: &str,
        path: &str,
    ) -> Result<Transaction<'static, Postgres>, StoreError> {
        let mut transaction = self.lock_pool().begin().await?;
        sqlx::query(
            "SELECT set_config('lock_timeout', '5s', true), \
                    set_config('app.workspace_id', $1, true)",
        )
        .bind(workspace_id)
        .execute(&mut *transaction)
        .await?;
        let lock_key = format!("{workspace_id}\n{key}\n{method}\n{path}");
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

    /// Loads a live idempotency record for the key, if one exists and has not expired.
    pub async fn load_idempotency(
        &self,
        conn: &mut PgConnection,
        workspace_id: &str,
        key: &str,
        method: &str,
        path: &str,
    ) -> Result<Option<IdempotencyRecord>, StoreError> {
        sqlx::query_as::<_, IdempotencyRecord>(
            "SELECT request_hash, status_code, response_body FROM idempotency_keys \
             WHERE workspace_id = $1 AND key = $2 AND method = $3 AND path = $4 \
               AND expires_at > now()",
        )
        .bind(workspace_id)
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
               SELECT workspace_id, key, method, path FROM idempotency_keys \
               WHERE expires_at <= now() \
               ORDER BY expires_at \
               LIMIT $1 \
               FOR UPDATE SKIP LOCKED \
             ) \
             DELETE FROM idempotency_keys AS target \
             USING expired \
             WHERE target.workspace_id = expired.workspace_id \
               AND target.key = expired.key \
               AND target.method = expired.method \
               AND target.path = expired.path",
        )
        .bind(batch_limit)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }

    /// Stores or replaces the idempotency record with a 24-hour expiry.
    #[allow(clippy::too_many_arguments)]
    pub async fn store_idempotency(
        &self,
        conn: &mut PgConnection,
        workspace_id: &str,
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
             (workspace_id, key, method, path, request_hash, status_code, response_body, expires_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, now() + interval '24 hours') \
             ON CONFLICT (workspace_id, key, method, path) DO UPDATE SET \
               request_hash = EXCLUDED.request_hash, \
               status_code = EXCLUDED.status_code, \
               response_body = EXCLUDED.response_body, \
               created_at = now(), \
               expires_at = EXCLUDED.expires_at",
        )
        .bind(workspace_id)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_hash_is_stable_and_query_order_independent() {
        let first = request_hash("POST", "/v1/agents", "b=2&a=1", b"{\"name\":\"x\"}");
        let second = request_hash("POST", "/v1/agents", "a=1&b=2", b"{\"name\":\"x\"}");
        assert_eq!(first, second);
        assert_eq!(first.len(), 32);
    }

    #[test]
    fn request_hash_distinguishes_method_path_and_body() {
        let base = request_hash("POST", "/v1/agents", "", b"{}");
        assert_ne!(base, request_hash("PUT", "/v1/agents", "", b"{}"));
        assert_ne!(base, request_hash("POST", "/v1/environments", "", b"{}"));
        assert_ne!(base, request_hash("POST", "/v1/agents", "", b"{\"a\":1}"));
    }
}
