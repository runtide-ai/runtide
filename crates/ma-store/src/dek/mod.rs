// SPDX-License-Identifier: Apache-2.0

//! Multi-version workspace DEK storage, two-phase rotation, and bounded TTL zeroizing cache.
//!
//! Implements [ADR 0033](../../../docs/adr/0033-multiversion-dek-rotation-and-cache.md):
//! - `workspace_data_keys` remains the active workspace key pointer and metadata table.
//! - `workspace_data_key_versions` retains `active`, `decrypt_only`, and `retired` DEK versions.
//! - All KMS wrap/unwrap operations happen outside open PostgreSQL transactions.
//! - Batch re-encryption uses `FOR UPDATE SKIP LOCKED` and skips live OAuth refresh leases.

use std::collections::HashMap;
use std::fmt;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use sqlx::FromRow;
use time::OffsetDateTime;
use zeroize::Zeroizing;

use crate::kms::{Kms, field_aad, open, random_bytes, seal};
use crate::{Store, StoreError, WorkspaceKeyMetadata};

/// Default TTL in seconds for the in-process zeroizing DEK cache.
pub const DEFAULT_DEK_CACHE_TTL_SECONDS: u64 = 120;

/// Default maximum number of cached `(scope, workspace_id, dek_version)` entries.
pub const DEFAULT_DEK_CACHE_MAX_ENTRIES: usize = 4096;

/// Default per-table batch size for [`Store::reencrypt_workspace_dek_batch`].
pub const DEFAULT_REENCRYPT_BATCH_SIZE: i64 = 100;

/// Unwrapped active workspace DEK paired with its monotonic version.
#[derive(Clone)]
pub struct ActiveDek {
    /// Monotonic DEK version recorded alongside newly sealed ciphertexts.
    pub version: i32,
    /// Unwrapped 256-bit AES-GCM key material, zeroized on drop.
    pub key: Zeroizing<[u8; 32]>,
}

impl fmt::Debug for ActiveDek {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ActiveDek")
            .field("version", &self.version)
            .field("key", &"<redacted>")
            .finish()
    }
}

/// Stored metadata for one version in `workspace_data_key_versions`.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct WorkspaceKeyVersionMetadata {
    /// Owning workspace.
    pub workspace_id: String,
    /// Monotonic DEK version.
    pub dek_version: i32,
    /// Field-envelope encryption format version.
    pub encryption_version: i16,
    /// KEK identifier that wrapped this DEK.
    pub kek_id: String,
    /// KEK version that wrapped this DEK.
    pub kek_version: String,
    /// Lifecycle status (`active`, `decrypt_only`, `retired`).
    pub status: String,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Last update timestamp.
    pub updated_at: OffsetDateTime,
    /// Retirement timestamp when `status == "retired"`.
    pub retired_at: Option<OffsetDateTime>,
}

/// Summary returned by one bounded batch re-encryption pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DekReencryptionBatchReport {
    /// Target DEK version rows were re-encrypted onto.
    pub target_dek_version: i32,
    /// Credentials re-encrypted in this batch.
    pub credentials_reencrypted: u64,
    /// Session resources re-encrypted in this batch.
    pub session_resources_reencrypted: u64,
    /// Deployment resource secrets re-encrypted in this batch.
    pub deployment_secrets_reencrypted: u64,
    /// Tunnel connector tokens re-encrypted in this batch.
    pub tunnels_reencrypted: u64,
    /// Total rows across all four tables still referencing a prior DEK version.
    pub remaining_rows: i64,
}

impl DekReencryptionBatchReport {
    /// Total number of rows re-encrypted in this pass.
    #[must_use]
    pub const fn total_reencrypted(&self) -> u64 {
        self.credentials_reencrypted
            + self.session_resources_reencrypted
            + self.deployment_secrets_reencrypted
            + self.tunnels_reencrypted
    }
}

#[derive(Debug, Clone, FromRow)]
struct WorkspaceDataKeyRow {
    workspace_id: String,
    wrapped_dek: Vec<u8>,
    encryption_version: i16,
    kek_id: String,
    kek_version: String,
    dek_version: i32,
    status: String,
    updated_at: OffsetDateTime,
}

impl From<WorkspaceDataKeyRow> for WorkspaceKeyMetadata {
    fn from(row: WorkspaceDataKeyRow) -> Self {
        Self {
            workspace_id: row.workspace_id,
            encryption_version: row.encryption_version,
            kek_id: row.kek_id,
            kek_version: row.kek_version,
            dek_version: row.dek_version,
            status: row.status,
            updated_at: row.updated_at,
        }
    }
}

#[derive(Debug, FromRow)]
struct WorkspaceKeyVersionRow {
    wrapped_dek: Vec<u8>,
    encryption_version: i16,
    status: String,
}

#[derive(Debug, FromRow)]
struct EncryptedCredentialRow {
    id: String,
    secret_nonce: Vec<u8>,
    secret_ciphertext: Vec<u8>,
    secret_encryption_version: i16,
    secret_dek_version: i32,
}

#[derive(Debug, FromRow)]
struct EncryptedResourceRow {
    id: String,
    token_nonce: Vec<u8>,
    token_ciphertext: Vec<u8>,
    token_encryption_version: i16,
    token_dek_version: i32,
}

#[derive(Debug, FromRow)]
struct EncryptedDeploymentSecretRow {
    deployment_id: String,
    resource_index: i32,
    token_nonce: Vec<u8>,
    token_ciphertext: Vec<u8>,
    token_encryption_version: i16,
    token_dek_version: i32,
}

#[derive(Debug, FromRow)]
struct EncryptedTunnelRow {
    id: String,
    token_nonce: Vec<u8>,
    token_ciphertext: Vec<u8>,
    token_encryption_version: i16,
    token_dek_version: i32,
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct VersionCacheKey {
    kms_scope: String,
    workspace_id: String,
    dek_version: i32,
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct ActiveCacheKey {
    kms_scope: String,
    workspace_id: String,
}

struct CachedDek {
    key: Zeroizing<[u8; 32]>,
    inserted_at: Instant,
    expires_at: Instant,
}

struct CachedActiveVersion {
    dek_version: i32,
    inserted_at: Instant,
    expires_at: Instant,
}

#[derive(Default)]
struct DekCacheState {
    versions: HashMap<VersionCacheKey, CachedDek>,
    active: HashMap<ActiveCacheKey, CachedActiveVersion>,
}

/// Bounded TTL in-process cache of zeroized workspace DEKs.
pub(crate) struct DekCache {
    ttl: Duration,
    max_entries: usize,
    state: Mutex<DekCacheState>,
}

impl fmt::Debug for DekCache {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DekCache")
            .field("ttl", &self.ttl)
            .field("max_entries", &self.max_entries)
            .finish_non_exhaustive()
    }
}

impl DekCache {
    pub(crate) fn new(ttl: Duration, max_entries: usize) -> Self {
        Self {
            ttl,
            max_entries: max_entries.max(1),
            state: Mutex::new(DekCacheState::default()),
        }
    }

    fn enabled(&self) -> bool {
        !self.ttl.is_zero()
    }

    pub(crate) fn get_version(
        &self,
        kms_scope: &str,
        workspace_id: &str,
        dek_version: i32,
    ) -> Option<Zeroizing<[u8; 32]>> {
        if !self.enabled() {
            return None;
        }
        let now = Instant::now();
        let key = VersionCacheKey {
            kms_scope: kms_scope.to_owned(),
            workspace_id: workspace_id.to_owned(),
            dek_version,
        };
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = guard.versions.get(&key) {
            if entry.expires_at > now {
                return Some(entry.key.clone());
            }
            guard.versions.remove(&key);
        }
        None
    }

    pub(crate) fn get_active(&self, kms_scope: &str, workspace_id: &str) -> Option<ActiveDek> {
        if !self.enabled() {
            return None;
        }
        let now = Instant::now();
        let active_key = ActiveCacheKey {
            kms_scope: kms_scope.to_owned(),
            workspace_id: workspace_id.to_owned(),
        };
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let version = match guard.active.get(&active_key) {
            Some(entry) if entry.expires_at > now => entry.dek_version,
            Some(_) => {
                guard.active.remove(&active_key);
                return None;
            }
            None => return None,
        };
        let version_key = VersionCacheKey {
            kms_scope: kms_scope.to_owned(),
            workspace_id: workspace_id.to_owned(),
            dek_version: version,
        };
        match guard.versions.get(&version_key) {
            Some(entry) if entry.expires_at > now => Some(ActiveDek {
                version,
                key: entry.key.clone(),
            }),
            Some(_) => {
                guard.versions.remove(&version_key);
                None
            }
            None => None,
        }
    }

    pub(crate) fn insert_version(
        &self,
        kms_scope: &str,
        workspace_id: &str,
        dek_version: i32,
        key: Zeroizing<[u8; 32]>,
    ) {
        if !self.enabled() {
            return;
        }
        let now = Instant::now();
        let expires_at = now + self.ttl;
        let cache_key = VersionCacheKey {
            kms_scope: kms_scope.to_owned(),
            workspace_id: workspace_id.to_owned(),
            dek_version,
        };
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.versions.len() >= self.max_entries && !guard.versions.contains_key(&cache_key) {
            guard.versions.retain(|_, entry| entry.expires_at > now);
            if guard.versions.len() >= self.max_entries
                && let Some(oldest_key) = guard
                    .versions
                    .iter()
                    .min_by_key(|(_, entry)| entry.inserted_at)
                    .map(|(k, _)| k.clone())
            {
                guard.versions.remove(&oldest_key);
            }
        }
        guard.versions.insert(
            cache_key,
            CachedDek {
                key,
                inserted_at: now,
                expires_at,
            },
        );
    }

    pub(crate) fn insert_active(
        &self,
        kms_scope: &str,
        workspace_id: &str,
        dek_version: i32,
        key: Zeroizing<[u8; 32]>,
    ) {
        if !self.enabled() {
            return;
        }
        let now = Instant::now();
        let expires_at = now + self.ttl;
        let active_key = ActiveCacheKey {
            kms_scope: kms_scope.to_owned(),
            workspace_id: workspace_id.to_owned(),
        };
        let version_key = VersionCacheKey {
            kms_scope: kms_scope.to_owned(),
            workspace_id: workspace_id.to_owned(),
            dek_version,
        };
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.active.len() >= self.max_entries && !guard.active.contains_key(&active_key) {
            guard.active.retain(|_, entry| entry.expires_at > now);
            if guard.active.len() >= self.max_entries
                && let Some(oldest_key) = guard
                    .active
                    .iter()
                    .min_by_key(|(_, entry)| entry.inserted_at)
                    .map(|(k, _)| k.clone())
            {
                guard.active.remove(&oldest_key);
            }
        }
        guard.active.insert(
            active_key,
            CachedActiveVersion {
                dek_version,
                inserted_at: now,
                expires_at,
            },
        );
        if guard.versions.len() >= self.max_entries && !guard.versions.contains_key(&version_key) {
            guard.versions.retain(|_, entry| entry.expires_at > now);
            if guard.versions.len() >= self.max_entries
                && let Some(oldest_key) = guard
                    .versions
                    .iter()
                    .min_by_key(|(_, entry)| entry.inserted_at)
                    .map(|(k, _)| k.clone())
            {
                guard.versions.remove(&oldest_key);
            }
        }
        guard.versions.insert(
            version_key,
            CachedDek {
                key,
                inserted_at: now,
                expires_at,
            },
        );
    }

    pub(crate) fn invalidate_active(&self, workspace_id: &str) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .active
            .retain(|key, _| key.workspace_id != workspace_id);
    }

    pub(crate) fn evict_version(&self, workspace_id: &str, dek_version: i32) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .versions
            .retain(|key, _| !(key.workspace_id == workspace_id && key.dek_version == dek_version));
        guard.active.retain(|key, entry| {
            !(key.workspace_id == workspace_id && entry.dek_version == dek_version)
        });
    }

    pub(crate) fn invalidate_workspace(&self, workspace_id: &str) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .versions
            .retain(|key, _| key.workspace_id != workspace_id);
        guard
            .active
            .retain(|key, _| key.workspace_id != workspace_id);
    }
}

impl Store {
    /// Evicts cached DEK entries for `workspace_id` from this process's cache.
    pub fn invalidate_dek_cache(&self, workspace_id: &str) {
        self.dek_cache.invalidate_workspace(workspace_id);
    }

    /// Loads or creates the active workspace DEK and its monotonic version.
    ///
    /// Performs KMS wrap/unwrap outside open database transactions and uses the
    /// bounded TTL zeroizing cache on repeated calls.
    pub async fn get_or_create_active_dek(
        &self,
        workspace_id: &str,
        kms: &dyn Kms,
    ) -> Result<ActiveDek, StoreError> {
        let scope = kms.cache_scope();
        if let Some(cached) = self.dek_cache.get_active(&scope, workspace_id) {
            return Ok(cached);
        }
        if let Some(row) = self.load_data_key(workspace_id).await? {
            ensure_supported_encryption_version(row.encryption_version)?;
            let key = unwrap_dek_zeroizing(kms, workspace_id, &row.wrapped_dek).await?;
            self.dek_cache
                .insert_active(&scope, workspace_id, row.dek_version, key.clone());
            return Ok(ActiveDek {
                version: row.dek_version,
                key,
            });
        }

        let candidate = generate_dek_zeroizing()?;
        let wrapped = kms.wrap_dek(workspace_id, &*candidate).await?;
        let kek_id = kms.kek_id();
        let kek_version = kms.kek_version_for_wrapped(&wrapped);

        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let inserted: Option<i32> = sqlx::query_scalar(
            "INSERT INTO workspace_data_keys \
             (workspace_id, wrapped_dek, encryption_version, kek_id, kek_version, \
              dek_version, status, updated_at) \
             VALUES ($1, $2, 1, $3, $4, 1, 'active', now()) \
             ON CONFLICT (workspace_id) DO NOTHING \
             RETURNING dek_version",
        )
        .bind(workspace_id)
        .bind(&wrapped)
        .bind(kek_id)
        .bind(&kek_version)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(dek_version) = inserted {
            sqlx::query(
                "INSERT INTO workspace_data_key_versions \
                 (workspace_id, dek_version, wrapped_dek, encryption_version, kek_id, \
                  kek_version, status, created_at, updated_at) \
                 VALUES ($1, $2, $3, 1, $4, $5, 'active', now(), now()) \
                 ON CONFLICT (workspace_id, dek_version) DO NOTHING",
            )
            .bind(workspace_id)
            .bind(dek_version)
            .bind(&wrapped)
            .bind(kek_id)
            .bind(&kek_version)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            self.dek_cache
                .insert_active(&scope, workspace_id, dek_version, candidate.clone());
            return Ok(ActiveDek {
                version: dek_version,
                key: candidate,
            });
        }
        tx.commit().await?;

        let row = self.load_data_key(workspace_id).await?.ok_or_else(|| {
            StoreError::Crypto("workspace data key missing after creation".to_owned())
        })?;
        ensure_supported_encryption_version(row.encryption_version)?;
        let key = unwrap_dek_zeroizing(kms, workspace_id, &row.wrapped_dek).await?;
        self.dek_cache
            .insert_active(&scope, workspace_id, row.dek_version, key.clone());
        Ok(ActiveDek {
            version: row.dek_version,
            key,
        })
    }

    /// Loads and unwraps a specific workspace DEK version (`active` or `decrypt_only`).
    ///
    /// Fails closed when the version does not exist or has been retired.
    pub async fn get_dek_version(
        &self,
        workspace_id: &str,
        dek_version: i32,
        kms: &dyn Kms,
    ) -> Result<Zeroizing<[u8; 32]>, StoreError> {
        if dek_version < 1 {
            return Err(StoreError::Crypto(format!(
                "invalid DEK version {dek_version}"
            )));
        }
        let scope = kms.cache_scope();
        if let Some(cached) = self
            .dek_cache
            .get_version(&scope, workspace_id, dek_version)
        {
            return Ok(cached);
        }
        let mut conn = self.scoped_conn(workspace_id).await?;
        let row: Option<WorkspaceKeyVersionRow> = sqlx::query_as(
            "SELECT wrapped_dek, encryption_version, status \
             FROM workspace_data_key_versions \
             WHERE workspace_id = $1 AND dek_version = $2",
        )
        .bind(workspace_id)
        .bind(dek_version)
        .fetch_optional(&mut *conn)
        .await?;
        let row = match row {
            Some(row) => row,
            None => {
                // Backward-compatible fallback if a pre-0022 row was inserted
                // directly into workspace_data_keys without a versions row.
                let fallback = self.load_data_key(workspace_id).await?;
                match fallback {
                    Some(active) if active.dek_version == dek_version => WorkspaceKeyVersionRow {
                        wrapped_dek: active.wrapped_dek,
                        encryption_version: active.encryption_version,
                        status: active.status,
                    },
                    _ => return Err(StoreError::NotFound),
                }
            }
        };
        if row.status == "retired" {
            return Err(StoreError::Crypto(format!(
                "workspace DEK version {dek_version} is retired"
            )));
        }
        ensure_supported_encryption_version(row.encryption_version)?;
        let key = unwrap_dek_zeroizing(kms, workspace_id, &row.wrapped_dek).await?;
        self.dek_cache
            .insert_version(&scope, workspace_id, dek_version, key.clone());
        Ok(key)
    }

    /// Returns a cached DEK version if already present in process memory.
    pub(crate) fn get_cached_dek_version(
        &self,
        workspace_id: &str,
        dek_version: i32,
        kms: &dyn Kms,
    ) -> Option<Zeroizing<[u8; 32]>> {
        self.dek_cache
            .get_version(&kms.cache_scope(), workspace_id, dek_version)
    }

    /// Loads or creates the active workspace data encryption key, unwrapped.
    pub async fn get_or_create_dek(
        &self,
        workspace_id: &str,
        kms: &dyn Kms,
    ) -> Result<[u8; 32], StoreError> {
        let active = self.get_or_create_active_dek(workspace_id, kms).await?;
        Ok(*active.key)
    }

    /// Returns stored metadata for the active workspace data key without unwrapping it.
    pub async fn workspace_key_metadata(
        &self,
        workspace_id: &str,
    ) -> Result<Option<WorkspaceKeyMetadata>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, WorkspaceKeyMetadata>(
            "SELECT workspace_id, encryption_version, kek_id, kek_version, \
                    dek_version, status, updated_at \
             FROM workspace_data_keys WHERE workspace_id = $1",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Lists all recorded DEK versions for `workspace_id`, newest first.
    pub async fn list_workspace_key_versions(
        &self,
        workspace_id: &str,
    ) -> Result<Vec<WorkspaceKeyVersionMetadata>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, WorkspaceKeyVersionMetadata>(
            "SELECT workspace_id, dek_version, encryption_version, kek_id, kek_version, \
                    status, created_at, updated_at, retired_at \
             FROM workspace_data_key_versions \
             WHERE workspace_id = $1 \
             ORDER BY dek_version DESC",
        )
        .bind(workspace_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Re-wraps the active workspace DEK with the current KMS KEK metadata.
    ///
    /// Performs KMS unwrap and wrap outside open database transactions and
    /// commits with a compare-and-swap on `(dek_version, wrapped_dek)`. Field
    /// ciphertext is untouched; the plaintext DEK is preserved.
    pub async fn rewrap_workspace_dek(
        &self,
        workspace_id: &str,
        kms: &dyn Kms,
    ) -> Result<WorkspaceKeyMetadata, StoreError> {
        let current = self
            .load_data_key(workspace_id)
            .await?
            .ok_or(StoreError::NotFound)?;
        ensure_supported_encryption_version(current.encryption_version)?;
        let dek = unwrap_dek_zeroizing(kms, workspace_id, &current.wrapped_dek).await?;
        let wrapped = kms.wrap_dek(workspace_id, &*dek).await?;
        let kek_id = kms.kek_id();
        let kek_version = kms.kek_version_for_wrapped(&wrapped);

        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let updated = sqlx::query_as::<_, WorkspaceDataKeyRow>(
            "UPDATE workspace_data_keys \
             SET wrapped_dek = $4, kek_id = $5, kek_version = $6, updated_at = now() \
             WHERE workspace_id = $1 AND dek_version = $2 AND wrapped_dek = $3 \
             RETURNING workspace_id, wrapped_dek, encryption_version, kek_id, kek_version, \
                       dek_version, status, updated_at",
        )
        .bind(workspace_id)
        .bind(current.dek_version)
        .bind(&current.wrapped_dek)
        .bind(&wrapped)
        .bind(kek_id)
        .bind(&kek_version)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| {
            StoreError::Conflict(
                "workspace DEK changed concurrently during rewrap; retry".to_owned(),
            )
        })?;
        sqlx::query(
            "INSERT INTO workspace_data_key_versions \
             (workspace_id, dek_version, wrapped_dek, encryption_version, kek_id, \
              kek_version, status, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, 'active', now(), now()) \
             ON CONFLICT (workspace_id, dek_version) DO UPDATE \
             SET wrapped_dek = EXCLUDED.wrapped_dek, \
                 kek_id = EXCLUDED.kek_id, \
                 kek_version = EXCLUDED.kek_version, \
                 updated_at = now()",
        )
        .bind(workspace_id)
        .bind(updated.dek_version)
        .bind(&wrapped)
        .bind(updated.encryption_version)
        .bind(kek_id)
        .bind(&kek_version)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(updated.into())
    }

    /// Phase 1 of DEK rotation: creates and activates `dek_version + 1`,
    /// demoting the prior active version to `decrypt_only`.
    ///
    /// Performs KMS wrapping outside any PostgreSQL transaction. Existing
    /// ciphertexts remain readable via their recorded `*_dek_version`.
    pub async fn begin_rotate_workspace_dek(
        &self,
        workspace_id: &str,
        kms: &dyn Kms,
    ) -> Result<WorkspaceKeyMetadata, StoreError> {
        let new_dek = generate_dek_zeroizing()?;
        let wrapped = kms.wrap_dek(workspace_id, &*new_dek).await?;
        let kek_id = kms.kek_id();
        let kek_version = kms.kek_version_for_wrapped(&wrapped);

        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, WorkspaceDataKeyRow>(
            "SELECT workspace_id, wrapped_dek, encryption_version, kek_id, kek_version, \
                    dek_version, status, updated_at \
             FROM workspace_data_keys WHERE workspace_id = $1 FOR UPDATE",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        ensure_supported_encryption_version(current.encryption_version)?;

        // Ensure the prior active version exists in the version history table
        // before demoting it to decrypt_only.
        sqlx::query(
            "INSERT INTO workspace_data_key_versions \
             (workspace_id, dek_version, wrapped_dek, encryption_version, kek_id, \
              kek_version, status, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, 'decrypt_only', now(), now()) \
             ON CONFLICT (workspace_id, dek_version) DO UPDATE \
             SET status = 'decrypt_only', updated_at = now()",
        )
        .bind(workspace_id)
        .bind(current.dek_version)
        .bind(&current.wrapped_dek)
        .bind(current.encryption_version)
        .bind(&current.kek_id)
        .bind(&current.kek_version)
        .execute(&mut *tx)
        .await?;

        let next_version = current
            .dek_version
            .checked_add(1)
            .ok_or_else(|| StoreError::Crypto("workspace DEK version overflow".to_owned()))?;

        sqlx::query(
            "INSERT INTO workspace_data_key_versions \
             (workspace_id, dek_version, wrapped_dek, encryption_version, kek_id, \
              kek_version, status, created_at, updated_at) \
             VALUES ($1, $2, $3, 1, $4, $5, 'active', now(), now())",
        )
        .bind(workspace_id)
        .bind(next_version)
        .bind(&wrapped)
        .bind(kek_id)
        .bind(&kek_version)
        .execute(&mut *tx)
        .await?;

        let updated = sqlx::query_as::<_, WorkspaceDataKeyRow>(
            "UPDATE workspace_data_keys \
             SET wrapped_dek = $2, encryption_version = 1, kek_id = $3, kek_version = $4, \
                 dek_version = $5, status = 'active', updated_at = now() \
             WHERE workspace_id = $1 \
             RETURNING workspace_id, wrapped_dek, encryption_version, kek_id, kek_version, \
                       dek_version, status, updated_at",
        )
        .bind(workspace_id)
        .bind(&wrapped)
        .bind(kek_id)
        .bind(&kek_version)
        .bind(next_version)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;

        self.dek_cache.invalidate_active(workspace_id);
        self.dek_cache
            .insert_active(&kms.cache_scope(), workspace_id, next_version, new_dek);
        Ok(updated.into())
    }

    /// Phase 2 of DEK rotation: re-encrypts up to `batch_size` rows per
    /// encrypted table onto `target_dek_version` using `FOR UPDATE SKIP LOCKED`.
    ///
    /// Pre-loads all non-retired DEK versions outside database transactions so
    /// zero KMS network calls occur while holding row locks. Credentials with a
    /// live OAuth refresh lease are skipped so in-flight refreshes are never
    /// blocked or overwritten.
    pub async fn reencrypt_workspace_dek_batch(
        &self,
        workspace_id: &str,
        target_dek_version: i32,
        batch_size: i64,
        kms: &dyn Kms,
    ) -> Result<DekReencryptionBatchReport, StoreError> {
        if batch_size <= 0 {
            return Err(StoreError::Invalid(
                "re-encryption batch_size must be positive".to_owned(),
            ));
        }
        let target_dek = self
            .get_dek_version(workspace_id, target_dek_version, kms)
            .await?;
        let versions = self.list_workspace_key_versions(workspace_id).await?;
        let mut keys: HashMap<i32, Zeroizing<[u8; 32]>> = HashMap::new();
        keys.insert(target_dek_version, target_dek.clone());
        for version in versions {
            if version.status != "retired" && !keys.contains_key(&version.dek_version) {
                let dek = self
                    .get_dek_version(workspace_id, version.dek_version, kms)
                    .await?;
                keys.insert(version.dek_version, dek);
            }
        }

        let credentials_reencrypted = self
            .reencrypt_credentials_batch(
                workspace_id,
                target_dek_version,
                &target_dek,
                &keys,
                batch_size,
            )
            .await?;
        let session_resources_reencrypted = self
            .reencrypt_session_resources_batch(
                workspace_id,
                target_dek_version,
                &target_dek,
                &keys,
                batch_size,
            )
            .await?;
        let deployment_secrets_reencrypted = self
            .reencrypt_deployment_secrets_batch(
                workspace_id,
                target_dek_version,
                &target_dek,
                &keys,
                batch_size,
            )
            .await?;
        let tunnels_reencrypted = self
            .reencrypt_tunnels_batch(
                workspace_id,
                target_dek_version,
                &target_dek,
                &keys,
                batch_size,
            )
            .await?;

        let remaining_rows = self
            .count_rows_not_on_dek_version(workspace_id, target_dek_version)
            .await?;

        Ok(DekReencryptionBatchReport {
            target_dek_version,
            credentials_reencrypted,
            session_resources_reencrypted,
            deployment_secrets_reencrypted,
            tunnels_reencrypted,
            remaining_rows,
        })
    }

    /// Phase 3 of DEK rotation: explicitly retires a non-active `dek_version`
    /// once zero encrypted rows across all four tables reference it.
    pub async fn retire_workspace_dek_version(
        &self,
        workspace_id: &str,
        dek_version: i32,
    ) -> Result<WorkspaceKeyVersionMetadata, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, WorkspaceKeyVersionMetadata>(
            "SELECT workspace_id, dek_version, encryption_version, kek_id, kek_version, \
                    status, created_at, updated_at, retired_at \
             FROM workspace_data_key_versions \
             WHERE workspace_id = $1 AND dek_version = $2 \
             FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(dek_version)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;

        if current.status == "active" {
            return Err(StoreError::Conflict(
                "active workspace DEK version cannot be retired".to_owned(),
            ));
        }
        if current.status == "retired" {
            tx.commit().await?;
            self.dek_cache.evict_version(workspace_id, dek_version);
            return Ok(current);
        }

        let referenced =
            Self::dek_version_is_referenced_tx(&mut tx, workspace_id, dek_version).await?;
        if referenced {
            return Err(StoreError::Conflict(format!(
                "workspace DEK version {dek_version} is still referenced by encrypted rows"
            )));
        }

        let retired = sqlx::query_as::<_, WorkspaceKeyVersionMetadata>(
            "UPDATE workspace_data_key_versions \
             SET status = 'retired', retired_at = now(), updated_at = now() \
             WHERE workspace_id = $1 AND dek_version = $2 \
             RETURNING workspace_id, dek_version, encryption_version, kek_id, kek_version, \
                       status, created_at, updated_at, retired_at",
        )
        .bind(workspace_id)
        .bind(dek_version)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        self.dek_cache.evict_version(workspace_id, dek_version);
        Ok(retired)
    }

    /// Rotates the workspace DEK by activating `dek_version + 1` and
    /// re-encrypting existing rows across all four encrypted tables in bounded
    /// `FOR UPDATE SKIP LOCKED` batches.
    ///
    /// Prior versions remain `decrypt_only` until explicitly retired via
    /// [`Store::retire_workspace_dek_version`].
    pub async fn rotate_workspace_dek(
        &self,
        workspace_id: &str,
        kms: &dyn Kms,
    ) -> Result<WorkspaceKeyMetadata, StoreError> {
        let metadata = self.begin_rotate_workspace_dek(workspace_id, kms).await?;
        loop {
            let report = self
                .reencrypt_workspace_dek_batch(
                    workspace_id,
                    metadata.dek_version,
                    DEFAULT_REENCRYPT_BATCH_SIZE,
                    kms,
                )
                .await?;
            if report.remaining_rows == 0 || report.total_reencrypted() == 0 {
                break;
            }
        }
        Ok(metadata)
    }

    async fn load_data_key(
        &self,
        workspace_id: &str,
    ) -> Result<Option<WorkspaceDataKeyRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, WorkspaceDataKeyRow>(
            "SELECT workspace_id, wrapped_dek, encryption_version, kek_id, kek_version, \
                    dek_version, status, updated_at \
             FROM workspace_data_keys WHERE workspace_id = $1",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(Into::into)
    }

    async fn reencrypt_credentials_batch(
        &self,
        workspace_id: &str,
        target_version: i32,
        target_dek: &Zeroizing<[u8; 32]>,
        keys: &HashMap<i32, Zeroizing<[u8; 32]>>,
        batch_size: i64,
    ) -> Result<u64, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let rows = sqlx::query_as::<_, EncryptedCredentialRow>(
            "SELECT id, secret_nonce, secret_ciphertext, secret_encryption_version, \
                    secret_dek_version \
             FROM credentials \
             WHERE workspace_id = $1 AND secret_dek_version <> $2 \
               AND (oauth_refresh_lease_expires_at IS NULL \
                    OR oauth_refresh_lease_expires_at <= now()) \
             ORDER BY id \
             LIMIT $3 \
             FOR UPDATE SKIP LOCKED",
        )
        .bind(workspace_id)
        .bind(target_version)
        .bind(batch_size)
        .fetch_all(&mut *tx)
        .await?;
        let mut updated = 0u64;
        for row in rows {
            ensure_supported_encryption_version(row.secret_encryption_version)?;
            let Some(old_dek) = keys.get(&row.secret_dek_version) else {
                continue;
            };
            let aad = field_aad(workspace_id, &row.id, "auth");
            let plaintext = Zeroizing::new(open(
                old_dek,
                &aad,
                &row.secret_nonce,
                &row.secret_ciphertext,
            )?);
            let (nonce, ciphertext) = seal(target_dek, &aad, &plaintext)?;
            sqlx::query(
                "UPDATE credentials \
                 SET secret_nonce = $3, secret_ciphertext = $4, secret_dek_version = $5 \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(workspace_id)
            .bind(&row.id)
            .bind(&nonce)
            .bind(&ciphertext)
            .bind(target_version)
            .execute(&mut *tx)
            .await?;
            updated += 1;
        }
        tx.commit().await?;
        Ok(updated)
    }

    async fn reencrypt_session_resources_batch(
        &self,
        workspace_id: &str,
        target_version: i32,
        target_dek: &Zeroizing<[u8; 32]>,
        keys: &HashMap<i32, Zeroizing<[u8; 32]>>,
        batch_size: i64,
    ) -> Result<u64, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let rows = sqlx::query_as::<_, EncryptedResourceRow>(
            "SELECT id, token_nonce, token_ciphertext, token_encryption_version, \
                    token_dek_version \
             FROM session_resources \
             WHERE workspace_id = $1 \
               AND token_nonce IS NOT NULL AND token_ciphertext IS NOT NULL \
               AND token_dek_version <> $2 \
             ORDER BY id \
             LIMIT $3 \
             FOR UPDATE SKIP LOCKED",
        )
        .bind(workspace_id)
        .bind(target_version)
        .bind(batch_size)
        .fetch_all(&mut *tx)
        .await?;
        let mut updated = 0u64;
        for row in rows {
            ensure_supported_encryption_version(row.token_encryption_version)?;
            let Some(old_dek) = keys.get(&row.token_dek_version) else {
                continue;
            };
            let aad = field_aad(workspace_id, &row.id, "github_token");
            let plaintext = Zeroizing::new(open(
                old_dek,
                &aad,
                &row.token_nonce,
                &row.token_ciphertext,
            )?);
            let (nonce, ciphertext) = seal(target_dek, &aad, &plaintext)?;
            sqlx::query(
                "UPDATE session_resources \
                 SET token_nonce = $3, token_ciphertext = $4, token_dek_version = $5 \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(workspace_id)
            .bind(&row.id)
            .bind(&nonce)
            .bind(&ciphertext)
            .bind(target_version)
            .execute(&mut *tx)
            .await?;
            updated += 1;
        }
        tx.commit().await?;
        Ok(updated)
    }

    async fn reencrypt_deployment_secrets_batch(
        &self,
        workspace_id: &str,
        target_version: i32,
        target_dek: &Zeroizing<[u8; 32]>,
        keys: &HashMap<i32, Zeroizing<[u8; 32]>>,
        batch_size: i64,
    ) -> Result<u64, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let rows = sqlx::query_as::<_, EncryptedDeploymentSecretRow>(
            "SELECT deployment_id, resource_index, token_nonce, token_ciphertext, \
                    token_encryption_version, token_dek_version \
             FROM deployment_resource_secrets \
             WHERE workspace_id = $1 AND token_dek_version <> $2 \
             ORDER BY deployment_id, resource_index \
             LIMIT $3 \
             FOR UPDATE SKIP LOCKED",
        )
        .bind(workspace_id)
        .bind(target_version)
        .bind(batch_size)
        .fetch_all(&mut *tx)
        .await?;
        let mut updated = 0u64;
        for row in rows {
            ensure_supported_encryption_version(row.token_encryption_version)?;
            let Some(old_dek) = keys.get(&row.token_dek_version) else {
                continue;
            };
            let aad = field_aad(
                workspace_id,
                &row.deployment_id,
                &format!("deployment_github_token:{}", row.resource_index),
            );
            let plaintext = Zeroizing::new(open(
                old_dek,
                &aad,
                &row.token_nonce,
                &row.token_ciphertext,
            )?);
            let (nonce, ciphertext) = seal(target_dek, &aad, &plaintext)?;
            sqlx::query(
                "UPDATE deployment_resource_secrets \
                 SET token_nonce = $4, token_ciphertext = $5, token_dek_version = $6 \
                 WHERE workspace_id = $1 AND deployment_id = $2 AND resource_index = $3",
            )
            .bind(workspace_id)
            .bind(&row.deployment_id)
            .bind(row.resource_index)
            .bind(&nonce)
            .bind(&ciphertext)
            .bind(target_version)
            .execute(&mut *tx)
            .await?;
            updated += 1;
        }
        tx.commit().await?;
        Ok(updated)
    }

    async fn reencrypt_tunnels_batch(
        &self,
        workspace_id: &str,
        target_version: i32,
        target_dek: &Zeroizing<[u8; 32]>,
        keys: &HashMap<i32, Zeroizing<[u8; 32]>>,
        batch_size: i64,
    ) -> Result<u64, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let rows = sqlx::query_as::<_, EncryptedTunnelRow>(
            "SELECT id, token_nonce, token_ciphertext, token_encryption_version, \
                    token_dek_version \
             FROM tunnels \
             WHERE workspace_id = $1 AND token_dek_version <> $2 \
             ORDER BY id \
             LIMIT $3 \
             FOR UPDATE SKIP LOCKED",
        )
        .bind(workspace_id)
        .bind(target_version)
        .bind(batch_size)
        .fetch_all(&mut *tx)
        .await?;
        let mut updated = 0u64;
        for row in rows {
            ensure_supported_encryption_version(row.token_encryption_version)?;
            let Some(old_dek) = keys.get(&row.token_dek_version) else {
                continue;
            };
            let aad = field_aad(workspace_id, &row.id, "tunnel_token");
            let plaintext = Zeroizing::new(open(
                old_dek,
                &aad,
                &row.token_nonce,
                &row.token_ciphertext,
            )?);
            let (nonce, ciphertext) = seal(target_dek, &aad, &plaintext)?;
            sqlx::query(
                "UPDATE tunnels \
                 SET token_nonce = $3, token_ciphertext = $4, token_dek_version = $5 \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(workspace_id)
            .bind(&row.id)
            .bind(&nonce)
            .bind(&ciphertext)
            .bind(target_version)
            .execute(&mut *tx)
            .await?;
            updated += 1;
        }
        tx.commit().await?;
        Ok(updated)
    }

    async fn count_rows_not_on_dek_version(
        &self,
        workspace_id: &str,
        target_version: i32,
    ) -> Result<i64, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let count: i64 = sqlx::query_scalar(
            "SELECT (
                 (SELECT count(*) FROM credentials
                  WHERE workspace_id = $1 AND secret_dek_version <> $2) +
                 (SELECT count(*) FROM session_resources
                  WHERE workspace_id = $1
                    AND token_nonce IS NOT NULL AND token_ciphertext IS NOT NULL
                    AND token_dek_version <> $2) +
                 (SELECT count(*) FROM deployment_resource_secrets
                  WHERE workspace_id = $1 AND token_dek_version <> $2) +
                 (SELECT count(*) FROM tunnels
                  WHERE workspace_id = $1 AND token_dek_version <> $2)
             )::bigint",
        )
        .bind(workspace_id)
        .bind(target_version)
        .fetch_one(&mut *conn)
        .await?;
        Ok(count)
    }

    async fn dek_version_is_referenced_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        workspace_id: &str,
        dek_version: i32,
    ) -> Result<bool, StoreError> {
        let referenced: bool = sqlx::query_scalar(
            "SELECT
                 EXISTS (
                     SELECT 1 FROM credentials
                     WHERE workspace_id = $1 AND secret_dek_version = $2
                 )
                 OR EXISTS (
                     SELECT 1 FROM session_resources
                     WHERE workspace_id = $1
                       AND token_nonce IS NOT NULL AND token_ciphertext IS NOT NULL
                       AND token_dek_version = $2
                 )
                 OR EXISTS (
                     SELECT 1 FROM deployment_resource_secrets
                     WHERE workspace_id = $1 AND token_dek_version = $2
                 )
                 OR EXISTS (
                     SELECT 1 FROM tunnels
                     WHERE workspace_id = $1 AND token_dek_version = $2
                 )",
        )
        .bind(workspace_id)
        .bind(dek_version)
        .fetch_one(&mut **tx)
        .await?;
        Ok(referenced)
    }
}

fn generate_dek_zeroizing() -> Result<Zeroizing<[u8; 32]>, StoreError> {
    let raw = Zeroizing::new(random_bytes(32)?);
    let array: [u8; 32] = raw
        .as_slice()
        .try_into()
        .map_err(|_| StoreError::Crypto("generated DEK had unexpected length".to_owned()))?;
    Ok(Zeroizing::new(array))
}

async fn unwrap_dek_zeroizing(
    kms: &dyn Kms,
    workspace_id: &str,
    wrapped: &[u8],
) -> Result<Zeroizing<[u8; 32]>, StoreError> {
    let bytes = Zeroizing::new(kms.unwrap_dek(workspace_id, wrapped).await?);
    let array: [u8; 32] = bytes
        .as_slice()
        .try_into()
        .map_err(|_| StoreError::Crypto("unwrapped DEK had unexpected length".to_owned()))?;
    Ok(Zeroizing::new(array))
}

pub(crate) fn ensure_supported_encryption_version(version: i16) -> Result<(), StoreError> {
    if version == 1 {
        Ok(())
    } else {
        Err(StoreError::Crypto(format!(
            "unsupported encryption version {version}"
        )))
    }
}
