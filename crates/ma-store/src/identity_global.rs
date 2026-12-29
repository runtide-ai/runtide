// SPDX-License-Identifier: Apache-2.0

//! Global human identity normalization, deterministic user ids, and
//! Workspace-membership projections backed by migration 0054.

use sha2::{Digest, Sha256};
use sqlx::PgConnection;
use thiserror::Error;
use time::OffsetDateTime;

use crate::{Store, StoreError};

/// Validation error for OIDC issuer/subject normalization.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum IdentityNormalizationError {
    /// Normalized issuer is empty.
    #[error("OIDC issuer must not be empty")]
    EmptyIssuer,
    /// Normalized subject is empty.
    #[error("OIDC subject must not be empty")]
    EmptySubject,
    /// Issuer contains an ASCII control character.
    #[error("OIDC issuer must not contain ASCII control characters")]
    ControlIssuer,
    /// Subject contains an ASCII control character.
    #[error("OIDC subject must not contain ASCII control characters")]
    ControlSubject,
}

/// Returns `true` when `value` contains an ASCII control byte
/// (`0x00..=0x1F` or `0x7F`).
fn has_ascii_control(value: &str) -> bool {
    value.bytes().any(|byte| byte <= 0x1f || byte == 0x7f)
}

/// Normalizes an OIDC issuer: rejects ASCII control characters, trims ASCII
/// space only, removes trailing `/` characters, and rejects an empty result.
/// Path case is preserved.
pub fn normalize_oidc_issuer(value: &str) -> Result<String, IdentityNormalizationError> {
    if has_ascii_control(value) {
        return Err(IdentityNormalizationError::ControlIssuer);
    }
    let trimmed = value.trim_matches(' ');
    let normalized = trimmed.trim_end_matches('/');
    if normalized.is_empty() {
        return Err(IdentityNormalizationError::EmptyIssuer);
    }
    Ok(normalized.to_owned())
}

/// Validates an OIDC subject without folding distinct subjects: rejects ASCII
/// control characters and whitespace-only values, but preserves the exact
/// string (leading/trailing spaces are part of the identity).
pub fn normalize_oidc_subject(value: &str) -> Result<String, IdentityNormalizationError> {
    if has_ascii_control(value) {
        return Err(IdentityNormalizationError::ControlSubject);
    }
    if value.trim_matches(' ').is_empty() {
        return Err(IdentityNormalizationError::EmptySubject);
    }
    Ok(value.to_owned())
}

/// Derives the deterministic global user id for normalized `(issuer, subject)`:
/// `usr_` plus the first 32 lowercase hex characters of SHA-256 over
/// `"runtide/user/v1" || 0x00 || issuer || 0x00 || subject`.
#[must_use]
pub fn derive_user_id(issuer: &str, subject: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"runtide/user/v1");
    hasher.update([0u8]);
    hasher.update(issuer.as_bytes());
    hasher.update([0u8]);
    hasher.update(subject.as_bytes());
    let digest = hasher.finalize();
    format!("usr_{}", hex::encode(&digest[..16]))
}

/// Result of comparing configured and migrated OIDC identity issuers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentityIssuerPreflight {
    /// Normalized configured OIDC issuer.
    pub configured_issuer: String,
    /// Distinct migrated issuers that do not match the configured issuer.
    pub mismatched_issuers: Vec<String>,
}

/// Compares migrated identity issuers with the normalized configured OIDC
/// issuer for `ma-server migrate` preflight.
pub fn identity_issuer_preflight(
    configured_issuer: &str,
    observed_issuers: &[String],
) -> Result<IdentityIssuerPreflight, IdentityNormalizationError> {
    let configured_issuer = normalize_oidc_issuer(configured_issuer)?;
    let mismatched_issuers = observed_issuers
        .iter()
        .filter(|issuer| issuer.as_str() != configured_issuer)
        .cloned()
        .collect();
    Ok(IdentityIssuerPreflight {
        configured_issuer,
        mismatched_issuers,
    })
}

/// Global identity resolved from verified OIDC issuer/subject inputs.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct ResolvedIdentity {
    /// Deterministic global user id (`usr_...`).
    pub user_id: String,
    /// Stored display metadata.
    pub display_name: String,
}

/// Active human member projection for the current scoped workspace.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct WorkspaceMember {
    /// Global user id.
    pub user_id: String,
    /// Workspace human principal id.
    pub principal_id: String,
    /// User display name.
    pub display_name: String,
    /// Optional display email.
    pub email: Option<String>,
    /// Effective workspace roles from `principal_roles`.
    pub roles: Vec<String>,
    /// Member status (`active`).
    pub status: String,
    /// First membership link timestamp.
    pub created_at: OffsetDateTime,
    /// Current membership join timestamp.
    pub joined_at: OffsetDateTime,
}

/// Validates and normalizes an identity mapping for principal creation.
/// `kind='user'` requires a complete issuer/subject pair; non-user principals
/// may not carry an identity mapping.
pub(crate) fn validate_principal_identity(
    kind: &str,
    identity_provider: Option<&str>,
    external_subject: Option<&str>,
) -> Result<(Option<String>, Option<String>), StoreError> {
    if kind == "user" {
        let provider = identity_provider.ok_or_else(|| {
            StoreError::Invalid(
                "user principals require identity_provider and external_subject".to_owned(),
            )
        })?;
        let subject = external_subject.ok_or_else(|| {
            StoreError::Invalid(
                "user principals require identity_provider and external_subject".to_owned(),
            )
        })?;
        let provider = normalize_oidc_issuer(provider)
            .map_err(|error| StoreError::Invalid(error.to_string()))?;
        let subject = normalize_oidc_subject(subject)
            .map_err(|error| StoreError::Invalid(error.to_string()))?;
        if provider.len() > 255 || subject.len() > 255 {
            return Err(StoreError::Invalid(
                "identity_provider and external_subject must be at most 255 characters".to_owned(),
            ));
        }
        return Ok((Some(provider), Some(subject)));
    }
    let has_mapping = identity_provider.is_some_and(|value| !value.trim_matches(' ').is_empty())
        || external_subject.is_some_and(|value| !value.trim_matches(' ').is_empty());
    if has_mapping {
        return Err(StoreError::Invalid(
            "identity_provider and external_subject are only allowed for user principals"
                .to_owned(),
        ));
    }
    Ok((None, None))
}

/// Counts active human owners in `workspace_id` through the membership join
/// defined by the identity/workspace design: an active membership row joined
/// to a `kind='user'` enabled principal holding the `owner` role. Service and
/// system owners are never counted. When `exclude_principal_id` is set, that
/// principal is ignored so callers can require another active human owner
/// before disabling or demoting it.
pub(crate) async fn count_active_human_owners(
    connection: &mut PgConnection,
    workspace_id: &str,
    exclude_principal_id: Option<&str>,
) -> Result<i64, StoreError> {
    sqlx::query_scalar(
        "SELECT count(*) FROM workspace_memberships m \
         JOIN principals p \
           ON p.workspace_id = m.workspace_id AND p.id = m.principal_id \
         JOIN principal_roles pr \
           ON pr.workspace_id = m.workspace_id AND pr.principal_id = p.id \
         WHERE m.workspace_id = $1 \
           AND m.removed_at IS NULL \
           AND p.kind = 'user' \
           AND p.disabled_at IS NULL \
           AND pr.role = 'owner' \
           AND ($2::text IS NULL OR p.id <> $2)",
    )
    .bind(workspace_id)
    .bind(exclude_principal_id)
    .fetch_one(&mut *connection)
    .await
    .map_err(StoreError::from)
}

pub(crate) fn map_identity_function_error(error: sqlx::Error) -> StoreError {
    if let sqlx::Error::Database(database_error) = &error
        && let Some(code) = database_error.code().as_deref()
    {
        match code {
            "22023" => return StoreError::Invalid(database_error.message().to_owned()),
            "23505" | "P0001" => {
                return StoreError::Conflict(database_error.message().to_owned());
            }
            _ => {}
        }
    }
    StoreError::Database(error)
}

impl Store {
    /// Resolves verified OIDC `(issuer, subject)` inputs to a global user,
    /// creating only the global user and identity mapping on first sight. No
    /// Workspace, principal, membership, or viewer is created here.
    pub async fn resolve_oidc_identity(
        &self,
        issuer: &str,
        subject: &str,
        display_name: &str,
    ) -> Result<ResolvedIdentity, StoreError> {
        let issuer = normalize_oidc_issuer(issuer)
            .map_err(|error| StoreError::Invalid(error.to_string()))?;
        let subject = normalize_oidc_subject(subject)
            .map_err(|error| StoreError::Invalid(error.to_string()))?;
        sqlx::query_as::<_, ResolvedIdentity>(
            "SELECT user_id, display_name \
             FROM runtide_identity_resolve($1, $2, $3)",
        )
        .bind(issuer)
        .bind(subject)
        .bind(display_name)
        .fetch_one(&mut *self.acquire_primary_conn().await?)
        .await
        .map_err(map_identity_function_error)
    }

    /// Lists active human members of the Workspace bound by the scoped RLS
    /// context through the security-definer member-list projection.
    pub async fn list_workspace_members(
        &self,
        workspace_id: &str,
    ) -> Result<Vec<WorkspaceMember>, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let members = sqlx::query_as::<_, WorkspaceMember>(
            "SELECT user_id, principal_id, display_name, email, roles, status, \
                    created_at, joined_at \
             FROM runtide_workspace_member_list()",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(map_identity_function_error)?;
        tx.commit().await?;
        Ok(members)
    }

    /// Lists distinct normalized issuer values present in `user_identities`.
    /// Intended for the privileged migration/preflight role; the application
    /// role has no direct grants on the global identity tables.
    pub async fn list_user_identity_issuers(&self) -> Result<Vec<String>, StoreError> {
        sqlx::query_scalar("SELECT DISTINCT issuer FROM user_identities ORDER BY issuer")
            .fetch_all(&mut *self.acquire_primary_conn().await?)
            .await
            .map_err(StoreError::from)
    }
}
