// SPDX-License-Identifier: Apache-2.0

//! Workspace and API-key provisioning, lookup, and bearer hashing.

use std::fmt;

use base64::Engine;
use ma_domain::identity::Role;
use ma_domain::{AuthContext, Binding, Principal, Scope, WorkspaceId};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;

use crate::work::SessionTokenAuth;
use crate::{Store, StoreError, map_unique_conflict};

/// Stored workspace row.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct WorkspaceRow {
    /// Workspace identifier.
    pub id: String,
    /// Workspace name.
    pub name: String,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
}

/// Newly issued bearer credential; the plaintext key is shown once.
#[derive(Clone)]
pub struct IssuedKey {
    /// Key record identifier (`key_...`).
    pub id: String,
    /// Owning principal identifier (`prin_...`), if attached.
    pub principal_id: Option<String>,
    /// Plaintext bearer credential.
    pub key: String,
    /// Non-secret lookup prefix.
    pub prefix: String,
    /// Granted scopes.
    pub scopes: Vec<Scope>,
}

impl fmt::Debug for IssuedKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IssuedKey")
            .field("id", &self.id)
            .field("principal_id", &self.principal_id)
            .field("key", &"<redacted>")
            .field("prefix", &self.prefix)
            .field("scopes", &self.scopes)
            .finish()
    }
}

/// Non-secret workspace API key record.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ApiKeyRow {
    /// Key identifier.
    pub id: String,
    /// Owning principal identifier (`prin_...`), if attached.
    pub principal_id: Option<String>,
    /// Non-secret lookup prefix.
    pub key_prefix: String,
    /// Granted scopes.
    pub scopes: Vec<String>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Revocation timestamp, if revoked.
    pub revoked_at: Option<OffsetDateTime>,
}

/// Non-secret environment service key record.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct EnvironmentKeyRow {
    /// Key identifier (`envkey_...`).
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Bound environment.
    pub environment_id: String,
    /// Non-secret lookup prefix.
    pub key_prefix: String,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Revocation timestamp, if revoked.
    pub revoked_at: Option<OffsetDateTime>,
}

#[derive(Debug, sqlx::FromRow)]
struct ApiKeyRevokeTarget {
    revoked_at: Option<OffsetDateTime>,
    role: Option<String>,
    disabled_at: Option<OffsetDateTime>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
struct ApiKeyAuthRow {
    id: String,
    workspace_id: String,
    scopes: Vec<String>,
    principal_id: Option<String>,
    role: Option<String>,
}

#[derive(Debug, sqlx::FromRow)]
struct SessionTokenAuthFunctionRow {
    token_id: String,
    workspace_id: String,
    session_id: String,
    work_id: String,
    claim_generation: i64,
    revoked_at: Option<OffsetDateTime>,
    work_environment_id: String,
    work_state: String,
    work_claim_generation: i64,
    claimed_at: Option<OffsetDateTime>,
    acknowledged_at: Option<OffsetDateTime>,
    latest_heartbeat_at: Option<OffsetDateTime>,
    heartbeat_ttl_seconds: i32,
    stopped_at: Option<OffsetDateTime>,
}

/// Hashes a bearer credential with SHA-256.
#[must_use]
pub fn hash_secret(secret: &str) -> Vec<u8> {
    Sha256::digest(secret.as_bytes()).to_vec()
}

/// Generates a random bearer credential with `prefix`, its hash, and lookup prefix.
pub fn generate_bearer(prefix: &str) -> Result<(String, Vec<u8>, String), StoreError> {
    let mut bytes = [0u8; 32];
    getrandom::getrandom(&mut bytes).map_err(|error| StoreError::Crypto(error.to_string()))?;
    let secret = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let key = format!("{prefix}{secret}");
    let hash = hash_secret(&key);
    let key_prefix = key.chars().take(12).collect();
    Ok((key, hash, key_prefix))
}

pub(crate) fn validate_workspace_name(name: &str) -> Result<&str, StoreError> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed.chars().count() > 255 {
        return Err(StoreError::Invalid(
            "workspace name must be 1-255 characters".to_owned(),
        ));
    }
    Ok(trimmed)
}

impl Store {
    /// Creates (or finds) a workspace and issues one API key for it.
    pub async fn bootstrap_workspace(
        &self,
        workspace_id: &str,
        key_id: &str,
        name: &str,
        admin: bool,
    ) -> Result<(WorkspaceRow, IssuedKey), StoreError> {
        let trimmed = validate_workspace_name(name)?;
        let mut tx = self.pool().begin().await?;
        let workspace = sqlx::query_as::<_, WorkspaceRow>(
            "INSERT INTO workspaces (id, name) VALUES ($1, $2) \
             ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name \
             RETURNING id, name, created_at",
        )
        .bind(workspace_id)
        .bind(trimmed)
        .fetch_one(&mut *tx)
        .await?;
        let (key, hash, prefix) = generate_bearer("ma_key_")?;
        let mut scopes = vec![Scope::WorkspaceRead, Scope::WorkspaceWrite];
        if admin {
            scopes.push(Scope::WorkspaceAdmin);
        }
        let role = if admin { Role::Owner } else { Role::Developer };
        // Workspace-bound tables are protected by RLS; set the transaction
        // context before touching principals, roles, keys, or audit records.
        crate::rls::apply_transaction_workspace_context(&mut tx, &workspace.id).await?;
        let principal_id: String = sqlx::query_scalar("SELECT 'prin_' || md5('workspace:' || $1)")
            .bind(&workspace.id)
            .fetch_one(&mut *tx)
            .await?;
        sqlx::query(
            "INSERT INTO principals (id, organization_id, workspace_id, kind, display_name) \
             SELECT $1, w.organization_id, w.id, 'service_account', \
                    'Workspace service principal' \
             FROM workspaces w WHERE w.id = $2 \
             ON CONFLICT (id) DO NOTHING",
        )
        .bind(&principal_id)
        .bind(&workspace.id)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO principal_roles (principal_id, workspace_id, role) \
             VALUES ($1, $2, $3) \
             ON CONFLICT (principal_id, workspace_id, role) DO NOTHING",
        )
        .bind(&principal_id)
        .bind(&workspace.id)
        .bind(role.as_str())
        .execute(&mut *tx)
        .await?;
        let scope_names: Vec<String> = scopes
            .iter()
            .map(|scope| scope.as_str().to_owned())
            .collect();
        sqlx::query(
            "INSERT INTO api_keys \
             (id, workspace_id, principal_id, key_prefix, key_hash, scopes) \
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(key_id)
        .bind(&workspace.id)
        .bind(&principal_id)
        .bind(&prefix)
        .bind(&hash)
        .bind(&scope_names)
        .execute(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            &workspace.id,
            "bootstrap",
            "workspace.bootstrap",
            Some("workspace"),
            Some(&workspace.id),
            "success",
            None,
        )
        .await?;
        self.append_audit(
            &mut tx,
            &workspace.id,
            "bootstrap",
            "principal.create",
            Some("principal"),
            Some(&principal_id),
            "success",
            None,
        )
        .await?;
        self.append_audit(
            &mut tx,
            &workspace.id,
            "bootstrap",
            "api_key.create",
            Some("api_key"),
            Some(key_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok((
            workspace,
            IssuedKey {
                id: key_id.to_owned(),
                principal_id: Some(principal_id),
                key,
                prefix,
                scopes,
            },
        ))
    }

    /// Authenticates a workspace API key and returns its auth context.
    pub async fn authenticate_api_key(
        &self,
        presented: &str,
    ) -> Result<Option<AuthContext>, StoreError> {
        if !presented.starts_with("ma_key_") {
            return Ok(None);
        }
        let hash = hash_secret(presented);
        let row: Option<ApiKeyAuthRow> = sqlx::query_as(
            "SELECT id, workspace_id, scopes, principal_id, role \
             FROM runtide_authenticate_api_key($1)",
        )
        .bind(hash)
        .fetch_optional(self.pool())
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let Some(role) = row.role.as_deref().and_then(Role::parse) else {
            return Ok(None);
        };
        let scopes = row
            .scopes
            .iter()
            .filter_map(|scope| Scope::parse(scope))
            .collect();
        Ok(Some(AuthContext {
            workspace_id: WorkspaceId::new(row.workspace_id),
            principal: Principal::ApiKey {
                id: row.id,
                principal_id: row.principal_id,
                role,
            },
            scopes,
            binding: Binding::Workspace,
        }))
    }

    /// Authenticates a session token (`ma_st_...`) through the pre-context
    /// security-definer lookup, preserving workspace isolation under RLS.
    pub async fn authenticate_session_token_scoped(
        &self,
        presented: &str,
    ) -> Result<Option<SessionTokenAuth>, StoreError> {
        if !presented.starts_with("ma_st_") {
            return Ok(None);
        }
        let hash = hash_secret(presented);
        let row = sqlx::query_as::<_, SessionTokenAuthFunctionRow>(
            "SELECT token_id, workspace_id, session_id, work_id, claim_generation, \
                    revoked_at, work_environment_id, work_state, work_claim_generation, \
                    claimed_at, acknowledged_at, latest_heartbeat_at, \
                    heartbeat_ttl_seconds, stopped_at \
             FROM runtide_authenticate_session_token($1)",
        )
        .bind(hash)
        .fetch_optional(self.pool())
        .await?;
        Ok(row.map(|row| SessionTokenAuth {
            token_id: row.token_id,
            workspace_id: row.workspace_id,
            session_id: row.session_id,
            work_id: row.work_id,
            claim_generation: row.claim_generation,
            revoked_at: row.revoked_at,
            work_environment_id: row.work_environment_id,
            work_state: row.work_state,
            work_claim_generation: row.work_claim_generation,
            claimed_at: row.claimed_at,
            acknowledged_at: row.acknowledged_at,
            latest_heartbeat_at: row.latest_heartbeat_at,
            heartbeat_ttl_seconds: row.heartbeat_ttl_seconds,
            stopped_at: row.stopped_at,
        }))
    }

    /// Fetches the authenticated workspace.
    pub async fn get_workspace(&self, workspace_id: &str) -> Result<WorkspaceRow, StoreError> {
        sqlx::query_as::<_, WorkspaceRow>(
            "SELECT id, name, created_at FROM workspaces WHERE id = $1",
        )
        .bind(workspace_id)
        .fetch_optional(self.pool())
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Updates the workspace name.
    pub async fn update_workspace_name(
        &self,
        workspace_id: &str,
        name: &str,
        actor: &str,
    ) -> Result<WorkspaceRow, StoreError> {
        let trimmed = validate_workspace_name(name)?;
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, WorkspaceRow>(
            "UPDATE workspaces SET name = $2 WHERE id = $1              RETURNING id, name, created_at",
        )
        .bind(workspace_id)
        .bind(trimmed)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|error| map_unique_conflict(error, "workspace name already exists"))?
        .ok_or(StoreError::NotFound)?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "workspace.update",
            Some("workspace"),
            Some(workspace_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Issues a new workspace API key attached to a fresh service-account
    /// principal whose role is derived from the requested scopes.
    pub async fn create_api_key(
        &self,
        workspace_id: &str,
        key_id: &str,
        scopes: &[Scope],
        actor: &str,
    ) -> Result<IssuedKey, StoreError> {
        let role = Role::for_scopes(scopes);
        self.issue_api_key(workspace_id, key_id, scopes, actor, None, role, false)
            .await
    }

    /// Issues a workspace API key attached to an existing principal, whose
    /// role bounds the requested scopes. `allow_owner` must be true only when
    /// the caller has owner-role authority (`Permission::AssignOwner`).
    pub async fn create_api_key_for_principal(
        &self,
        workspace_id: &str,
        principal_id: &str,
        key_id: &str,
        scopes: &[Scope],
        actor: &str,
        allow_owner: bool,
    ) -> Result<IssuedKey, StoreError> {
        self.issue_api_key(
            workspace_id,
            key_id,
            scopes,
            actor,
            Some(principal_id),
            Role::Viewer,
            allow_owner,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn issue_api_key(
        &self,
        workspace_id: &str,
        key_id: &str,
        scopes: &[Scope],
        actor: &str,
        existing_principal_id: Option<&str>,
        new_principal_role: Role,
        allow_owner: bool,
    ) -> Result<IssuedKey, StoreError> {
        if scopes.is_empty() {
            return Err(StoreError::Invalid(
                "at least one scope is required".to_owned(),
            ));
        }
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let exists: Option<String> = sqlx::query_scalar("SELECT id FROM workspaces WHERE id = $1")
            .bind(workspace_id)
            .fetch_optional(&mut *tx)
            .await?;
        if exists.is_none() {
            return Err(StoreError::NotFound);
        }
        let (principal_id, created_principal) = match existing_principal_id {
            Some(principal_id) => {
                // Lock the principal row inside the issuing transaction so
                // concurrent role revocation or principal disabling cannot
                // race with scope/owner validation (TOCTOU).
                let valid: Option<String> = sqlx::query_scalar(
                    "SELECT id FROM principals \
                     WHERE workspace_id = $1 AND id = $2 AND disabled_at IS NULL \
                     FOR UPDATE",
                )
                .bind(workspace_id)
                .bind(principal_id)
                .fetch_optional(&mut *tx)
                .await?;
                if valid.is_none() {
                    return Err(StoreError::NotFound);
                }
                let role_name: Option<String> = sqlx::query_scalar(
                    "SELECT r.role FROM principal_roles r \
                     WHERE r.workspace_id = $1 AND r.principal_id = $2 \
                     ORDER BY runtide_role_rank(r.role) DESC \
                     LIMIT 1",
                )
                .bind(workspace_id)
                .bind(principal_id)
                .fetch_optional(&mut *tx)
                .await?;
                let role = role_name
                    .as_deref()
                    .and_then(Role::parse)
                    .ok_or(StoreError::NotFound)?;
                if role == Role::Owner && !allow_owner {
                    return Err(StoreError::Forbidden(
                        "owner principal requires owner permission".to_owned(),
                    ));
                }
                let allowed = role.scopes();
                for scope in scopes {
                    if !allowed.contains(scope) {
                        return Err(StoreError::Invalid(format!(
                            "scope {:?} cannot exceed the principal's role",
                            scope.as_str()
                        )));
                    }
                }
                (principal_id.to_owned(), false)
            }
            None => {
                let principal_id = format!("prin_{}", uuid::Uuid::now_v7().simple());
                sqlx::query(
                    "INSERT INTO principals \
                     (id, organization_id, workspace_id, kind, display_name) \
                     SELECT $1, w.organization_id, w.id, 'service_account', $2 \
                     FROM workspaces w WHERE w.id = $3",
                )
                .bind(&principal_id)
                .bind(format!("API key {key_id}"))
                .bind(workspace_id)
                .execute(&mut *tx)
                .await?;
                (principal_id, true)
            }
        };
        if created_principal {
            sqlx::query(
                "INSERT INTO principal_roles (principal_id, workspace_id, role) \
                 VALUES ($1, $2, $3) \
                 ON CONFLICT (principal_id, workspace_id, role) DO NOTHING",
            )
            .bind(&principal_id)
            .bind(workspace_id)
            .bind(new_principal_role.as_str())
            .execute(&mut *tx)
            .await?;
        }
        let (key, hash, prefix) = generate_bearer("ma_key_")?;
        let scope_names: Vec<String> = scopes
            .iter()
            .map(|scope| scope.as_str().to_owned())
            .collect();
        sqlx::query(
            "INSERT INTO api_keys \
             (id, workspace_id, principal_id, key_prefix, key_hash, scopes) \
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(key_id)
        .bind(workspace_id)
        .bind(&principal_id)
        .bind(&prefix)
        .bind(&hash)
        .bind(&scope_names)
        .execute(&mut *tx)
        .await?;
        if created_principal {
            self.append_audit(
                &mut tx,
                workspace_id,
                actor,
                "principal.create",
                Some("principal"),
                Some(&principal_id),
                "success",
                None,
            )
            .await?;
        }
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "api_key.create",
            Some("api_key"),
            Some(key_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(IssuedKey {
            id: key_id.to_owned(),
            principal_id: Some(principal_id),
            key,
            prefix,
            scopes: scopes.to_vec(),
        })
    }

    /// Lists workspace API keys without secret material.
    pub async fn list_api_keys(&self, workspace_id: &str) -> Result<Vec<ApiKeyRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, ApiKeyRow>(
            "SELECT id, principal_id, key_prefix, scopes, created_at, revoked_at \
             FROM api_keys WHERE workspace_id = $1 ORDER BY created_at ASC, id ASC",
        )
        .bind(workspace_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Revokes a workspace API key.
    ///
    /// Revoking a key owned by an owner principal requires `allow_owner`
    /// (caller has owner-role authority) and must not remove the workspace's
    /// last active owner credential.
    pub async fn revoke_api_key(
        &self,
        workspace_id: &str,
        key_id: &str,
        actor: &str,
        allow_owner: bool,
    ) -> Result<ApiKeyRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        sqlx::query("SELECT id FROM workspaces WHERE id = $1 FOR UPDATE")
            .bind(workspace_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(StoreError::NotFound)?;
        let target = sqlx::query_as::<_, ApiKeyRevokeTarget>(
            "SELECT k.revoked_at, \
                (SELECT r.role FROM principal_roles r \
                 WHERE r.principal_id = k.principal_id \
                   AND r.workspace_id = k.workspace_id \
                 ORDER BY runtide_role_rank(r.role) DESC LIMIT 1) AS role, \
                (SELECT p.disabled_at FROM principals p \
                 WHERE p.id = k.principal_id AND p.workspace_id = k.workspace_id) AS disabled_at \
             FROM api_keys k \
             WHERE k.workspace_id = $1 AND k.id = $2",
        )
        .bind(workspace_id)
        .bind(key_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(target) = target else {
            return Err(StoreError::NotFound);
        };
        if target.role.as_deref() == Some("owner") {
            if !allow_owner {
                return Err(StoreError::Forbidden(
                    "owner principal requires owner permission".to_owned(),
                ));
            }
            if target.revoked_at.is_none() && target.disabled_at.is_none() {
                let remaining_owner_credentials: i64 = sqlx::query_scalar(
                    "SELECT \
                        (SELECT count(*) FROM api_keys k \
                         JOIN principals p \
                           ON p.id = k.principal_id AND p.workspace_id = k.workspace_id \
                         JOIN principal_roles r \
                           ON r.principal_id = p.id AND r.workspace_id = p.workspace_id \
                          AND r.role = 'owner' \
                         WHERE k.workspace_id = $1 AND k.revoked_at IS NULL \
                           AND k.id <> $2 AND p.disabled_at IS NULL) \
                        + \
                        (SELECT count(*) FROM principals p \
                         WHERE p.workspace_id = $1 AND p.disabled_at IS NULL \
                           AND p.identity_provider IS NOT NULL \
                           AND p.external_subject IS NOT NULL \
                           AND EXISTS (SELECT 1 FROM principal_roles r \
                                       WHERE r.principal_id = p.id \
                                         AND r.workspace_id = p.workspace_id \
                                         AND r.role = 'owner'))",
                )
                .bind(workspace_id)
                .bind(key_id)
                .fetch_one(&mut *tx)
                .await?;
                if remaining_owner_credentials == 0 {
                    return Err(StoreError::Conflict(
                        "workspace must retain at least one owner credential".to_owned(),
                    ));
                }
            }
        }
        let row = sqlx::query_as::<_, ApiKeyRow>(
            "UPDATE api_keys SET revoked_at = COALESCE(revoked_at, now()) \
             WHERE workspace_id = $1 AND id = $2 \
             RETURNING id, principal_id, key_prefix, scopes, created_at, revoked_at",
        )
        .bind(workspace_id)
        .bind(key_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "api_key.revoke",
            Some("api_key"),
            Some(key_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Issues an environment-scoped service key.
    pub async fn create_environment_key(
        &self,
        workspace_id: &str,
        environment_id: &str,
        key_id: &str,
        actor: &str,
    ) -> Result<IssuedKey, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let environment: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
            "SELECT archived_at FROM environments WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(environment_id)
        .fetch_optional(&mut *tx)
        .await?;
        match environment {
            None => return Err(StoreError::NotFound),
            Some(Some(_)) => {
                return Err(StoreError::Invalid("environment is archived".to_owned()));
            }
            Some(None) => {}
        }
        let (key, hash, prefix) = generate_bearer("ma_env_")?;
        sqlx::query(
            "INSERT INTO environment_keys              (id, workspace_id, environment_id, key_prefix, key_hash)              VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(key_id)
        .bind(workspace_id)
        .bind(environment_id)
        .bind(&prefix)
        .bind(&hash)
        .execute(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "environment_key.create",
            Some("environment_key"),
            Some(key_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(IssuedKey {
            id: key_id.to_owned(),
            principal_id: None,
            key,
            prefix,
            scopes: vec![Scope::EnvironmentWork],
        })
    }

    /// Lists environment service keys without secret material.
    pub async fn list_environment_keys(
        &self,
        workspace_id: &str,
        environment_id: &str,
    ) -> Result<Vec<EnvironmentKeyRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let exists: Option<String> =
            sqlx::query_scalar("SELECT id FROM environments WHERE workspace_id = $1 AND id = $2")
                .bind(workspace_id)
                .bind(environment_id)
                .fetch_optional(&mut *conn)
                .await?;
        if exists.is_none() {
            return Err(StoreError::NotFound);
        }
        sqlx::query_as::<_, EnvironmentKeyRow>(
            "SELECT id, workspace_id, environment_id, key_prefix, created_at, revoked_at \
             FROM environment_keys \
             WHERE workspace_id = $1 AND environment_id = $2 \
             ORDER BY created_at ASC, id ASC",
        )
        .bind(workspace_id)
        .bind(environment_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Revokes an environment service key.
    pub async fn revoke_environment_key(
        &self,
        workspace_id: &str,
        environment_id: &str,
        key_id: &str,
        actor: &str,
    ) -> Result<EnvironmentKeyRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, EnvironmentKeyRow>(
            "UPDATE environment_keys SET revoked_at = COALESCE(revoked_at, now())              WHERE workspace_id = $1 AND environment_id = $2 AND id = $3              RETURNING id, workspace_id, environment_id, key_prefix, created_at, revoked_at",
        )
        .bind(workspace_id)
        .bind(environment_id)
        .bind(key_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "environment_key.revoke",
            Some("environment_key"),
            Some(key_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Authenticates an environment service key (`ma_env_...`).
    pub async fn authenticate_environment_key(
        &self,
        presented: &str,
    ) -> Result<Option<AuthContext>, StoreError> {
        if !presented.starts_with("ma_env_") {
            return Ok(None);
        }
        let hash = hash_secret(presented);
        let row: Option<(String, String, String)> = sqlx::query_as(
            "SELECT id, workspace_id, environment_id \
             FROM runtide_authenticate_environment_key($1)",
        )
        .bind(hash)
        .fetch_optional(self.pool())
        .await?;
        let Some((id, workspace_id, environment_id)) = row else {
            return Ok(None);
        };
        Ok(Some(AuthContext {
            workspace_id: WorkspaceId::new(workspace_id),
            principal: Principal::EnvironmentKey { id },
            scopes: vec![Scope::EnvironmentWork],
            binding: Binding::Environment { environment_id },
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bearer_generation_has_prefix_and_hash() {
        let (key, hash, prefix) = generate_bearer("ma_key_").expect("generate");
        assert!(key.starts_with("ma_key_"));
        assert_eq!(key.len(), "ma_key_".len() + 43);
        assert_eq!(prefix.len(), 12);
        assert_eq!(hash, hash_secret(&key));
        assert_eq!(hash.len(), 32);
    }

    #[test]
    fn hashes_are_deterministic_and_distinct() {
        assert_eq!(hash_secret("a"), hash_secret("a"));
        assert_ne!(hash_secret("a"), hash_secret("b"));
    }

    #[tokio::test]
    async fn authenticate_rejects_wrong_prefix_without_database() {
        let store = Store::connect_lazy("postgres://runtide:runtide@localhost:5432/runtide")
            .expect("store");
        assert!(
            store
                .authenticate_api_key("ma_env_abc")
                .await
                .expect("ok")
                .is_none()
        );
    }
}
