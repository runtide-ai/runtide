// SPDX-License-Identifier: Apache-2.0

//! Principal, service-account, role-assignment, and OIDC provisioning queries.

use ma_domain::identity::Role;
use sqlx::PgConnection;
use time::OffsetDateTime;

use crate::{Store, StoreError, map_unique_conflict};

const PRINCIPAL_SELECT: &str = "\
    SELECT p.id, p.organization_id, p.workspace_id, p.kind, p.display_name, \
           p.identity_provider, p.external_subject, p.disabled_at, p.created_at, \
           COALESCE( \
               array_agg( \
                   pr.role ORDER BY runtide_role_rank(pr.role) \
               ) FILTER (WHERE pr.role IS NOT NULL), \
               ARRAY[]::text[] \
           ) AS roles \
    FROM principals p \
    LEFT JOIN principal_roles pr \
      ON pr.principal_id = p.id AND pr.workspace_id = p.workspace_id \
    WHERE p.workspace_id = $1 AND ($2::text IS NULL OR p.kind = $2) \
    GROUP BY p.id \
    ORDER BY p.created_at ASC, p.id ASC";

/// Non-secret principal record with its workspace role assignments.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct PrincipalRecord {
    /// Principal identifier (`prin_...`).
    pub id: String,
    /// Owning organization.
    pub organization_id: String,
    /// Workspace scope, when workspace-bound.
    pub workspace_id: Option<String>,
    /// `user`, `service_account`, or `system`.
    pub kind: String,
    /// Human-readable display name.
    pub display_name: String,
    /// OIDC issuer mapping, when applicable.
    pub identity_provider: Option<String>,
    /// OIDC external subject mapping, when applicable.
    pub external_subject: Option<String>,
    /// Disable timestamp, when disabled.
    pub disabled_at: Option<OffsetDateTime>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Assigned role names in this workspace.
    pub roles: Vec<String>,
}

/// Fields accepted when creating a principal.
#[derive(Debug, Clone)]
pub struct NewPrincipal<'a> {
    /// Principal kind (`user`, `service_account`, or `system`).
    pub kind: &'a str,
    /// Human-readable display name.
    pub display_name: &'a str,
    /// Optional identity-provider mapping.
    pub identity_provider: Option<&'a str>,
    /// Optional external subject mapping.
    pub external_subject: Option<&'a str>,
    /// Optional initial role assignment.
    pub role: Option<Role>,
}

/// Stored workspace role assignment.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct PrincipalRoleRecord {
    /// Principal identifier.
    pub principal_id: String,
    /// Workspace identifier.
    pub workspace_id: String,
    /// Role name.
    pub role: String,
    /// Assignment timestamp.
    pub created_at: OffsetDateTime,
}

/// Internally mapped OIDC principal and effective workspace role.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OidcPrincipal {
    /// Internal principal identifier.
    pub principal_id: String,
    /// Display name stored on the principal.
    pub display_name: String,
    /// Internally assigned workspace role.
    pub role: Role,
}

impl Store {
    /// Lists principals visible in `workspace_id`, optionally filtered by kind.
    pub async fn list_principals(
        &self,
        workspace_id: &str,
        kind: Option<&str>,
    ) -> Result<Vec<PrincipalRecord>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, PrincipalRecord>(PRINCIPAL_SELECT)
            .bind(workspace_id)
            .bind(kind)
            .fetch_all(&mut *conn)
            .await
            .map_err(StoreError::from)
    }

    /// Creates a workspace principal and optionally grants its initial role.
    pub async fn create_principal(
        &self,
        workspace_id: &str,
        principal_id: &str,
        new: NewPrincipal<'_>,
        actor: &str,
    ) -> Result<PrincipalRecord, StoreError> {
        if !matches!(new.kind, "user" | "service_account" | "system") {
            return Err(StoreError::Invalid(
                "principal kind must be user, service_account, or system".to_owned(),
            ));
        }
        let display_name = new.display_name.trim();
        if display_name.is_empty() || display_name.len() > 255 {
            return Err(StoreError::Invalid(
                "principal display_name must be 1-255 characters".to_owned(),
            ));
        }
        let trimmed_provider = new
            .identity_provider
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let trimmed_subject = new
            .external_subject
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if trimmed_provider.is_some() != trimmed_subject.is_some() {
            return Err(StoreError::Invalid(
                "identity_provider and external_subject must be set together".to_owned(),
            ));
        }
        if let (Some(provider), Some(subject)) = (trimmed_provider, trimmed_subject) {
            let valid = |value: &str| value.len() <= 255 && !value.chars().any(char::is_control);
            if !valid(provider) || !valid(subject) {
                return Err(StoreError::Invalid(
                    "identity_provider and external_subject must be at most 255 characters \
                     without control characters"
                        .to_owned(),
                ));
            }
        }
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let inserted = sqlx::query(
            "INSERT INTO principals \
             (id, organization_id, workspace_id, kind, display_name, \
              identity_provider, external_subject) \
             SELECT $1, w.organization_id, w.id, $2, $3, $4, $5 \
             FROM workspaces w WHERE w.id = $6",
        )
        .bind(principal_id)
        .bind(new.kind)
        .bind(display_name)
        .bind(trimmed_provider)
        .bind(trimmed_subject)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            map_unique_conflict(error, "principal identity already exists in this workspace")
        })?;
        if inserted.rows_affected() == 0 {
            return Err(StoreError::NotFound);
        }
        if let Some(role) = new.role {
            sqlx::query(
                "INSERT INTO principal_roles (principal_id, workspace_id, role) \
                 VALUES ($1, $2, $3) \
                 ON CONFLICT (principal_id, workspace_id, role) DO NOTHING",
            )
            .bind(principal_id)
            .bind(workspace_id)
            .bind(role.as_str())
            .execute(&mut *tx)
            .await?;
        }
        let record = fetch_principal(&mut tx, workspace_id, principal_id)
            .await?
            .ok_or(StoreError::NotFound)?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "principal.create",
            Some("principal"),
            Some(principal_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(record)
    }

    /// Disables a principal without deleting its audit/attribution history.
    /// Disabling an owner requires `allow_owner` (caller has owner-role
    /// authority), and the workspace must retain at least one enabled owner.
    pub async fn disable_principal(
        &self,
        workspace_id: &str,
        principal_id: &str,
        actor: &str,
        allow_owner: bool,
    ) -> Result<PrincipalRecord, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        sqlx::query("SELECT id FROM workspaces WHERE id = $1 FOR UPDATE")
            .bind(workspace_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(StoreError::NotFound)?;
        let target_is_owner: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM principal_roles \
             WHERE workspace_id = $1 AND principal_id = $2 AND role = 'owner')",
        )
        .bind(workspace_id)
        .bind(principal_id)
        .fetch_one(&mut *tx)
        .await?;
        if target_is_owner {
            if !allow_owner {
                return Err(StoreError::Forbidden(
                    "owner principal requires owner permission".to_owned(),
                ));
            }
            let other_enabled_owner: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                    SELECT 1 FROM principal_roles r \
                    JOIN principals p \
                      ON p.id = r.principal_id AND p.workspace_id = r.workspace_id \
                    WHERE r.workspace_id = $1 AND r.role = 'owner' \
                      AND p.disabled_at IS NULL AND p.id <> $2)",
            )
            .bind(workspace_id)
            .bind(principal_id)
            .fetch_one(&mut *tx)
            .await?;
            if !other_enabled_owner {
                return Err(StoreError::Conflict(
                    "workspace must retain at least one owner".to_owned(),
                ));
            }
        }
        let updated = sqlx::query(
            "UPDATE principals SET disabled_at = COALESCE(disabled_at, now()) \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(principal_id)
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() == 0 {
            return Err(StoreError::NotFound);
        }
        let record = fetch_principal(&mut tx, workspace_id, principal_id)
            .await?
            .ok_or(StoreError::NotFound)?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "principal.disable",
            Some("principal"),
            Some(principal_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(record)
    }

    /// Lists role assignments for one principal in the workspace.
    pub async fn list_principal_roles(
        &self,
        workspace_id: &str,
        principal_id: &str,
    ) -> Result<Vec<PrincipalRoleRecord>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let exists: Option<String> =
            sqlx::query_scalar("SELECT id FROM principals WHERE workspace_id = $1 AND id = $2")
                .bind(workspace_id)
                .bind(principal_id)
                .fetch_optional(&mut *conn)
                .await?;
        if exists.is_none() {
            return Err(StoreError::NotFound);
        }
        sqlx::query_as::<_, PrincipalRoleRecord>(
            "SELECT principal_id, workspace_id, role, created_at \
             FROM principal_roles \
             WHERE workspace_id = $1 AND principal_id = $2 \
             ORDER BY runtide_role_rank(role) DESC, \
                      role ASC",
        )
        .bind(workspace_id)
        .bind(principal_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(StoreError::from)
    }

    /// Grants a role to a workspace principal (idempotent).
    pub async fn grant_principal_role(
        &self,
        workspace_id: &str,
        principal_id: &str,
        role: Role,
        actor: &str,
    ) -> Result<PrincipalRoleRecord, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let principal: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
            "SELECT disabled_at FROM principals \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(principal_id)
        .fetch_optional(&mut *tx)
        .await?;
        match principal {
            None => return Err(StoreError::NotFound),
            Some(Some(_)) => {
                return Err(StoreError::Invalid("principal is disabled".to_owned()));
            }
            Some(None) => {}
        }
        let inserted = sqlx::query(
            "INSERT INTO principal_roles (principal_id, workspace_id, role) \
             VALUES ($1, $2, $3) \
             ON CONFLICT (principal_id, workspace_id, role) DO NOTHING",
        )
        .bind(principal_id)
        .bind(workspace_id)
        .bind(role.as_str())
        .execute(&mut *tx)
        .await?;
        let record = sqlx::query_as::<_, PrincipalRoleRecord>(
            "SELECT principal_id, workspace_id, role, created_at \
             FROM principal_roles \
             WHERE workspace_id = $1 AND principal_id = $2 AND role = $3",
        )
        .bind(workspace_id)
        .bind(principal_id)
        .bind(role.as_str())
        .fetch_one(&mut *tx)
        .await?;
        if inserted.rows_affected() > 0 {
            self.append_audit(
                &mut tx,
                workspace_id,
                actor,
                "principal.role.grant",
                Some("principal"),
                Some(principal_id),
                "success",
                None,
            )
            .await?;
        }
        tx.commit().await?;
        Ok(record)
    }

    /// Revokes a role from a workspace principal, preserving at least one owner.
    pub async fn revoke_principal_role(
        &self,
        workspace_id: &str,
        principal_id: &str,
        role: Role,
        actor: &str,
    ) -> Result<PrincipalRoleRecord, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        sqlx::query("SELECT id FROM workspaces WHERE id = $1 FOR UPDATE")
            .bind(workspace_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(StoreError::NotFound)?;
        let target_disabled_at: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
            "SELECT disabled_at FROM principals \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(principal_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(target_disabled_at) = target_disabled_at else {
            return Err(StoreError::NotFound);
        };
        if role == Role::Owner && target_disabled_at.is_none() {
            let target_is_owner: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM principal_roles \
                 WHERE workspace_id = $1 AND principal_id = $2 AND role = 'owner')",
            )
            .bind(workspace_id)
            .bind(principal_id)
            .fetch_one(&mut *tx)
            .await?;
            if target_is_owner {
                let other_enabled_owner: bool = sqlx::query_scalar(
                    "SELECT EXISTS ( \
                        SELECT 1 FROM principal_roles r \
                        JOIN principals p \
                          ON p.id = r.principal_id AND p.workspace_id = r.workspace_id \
                        WHERE r.workspace_id = $1 AND r.role = 'owner' \
                          AND p.disabled_at IS NULL AND p.id <> $2)",
                )
                .bind(workspace_id)
                .bind(principal_id)
                .fetch_one(&mut *tx)
                .await?;
                if !other_enabled_owner {
                    return Err(StoreError::Conflict(
                        "workspace must retain at least one owner".to_owned(),
                    ));
                }
            }
        }
        let record = sqlx::query_as::<_, PrincipalRoleRecord>(
            "DELETE FROM principal_roles \
             WHERE workspace_id = $1 AND principal_id = $2 AND role = $3 \
             RETURNING principal_id, workspace_id, role, created_at",
        )
        .bind(workspace_id)
        .bind(principal_id)
        .bind(role.as_str())
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "principal.role.revoke",
            Some("principal"),
            Some(principal_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(record)
    }

    /// Resolves or provisions an OIDC subject using the pre-context
    /// security-definer function. Existing principals keep internal roles;
    /// newly provisioned principals start as read-only viewers.
    pub async fn provision_oidc_principal(
        &self,
        workspace_id: &str,
        identity_provider: &str,
        external_subject: &str,
        display_name: &str,
    ) -> Result<Option<OidcPrincipal>, StoreError> {
        let new_principal_id = format!("prin_{}", uuid::Uuid::now_v7().simple());
        let row: Option<(String, String, String)> = sqlx::query_as(
            "SELECT principal_id, display_name, role \
             FROM runtide_oidc_principal($1, $2, $3, $4, $5)",
        )
        .bind(&new_principal_id)
        .bind(workspace_id)
        .bind(identity_provider)
        .bind(external_subject)
        .bind(display_name)
        .fetch_optional(self.pool())
        .await?;
        let Some((principal_id, display_name, role)) = row else {
            return Ok(None);
        };
        let Some(role) = Role::parse(&role) else {
            return Ok(None);
        };
        Ok(Some(OidcPrincipal {
            principal_id,
            display_name,
            role,
        }))
    }
}

async fn fetch_principal(
    connection: &mut PgConnection,
    workspace_id: &str,
    principal_id: &str,
) -> Result<Option<PrincipalRecord>, StoreError> {
    let rows: Vec<PrincipalRecord> = sqlx::query_as(
        "SELECT p.id, p.organization_id, p.workspace_id, p.kind, p.display_name, \
                p.identity_provider, p.external_subject, p.disabled_at, p.created_at, \
                COALESCE( \
                    array_agg( \
                        pr.role ORDER BY runtide_role_rank(pr.role) \
                    ) FILTER (WHERE pr.role IS NOT NULL), \
                    ARRAY[]::text[] \
                ) AS roles \
         FROM principals p \
         LEFT JOIN principal_roles pr \
           ON pr.principal_id = p.id AND pr.workspace_id = p.workspace_id \
         WHERE p.workspace_id = $1 AND p.id = $2 \
         GROUP BY p.id",
    )
    .bind(workspace_id)
    .bind(principal_id)
    .fetch_all(&mut *connection)
    .await?;
    Ok(rows.into_iter().next())
}
