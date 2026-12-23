// SPDX-License-Identifier: Apache-2.0

//! Principal records and role listings.

use ma_domain::identity::Role;
use sqlx::PgConnection;
use time::OffsetDateTime;

use crate::{Store, StoreError};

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
}

pub(crate) async fn fetch_principal(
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
