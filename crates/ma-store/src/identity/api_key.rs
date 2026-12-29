// SPDX-License-Identifier: Apache-2.0

//! Workspace API-key authentication lookup and context construction.

use ma_domain::identity::Role;
use ma_domain::{AuthContext, Binding, Principal, Scope, WorkspaceId};
use time::OffsetDateTime;

use super::hash_secret;
use crate::resource_access::{ApiKeyAuthentication, ApiKeySubjectFacts};
use crate::{Store, StoreError};

#[derive(Debug, Clone, sqlx::FromRow)]
struct ApiKeyAuthRow {
    id: String,
    workspace_id: String,
    scopes: Vec<String>,
    principal_id: String,
    role: Option<String>,
    workspace_archived: bool,
    principal_kind: String,
    principal_user_id: Option<String>,
    membership_removed_at: Option<OffsetDateTime>,
    principal_workspace_matched: bool,
}

impl Store {
    /// Authenticates a workspace API key and returns its auth context plus the
    /// owning Workspace archive state and principal/membership facts that
    /// request authorization needs, all from the same pre-context query.
    pub async fn authenticate_api_key(
        &self,
        presented: &str,
    ) -> Result<Option<ApiKeyAuthentication>, StoreError> {
        if !presented.starts_with("ma_key_") {
            return Ok(None);
        }
        let hash = hash_secret(presented);
        let row: Option<ApiKeyAuthRow> = sqlx::query_as(
            "SELECT a.id, a.workspace_id, a.scopes, a.principal_id, a.role, \
                    a.workspace_archived, a.principal_kind, a.principal_user_id, \
                    a.membership_removed_at, a.principal_workspace_matched \
             FROM runtide_authenticate_api_key($1) AS a",
        )
        .bind(hash)
        .fetch_optional(&mut *self.acquire_primary_conn().await?)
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
        let is_user = row.principal_kind == "user";
        let active_human_member =
            is_user && row.principal_user_id.is_some() && row.membership_removed_at.is_none();
        let subject = ApiKeySubjectFacts {
            principal_id: row.principal_id.clone(),
            kind: row.principal_kind,
            user_id: row.principal_user_id,
            active_human_member,
            principal_workspace_matched: row.principal_workspace_matched,
        };
        let context = AuthContext {
            workspace_id: WorkspaceId::new(row.workspace_id),
            principal: Principal::ApiKey {
                id: row.id,
                principal_id: Some(row.principal_id),
                role,
            },
            scopes,
            binding: Binding::Workspace,
        };
        Ok(Some(ApiKeyAuthentication {
            context,
            workspace_archived: row.workspace_archived,
            subject,
        }))
    }
}
