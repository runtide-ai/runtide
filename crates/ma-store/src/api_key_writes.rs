// SPDX-License-Identifier: Apache-2.0

//! Authority-checked Workspace API key issuance.

use ma_domain::Scope;
use ma_domain::identity::{Permission, Role};

use crate::authority::ActorAuthority;
use crate::identity::{IssuedKey, generate_bearer};
use crate::mutation_guard::lock_workspace_for_mutation;
use crate::{Store, StoreError};

impl Store {
    /// Issues a new workspace API key attached to a fresh service-account
    /// principal whose role is derived from the requested scopes.
    pub async fn create_api_key(
        &self,
        workspace_id: &str,
        key_id: &str,
        scopes: &[Scope],
        authority: &ActorAuthority,
    ) -> Result<IssuedKey, StoreError> {
        authority.require_workspace_admin(workspace_id, Permission::PrincipalManage)?;
        let role = Role::for_scopes(scopes);
        self.issue_api_key(workspace_id, key_id, scopes, authority, None, role)
            .await
    }

    /// Issues a workspace API key attached to an existing principal, whose
    /// role bounds the requested scopes. Owner-principal keys require owner
    /// (`AssignOwner`) authority.
    pub async fn create_api_key_for_principal(
        &self,
        workspace_id: &str,
        principal_id: &str,
        key_id: &str,
        scopes: &[Scope],
        authority: &ActorAuthority,
    ) -> Result<IssuedKey, StoreError> {
        authority.require_workspace_admin(workspace_id, Permission::PrincipalManage)?;
        self.issue_api_key(
            workspace_id,
            key_id,
            scopes,
            authority,
            Some(principal_id),
            Role::Viewer,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn issue_api_key(
        &self,
        workspace_id: &str,
        key_id: &str,
        scopes: &[Scope],
        authority: &ActorAuthority,
        existing_principal_id: Option<&str>,
        new_principal_role: Role,
    ) -> Result<IssuedKey, StoreError> {
        if scopes.is_empty() {
            return Err(StoreError::Invalid(
                "at least one scope is required".to_owned(),
            ));
        }
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        lock_workspace_for_mutation(&mut tx, workspace_id).await?;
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
                if role == Role::Owner && !authority.allows(Permission::AssignOwner) {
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
                &authority.audit_actor,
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
            &authority.audit_actor,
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
}
