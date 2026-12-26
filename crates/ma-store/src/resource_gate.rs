// SPDX-License-Identifier: Apache-2.0

//! Transaction-owning authorization gates for point and list store operations.
//!
//! Centralizes scoped transaction opening, canonical workspace-before-resource
//! lock ordering, mandatory visible-deny commit, and allow/list audit emission
//! so resource modules cannot drop deny audits, skip allow audits, mismatch
//! `Action` values, or double-lock `workspaces`.

use ma_domain::ErrorCode;
use ma_domain::authorization::{
    AccessScope, Action, BuiltinPolicyProvider, ListAccess, PolicyProvider, ResourceType,
};
use serde_json::Value;
use sqlx::{PgConnection, Postgres, QueryBuilder, Transaction};

use crate::authorization::{ResourceTarget, push_access_scope, push_resource_id_filter};
use crate::resource_access::{
    PointAuth, PointAuthorization, ResourceAccess, authorize_point_tx, resource_table,
};
use crate::resource_audit::{append_list_audit, append_point_allow_audit};
use crate::{Store, StoreError};

/// An open, workspace-scoped transaction whose point authorization has already
/// succeeded.
pub(crate) struct AuthorizedPointTx<'a> {
    /// Active Postgres transaction.
    pub(crate) tx: Transaction<'a, Postgres>,
    /// Evaluated point authorization, scope, action, and lock metadata.
    pub(crate) auth: PointAuthorization,
}

impl AuthorizedPointTx<'_> {
    /// Compiled SQL access scope for the authorized action.
    pub(crate) fn scope(&self) -> &AccessScope {
        &self.auth.scope
    }

    /// Workspace archived flag captured during `lock = true` authorization.
    pub(crate) fn workspace_archived(&self) -> Result<bool, StoreError> {
        self.auth.workspace_archived.ok_or(StoreError::NotFound)
    }

    /// Confirms the authorized resource row still exists under the compiled scope.
    pub(crate) async fn ensure_exists(&mut self) -> Result<(), StoreError> {
        if !resource_access_exists(
            &mut self.tx,
            &self.auth.scope,
            &self.auth.descriptor.workspace_id,
            self.auth.descriptor.resource_type,
            &self.auth.descriptor.resource_id,
        )
        .await?
        {
            return Err(StoreError::NotFound);
        }
        Ok(())
    }

    /// Appends the mandatory allow audit row (when applicable) and commits.
    pub(crate) async fn commit_allowed(
        mut self,
        store: &Store,
        access: &ResourceAccess<'_>,
    ) -> Result<(), StoreError> {
        append_point_allow_audit(store, &mut self.tx, access, &self.auth, self.auth.action).await?;
        self.tx.commit().await?;
        Ok(())
    }

    /// Commits a transaction after a secondary visible-deny audit was appended,
    /// returning the denial error.
    pub(crate) async fn commit_denied(self, error: StoreError) -> StoreError {
        if let Err(commit_error) = self.tx.commit().await {
            return commit_error.into();
        }
        error
    }
}

/// An open, workspace-scoped transaction prepared for a scoped resource list.
pub(crate) struct AuthorizedListTx<'a> {
    /// Active Postgres transaction.
    pub(crate) tx: Transaction<'a, Postgres>,
    list: ListAccess,
    resource_type: ResourceType,
}

impl AuthorizedListTx<'_> {
    /// Compiled SQL access scope for the list query.
    pub(crate) fn scope(&self) -> &AccessScope {
        &self.list.scope
    }

    /// Appends any mandatory list audit row and commits the transaction.
    pub(crate) async fn commit_listed(
        mut self,
        store: &Store,
        access: &ResourceAccess<'_>,
        resource_ids: &[String],
        audit_details: Option<&Value>,
    ) -> Result<(), StoreError> {
        append_list_audit(
            store,
            &mut self.tx,
            access,
            &self.list,
            self.resource_type,
            resource_ids,
            audit_details,
        )
        .await?;
        self.tx.commit().await?;
        Ok(())
    }
}

impl Store {
    /// Opens a workspace-scoped transaction and evaluates point authorization
    /// for `(resource_type, resource_id, action)`.
    ///
    /// On a visible deny, commits the deny-audit transaction before returning
    /// `Err(StoreError::Forbidden)`. On `NotFound`, drops and rolls back the
    /// transaction. When `lock` is true, locks `workspaces FOR SHARE` followed
    /// by the scoped resource row `FOR UPDATE`.
    pub(crate) async fn begin_authorized_point(
        &self,
        access: &ResourceAccess<'_>,
        resource_type: ResourceType,
        resource_id: &str,
        action: Action,
        lock: bool,
    ) -> Result<AuthorizedPointTx<'static>, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let tx = self.begin_scoped_tx(workspace_id).await?;
        self.authorize_point_in_tx(tx, access, resource_type, resource_id, action, lock)
            .await
    }

    /// Evaluates point authorization inside an already-open workspace-scoped
    /// transaction, taking ownership so visible denials always commit their
    /// audit row and non-visible denials roll back.
    pub(crate) async fn authorize_point_in_tx(
        &self,
        mut tx: Transaction<'static, Postgres>,
        access: &ResourceAccess<'_>,
        resource_type: ResourceType,
        resource_id: &str,
        action: Action,
        lock: bool,
    ) -> Result<AuthorizedPointTx<'static>, StoreError> {
        match authorize_point_tx(
            self,
            &mut tx,
            access,
            resource_type,
            resource_id,
            action,
            lock,
        )
        .await?
        {
            PointAuth::Allow(auth) => Ok(AuthorizedPointTx { tx, auth }),
            PointAuth::NotFound => Err(StoreError::NotFound),
            PointAuth::Denied(error) => {
                tx.commit().await?;
                Err(error)
            }
        }
    }

    /// Same as [`Self::begin_authorized_point`] with `lock = true`, also
    /// rejecting archived Workspaces without acquiring `workspaces` twice.
    pub(crate) async fn begin_authorized_point_for_new_work(
        &self,
        access: &ResourceAccess<'_>,
        resource_type: ResourceType,
        resource_id: &str,
        action: Action,
    ) -> Result<AuthorizedPointTx<'static>, StoreError> {
        let gate = self
            .begin_authorized_point(access, resource_type, resource_id, action, true)
            .await?;
        if gate.workspace_archived()? {
            return Err(StoreError::forbidden(
                ErrorCode::WorkspaceArchived,
                "workspace is archived",
            ));
        }
        Ok(gate)
    }

    /// Opens a workspace-scoped transaction and computes the caller's compiled
    /// `list_access` for `(resource_type, Action::View)`.
    pub(crate) async fn begin_authorized_list(
        &self,
        access: &ResourceAccess<'_>,
        resource_type: ResourceType,
    ) -> Result<AuthorizedListTx<'static>, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let provider = BuiltinPolicyProvider::for_profile(access.profile);
        let list = provider.list_access(access.subject, resource_type, Action::View);
        let tx = self.begin_scoped_tx(workspace_id).await?;
        Ok(AuthorizedListTx {
            tx,
            list,
            resource_type,
        })
    }
}

/// Returns whether the scoped point row exists.
pub(crate) async fn resource_access_exists(
    conn: &mut PgConnection,
    scope: &AccessScope,
    workspace_id: &str,
    resource_type: ResourceType,
    resource_id: &str,
) -> Result<bool, StoreError> {
    scoped_resource_query(conn, scope, workspace_id, resource_type, resource_id, false).await
}

/// Locks the scoped point row in the caller's transaction; returns false when
/// the row no longer matches the compiled scope (for example after revocation).
pub(crate) async fn lock_resource_scoped(
    conn: &mut PgConnection,
    scope: &AccessScope,
    workspace_id: &str,
    resource_type: ResourceType,
    resource_id: &str,
) -> Result<bool, StoreError> {
    scoped_resource_query(conn, scope, workspace_id, resource_type, resource_id, true).await
}

async fn scoped_resource_query(
    conn: &mut PgConnection,
    scope: &AccessScope,
    workspace_id: &str,
    resource_type: ResourceType,
    resource_id: &str,
    lock: bool,
) -> Result<bool, StoreError> {
    let table = resource_table(resource_type)?;
    let target = ResourceTarget::for_table("r", resource_type)?;
    let mut builder = QueryBuilder::<Postgres>::new("SELECT 1 FROM ");
    builder.push(table).push(" r WHERE r.workspace_id = ");
    builder.push_bind(workspace_id);
    builder.push(" AND ");
    push_access_scope(&mut builder, scope, &target)?;
    builder.push(" AND ");
    push_resource_id_filter(&mut builder, &target, resource_id);
    if lock {
        builder.push(" FOR UPDATE");
    }
    builder.push(" LIMIT 1");
    let row = builder
        .build_query_scalar::<i32>()
        .fetch_optional(conn)
        .await?;
    Ok(row.is_some())
}
