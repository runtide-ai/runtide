// SPDX-License-Identifier: Apache-2.0

//! Transaction-owning list authorization gate and scoped resource row helpers.
//!
//! Point authorization, fact loading, locking, and deny audit commit live in
//! `resource_authorization`. This module keeps the scoped list transaction and
//! the compiled-scope existence/lock queries shared by both gates.

use ma_domain::authorization::{
    AccessScope, Action, BuiltinPolicyProvider, ListAccess, PolicyProvider, ResourceType,
};
use serde_json::Value;
use sqlx::{PgConnection, Postgres, QueryBuilder, Transaction};

use crate::authorization::{ResourceTarget, push_access_scope, push_resource_id_filter};
use crate::resource_access::{ResourceAccess, resource_table};
use crate::resource_audit::append_list_audit;
use crate::{Store, StoreError};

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
