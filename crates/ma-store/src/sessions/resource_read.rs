// SPDX-License-Identifier: Apache-2.0

//! Authorized session resource list/get reads and attachment visibility.
//!
//! Session visibility is evaluated on the parent session first. In owner-scoped
//! profiles every attached file or memory store then requires the caller's own
//! target `view`; attachments the caller cannot independently view are filtered
//! from lists and return 404 on point reads. GitHub repository attachments have
//! no target privacy ACL and follow session visibility.

use std::collections::HashMap;

use ma_domain::authorization::{Action, ResourceType};
use serde_json::json;
use sqlx::{PgConnection, Postgres, QueryBuilder, Transaction};

use super::resource_targets::{
    AttachmentViewScopes, ResourceTargetAuth, authorize_resource_target_tx,
};
use super::{RESOURCE_COLUMNS, SessionResourceRow, StoreError};
use crate::Store;
use crate::authorization::{ResourceTarget, push_access_scope};
use crate::resource_access::ResourceAccess;

impl Store {
    /// Lists session resources under the caller's compiled parent `session` `view` scope.
    pub async fn authorized_list_session_resources(
        &self,
        access: &ResourceAccess<'_>,
        session_id: &str,
        after_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<SessionResourceRow>, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::Session,
                session_id,
                Action::View,
                false,
            )
            .await?;
        gate.ensure_exists().await?;
        let scopes = AttachmentViewScopes::for_access(access);
        let rows = list_session_resources_visible(
            &mut gate.tx,
            access,
            &scopes,
            workspace_id,
            session_id,
            after_id,
            limit,
        )
        .await?;
        let details = json!({"operation": "session_resources", "session_id": session_id});
        scopes
            .append_list_audits(self, &mut gate.tx, access, &rows, Some(&details))
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(rows)
    }

    /// Fetches one session resource under the caller's compiled parent `session`
    /// `view` scope and independent target `view` for file/memory attachments.
    pub async fn authorized_get_session_resource(
        &self,
        access: &ResourceAccess<'_>,
        session_id: &str,
        resource_id: &str,
    ) -> Result<SessionResourceRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::Session,
                session_id,
                Action::View,
                false,
            )
            .await?;
        let scope = gate.scope().clone();
        let row = get_session_resource_scoped(
            &mut gate.tx,
            &scope,
            workspace_id,
            session_id,
            resource_id,
        )
        .await?;
        if access.profile.is_owner_scoped() {
            match authorize_attachment_view_tx(self, &mut gate.tx, access, &row).await? {
                ResourceTargetAuth::Allow => {}
                ResourceTargetAuth::NotFound => return Err(StoreError::NotFound),
                ResourceTargetAuth::Denied(_) => {
                    return Err(gate.commit_denied(StoreError::NotFound).await);
                }
            }
        }
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Lists every visible attachment for a session whose visibility was already
    /// authorized by the caller.
    pub async fn authorized_list_all_session_resources(
        &self,
        access: &ResourceAccess<'_>,
        session_id: &str,
    ) -> Result<Vec<SessionResourceRow>, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut conn = self.scoped_conn(workspace_id).await?;
        let scopes = AttachmentViewScopes::for_access(access);
        let file_target = ResourceTarget::for_table("f", ResourceType::File)?;
        let store_target = ResourceTarget::for_table("m", ResourceType::MemoryStore)?;
        let mut builder = QueryBuilder::<Postgres>::new(format!(
            "SELECT {RESOURCE_COLUMNS} FROM session_resources sr \
             WHERE sr.workspace_id = "
        ));
        builder.push_bind(workspace_id);
        builder.push(" AND sr.session_id = ").push_bind(session_id);
        builder.push(" AND ");
        scopes.push_visibility(
            &mut builder,
            access.profile.is_owner_scoped(),
            &file_target,
            &store_target,
        )?;
        builder.push(" ORDER BY sr.created_at ASC, sr.id ASC");
        builder
            .build_query_as::<SessionResourceRow>()
            .fetch_all(&mut *conn)
            .await
            .map_err(Into::into)
    }

    /// Lists visible attachments for several already-authorized sessions grouped
    /// by session id.
    pub async fn authorized_list_resources_for_sessions(
        &self,
        access: &ResourceAccess<'_>,
        session_ids: &[String],
    ) -> Result<HashMap<String, Vec<SessionResourceRow>>, StoreError> {
        if session_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let workspace_id = access.subject.workspace_id.as_str();
        let mut conn = self.scoped_conn(workspace_id).await?;
        let scopes = AttachmentViewScopes::for_access(access);
        let file_target = ResourceTarget::for_table("f", ResourceType::File)?;
        let store_target = ResourceTarget::for_table("m", ResourceType::MemoryStore)?;
        let mut builder = QueryBuilder::<Postgres>::new(format!(
            "SELECT {RESOURCE_COLUMNS} FROM session_resources sr \
             WHERE sr.workspace_id = "
        ));
        builder.push_bind(workspace_id);
        builder.push(" AND sr.session_id = ANY(");
        builder.push_bind(session_ids.to_vec());
        builder.push(") AND ");
        scopes.push_visibility(
            &mut builder,
            access.profile.is_owner_scoped(),
            &file_target,
            &store_target,
        )?;
        builder.push(" ORDER BY sr.session_id ASC, sr.created_at ASC, sr.id ASC");
        let rows = builder
            .build_query_as::<SessionResourceRow>()
            .fetch_all(&mut *conn)
            .await?;
        let mut grouped: HashMap<String, Vec<SessionResourceRow>> = HashMap::new();
        for row in rows {
            grouped.entry(row.session_id.clone()).or_default().push(row);
        }
        Ok(grouped)
    }
}

async fn authorize_attachment_view_tx(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    access: &ResourceAccess<'_>,
    row: &SessionResourceRow,
) -> Result<ResourceTargetAuth, StoreError> {
    match row.kind.as_str() {
        "file" => match row.file_id.as_deref() {
            Some(file_id) => {
                authorize_resource_target_tx(
                    store,
                    tx,
                    access,
                    ResourceType::File,
                    file_id,
                    Action::View,
                )
                .await
            }
            None => Ok(ResourceTargetAuth::NotFound),
        },
        "memory_store" => match row.memory_store_id.as_deref() {
            Some(store_id) => {
                authorize_resource_target_tx(
                    store,
                    tx,
                    access,
                    ResourceType::MemoryStore,
                    store_id,
                    Action::View,
                )
                .await
            }
            None => Ok(ResourceTargetAuth::NotFound),
        },
        "github_repository" => Ok(ResourceTargetAuth::Allow),
        _ => Ok(ResourceTargetAuth::NotFound),
    }
}

async fn list_session_resources_visible(
    conn: &mut PgConnection,
    access: &ResourceAccess<'_>,
    scopes: &AttachmentViewScopes,
    workspace_id: &str,
    session_id: &str,
    after_id: Option<&str>,
    limit: i64,
) -> Result<Vec<SessionResourceRow>, StoreError> {
    let file_target = ResourceTarget::for_table("f", ResourceType::File)?;
    let store_target = ResourceTarget::for_table("m", ResourceType::MemoryStore)?;
    let mut builder = QueryBuilder::<Postgres>::new(format!(
        "SELECT {RESOURCE_COLUMNS} FROM session_resources sr \
         WHERE sr.workspace_id = "
    ));
    builder.push_bind(workspace_id);
    builder.push(" AND sr.session_id = ").push_bind(session_id);
    builder.push(" AND ");
    scopes.push_visibility(
        &mut builder,
        access.profile.is_owner_scoped(),
        &file_target,
        &store_target,
    )?;
    builder.push(" AND (");
    builder
        .push_bind(after_id)
        .push("::text IS NULL OR sr.id > ");
    builder.push_bind(after_id);
    builder.push(") ORDER BY sr.id ASC LIMIT ");
    builder.push_bind(limit);
    builder
        .build_query_as::<SessionResourceRow>()
        .fetch_all(conn)
        .await
        .map_err(Into::into)
}

async fn get_session_resource_scoped(
    conn: &mut PgConnection,
    scope: &ma_domain::authorization::AccessScope,
    workspace_id: &str,
    session_id: &str,
    resource_id: &str,
) -> Result<SessionResourceRow, StoreError> {
    let target = ResourceTarget::for_table("s", ResourceType::Session)?;
    let mut builder = QueryBuilder::<Postgres>::new(format!(
        "SELECT {RESOURCE_COLUMNS} FROM session_resources sr \
         WHERE sr.workspace_id = "
    ));
    builder.push_bind(workspace_id);
    builder.push(" AND sr.session_id = ");
    builder.push_bind(session_id);
    builder.push(" AND (sr.id = ");
    builder.push_bind(resource_id);
    builder.push(" OR (sr.type = 'memory_store' AND sr.memory_store_id = ");
    builder.push_bind(resource_id);
    builder.push(
        ")) AND EXISTS (SELECT 1 FROM sessions s \
        WHERE s.workspace_id = sr.workspace_id AND s.id = sr.session_id AND ",
    );
    push_access_scope(&mut builder, scope, &target)?;
    builder.push(")");
    builder
        .build_query_as::<SessionResourceRow>()
        .fetch_optional(conn)
        .await?
        .ok_or(StoreError::NotFound)
}
