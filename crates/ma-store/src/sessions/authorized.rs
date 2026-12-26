// SPDX-License-Identifier: Apache-2.0

//! User-facing session operations authorized by the shared policy provider and
//! compiled `AccessScope` SQL predicate.

use ma_domain::authorization::{AccessScope, Action, ResourceType};
use serde_json::Value;
use sqlx::{PgConnection, Postgres, QueryBuilder};
use time::OffsetDateTime;

use super::threads::{get_session_thread_conn, list_session_threads_conn};
use super::{
    NewSessionEvent, SESSION_COLUMNS, SessionEventRow, SessionFilters, SessionRow,
    SessionThreadRow, SessionUpdate, StoreError,
};
use crate::Store;
use crate::authorization::{ResourceTarget, push_access_scope, push_resource_id_filter};
use crate::resource_access::ResourceAccess;
use crate::work::SessionFence;

/// Shared scoped session list query used by authorized list paths.
pub(super) async fn list_sessions_query(
    conn: &mut PgConnection,
    workspace_id: &str,
    filters: &SessionFilters,
    limit: i64,
    scope: &AccessScope,
) -> Result<Vec<SessionRow>, StoreError> {
    let target = ResourceTarget::for_table("s", ResourceType::Session)?;
    let descending = filters.order == "desc";
    let mut builder = QueryBuilder::<Postgres>::new(format!(
        "SELECT {SESSION_COLUMNS} FROM sessions s WHERE s.workspace_id = "
    ));
    builder.push_bind(workspace_id);
    builder.push(" AND ");
    push_access_scope(&mut builder, scope, &target)?;
    if !filters.include_archived {
        builder.push(" AND s.archived_at IS NULL");
    }
    if let Some(agent_id) = &filters.agent_id {
        builder.push(" AND s.agent_id = ");
        builder.push_bind(agent_id);
    }
    if let Some(agent_version) = filters.agent_version {
        builder.push(" AND s.agent_version = ");
        builder.push_bind(agent_version);
    }
    if let Some(deployment_id) = &filters.deployment_id {
        builder.push(" AND s.deployment_id = ");
        builder.push_bind(deployment_id);
    }
    if !filters.statuses.is_empty() {
        builder.push(" AND s.status = ANY(");
        builder.push_bind(filters.statuses.clone());
        builder.push(")");
    }
    if let Some(memory_store_id) = &filters.memory_store_id {
        builder.push(
            " AND EXISTS (SELECT 1 FROM session_resources sr \
             WHERE sr.session_id = s.id AND sr.memory_store_id = ",
        );
        builder.push_bind(memory_store_id);
        builder.push(")");
    }
    if let Some(value) = filters.created_gte {
        builder.push(" AND s.created_at >= ");
        builder.push_bind(value);
    }
    if let Some(value) = filters.created_gt {
        builder.push(" AND s.created_at > ");
        builder.push_bind(value);
    }
    if let Some(value) = filters.created_lte {
        builder.push(" AND s.created_at <= ");
        builder.push_bind(value);
    }
    if let Some(value) = filters.created_lt {
        builder.push(" AND s.created_at < ");
        builder.push_bind(value);
    }
    if let Some(after) = &filters.after_id {
        if descending {
            builder.push(" AND s.id < ");
        } else {
            builder.push(" AND s.id > ");
        }
        builder.push_bind(after);
    }
    if descending {
        builder.push(" ORDER BY s.id DESC");
    } else {
        builder.push(" ORDER BY s.id ASC");
    }
    builder.push(" LIMIT ");
    builder.push_bind(limit);
    builder
        .build_query_as::<SessionRow>()
        .fetch_all(conn)
        .await
        .map_err(Into::into)
}

impl Store {
    /// Lists sessions under the caller's compiled `session` `view` scope.
    pub async fn authorized_list_sessions(
        &self,
        access: &ResourceAccess<'_>,
        filters: &SessionFilters,
        limit: i64,
        audit_details: Option<&Value>,
    ) -> Result<Vec<SessionRow>, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_list(access, ResourceType::Session)
            .await?;
        let scope = gate.scope().clone();
        let rows = list_sessions_query(&mut gate.tx, workspace_id, filters, limit, &scope).await?;
        let ids: Vec<String> = rows.iter().map(|row| row.id.clone()).collect();
        gate.commit_listed(self, access, &ids, audit_details)
            .await?;
        Ok(rows)
    }

    /// Fetches one session under the caller's compiled `session` `view` scope.
    pub async fn authorized_get_session(
        &self,
        access: &ResourceAccess<'_>,
        session_id: &str,
    ) -> Result<SessionRow, StoreError> {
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
        let target = ResourceTarget::for_table("s", ResourceType::Session)?;
        let mut builder = QueryBuilder::<Postgres>::new(format!(
            "SELECT {SESSION_COLUMNS} FROM sessions s WHERE s.workspace_id = "
        ));
        builder.push_bind(workspace_id);
        builder.push(" AND ");
        push_access_scope(&mut builder, &scope, &target)?;
        builder.push(" AND ");
        push_resource_id_filter(&mut builder, &target, session_id);
        let row = builder
            .build_query_as::<SessionRow>()
            .fetch_optional(&mut *gate.tx)
            .await?
            .ok_or(StoreError::NotFound)?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Updates a session under the caller's compiled `session` `edit` scope.
    pub async fn authorized_update_session(
        &self,
        access: &ResourceAccess<'_>,
        session_id: &str,
        update: &SessionUpdate,
    ) -> Result<SessionRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::Session,
                session_id,
                Action::Edit,
                true,
            )
            .await?;
        let row = self
            .update_session_tx(&mut gate.tx, workspace_id, session_id, update, access.actor)
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Archives a session under the caller's compiled `session` `edit` scope.
    pub async fn authorized_archive_session(
        &self,
        access: &ResourceAccess<'_>,
        session_id: &str,
    ) -> Result<SessionRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::Session,
                session_id,
                Action::Edit,
                true,
            )
            .await?;
        let row = self
            .archive_session_tx(
                &mut gate.tx,
                workspace_id,
                session_id,
                access.actor,
                Some(access.subject.primary.subject_id.as_str()),
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Permanently deletes a session under the caller's compiled `session`
    /// `delete` scope, generating the canonical `session.deleted` sentinel.
    pub async fn authorized_delete_session(
        &self,
        access: &ResourceAccess<'_>,
        session_id: &str,
    ) -> Result<String, StoreError> {
        let event = super::deleted::deleted_event(
            format!("sevt_{}", uuid::Uuid::now_v7().simple()),
            super::deleted::format_event_timestamp(OffsetDateTime::now_utc())?,
        );
        self.authorized_delete_session_with_event(access, session_id, &event)
            .await
    }

    /// Deletes a session under the caller's compiled `session` `delete` scope.
    pub async fn authorized_delete_session_with_event(
        &self,
        access: &ResourceAccess<'_>,
        session_id: &str,
        event: &NewSessionEvent,
    ) -> Result<String, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::Session,
                session_id,
                Action::Delete,
                true,
            )
            .await?;
        let id = self
            .delete_session_with_event_tx(
                &mut gate.tx,
                workspace_id,
                session_id,
                event,
                access.actor,
                Some(access.subject.primary.subject_id.as_str()),
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(id)
    }

    /// Appends events under the caller's compiled `session` `use` scope.
    pub async fn authorized_append_events(
        &self,
        access: &ResourceAccess<'_>,
        session_id: &str,
        events: &[NewSessionEvent],
        expected_revision: Option<i64>,
        fence: Option<&SessionFence>,
    ) -> Result<Vec<SessionEventRow>, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(access, ResourceType::Session, session_id, Action::Use, true)
            .await?;
        let workspace_archived = gate.workspace_archived()?;
        let rows = self
            .append_events_locked_tx(
                &mut gate.tx,
                workspace_id,
                session_id,
                events,
                expected_revision,
                fence,
                access.actor,
                workspace_archived,
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(rows)
    }

    /// Lists session events under the caller's compiled parent `session` `view` scope.
    #[allow(clippy::too_many_arguments)]
    pub async fn authorized_list_session_events(
        &self,
        access: &ResourceAccess<'_>,
        session_id: &str,
        thread_id: Option<&str>,
        after_seq: Option<i64>,
        order: &str,
        types: &[String],
        created_gte: Option<OffsetDateTime>,
        created_gt: Option<OffsetDateTime>,
        created_lte: Option<OffsetDateTime>,
        created_lt: Option<OffsetDateTime>,
        limit: i64,
    ) -> Result<Vec<SessionEventRow>, StoreError> {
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
        let rows = self
            .list_session_events_conn(
                &mut gate.tx,
                &scope,
                workspace_id,
                session_id,
                thread_id,
                after_seq,
                order,
                types,
                created_gte,
                created_gt,
                created_lte,
                created_lt,
                limit,
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(rows)
    }

    /// Lists threads under the caller's compiled parent `session` `view` scope.
    pub async fn authorized_list_session_threads(
        &self,
        access: &ResourceAccess<'_>,
        session_id: &str,
        statuses: &[String],
        after_cursor: Option<&str>,
        limit: i64,
    ) -> Result<Vec<SessionThreadRow>, StoreError> {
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
        let rows = list_session_threads_conn(
            &mut gate.tx,
            &scope,
            workspace_id,
            session_id,
            statuses,
            after_cursor,
            limit,
        )
        .await?;
        gate.commit_allowed(self, access).await?;
        Ok(rows)
    }

    /// Fetches one thread under the caller's compiled parent `session` `view` scope.
    pub async fn authorized_get_session_thread(
        &self,
        access: &ResourceAccess<'_>,
        session_id: &str,
        thread_id: &str,
    ) -> Result<SessionThreadRow, StoreError> {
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
        let row =
            get_session_thread_conn(&mut gate.tx, &scope, workspace_id, session_id, thread_id)
                .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }
}
