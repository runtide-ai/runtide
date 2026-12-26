// SPDX-License-Identifier: Apache-2.0

//! Shared dream queries with optional compiled `AccessScope` pushdown.

use ma_domain::authorization::{AccessScope, ResourceType};
use sqlx::{PgConnection, Postgres, QueryBuilder};

use super::{DREAM_COLUMNS, DreamListFilters, DreamRow};
use crate::StoreError;
use crate::authorization::{ResourceTarget, push_access_scope};
use crate::pagination::push_composite_cursor;

pub(super) async fn fetch_dream(
    conn: &mut PgConnection,
    workspace_id: &str,
    id: &str,
    scope: Option<&AccessScope>,
) -> Result<Option<DreamRow>, StoreError> {
    let mut builder = QueryBuilder::<Postgres>::new(format!(
        "SELECT {DREAM_COLUMNS} FROM dreams d WHERE d.workspace_id = "
    ));
    builder.push_bind(workspace_id);
    if let Some(scope) = scope {
        let target = ResourceTarget::for_table("d", ResourceType::Dream)?;
        builder.push(" AND ");
        push_access_scope(&mut builder, scope, &target)?;
    }
    builder.push(" AND d.id = ").push_bind(id);
    builder
        .build_query_as::<DreamRow>()
        .fetch_optional(conn)
        .await
        .map_err(Into::into)
}

pub(super) async fn list_dreams_scoped(
    conn: &mut PgConnection,
    workspace_id: &str,
    filters: &DreamListFilters,
    limit: i64,
    scope: &AccessScope,
) -> Result<Vec<DreamRow>, StoreError> {
    let target = ResourceTarget::for_table("d", ResourceType::Dream)?;
    let mut builder = QueryBuilder::<Postgres>::new(format!(
        "SELECT {DREAM_COLUMNS} FROM dreams d WHERE d.workspace_id = "
    ));
    builder.push_bind(workspace_id);
    builder.push(" AND ");
    push_access_scope(&mut builder, scope, &target)?;
    if !filters.include_archived {
        builder.push(" AND d.archived_at IS NULL");
    }
    if !filters.statuses.is_empty() {
        builder.push(" AND d.status = ANY(");
        builder.push_bind(filters.statuses.clone());
        builder.push(")");
    }
    if let Some(created_gt) = filters.created_gt {
        builder.push(" AND d.created_at > ");
        builder.push_bind(created_gt);
    }
    if let Some(created_lt) = filters.created_lt {
        builder.push(" AND d.created_at < ");
        builder.push_bind(created_lt);
    }
    if let (Some(created_at), Some(id)) = (filters.after_created_at, filters.after_id.as_deref()) {
        push_composite_cursor(&mut builder, created_at, id, false);
    }
    builder.push(" ORDER BY d.created_at DESC, d.id DESC LIMIT ");
    builder.push_bind(limit);
    builder
        .build_query_as::<DreamRow>()
        .fetch_all(conn)
        .await
        .map_err(Into::into)
}
