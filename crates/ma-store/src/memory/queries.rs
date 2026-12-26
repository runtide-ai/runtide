// SPDX-License-Identifier: Apache-2.0

//! Shared memory store, memory, and version queries with optional compiled
//! `AccessScope` pushdown for the memory store resource.

use ma_domain::authorization::{AccessScope, ResourceType};
use sqlx::{PgConnection, Postgres, QueryBuilder};
use time::OffsetDateTime;

use super::{MemoryRow, MemoryStoreRow, MemoryVersionRow};
use crate::StoreError;
use crate::authorization::{ResourceTarget, push_access_scope};

pub(super) async fn fetch_memory_store(
    conn: &mut PgConnection,
    workspace_id: &str,
    id: &str,
    scope: Option<&AccessScope>,
) -> Result<Option<MemoryStoreRow>, StoreError> {
    let mut builder = QueryBuilder::<Postgres>::new(
        "SELECT m.id, m.workspace_id, m.name, m.description, m.metadata, m.archived_at, \
                m.created_at, m.updated_at \
         FROM memory_stores m WHERE m.workspace_id = ",
    );
    builder.push_bind(workspace_id);
    push_optional_scope(&mut builder, scope)?;
    builder.push(" AND m.id = ").push_bind(id);
    builder
        .build_query_as::<MemoryStoreRow>()
        .fetch_optional(conn)
        .await
        .map_err(Into::into)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn list_memory_stores_scoped(
    conn: &mut PgConnection,
    workspace_id: &str,
    scope: &AccessScope,
    include_archived: bool,
    after_id: Option<&str>,
    created_gte: Option<OffsetDateTime>,
    created_lte: Option<OffsetDateTime>,
    limit: i64,
) -> Result<Vec<MemoryStoreRow>, StoreError> {
    let target = ResourceTarget::for_table("m", ResourceType::MemoryStore)?;
    let mut builder = QueryBuilder::<Postgres>::new(
        "SELECT m.id, m.workspace_id, m.name, m.description, m.metadata, m.archived_at, \
                m.created_at, m.updated_at \
         FROM memory_stores m WHERE m.workspace_id = ",
    );
    builder.push_bind(workspace_id);
    builder.push(" AND ");
    push_access_scope(&mut builder, scope, &target)?;
    if !include_archived {
        builder.push(" AND m.archived_at IS NULL");
    }
    if let Some(after_id) = after_id {
        builder.push(" AND m.id < ").push_bind(after_id);
    }
    if let Some(value) = created_gte {
        builder.push(" AND m.created_at >= ").push_bind(value);
    }
    if let Some(value) = created_lte {
        builder.push(" AND m.created_at <= ").push_bind(value);
    }
    builder.push(" ORDER BY m.id DESC LIMIT ").push_bind(limit);
    builder
        .build_query_as::<MemoryStoreRow>()
        .fetch_all(conn)
        .await
        .map_err(Into::into)
}

pub(super) async fn get_memory_conn(
    conn: &mut PgConnection,
    workspace_id: &str,
    store_id: &str,
    memory_id: &str,
) -> Result<Option<MemoryRow>, StoreError> {
    sqlx::query_as::<_, MemoryRow>(
        "SELECT id, workspace_id, memory_store_id, path, content, content_sha256, \
                content_size_bytes, version, memory_version_id, created_at, updated_at \
         FROM memories WHERE workspace_id = $1 AND memory_store_id = $2 AND id = $3",
    )
    .bind(workspace_id)
    .bind(store_id)
    .bind(memory_id)
    .fetch_optional(conn)
    .await
    .map_err(Into::into)
}

pub(super) async fn list_memories_conn(
    conn: &mut PgConnection,
    workspace_id: &str,
    store_id: &str,
    path_prefix: Option<&str>,
    after_id: Option<&str>,
    limit: i64,
) -> Result<Vec<MemoryRow>, StoreError> {
    sqlx::query_as::<_, MemoryRow>(
        "SELECT id, workspace_id, memory_store_id, path, content, content_sha256, \
                content_size_bytes, version, memory_version_id, created_at, updated_at \
         FROM memories \
         WHERE workspace_id = $1 AND memory_store_id = $2 \
           AND ($3::text IS NULL OR starts_with(path, $3)) \
           AND ($4::text IS NULL OR id > $4) \
         ORDER BY id ASC LIMIT $5",
    )
    .bind(workspace_id)
    .bind(store_id)
    .bind(path_prefix)
    .bind(after_id)
    .bind(limit)
    .fetch_all(conn)
    .await
    .map_err(Into::into)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn list_memory_versions_conn(
    conn: &mut PgConnection,
    workspace_id: &str,
    store_id: &str,
    memory_id: Option<&str>,
    after_id: Option<&str>,
    created_gte: Option<OffsetDateTime>,
    created_lte: Option<OffsetDateTime>,
    limit: i64,
) -> Result<Vec<MemoryVersionRow>, StoreError> {
    sqlx::query_as::<_, MemoryVersionRow>(
        "SELECT id, workspace_id, memory_store_id, memory_id, version, path, operation, \
                content, content_size_bytes, content_sha256, created_at, redacted_at \
         FROM memory_versions \
         WHERE workspace_id = $1 AND memory_store_id = $2 \
           AND ($3::text IS NULL OR memory_id = $3) \
           AND ($4::text IS NULL OR id < $4) \
           AND ($5::timestamptz IS NULL OR created_at >= $5) \
           AND ($6::timestamptz IS NULL OR created_at <= $6) \
         ORDER BY id DESC LIMIT $7",
    )
    .bind(workspace_id)
    .bind(store_id)
    .bind(memory_id)
    .bind(after_id)
    .bind(created_gte)
    .bind(created_lte)
    .bind(limit)
    .fetch_all(conn)
    .await
    .map_err(Into::into)
}

pub(super) async fn get_memory_version_conn(
    conn: &mut PgConnection,
    workspace_id: &str,
    store_id: &str,
    version_id: &str,
) -> Result<Option<MemoryVersionRow>, StoreError> {
    sqlx::query_as::<_, MemoryVersionRow>(
        "SELECT id, workspace_id, memory_store_id, memory_id, version, path, operation, \
                content, content_size_bytes, content_sha256, created_at, redacted_at \
         FROM memory_versions \
         WHERE workspace_id = $1 AND memory_store_id = $2 AND id = $3",
    )
    .bind(workspace_id)
    .bind(store_id)
    .bind(version_id)
    .fetch_optional(conn)
    .await
    .map_err(Into::into)
}

fn push_optional_scope<'a>(
    builder: &mut QueryBuilder<'a, Postgres>,
    scope: Option<&'a AccessScope>,
) -> Result<(), StoreError> {
    if let Some(scope) = scope {
        let target = ResourceTarget::for_table("m", ResourceType::MemoryStore)?;
        builder.push(" AND ");
        push_access_scope(builder, scope, &target)?;
    }
    Ok(())
}
