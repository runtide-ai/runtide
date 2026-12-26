// SPDX-License-Identifier: Apache-2.0

//! Shared deployment and deployment-run queries with optional compiled
//! `AccessScope` pushdown on the parent deployment.

use ma_domain::authorization::{AccessScope, ResourceType};
use sqlx::{PgConnection, Postgres, QueryBuilder};
use time::OffsetDateTime;

use super::{
    DEPLOYMENT_COLUMNS, DEPLOYMENT_RUN_COLUMNS, DeploymentListFilters, DeploymentRow,
    DeploymentRunListFilters, DeploymentRunRow,
};
use crate::StoreError;
use crate::authorization::{ResourceTarget, push_access_scope};

const DEPLOYMENT_RUN_JOIN_COLUMNS: &str = "r.id, r.workspace_id, r.deployment_id, r.agent_id, \
    r.agent_version, r.trigger_type, r.scheduled_at, r.session_id, r.error, r.revision, \
    r.created_at, r.updated_at";

pub(super) async fn fetch_deployment(
    conn: &mut PgConnection,
    workspace_id: &str,
    id: &str,
    scope: Option<&AccessScope>,
) -> Result<Option<DeploymentRow>, StoreError> {
    let mut builder = QueryBuilder::<Postgres>::new(format!(
        "SELECT {DEPLOYMENT_COLUMNS} FROM deployments d WHERE d.workspace_id = "
    ));
    builder.push_bind(workspace_id);
    push_optional_scope(&mut builder, scope)?;
    builder.push(" AND d.id = ").push_bind(id);
    builder
        .build_query_as::<DeploymentRow>()
        .fetch_optional(conn)
        .await
        .map_err(Into::into)
}

pub(super) async fn list_deployments_scoped(
    conn: &mut PgConnection,
    workspace_id: &str,
    filters: &DeploymentListFilters,
    limit: i64,
    scope: &AccessScope,
) -> Result<Vec<DeploymentRow>, StoreError> {
    let target = ResourceTarget::for_table("d", ResourceType::Deployment)?;
    let mut builder = QueryBuilder::<Postgres>::new(format!(
        "SELECT {DEPLOYMENT_COLUMNS} FROM deployments d WHERE d.workspace_id = "
    ));
    builder.push_bind(workspace_id);
    builder.push(" AND ");
    push_access_scope(&mut builder, scope, &target)?;
    if !filters.include_archived {
        builder.push(" AND d.archived_at IS NULL");
    }
    if let Some(agent_id) = &filters.agent_id {
        builder.push(" AND d.agent_id = ");
        builder.push_bind(agent_id);
    }
    if let Some(status) = &filters.status {
        builder.push(" AND d.status = ");
        builder.push_bind(status);
    }
    if let Some(created_gte) = filters.created_gte {
        builder.push(" AND d.created_at >= ");
        builder.push_bind(created_gte);
    }
    if let Some(created_lte) = filters.created_lte {
        builder.push(" AND d.created_at <= ");
        builder.push_bind(created_lte);
    }
    if let (Some(created_at), Some(id)) = (filters.after_created_at, filters.after_id.as_deref()) {
        push_desc_cursor(&mut builder, "d", created_at, id);
    }
    builder.push(" ORDER BY d.created_at DESC, d.id DESC LIMIT ");
    builder.push_bind(limit);
    builder
        .build_query_as::<DeploymentRow>()
        .fetch_all(conn)
        .await
        .map_err(Into::into)
}

pub(super) async fn get_deployment_run_conn(
    conn: &mut PgConnection,
    workspace_id: &str,
    run_id: &str,
) -> Result<Option<DeploymentRunRow>, StoreError> {
    sqlx::query_as::<_, DeploymentRunRow>(&format!(
        "SELECT {DEPLOYMENT_RUN_COLUMNS} FROM deployment_runs \
         WHERE workspace_id = $1 AND id = $2"
    ))
    .bind(workspace_id)
    .bind(run_id)
    .fetch_optional(conn)
    .await
    .map_err(Into::into)
}

pub(super) async fn list_deployment_runs_scoped(
    conn: &mut PgConnection,
    workspace_id: &str,
    filters: &DeploymentRunListFilters,
    limit: i64,
    scope: &AccessScope,
) -> Result<Vec<DeploymentRunRow>, StoreError> {
    let target = ResourceTarget::for_table("d", ResourceType::Deployment)?;
    let mut builder = QueryBuilder::<Postgres>::new(format!(
        "SELECT {DEPLOYMENT_RUN_JOIN_COLUMNS} FROM deployment_runs r \
         JOIN deployments d ON d.id = r.deployment_id AND d.workspace_id = r.workspace_id \
         WHERE r.workspace_id = "
    ));
    builder.push_bind(workspace_id);
    builder.push(" AND ");
    push_access_scope(&mut builder, scope, &target)?;
    if let Some(deployment_id) = &filters.deployment_id {
        builder.push(" AND r.deployment_id = ");
        builder.push_bind(deployment_id);
    }
    if let Some(trigger_type) = &filters.trigger_type {
        builder.push(" AND r.trigger_type = ");
        builder.push_bind(trigger_type);
    }
    match filters.has_error {
        Some(true) => {
            builder.push(" AND r.error IS NOT NULL");
        }
        Some(false) => {
            builder.push(" AND r.session_id IS NOT NULL");
        }
        None => {}
    }
    if let Some(value) = filters.created_gte {
        builder.push(" AND r.created_at >= ");
        builder.push_bind(value);
    }
    if let Some(value) = filters.created_gt {
        builder.push(" AND r.created_at > ");
        builder.push_bind(value);
    }
    if let Some(value) = filters.created_lte {
        builder.push(" AND r.created_at <= ");
        builder.push_bind(value);
    }
    if let Some(value) = filters.created_lt {
        builder.push(" AND r.created_at < ");
        builder.push_bind(value);
    }
    if let (Some(created_at), Some(id)) = (filters.after_created_at, filters.after_id.as_deref()) {
        push_desc_cursor(&mut builder, "r", created_at, id);
    }
    builder.push(" ORDER BY r.created_at DESC, r.id DESC LIMIT ");
    builder.push_bind(limit);
    builder
        .build_query_as::<DeploymentRunRow>()
        .fetch_all(conn)
        .await
        .map_err(Into::into)
}

fn push_optional_scope<'a>(
    builder: &mut QueryBuilder<'a, Postgres>,
    scope: Option<&'a AccessScope>,
) -> Result<(), StoreError> {
    if let Some(scope) = scope {
        let target = ResourceTarget::for_table("d", ResourceType::Deployment)?;
        builder.push(" AND ");
        push_access_scope(builder, scope, &target)?;
    }
    Ok(())
}

fn push_desc_cursor<'a>(
    builder: &mut QueryBuilder<'a, Postgres>,
    alias: &str,
    created_at: OffsetDateTime,
    id: &'a str,
) {
    builder
        .push(" AND (")
        .push(alias)
        .push(".created_at, ")
        .push(alias)
        .push(".id) < (");
    builder.push_bind(created_at);
    builder.push(", ").push_bind(id).push(")");
}
