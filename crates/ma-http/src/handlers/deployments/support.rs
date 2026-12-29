// SPDX-License-Identifier: Apache-2.0

//! Deployment handler cursor, validation, and dependency helpers.

use ma_api::ApiError;
use ma_store::deployments::DeploymentResourceSecretInput;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::error::{ApiFailure, ApiResult};
use crate::middleware::{decode_cursor, encode_page_cursor};
use crate::state::AppState;

pub(super) fn parse_bool(value: &str, field: &str) -> Result<bool, ApiFailure> {
    match value {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(ApiFailure(ApiError::InvalidRequest(format!(
            "{field} must be a boolean"
        )))),
    }
}

pub(super) fn invalid(message: impl Into<String>) -> ApiFailure {
    ApiFailure(ApiError::InvalidRequest(message.into()))
}

fn cursor_timestamp(value: OffsetDateTime) -> String {
    value
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_owned())
}

pub(super) fn decode_composite_cursor(
    page: Option<&str>,
) -> Result<(Option<OffsetDateTime>, Option<String>), ApiFailure> {
    let Some(raw) = decode_cursor(page)? else {
        return Ok((None, None));
    };
    let Some((timestamp, id)) = raw.split_once('|') else {
        return Err(invalid("invalid page cursor"));
    };
    if id.is_empty() {
        return Err(invalid("invalid page cursor"));
    }
    let created_at =
        OffsetDateTime::parse(timestamp, &Rfc3339).map_err(|_| invalid("invalid page cursor"))?;
    Ok((Some(created_at), Some(id.to_owned())))
}

pub(super) fn split_deployment_page<T>(
    mut rows: Vec<T>,
    limit: i64,
    key_of: impl Fn(&T) -> (OffsetDateTime, &str),
) -> (Vec<T>, Option<String>) {
    let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
    if rows.len() > limit_usize {
        rows.truncate(limit_usize);
        let next = rows.last().map(|row| {
            let (created_at, id) = key_of(row);
            encode_page_cursor(&format!("{}|{id}", cursor_timestamp(created_at)))
        });
        (rows, next)
    } else {
        (rows, None)
    }
}

pub(super) fn to_secret_inputs(pairs: Vec<(i32, String)>) -> Vec<DeploymentResourceSecretInput> {
    pairs
        .into_iter()
        .map(|(resource_index, token)| DeploymentResourceSecretInput {
            resource_index,
            token,
        })
        .collect()
}

pub(super) async fn resolve_agent(
    state: &AppState,
    workspace_id: &str,
    selector: &ma_api::resources::DeploymentAgentSelector,
) -> ApiResult<(String, i32)> {
    let record = match selector.version {
        Some(version) => {
            state
                .store
                .get_agent_version(workspace_id, &selector.id, version)
                .await?
        }
        None => state.store.get_agent(workspace_id, &selector.id).await?,
    };
    if record.archived_at.is_some() {
        return Err(invalid("agent is archived"));
    }
    Ok((record.id, record.version))
}

pub(super) async fn validate_environment(
    state: &AppState,
    workspace_id: &str,
    environment_id: &str,
) -> ApiResult<()> {
    let row = state
        .store
        .get_environment(workspace_id, environment_id)
        .await?;
    if row.archived_at.is_some() {
        return Err(invalid("environment is archived"));
    }
    Ok(())
}

pub(super) async fn validate_vaults(
    state: &AppState,
    workspace_id: &str,
    vault_ids: &[String],
) -> ApiResult<()> {
    for vault_id in vault_ids {
        let row = state.store.get_vault(workspace_id, vault_id).await?;
        if row.archived_at.is_some() {
            return Err(invalid(format!("vault {vault_id} is archived")));
        }
    }
    Ok(())
}
