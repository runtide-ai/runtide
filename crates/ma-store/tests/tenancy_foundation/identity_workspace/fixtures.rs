// SPDX-License-Identifier: Apache-2.0

use ma_store::Store;

use crate::support::db::unique;

pub(super) async fn insert_api_key(
    store: &Store,
    key_id: &str,
    workspace_id: &str,
    principal_id: &str,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO api_keys \
         (id, workspace_id, principal_id, key_prefix, key_hash, scopes) \
         VALUES ($1, $2, $3, 'ma_key_legac', $4, ARRAY['workspace_read'])",
    )
    .bind(key_id)
    .bind(workspace_id)
    .bind(principal_id)
    .bind(unique(key_id).into_bytes())
    .execute(store.pool())
    .await
    .map_err(|error| format!("insert api key {key_id}: {error}"))?;
    Ok(())
}
