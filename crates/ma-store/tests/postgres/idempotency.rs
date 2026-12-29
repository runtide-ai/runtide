// SPDX-License-Identifier: Apache-2.0

//! Migration 0070 and store-level idempotency principal scoping checks.
//! Requires `MA_DATABASE_URL`.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use ma_store::Store;
use ma_store::idempotency::{IdempotencyClaim, request_hash};
use serde_json::{Value, json};

use super::support::db::{apply_migration, apply_migrations_through, with_temp_database};

async fn insert_idempotency_row(
    store: &Store,
    workspace_id: &str,
    principal_key: Option<&str>,
    key: &str,
) -> Result<sqlx::postgres::PgQueryResult, sqlx::Error> {
    match principal_key {
        Some(principal_key) => {
            sqlx::query(
                "INSERT INTO idempotency_keys \
                 (workspace_id, principal_key, key, method, path, request_hash, \
                  status_code, response_body, expires_at) \
                 VALUES ($1, $2, $3, 'POST', '/v1/agents', $4, 200, '{\"ok\":true}'::jsonb, \
                         now() + interval '1 hour')",
            )
            .bind(workspace_id)
            .bind(principal_key)
            .bind(key)
            .bind(b"request-hash".as_slice())
            .execute(store.pool())
            .await
        }
        None => {
            sqlx::query(
                "INSERT INTO idempotency_keys \
                 (workspace_id, key, method, path, request_hash, status_code, \
                  response_body, expires_at) \
                 VALUES ($1, $2, 'POST', '/v1/agents', $3, 200, '{\"ok\":true}'::jsonb, \
                         now() + interval '1 hour')",
            )
            .bind(workspace_id)
            .bind(key)
            .bind(b"request-hash".as_slice())
            .execute(store.pool())
            .await
        }
    }
}

async fn finalize_claim(
    store: &Store,
    workspace: &str,
    principal: &str,
    key: &str,
    hash: &[u8],
    response_body: &Value,
) -> Result<(), String> {
    match store
        .claim_idempotency(workspace, principal, key, "POST", "/v1/agents", hash)
        .await
        .map_err(|error| format!("claim: {error}"))?
    {
        IdempotencyClaim::Claimed(mut lease) => {
            let finalized = lease
                .finalize(hash, 200, response_body, &json!({}))
                .await
                .map_err(|error| format!("finalize: {error}"))?;
            if finalized {
                Ok(())
            } else {
                Err("claim was lost before finalization".to_owned())
            }
        }
        other => Err(format!("expected fresh claim, got {other:?}")),
    }
}

#[tokio::test]
async fn migration_0070_scopes_primary_key_by_principal() {
    with_temp_database("runtide_idem_migration", |url| async move {
        let store = Store::connect(&url)
            .await
            .map_err(|error| error.to_string())?;
        apply_migrations_through(&store, 69).await?;
        sqlx::query(
            "INSERT INTO workspaces (id, name) VALUES ('ws_idem_legacy', 'ws_idem_legacy')",
        )
        .execute(store.pool())
        .await
        .map_err(|error| format!("seed workspace: {error}"))?;
        insert_idempotency_row(&store, "ws_idem_legacy", None, "legacy")
            .await
            .map_err(|error| format!("seed legacy row: {error}"))?;

        apply_migration(&store, 70).await?;

        let legacy_principal: String = sqlx::query_scalar(
            "SELECT principal_key FROM idempotency_keys \
             WHERE workspace_id = 'ws_idem_legacy' AND key = 'legacy'",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| format!("read legacy principal: {error}"))?;
        if !legacy_principal.is_empty() {
            return Err(format!(
                "legacy row must keep the empty principal key, got {legacy_principal:?}"
            ));
        }

        let pk_columns: Vec<String> = sqlx::query_scalar(
            "SELECT a.attname::text \
             FROM pg_index i \
             CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) \
             JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
             WHERE i.indrelid = 'idempotency_keys'::regclass AND i.indisprimary \
             ORDER BY k.ord",
        )
        .fetch_all(store.pool())
        .await
        .map_err(|error| format!("read primary key columns: {error}"))?;
        let expected = vec!["workspace_id", "principal_key", "key", "method", "path"];
        if pk_columns != expected {
            return Err(format!(
                "idempotency primary key columns must be {expected:?}, got {pk_columns:?}"
            ));
        }

        // Rows inserted without a principal key still default to '' during the
        // expand window.
        insert_idempotency_row(&store, "ws_idem_legacy", None, "defaulted")
            .await
            .map_err(|error| format!("insert defaulted row: {error}"))?;
        let defaulted_principal: String = sqlx::query_scalar(
            "SELECT principal_key FROM idempotency_keys \
             WHERE workspace_id = 'ws_idem_legacy' AND key = 'defaulted'",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| format!("read defaulted principal: {error}"))?;
        if !defaulted_principal.is_empty() {
            return Err(format!(
                "principal_key default must be empty, got {defaulted_principal:?}"
            ));
        }

        // The same key in one workspace is allowed for different principals
        // and rejected for the same principal.
        insert_idempotency_row(&store, "ws_idem_legacy", Some("principal:a"), "shared")
            .await
            .map_err(|error| format!("insert principal a row: {error}"))?;
        insert_idempotency_row(&store, "ws_idem_legacy", Some("principal:b"), "shared")
            .await
            .map_err(|error| format!("insert principal b row: {error}"))?;
        let duplicate =
            insert_idempotency_row(&store, "ws_idem_legacy", Some("principal:a"), "shared").await;
        match duplicate {
            Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("23505") => {}
            other => {
                return Err(format!(
                    "duplicate principal-scoped key must raise 23505, got {other:?}"
                ));
            }
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn claim_idempotency_scopes_records_to_principal() {
    with_temp_database("runtide_idem_principal_claim", |url| async move {
        let store = Store::connect(&url)
            .await
            .map_err(|error| error.to_string())?;
        store.migrate().await.map_err(|error| error.to_string())?;
        let workspace = format!("ws_idem_{}", uuid::Uuid::now_v7().simple());
        sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
            .bind(&workspace)
            .execute(store.pool())
            .await
            .map_err(|error| format!("seed workspace: {error}"))?;

        let hash = request_hash("POST", "/v1/agents", "", b"{}");
        let other_hash = request_hash("POST", "/v1/agents", "", b"{\"x\":1}");
        finalize_claim(
            &store,
            &workspace,
            "principal:a",
            "shared-key",
            &hash,
            &json!({"id": "a"}),
        )
        .await?;
        finalize_claim(
            &store,
            &workspace,
            "principal:b",
            "shared-key",
            &hash,
            &json!({"id": "b"}),
        )
        .await?;

        match store
            .claim_idempotency(
                &workspace,
                "principal:a",
                "shared-key",
                "POST",
                "/v1/agents",
                &hash,
            )
            .await
            .map_err(|error| format!("replay claim: {error}"))?
        {
            IdempotencyClaim::Replay(record) => {
                if record.response_body["id"] != "a" {
                    return Err(format!(
                        "unexpected replay body: {:?}",
                        record.response_body
                    ));
                }
            }
            other => return Err(format!("expected replay for principal a, got {other:?}")),
        }

        for (principal, expected_body_id) in [("principal:a", "a"), ("principal:b", "b")] {
            match store
                .claim_idempotency(
                    &workspace,
                    principal,
                    "shared-key",
                    "POST",
                    "/v1/agents",
                    &other_hash,
                )
                .await
                .map_err(|error| format!("mismatch claim: {error}"))?
            {
                IdempotencyClaim::Mismatch => {}
                other => {
                    return Err(format!(
                        "expected mismatch for {principal} (body {expected_body_id}), got {other:?}"
                    ));
                }
            }
        }

        finalize_claim(
            &store,
            &workspace,
            "principal:c",
            "shared-key",
            &hash,
            &json!({"id": "c"}),
        )
        .await?;
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn lapsed_claim_lease_can_still_be_renewed_by_its_owner() {
    with_temp_database("runtide_idem_renew_expired", |url| async move {
        let store = Store::connect(&url)
            .await
            .map_err(|error| error.to_string())?;
        store.migrate().await.map_err(|error| error.to_string())?;
        let workspace = format!("ws_idem_renew_{}", uuid::Uuid::now_v7().simple());
        sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
            .bind(&workspace)
            .execute(store.pool())
            .await
            .map_err(|error| format!("seed workspace: {error}"))?;

        let hash = request_hash("POST", "/v1/agents", "", b"{}");
        let claim = store
            .claim_idempotency(
                &workspace,
                "principal:a",
                "lapsed-key",
                "POST",
                "/v1/agents",
                &hash,
            )
            .await
            .map_err(|error| format!("claim: {error}"))?;
        let IdempotencyClaim::Claimed(mut lease) = claim else {
            return Err(format!("expected fresh claim, got {claim:?}"));
        };
        sqlx::query(
            "UPDATE idempotency_keys SET expires_at = now() - interval '5 seconds' \
             WHERE workspace_id = $1 AND principal_key = $2 AND key = $3 \
               AND method = $4 AND path = $5",
        )
        .bind(&workspace)
        .bind("principal:a")
        .bind("lapsed-key")
        .bind("POST")
        .bind("/v1/agents")
        .execute(store.pool())
        .await
        .map_err(|error| format!("expire claim: {error}"))?;

        let renewed = lease
            .renew()
            .await
            .map_err(|error| format!("renew expired claim: {error}"))?;
        if !renewed {
            return Err("owner must be able to renew its lapsed claim".to_owned());
        }
        let live: bool = sqlx::query_scalar(
            "SELECT expires_at > now() FROM idempotency_keys \
             WHERE workspace_id = $1 AND principal_key = $2 AND key = $3 \
               AND method = $4 AND path = $5",
        )
        .bind(&workspace)
        .bind("principal:a")
        .bind("lapsed-key")
        .bind("POST")
        .bind("/v1/agents")
        .fetch_one(store.pool())
        .await
        .map_err(|error| format!("read expiry: {error}"))?;
        if !live {
            return Err("renewal did not extend the lease".to_owned());
        }
        let finalized = lease
            .finalize(&hash, 200, &json!({"ok": true}), &json!({}))
            .await
            .map_err(|error| format!("finalize: {error}"))?;
        if !finalized {
            return Err("renewed claim must still finalize".to_owned());
        }
        Ok(())
    })
    .await;
}
