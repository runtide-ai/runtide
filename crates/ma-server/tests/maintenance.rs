// SPDX-License-Identifier: Apache-2.0

//! Maintenance task checks against Postgres. `MA_DATABASE_URL` is required; CI sets it.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

use ma_store::Store;
use ma_store::idempotency::DEFAULT_IDEMPOTENCY_CLEANUP_BATCH;
use serde_json::json;

async fn database_store() -> Store {
    common::connect_store().await
}

#[tokio::test]
async fn expired_idempotency_rows_are_deleted_in_bounded_batches() {
    let store = database_store().await;
    let workspace_id = format!("ws_maintenance_{}", uuid::Uuid::now_v7().simple());
    let method = "POST";
    let path = "/v1/agents";
    let request_hash = ma_store::idempotency::request_hash(method, path, "", b"{}");
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
        .bind(&workspace_id)
        .execute(store.pool())
        .await
        .expect("seed workspace");

    {
        let mut conn = store.pool().acquire().await.expect("acquire");
        for key in ["expired-a", "expired-b", "live"] {
            store
                .store_idempotency(
                    &mut conn,
                    &workspace_id,
                    "principal:maintenance",
                    key,
                    method,
                    path,
                    &request_hash,
                    200,
                    &json!({"ok": true}),
                )
                .await
                .expect("store idempotency");
        }
        sqlx::query(
            "UPDATE idempotency_keys SET expires_at = now() - interval '1 hour' \
             WHERE workspace_id = $1 AND key IN ('expired-a', 'expired-b')",
        )
        .bind(&workspace_id)
        .execute(&mut *conn)
        .await
        .expect("expire rows");
    }

    let first = store
        .delete_expired_idempotency(1)
        .await
        .expect("delete batch");
    assert!(first <= 1, "batch limit exceeded: {first}");
    assert!(matches!(
        store.delete_expired_idempotency(0).await,
        Err(ma_store::StoreError::Invalid(_))
    ));

    loop {
        let deleted = store
            .delete_expired_idempotency(DEFAULT_IDEMPOTENCY_CLEANUP_BATCH)
            .await
            .expect("delete expired");
        if deleted == 0 {
            break;
        }
    }

    let expired_remaining: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM idempotency_keys \
         WHERE workspace_id = $1 AND expires_at <= now()",
    )
    .bind(&workspace_id)
    .fetch_one(store.pool())
    .await
    .expect("count expired");
    assert_eq!(expired_remaining, 0);

    let live_remaining: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM idempotency_keys WHERE workspace_id = $1 AND key = 'live'",
    )
    .bind(&workspace_id)
    .fetch_one(store.pool())
    .await
    .expect("count live");
    assert_eq!(live_remaining, 1);

    sqlx::query("DELETE FROM idempotency_keys WHERE workspace_id = $1")
        .bind(&workspace_id)
        .execute(store.pool())
        .await
        .expect("cleanup test rows");
    sqlx::query("DELETE FROM workspaces WHERE id = $1")
        .bind(&workspace_id)
        .execute(store.pool())
        .await
        .expect("cleanup workspace");
}
