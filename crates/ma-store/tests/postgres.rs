// SPDX-License-Identifier: Apache-2.0

//! Postgres-backed checks. `MA_DATABASE_URL` is required; the test fails
//! loudly when it is unset (CI and `make db-up` provide it). `make test` runs
//! unit targets only when the variable is absent.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use ma_store::Store;

#[path = "../../../tests/support/mod.rs"]
mod support;

#[path = "postgres/idempotency.rs"]
mod idempotency;
#[path = "postgres/multiagent_cleanup.rs"]
mod multiagent_cleanup;
#[path = "postgres/pool_timeouts.rs"]
mod pool_timeouts;

#[tokio::test]
async fn connects_applies_migrations_and_pings() {
    let database_url = std::env::var("MA_DATABASE_URL")
        .expect("MA_DATABASE_URL must be set for database integration tests; set it (see .env.example) or run `make test` for unit/contract-only mode");

    let store = Store::connect(&database_url).await.expect("connect");
    store.migrate().await.expect("migrate");
    store.ping().await.expect("ping");
    assert!(store.schema_up_to_date().await.expect("schema check"));
}
