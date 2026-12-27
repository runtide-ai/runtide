// SPDX-License-Identifier: Apache-2.0

//! Request-scoped workspace context for PostgreSQL row-level security.
//!
//! Handlers run inside [`with_workspace_context`]; pool hooks set the
//! session setting `app.workspace_id` before a connection is handed to caller
//! code. Every checkout ensures the session setting matches the active
//! workspace (or is cleared to an empty string), and the statement only calls
//! `set_config` when PostgreSQL's `current_setting` differs, so an idle
//! connection never needs a separate release-time reset roundtrip or a
//! redundant setting write. RLS policies compare table `workspace_id` values
//! to `current_setting('app.workspace_id', true)`.

mod runtime_settings;

use std::fmt;
use std::future::Future;
use std::ops::{Deref, DerefMut};

use sqlx::pool::PoolConnection;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgConnection, Postgres, Transaction};

use crate::StoreError;

tokio::task_local! {
    static WORKSPACE_ID: String;
}

/// Workspace-scoped PostgreSQL connection handle.
///
/// In [`crate::DatabasePoolMode::Direct`] mode with active RLS pool hooks and a
/// matching task-local context, this borrows a pooled connection directly with
/// no extra transaction roundtrip. In [`crate::DatabasePoolMode::TransactionPooler`]
/// mode (or outside a matching task-local context), it pins the connection
/// inside a PostgreSQL transaction with transaction-local
/// `set_config('app.workspace_id', $1, true)` so backend connections returned
/// to PgBouncer never retain sticky tenant state.
pub enum ScopedConn {
    /// Direct/session-pooled connection.
    Direct(PoolConnection<Postgres>),
    /// Transaction-pinned connection with transaction-local workspace context.
    Transaction(Transaction<'static, Postgres>),
}

impl fmt::Debug for ScopedConn {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Direct(_) => formatter.write_str("ScopedConn::Direct(..)"),
            Self::Transaction(_) => formatter.write_str("ScopedConn::Transaction(..)"),
        }
    }
}

impl Deref for ScopedConn {
    type Target = PgConnection;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Direct(connection) => connection,
            Self::Transaction(transaction) => transaction,
        }
    }
}

impl DerefMut for ScopedConn {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            Self::Direct(connection) => connection,
            Self::Transaction(transaction) => transaction,
        }
    }
}

impl ScopedConn {
    /// Commits the underlying transaction when running in transaction-scoped
    /// mode; a no-op for direct pooled connections.
    ///
    /// Call this after single-statement writes (`INSERT`/`UPDATE`/`DELETE`)
    /// executed through [`crate::Store::scoped_conn`]. Read-only callers may
    /// drop the handle without calling `finish`.
    pub async fn finish(self) -> Result<(), StoreError> {
        match self {
            Self::Direct(_) => Ok(()),
            Self::Transaction(transaction) => {
                transaction.commit().await?;
                Ok(())
            }
        }
    }
}

/// Runs `future` with `workspace_id` as the active RLS workspace context.
pub async fn with_workspace_context<F: Future>(
    workspace_id: impl Into<String>,
    future: F,
) -> F::Output {
    WORKSPACE_ID.scope(workspace_id.into(), future).await
}

/// Returns the active workspace context, if any.
#[must_use]
pub fn current_workspace_context() -> Option<String> {
    WORKSPACE_ID
        .try_with(Clone::clone)
        .ok()
        .filter(|workspace_id| !workspace_id.is_empty())
}

/// Applies `workspace_id` transaction-locally (`is_local = true`) on `connection`.
pub(crate) async fn apply_transaction_workspace_context(
    connection: &mut PgConnection,
    workspace_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT set_config('app.workspace_id', $1, true)")
        .bind(workspace_id)
        .execute(connection)
        .await?;
    Ok(())
}

/// Installs connection hooks that apply the active task-local workspace
/// context to every pooled PostgreSQL connection.
///
/// `before_acquire` always runs the workspace-context statement, so it also
/// proves a reused connection is alive; sqlx's separate ping roundtrip is
/// disabled because a failed `before_acquire` query closes the connection and
/// the pool opens a replacement on the same acquire.
pub(crate) fn install_pool_hooks(options: PgPoolOptions) -> PgPoolOptions {
    options
        .test_before_acquire(false)
        .after_connect(|connection, _metadata| {
            Box::pin(async move {
                apply_workspace_context(connection).await?;
                Ok(())
            })
        })
        .before_acquire(|connection, _metadata| {
            Box::pin(async move {
                apply_workspace_context(connection).await?;
                Ok(true)
            })
        })
}

/// Ensures the connection's session `app.workspace_id` matches the active
/// task-local workspace context (or an empty string when there is none).
///
/// PostgreSQL's `current_setting` is the source of truth: `set_config` is only
/// invoked when the stored value differs. Tracking the last workspace on the
/// client per connection is rejected by ADR 0034 because a cancelled query or
/// protocol reset could drift from backend session state and leak tenant rows;
/// checking the backend value keeps the shortcut safe while still saving the
/// GUC write when consecutive checkouts reuse the same workspace.
async fn apply_workspace_context(connection: &mut PgConnection) -> Result<(), sqlx::Error> {
    let workspace_id = current_workspace_context().unwrap_or_default();
    sqlx::query(
        "SELECT set_config('app.workspace_id', $1, false) \
         WHERE current_setting('app.workspace_id', true) IS DISTINCT FROM $1",
    )
    .bind(workspace_id)
    .execute(connection)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn workspace_context_is_task_local_and_scoped() {
        assert_eq!(current_workspace_context(), None);
        let value = with_workspace_context("ws_test", async {
            assert_eq!(current_workspace_context().as_deref(), Some("ws_test"));
            with_workspace_context("ws_nested", async {
                assert_eq!(current_workspace_context().as_deref(), Some("ws_nested"));
            })
            .await;
            assert_eq!(current_workspace_context().as_deref(), Some("ws_test"));
        })
        .await;
        assert_eq!(value, ());
        assert_eq!(current_workspace_context(), None);
    }
}
