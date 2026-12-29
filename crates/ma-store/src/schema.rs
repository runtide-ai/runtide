// SPDX-License-Identifier: Apache-2.0

//! Embedded migration execution, schema readiness, and constraint validation.

use crate::{Store, StoreError, applied_migrations_match};

impl Store {
    /// Applies every pending migration from the workspace `migrations/` directory.
    pub async fn migrate(&self) -> Result<(), StoreError> {
        sqlx::migrate!("../../migrations")
            .run(&mut *self.acquire_primary_conn().await?)
            .await?;
        Ok(())
    }

    /// Validates every `NOT VALID` foreign key in the current schema.
    ///
    /// All statements run in one transaction: if a legacy row violates any
    /// constraint, every validation in this batch rolls back. Returns the
    /// `ALTER TABLE ... VALIDATE CONSTRAINT ...` statements that ran.
    pub async fn validate_constraints(&self) -> Result<Vec<String>, StoreError> {
        let mut tx = self.begin_primary_tx().await?;
        let statements: Vec<String> = sqlx::query_scalar(
            "SELECT format(
                 'ALTER TABLE %I.%I VALIDATE CONSTRAINT %I',
                 n.nspname, c.relname, con.conname
             )
             FROM pg_constraint con
             JOIN pg_class c ON c.oid = con.conrelid
             JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE con.contype = 'f'
               AND NOT con.convalidated
               AND n.nspname = current_schema()
             ORDER BY n.nspname, c.relname, con.conname",
        )
        .fetch_all(&mut *tx)
        .await?;
        for statement in &statements {
            sqlx::query(statement).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(statements)
    }

    /// Returns `true` when every embedded migration is applied successfully, in
    /// version order, with matching checksums.
    pub async fn schema_up_to_date(&self) -> Result<bool, StoreError> {
        let migrator = sqlx::migrate!("../../migrations");
        let expected: Vec<(i64, Vec<u8>)> = migrator
            .iter()
            .map(|migration| (migration.version, migration.checksum.to_vec()))
            .collect();
        let table_exists: bool =
            sqlx::query_scalar("SELECT to_regclass('_sqlx_migrations') IS NOT NULL")
                .fetch_one(&mut *self.acquire_primary_conn().await?)
                .await?;
        if !table_exists {
            return Ok(expected.is_empty());
        }
        let applied: Vec<(i64, Vec<u8>, bool)> = sqlx::query_as(
            "SELECT version, checksum, success FROM _sqlx_migrations ORDER BY version",
        )
        .fetch_all(&mut *self.acquire_primary_conn().await?)
        .await?;
        Ok(applied_migrations_match(&expected, &applied))
    }
}
