// SPDX-License-Identifier: Apache-2.0

//! Workspace-scoped OIDC identity mapping migration and lookup checks against
//! Postgres. `MA_DATABASE_URL` is required; CI sets it.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use std::path::{Path, PathBuf};

use ma_store::Store;

#[path = "../../../tests/support/mod.rs"]
mod support;

use support::db::{create_temp_database, database_url, drop_temp_database, unique};

fn migrations_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../migrations")
}

fn migration_paths() -> Vec<(i64, PathBuf)> {
    let mut paths: Vec<(i64, PathBuf)> = std::fs::read_dir(migrations_dir())
        .expect("read migrations directory")
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| {
            let path = entry.path();
            let name = path.file_name()?.to_str()?.to_owned();
            if !name.ends_with(".sql") {
                return None;
            }
            let version: i64 = name.split('_').next()?.parse().ok()?;
            Some((version, path))
        })
        .collect();
    paths.sort_by_key(|(version, _)| *version);
    paths
}

#[tokio::test]
async fn migration_0021_preserves_existing_mappings_and_scopes_lookup_by_workspace() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_oidc_scope").await;
    let outcome: Result<(), String> = async {
        let store = Store::connect(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        let paths = migration_paths();
        let migration_0021 = paths
            .iter()
            .find(|(version, _)| *version == 21)
            .map(|(_, path)| path.clone())
            .ok_or_else(|| "missing migration 0021".to_owned())?;
        for (version, path) in &paths {
            if *version > 20 {
                continue;
            }
            let sql = std::fs::read_to_string(path).map_err(|error| error.to_string())?;
            sqlx::raw_sql(&sql)
                .execute(store.pool())
                .await
                .map_err(|error| format!("migration {}: {error}", path.display()))?;
        }

        let workspace_a = unique("ws_oidc_a");
        let workspace_b = unique("ws_oidc_b");
        for workspace in [&workspace_a, &workspace_b] {
            sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
                .bind(workspace)
                .execute(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        }
        let issuer = "https://issuer.example.test";
        let subject = unique("subject");
        let existing_principal = unique("prin_oidc");
        sqlx::query(
            "INSERT INTO principals \
             (id, organization_id, workspace_id, kind, display_name, \
              identity_provider, external_subject) \
             VALUES ($1, 'org_default', $2, 'user', 'Existing User', $3, $4)",
        )
        .bind(&existing_principal)
        .bind(&workspace_a)
        .bind(issuer)
        .bind(&subject)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        sqlx::query(
            "INSERT INTO principal_roles (principal_id, workspace_id, role) \
             VALUES ($1, $2, 'viewer')",
        )
        .bind(&existing_principal)
        .bind(&workspace_a)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;

        let sql = std::fs::read_to_string(&migration_0021).map_err(|error| error.to_string())?;
        sqlx::raw_sql(&sql)
            .execute(store.pool())
            .await
            .map_err(|error| format!("apply 0021: {error}"))?;

        let old_index: bool =
            sqlx::query_scalar("SELECT to_regclass('principals_idp_subject_uidx') IS NOT NULL")
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if old_index {
            return Err("global OIDC subject index must be dropped".to_owned());
        }
        let new_index: bool = sqlx::query_scalar(
            "SELECT to_regclass('principals_workspace_idp_subject_uidx') IS NOT NULL",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if !new_index {
            return Err("workspace-scoped OIDC subject index missing".to_owned());
        }

        let preserved: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM principals WHERE id = $1 AND workspace_id = $2",
        )
        .bind(&existing_principal)
        .bind(&workspace_a)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if preserved != 1 {
            return Err(format!(
                "existing OIDC mapping was not preserved: count={preserved}"
            ));
        }

        let resolved_a: (String, String) = sqlx::query_as(
            "SELECT principal_id, role FROM runtide_oidc_principal($1, $2, $3, $4, $5)",
        )
        .bind(unique("prin_new_a"))
        .bind(&workspace_a)
        .bind(issuer)
        .bind(&subject)
        .bind("A")
        .fetch_one(store.pool())
        .await
        .map_err(|error| format!("resolve workspace A: {error}"))?;
        if resolved_a.0 != existing_principal || resolved_a.1 != "viewer" {
            return Err(format!("workspace A resolved unexpectedly: {resolved_a:?}"));
        }

        let new_principal_b = unique("prin_new_b");
        let resolved_b: (String, String) = sqlx::query_as(
            "SELECT principal_id, role FROM runtide_oidc_principal($1, $2, $3, $4, $5)",
        )
        .bind(&new_principal_b)
        .bind(&workspace_b)
        .bind(issuer)
        .bind(&subject)
        .bind("B")
        .fetch_one(store.pool())
        .await
        .map_err(|error| format!("resolve workspace B: {error}"))?;
        if resolved_b.0 != new_principal_b || resolved_b.1 != "viewer" {
            return Err(format!(
                "workspace B must provision its own principal: {resolved_b:?}"
            ));
        }

        let duplicate = sqlx::query(
            "INSERT INTO principals \
             (id, organization_id, workspace_id, kind, display_name, \
              identity_provider, external_subject) \
             VALUES ($1, 'org_default', $2, 'user', 'Duplicate', $3, $4)",
        )
        .bind(unique("prin_dup"))
        .bind(&workspace_b)
        .bind(issuer)
        .bind(&subject)
        .execute(store.pool())
        .await;
        match duplicate {
            Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("23505") => {}
            other => {
                return Err(format!(
                    "same-workspace duplicate must violate unique index, got {other:?}"
                ));
            }
        }
        Ok(())
    }
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("OIDC identity scope migration");
}
