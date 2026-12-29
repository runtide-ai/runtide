// SPDX-License-Identifier: Apache-2.0

//! Workspace-scoped OIDC identity mapping migration and lookup checks against
//! Postgres. `MA_DATABASE_URL` is required; CI sets it.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use ma_store::Store;

#[path = "../../../tests/support/mod.rs"]
mod support;

use support::db::{
    apply_migration, apply_migrations_through, create_temp_database, database_url,
    drop_temp_database, unique,
};

#[tokio::test]
async fn migration_0021_preserves_existing_mappings_and_scopes_lookup_by_workspace() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_oidc_scope").await;
    let outcome = support::db::guard::<(), String, _>(async {
        let store = Store::connect(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        apply_migrations_through(&store, 20).await?;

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

        apply_migration(&store, 21).await?;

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

        let second_workspace_principal = unique("prin_oidc_b");
        sqlx::query(
            "INSERT INTO principals \
             (id, organization_id, workspace_id, kind, display_name, \
              identity_provider, external_subject) \
             VALUES ($1, 'org_default', $2, 'user', 'Workspace B User', $3, $4)",
        )
        .bind(&second_workspace_principal)
        .bind(&workspace_b)
        .bind(issuer)
        .bind(&subject)
        .execute(store.pool())
        .await
        .map_err(|error| format!("workspace B must allow the same identity: {error}"))?;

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
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("OIDC identity scope migration");
}
