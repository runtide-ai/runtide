// SPDX-License-Identifier: Apache-2.0

use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};
use super::support::rls;

#[tokio::test]
async fn resource_grants_enforce_workspace_rls_under_application_role() {
    let base_url = database_url();
    let base_admin = ma_store::Store::connect(&base_url)
        .await
        .expect("base admin connect");
    rls::require_role_capability(&base_admin).await;
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_rls").await;
    let (role, password) = rls::role_identity("runtide_authz_rls");
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let temp_admin = connect_migrated(&fresh_url).await?;
        rls::create_role(
            &temp_admin,
            &role,
            &password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        let ws_a = unique("ws_authz_rls_a");
        let ws_b = unique("ws_authz_rls_b");
        for workspace in [&ws_a, &ws_b] {
            sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
                .bind(workspace)
                .execute(temp_admin.pool())
                .await
                .map_err(|error| format!("seed workspace: {error}"))?;
        }
        temp_admin.pool().close().await;
        let app_store = rls::connect_role(&rls::role_url(&fresh_url, &role, &password)?).await?;

        app_store
            .with_workspace_context(&ws_a, async {
                sqlx::query(
                    "INSERT INTO resource_grants \
                     (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, \
                      role_ref, created_by_principal_id) \
                     VALUES ('grnt_a', $1, 'session', 'sesn_a', 'principal', 'prin_a', \
                             'builtin:viewer', 'prin_a')",
                )
                .bind(&ws_a)
                .execute(app_store.pool())
                .await
                .map_err(|error| format!("insert workspace A grant: {error}"))?;
                let visible: i64 = sqlx::query_scalar("SELECT count(*) FROM resource_grants")
                    .fetch_one(app_store.pool())
                    .await
                    .map_err(|error| format!("count workspace A grants: {error}"))?;
                if visible != 1 {
                    return Err(format!("workspace A saw {visible} grants"));
                }
                let cross = sqlx::query(
                    "INSERT INTO resource_grants \
                     (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, \
                      role_ref, created_by_principal_id) \
                     VALUES ('grnt_cross', $1, 'session', 'sesn_b', 'principal', 'prin_b', \
                             'builtin:viewer', 'prin_b')",
                )
                .bind(&ws_b)
                .execute(app_store.pool())
                .await;
                if !matches!(&cross, Err(error) if rls::is_rls_violation(error)) {
                    return Err(format!(
                        "cross-workspace grant insert must fail RLS: {cross:?}"
                    ));
                }
                Ok::<_, String>(())
            })
            .await?;

        app_store
            .with_workspace_context(&ws_b, async {
                let visible: i64 = sqlx::query_scalar("SELECT count(*) FROM resource_grants")
                    .fetch_one(app_store.pool())
                    .await
                    .map_err(|error| format!("count workspace B grants: {error}"))?;
                if visible != 0 {
                    return Err(format!("workspace B saw workspace A grants: {visible}"));
                }
                sqlx::query(
                    "INSERT INTO resource_grants \
                     (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, \
                      role_ref, created_by_principal_id) \
                     VALUES ('grnt_b', $1, 'session', 'sesn_b', 'principal', 'prin_b', \
                             'builtin:operator', 'prin_b')",
                )
                .bind(&ws_b)
                .execute(app_store.pool())
                .await
                .map_err(|error| format!("insert workspace B grant: {error}"))?;
                Ok::<_, String>(())
            })
            .await?;

        let no_context: i64 = sqlx::query_scalar("SELECT count(*) FROM resource_grants")
            .fetch_one(app_store.pool())
            .await
            .map_err(|error| format!("no-context count: {error}"))?;
        if no_context != 0 {
            return Err(format!("unset RLS context saw {no_context} grants"));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    rls::drop_role(&base_admin, &role).await;
    outcome.expect("resource_grants RLS isolation");
}
