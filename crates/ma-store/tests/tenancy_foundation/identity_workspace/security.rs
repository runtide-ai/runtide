// SPDX-License-Identifier: Apache-2.0

use ma_store::Store;
use ma_store::identity_global::derive_user_id;

use crate::support::db::{
    apply_migration, apply_migrations_through, create_temp_database, database_url,
    drop_temp_database, unique,
};
use crate::support::rls;

use super::{FIXTURE_ISSUER, FIXTURE_SUBJECT};

async fn dml_grant_count(store: &Store, table: &str, role_oid: i64) -> Result<i64, String> {
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_class c \
         CROSS JOIN LATERAL aclexplode(COALESCE(c.relacl, acldefault('r', c.relowner))) a \
         WHERE c.oid = $1::regclass AND a.grantee = $2 \
           AND a.privilege_type IN ('SELECT', 'INSERT', 'UPDATE', 'DELETE')",
    )
    .bind(table)
    .bind(role_oid)
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())
}

async fn distinct_dml_grant_count(
    store: &Store,
    table: &str,
    role_oid: i64,
) -> Result<i64, String> {
    sqlx::query_scalar(
        "SELECT count(DISTINCT a.privilege_type) FROM pg_class c \
         CROSS JOIN LATERAL aclexplode(COALESCE(c.relacl, acldefault('r', c.relowner))) a \
         WHERE c.oid = $1::regclass AND a.grantee = $2 \
           AND a.privilege_type IN ('SELECT', 'INSERT', 'UPDATE', 'DELETE')",
    )
    .bind(table)
    .bind(role_oid)
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())
}

async fn role_executes(store: &Store, signature: &str, role_oid: i64) -> Result<bool, String> {
    sqlx::query_scalar(
        "SELECT EXISTS ( \
             SELECT 1 FROM pg_proc p \
             CROSS JOIN LATERAL aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner))) a \
             WHERE p.oid = to_regprocedure($1) AND a.grantee = $2 \
               AND a.privilege_type = 'EXECUTE')",
    )
    .bind(signature)
    .bind(role_oid)
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())
}

#[tokio::test]
async fn application_and_background_roles_have_no_global_identity_table_dml() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let mut created_roles: Vec<&str> = Vec::new();
    for role in ["runtide_app", "runtide_bg"] {
        let existed: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)")
                .bind(role)
                .fetch_one(admin.pool())
                .await
                .expect("role lookup");
        if !existed {
            sqlx::query(&format!(
                "CREATE ROLE {role} NOLOGIN NOSUPERUSER NOBYPASSRLS"
            ))
            .execute(admin.pool())
            .await
            .expect("create role");
            created_roles.push(role);
        }
    }
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_identity_app_role").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = Store::connect(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        // Simulate the documented deployment default privileges so the
        // migration must actively revoke global identity table DML from both
        // roles instead of relying on the tables being ungranted.
        sqlx::query(
            "ALTER DEFAULT PRIVILEGES IN SCHEMA public \
             GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO runtide_app, runtide_bg",
        )
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        store.migrate().await.map_err(|error| error.to_string())?;

        // Migration 0054 revokes DML on the global identity tables from both
        // the application and background roles.
        for role in ["runtide_app", "runtide_bg"] {
            let role_oid: i64 =
                sqlx::query_scalar("SELECT oid::bigint FROM pg_roles WHERE rolname = $1")
                    .bind(role)
                    .fetch_one(store.pool())
                    .await
                    .map_err(|error| error.to_string())?;
            for table in ["users", "user_identities"] {
                if dml_grant_count(&store, table, role_oid).await? != 0 {
                    return Err(format!("{role} must have no DML grants on {table}"));
                }
            }
        }

        // The application role keeps full DML on workspace-owned identity
        // tables. Migration 0054 does not revoke workspace-table DML from the
        // background role: its privileges there follow the normal schema grant
        // pattern, and only global identity table DML is removed.
        let app_oid: i64 =
            sqlx::query_scalar("SELECT oid::bigint FROM pg_roles WHERE rolname = 'runtide_app'")
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        for table in ["workspace_memberships", "workspace_invitations"] {
            let granted = distinct_dml_grant_count(&store, table, app_oid).await?;
            if granted != 4 {
                return Err(format!(
                    "runtide_app must have full DML on {table}, got {granted}"
                ));
            }
        }
        let legacy_jit: bool = sqlx::query_scalar(
            "SELECT to_regprocedure('runtide_oidc_principal(text,text,text,text,text)') IS NOT NULL",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if legacy_jit {
            return Err("migration 0056 must drop runtide_oidc_principal".to_owned());
        }
        for (signature, expected) in [
            ("runtide_authenticate_api_key(bytea)", true),
            ("runtide_identity_resolve(text,text,text)", true),
            ("runtide_workspace_member_list()", true),
            ("runtide_workspace_membership_list(text)", true),
            ("runtide_invitation_lookup(bytea)", true),
            ("runtide_user_profile_enrollment_lookup(bytea)", true),
            ("runtide_user_profile_enrollment_complete(bytea,text)", true),
            ("runtide_normalize_oidc_issuer(text)", false),
            ("runtide_derive_user_id(text,text)", false),
        ] {
            let granted = role_executes(&store, signature, app_oid).await?;
            if granted != expected {
                return Err(format!(
                    "runtide_app execute on {signature}: got {granted}, expected {expected}"
                ));
            }
        }
        let bg_oid: i64 =
            sqlx::query_scalar("SELECT oid::bigint FROM pg_roles WHERE rolname = 'runtide_bg'")
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        for signature in [
            "runtide_authenticate_api_key(bytea)",
            "runtide_workspace_membership_list(text)",
            "runtide_invitation_lookup(bytea)",
            "runtide_user_profile_enrollment_lookup(bytea)",
            "runtide_user_profile_enrollment_complete(bytea,text)",
        ] {
            if role_executes(&store, signature, bg_oid).await? {
                return Err(format!("runtide_bg must not execute {signature}"));
            }
        }
        for signature in [
            "runtide_authenticate_api_key(bytea)",
            "runtide_workspace_membership_list(text)",
            "runtide_invitation_lookup(bytea)",
            "runtide_user_profile_enrollment_lookup(bytea)",
            "runtide_user_profile_enrollment_complete(bytea,text)",
        ] {
            let function_props: (bool, bool, Vec<String>) = sqlx::query_as(
                "SELECT p.prosecdef, \
                        COALESCE(p.proconfig @> ARRAY['search_path=public, pg_temp'], false), \
                        COALESCE(p.proconfig, ARRAY[]::text[]) \
                 FROM pg_proc p WHERE p.oid = to_regprocedure($1)",
            )
            .bind(signature)
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            if !function_props.0 || !function_props.1 {
                return Err(format!(
                    "{signature} must be security definer with fixed search_path, got {:?}",
                    function_props
                ));
            }
            let public_execute: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pg_proc p \
                     CROSS JOIN LATERAL aclexplode( \
                         COALESCE(p.proacl, acldefault('f', p.proowner))) a \
                     WHERE p.oid = to_regprocedure($1) \
                       AND a.grantee = 0 AND a.privilege_type = 'EXECUTE')",
            )
            .bind(signature)
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            if public_execute {
                return Err(format!("{signature} must revoke PUBLIC execute"));
            }
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    for role in created_roles {
        let _ = sqlx::query(&format!("DROP ROLE {role}"))
            .execute(admin.pool())
            .await;
    }
    outcome.expect("runtide_app privilege boundary");
}

async fn force_rls_enabled(store: &Store, table: &str) -> Result<bool, String> {
    sqlx::query_scalar("SELECT relforcerowsecurity FROM pg_class WHERE oid = $1::regclass")
        .bind(table)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())
}

#[tokio::test]
async fn migration_0054_non_bypass_owner_succeeds_and_restores_force_rls() {
    let base_admin = Store::connect(&database_url())
        .await
        .expect("base admin connect");
    rls::require_role_capability(&base_admin).await;
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_0054_owner").await;
    let (role_name, role_password) = rls::role_identity("runtide_0054_owner");
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let admin_fresh = Store::connect(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        rls::create_role(
            &admin_fresh,
            &role_name,
            &role_password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        sqlx::query(&format!(
            "GRANT USAGE, CREATE ON SCHEMA public TO \"{role_name}\""
        ))
        .execute(admin_fresh.pool())
        .await
        .map_err(|error| format!("grant schema create: {error}"))?;
        admin_fresh.pool().close().await;

        let owner =
            rls::connect_role(&rls::role_url(&fresh_url, &role_name, &role_password)?).await?;
        apply_migrations_through(&owner, 53).await?;

        let workspace = unique("ws_0054_owner");
        let canonical_id =
            ma_store::identity::canonical_workspace_principal_id(owner.pool(), &workspace)
                .await
                .map_err(|error| error.to_string())?;
        sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
            .bind(&workspace)
            .execute(owner.pool())
            .await
            .map_err(|error| error.to_string())?;
        let human_id = unique("prin_0054_owner_human");
        {
            let mut tx = owner
                .begin_scoped_tx(&workspace)
                .await
                .map_err(|error| error.to_string())?;
            for (id, kind, display, provider, subject) in [
                (
                    &canonical_id,
                    "service_account",
                    "Workspace service principal",
                    None,
                    None,
                ),
                (
                    &human_id,
                    "user",
                    "Owner Backfill Alice",
                    Some("  https://issuer.example/ "),
                    Some(" alice "),
                ),
            ] {
                sqlx::query(
                    "INSERT INTO principals \
                     (id, organization_id, workspace_id, kind, display_name, \
                      identity_provider, external_subject) \
                     VALUES ($1, 'org_default', $2, $3, $4, $5, $6)",
                )
                .bind(id)
                .bind(&workspace)
                .bind(kind)
                .bind(display)
                .bind(provider)
                .bind(subject)
                .execute(&mut *tx)
                .await
                .map_err(|error| format!("seed principal {id}: {error}"))?;
            }
            sqlx::query(
                "INSERT INTO principal_roles (principal_id, workspace_id, role) \
                 VALUES ($1, $2, 'owner'), ($3, $2, 'developer')",
            )
            .bind(&canonical_id)
            .bind(&workspace)
            .bind(&human_id)
            .execute(&mut *tx)
            .await
            .map_err(|error| format!("seed roles: {error}"))?;
            tx.commit().await.map_err(|error| error.to_string())?;
        }

        apply_migration(&owner, 54).await?;

        for table in [
            "principals",
            "principal_roles",
            "workspace_memberships",
            "workspace_invitations",
        ] {
            if !force_rls_enabled(&owner, table).await? {
                return Err(format!("{table} must restore FORCE ROW LEVEL SECURITY"));
            }
        }
        {
            let mut tx = owner
                .begin_scoped_tx(&workspace)
                .await
                .map_err(|error| error.to_string())?;
            let normalized: (String, Option<String>, Option<String>) = sqlx::query_as(
                "SELECT kind, identity_provider, external_subject \
                 FROM principals WHERE id = $1",
            )
            .bind(&human_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(|error| error.to_string())?;
            tx.commit().await.map_err(|error| error.to_string())?;
            if normalized
                != (
                    "user".to_owned(),
                    Some(FIXTURE_ISSUER.to_owned()),
                    Some(FIXTURE_SUBJECT.to_owned()),
                )
            {
                return Err(format!(
                    "non-bypass owner backfill did not normalize identity: {normalized:?}"
                ));
            }
        }

        // Security-definer projections and resolver work under restored FORCE
        // RLS when called with the documented GUC/global-table inputs.
        let members = owner
            .list_workspace_members(&workspace)
            .await
            .map_err(|error| error.to_string())?;
        if members.len() != 1
            || members[0].principal_id != human_id
            || members[0].roles != vec!["developer".to_owned()]
        {
            return Err(format!(
                "security-definer member projection under FORCE RLS wrong: {members:?}"
            ));
        }
        let resolved = owner
            .resolve_oidc_identity(FIXTURE_ISSUER, "bob", "Bob")
            .await
            .map_err(|error| error.to_string())?;
        if resolved.user_id != derive_user_id(FIXTURE_ISSUER, "bob") {
            return Err(format!("unexpected resolved identity: {resolved:?}"));
        }
        owner.pool().close().await;
        owner.lock_pool().close().await;
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    rls::drop_role(&base_admin, &role_name).await;
    outcome.expect("non-bypass owner migration 0054");
}

#[tokio::test]
async fn migration_0055_non_bypass_role_fails_guard_and_rolls_back() {
    let base_admin = Store::connect(&database_url())
        .await
        .expect("base admin connect");
    rls::require_role_capability(&base_admin).await;
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_0055_guard").await;
    let (role_name, role_password) = rls::role_identity("runtide_0055_guard");
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let admin_fresh = Store::connect(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        apply_migrations_through(&admin_fresh, 54).await?;
        rls::create_role(
            &admin_fresh,
            &role_name,
            &role_password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        admin_fresh.pool().close().await;
        let guard_store =
            rls::connect_role(&rls::role_url(&fresh_url, &role_name, &role_password)?).await?;
        let failure = apply_migration(&guard_store, 55).await;
        guard_store.pool().close().await;
        guard_store.lock_pool().close().await;
        if !failure.as_ref().is_err_and(|message| {
            message.contains("migration 0055 requires a superuser or BYPASSRLS migration role")
        }) {
            return Err(format!(
                "non-bypass migration role must hit the 0055 guard, got {failure:?}"
            ));
        }
        let verify = Store::connect(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        let function_exists: bool = sqlx::query_scalar(
            "SELECT to_regprocedure('runtide_invitation_lookup(bytea)') IS NOT NULL",
        )
        .fetch_one(verify.pool())
        .await
        .map_err(|error| error.to_string())?;
        if function_exists {
            return Err("failed 0055 guard must roll back new functions".to_owned());
        }
        Ok::<(), String>(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    rls::drop_role(&base_admin, &role_name).await;
    outcome.expect("non-bypass migration 0055 role guard");
}

#[tokio::test]
async fn migration_0054_non_owner_role_fails_guard_and_rolls_back() {
    let base_admin = Store::connect(&database_url())
        .await
        .expect("base admin connect");
    rls::require_role_capability(&base_admin).await;
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_0054_guard").await;
    let (role_name, role_password) = rls::role_identity("runtide_0054_guard");
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let admin_fresh = Store::connect(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        apply_migrations_through(&admin_fresh, 53).await?;
        rls::create_role(
            &admin_fresh,
            &role_name,
            &role_password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        admin_fresh.pool().close().await;

        let guard_store =
            rls::connect_role(&rls::role_url(&fresh_url, &role_name, &role_password)?).await?;
        let failure = apply_migration(&guard_store, 54).await;
        if !failure.as_ref().is_err_and(|message| {
            message.contains("cannot read principals under FORCE ROW LEVEL SECURITY")
        }) {
            return Err(format!(
                "non-owner migration role must hit the 0054 role guard, got {failure:?}"
            ));
        }
        guard_store.pool().close().await;
        guard_store.lock_pool().close().await;

        let verify = Store::connect(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        let users_exist: bool = sqlx::query_scalar("SELECT to_regclass('users') IS NOT NULL")
            .fetch_one(verify.pool())
            .await
            .map_err(|error| error.to_string())?;
        if users_exist {
            return Err("failed 0054 role guard must roll back new tables".to_owned());
        }
        let archived_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM information_schema.columns \
                 WHERE table_schema = current_schema() \
                   AND table_name = 'workspaces' AND column_name = 'archived_at')",
        )
        .fetch_one(verify.pool())
        .await
        .map_err(|error| error.to_string())?;
        if archived_exists {
            return Err("failed 0054 role guard must roll back workspaces.archived_at".to_owned());
        }
        verify.pool().close().await;
        verify.lock_pool().close().await;
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    rls::drop_role(&base_admin, &role_name).await;
    outcome.expect("non-owner migration role guard");
}

#[tokio::test]
async fn migration_0056_non_owner_role_fails_guard_and_rolls_back() {
    let base_admin = Store::connect(&database_url())
        .await
        .expect("base admin connect");
    rls::require_role_capability(&base_admin).await;
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_0056_guard").await;
    let (role_name, role_password) = rls::role_identity("runtide_0056_guard");
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let admin_fresh = Store::connect(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        apply_migrations_through(&admin_fresh, 55).await?;
        rls::create_role(
            &admin_fresh,
            &role_name,
            &role_password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        admin_fresh.pool().close().await;
        let guard_store =
            rls::connect_role(&rls::role_url(&fresh_url, &role_name, &role_password)?).await?;
        let failure = apply_migration(&guard_store, 56).await;
        guard_store.pool().close().await;
        guard_store.lock_pool().close().await;
        if !failure.as_ref().is_err_and(|message| {
            message.contains("migration 0056 role") && message.contains("forced-RLS identity tables")
        }) {
            return Err(format!(
                "non-owner migration role must hit the 0056 guard, got {failure:?}"
            ));
        }
        let verify = Store::connect(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        let legacy_exists: bool = sqlx::query_scalar(
            "SELECT to_regprocedure('runtide_oidc_principal(text,text,text,text,text)') IS NOT NULL",
        )
        .fetch_one(verify.pool())
        .await
        .map_err(|error| error.to_string())?;
        if !legacy_exists {
            return Err("failed 0056 guard must roll back the JIT drop".to_owned());
        }
        Ok::<(), String>(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    rls::drop_role(&base_admin, &role_name).await;
    outcome.expect("non-owner migration 0056 role guard");
}
