// SPDX-License-Identifier: Apache-2.0

//! Shared non-privileged application-role scaffolding for RLS behavior tests.
//!
//! RLS isolation is only observable under a role that cannot bypass row-level
//! security. These helpers assert the `MA_DATABASE_URL` server role can
//! provide such roles (failing explicitly instead of silently skipping),
//! create uniquely named LOGIN roles with the privileges the deployed
//! application uses, and connect `Store` instances as those roles.

use ma_store::Store;

/// Fails the test unless the server role can create LOGIN roles and exercise
/// RLS (SUPERUSER, or CREATEROLE together with BYPASSRLS for granting the
/// BYPASSRLS attribute to background roles).
pub async fn require_role_capability(admin: &Store) {
    let (super_user, create_role, bypass_rls): (bool, bool, bool) = sqlx::query_as(
        "SELECT rolsuper, rolcreaterole, rolbypassrls FROM pg_roles WHERE rolname = current_user",
    )
    .fetch_one(admin.pool())
    .await
    .expect("read server role capability");
    assert!(
        super_user || (create_role && bypass_rls),
        "RLS behavior tests need an MA_DATABASE_URL server role that is SUPERUSER or \
         CREATEROLE + BYPASSRLS (see .env.example / make db-up); observed \
         super={super_user} createrole={create_role} bypassrls={bypass_rls}"
    );
}

/// Fails the test unless the server role can create the temporary databases
/// these tests bootstrap schemas into.
pub async fn require_createdb(admin: &Store) {
    let can_create: bool = sqlx::query_scalar(
        "SELECT rolsuper OR rolcreatedb FROM pg_roles WHERE rolname = current_user",
    )
    .fetch_one(admin.pool())
    .await
    .expect("read server role CREATEDB capability");
    assert!(
        can_create,
        "temporary-database tests need an MA_DATABASE_URL server role with CREATEDB \
         (see .env.example / make db-up)"
    );
}

/// Generates a unique `(role, password)` pair for use with [`create_role`].
/// Tests generate the identity outside their async block so cleanup can drop
/// the role unconditionally even when the scenario fails.
pub fn role_identity(prefix: &str) -> (String, String) {
    (
        format!("{prefix}_{}", uuid::Uuid::now_v7().simple()),
        format!("pw_{}", uuid::Uuid::now_v7().simple()),
    )
}

/// Creates the LOGIN role `role` with `attributes` (for example `NOSUPERUSER
/// NOCREATEDB NOCREATEROLE NOBYPASSRLS` for the application role or `...
/// BYPASSRLS` for background workers) and grants it the table, sequence, and
/// function privileges the deployed roles receive.
pub async fn create_role(
    admin: &Store,
    role: &str,
    password: &str,
    attributes: &str,
) -> Result<(), String> {
    sqlx::query(&format!(
        "CREATE ROLE \"{role}\" LOGIN PASSWORD '{password}' {attributes}"
    ))
    .execute(admin.pool())
    .await
    .map_err(|error| format!("create role {role}: {error}"))?;
    for statement in [
        format!("GRANT USAGE ON SCHEMA public TO \"{role}\""),
        format!(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO \"{role}\""
        ),
        format!("GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO \"{role}\""),
        format!("GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO \"{role}\""),
    ] {
        sqlx::query(&statement)
            .execute(admin.pool())
            .await
            .map_err(|error| format!("grant privileges to {role}: {error}"))?;
    }
    Ok(())
}

/// Rewrites `database_url` so connecting to it logs in as `role`.
pub fn role_url(database_url: &str, role: &str, password: &str) -> Result<String, String> {
    let mut parsed = url::Url::parse(database_url).map_err(|error| error.to_string())?;
    parsed
        .set_username(role)
        .map_err(|_| "set role username".to_owned())?;
    parsed
        .set_password(Some(password))
        .map_err(|_| "set role password".to_owned())?;
    Ok(parsed.to_string())
}

/// Connects a `Store` through the role URL produced by [`role_url`].
pub async fn connect_role(url: &str) -> Result<Store, String> {
    Store::connect(url)
        .await
        .map_err(|error| format!("connect application role: {error}"))
}

/// Drops a role created by [`create_role`]. Failures are ignored so cleanup
/// never masks the test outcome.
pub async fn drop_role(admin: &Store, role: &str) {
    let _ = sqlx::query(&format!("DROP ROLE IF EXISTS \"{role}\""))
        .execute(admin.pool())
        .await;
}

/// Whether `error` is an RLS write rejection (`insufficient_privilege`).
pub fn is_rls_violation(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(database_error)
            if database_error.code().as_deref() == Some("42501")
    )
}
