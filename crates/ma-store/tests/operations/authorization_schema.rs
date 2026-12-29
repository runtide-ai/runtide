// SPDX-License-Identifier: Apache-2.0

use ma_store::Store;

use super::connect_migrated;
use super::support::db::{
    apply_migration, apply_migrations_through, create_temp_database, database_url,
    drop_temp_database, unique,
};

const PRIVACY_TABLES: [&str; 5] = [
    "sessions",
    "files",
    "memory_stores",
    "dreams",
    "deployments",
];
const CONFIG_TABLES: [&str; 6] = [
    "agents",
    "environments",
    "skills",
    "vaults",
    "tunnels",
    "user_profiles",
];

async fn ensure_runtime_roles(admin: &Store) {
    for role in ["runtide_app", "runtide_bg"] {
        sqlx::query(&format!(
            "DO $$ BEGIN \
               IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN \
                 BEGIN CREATE ROLE {role} NOLOGIN NOSUPERUSER NOBYPASSRLS; \
                 EXCEPTION WHEN duplicate_object THEN NULL; END; \
               END IF; \
             END $$"
        ))
        .execute(admin.pool())
        .await
        .expect("ensure runtime role");
    }
}

fn pg_code(error: &sqlx::Error) -> Option<String> {
    match error {
        sqlx::Error::Database(database_error) => database_error.code().map(|code| code.to_string()),
        _ => None,
    }
}

async fn expected_constraint_error(
    store: &Store,
    label: &str,
    statement: &str,
    bind: &str,
) -> Result<String, String> {
    let result = sqlx::query(statement)
        .bind(bind)
        .execute(store.pool())
        .await;
    match result {
        Ok(_) => Err(format!("{label} unexpectedly succeeded")),
        Err(error) => Ok(pg_code(&error).unwrap_or_else(|| format!("non-db error: {error}"))),
    }
}

#[tokio::test]
async fn fresh_authorization_schema_has_columns_indexes_rls_and_role_grants() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    ensure_runtime_roles(&base_admin).await;
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_schema").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;

        for table in PRIVACY_TABLES {
            for column in [
                "owner_subject_type",
                "owner_subject_id",
                "created_by_principal_id",
            ] {
                let nullable: Option<String> = sqlx::query_scalar(
                    "SELECT is_nullable FROM information_schema.columns \
                     WHERE table_schema = current_schema() AND table_name = $1 AND column_name = $2",
                )
                .bind(table)
                .bind(column)
                .fetch_optional(store.pool())
                .await
                .map_err(|error| error.to_string())?;
                if nullable.as_deref() != Some("YES") {
                    return Err(format!("{table}.{column} must exist and be nullable: {nullable:?}"));
                }
            }
            let index: Option<String> = sqlx::query_scalar(
                "SELECT indexdef FROM pg_indexes \
                 WHERE schemaname = current_schema() AND indexname = $1",
            )
            .bind(format!("{table}_owner_list_idx"))
            .fetch_optional(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            let index = index.ok_or_else(|| format!("missing {table}_owner_list_idx"))?;
            if !index.contains("owner_subject_type")
                || !index.contains("created_at DESC")
                || !index.contains("id DESC")
                || !index.contains("WHERE")
            {
                return Err(format!("{table}_owner_list_idx shape: {index}"));
            }
        }
        for table in CONFIG_TABLES {
            let column: Option<String> = sqlx::query_scalar(
                "SELECT is_nullable FROM information_schema.columns \
                 WHERE table_schema = current_schema() AND table_name = $1 \
                   AND column_name = 'created_by_principal_id'",
            )
            .bind(table)
            .fetch_optional(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            if column.as_deref() != Some("YES") {
                return Err(format!("{table}.created_by_principal_id missing or not nullable"));
            }
            let owner_column: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM information_schema.columns \
                 WHERE table_schema = current_schema() AND table_name = $1 \
                   AND column_name = 'owner_subject_id')",
            )
            .bind(table)
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            if owner_column {
                return Err(format!("{table} must not gain owner columns"));
            }
        }
        for column in [
            "principal_id",
            "user_id",
            "subject_type",
            "subject_id",
            "execution_identity",
            "reason",
            "isolation_action",
        ] {
            let nullable: Option<String> = sqlx::query_scalar(
                "SELECT is_nullable FROM information_schema.columns \
                 WHERE table_schema = current_schema() AND table_name = 'audit_log' \
                   AND column_name = $1",
            )
            .bind(column)
            .fetch_optional(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            if nullable.as_deref() != Some("YES") {
                return Err(format!("audit_log.{column} missing or not nullable"));
            }
        }

        let grants_rls: (bool, bool) = sqlx::query_as(
            "SELECT relrowsecurity, relforcerowsecurity FROM pg_class \
             WHERE oid = 'resource_grants'::regclass",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if grants_rls != (true, true) {
            return Err(format!("resource_grants must force RLS: {grants_rls:?}"));
        }
        let grant_policy: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_policies \
             WHERE schemaname = current_schema() AND tablename = 'resource_grants' \
               AND policyname = 'resource_grants_workspace_isolation'",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if grant_policy != 1 {
            return Err("resource_grants workspace policy missing".to_owned());
        }

        let marker_rls: (bool, bool) = sqlx::query_as(
            "SELECT relrowsecurity, relforcerowsecurity FROM pg_class \
             WHERE oid = 'deployment_isolation_profile'::regclass",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let marker_policies: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_policies \
             WHERE schemaname = current_schema() AND tablename = 'deployment_isolation_profile'",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if marker_rls != (false, false) || marker_policies != 0 {
            return Err(format!(
                "marker table must not have RLS/policies: {marker_rls:?} {marker_policies}"
            ));
        }

        for table in ["resource_grants", "deployment_isolation_profile"] {
            let public_grants: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_class c \
                 CROSS JOIN LATERAL aclexplode(COALESCE(c.relacl, acldefault('r', c.relowner))) a \
                 WHERE c.oid = $1::regclass AND a.grantee = 0",
            )
            .bind(table)
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            if public_grants != 0 {
                return Err(format!("{table} must not grant privileges to PUBLIC"));
            }
            for role in ["runtide_app", "runtide_bg"] {
                let is_owner: bool = sqlx::query_scalar(
                    "SELECT c.relowner = r.oid FROM pg_class c, pg_roles r \
                     WHERE c.oid = $1::regclass AND r.rolname = $2",
                )
                .bind(table)
                .bind(role)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
                if is_owner {
                    return Err(format!("{role} must not own {table}"));
                }
            }
        }
        for (table, expected) in [
            (
                "resource_grants",
                [("SELECT", true), ("INSERT", true), ("UPDATE", true), ("DELETE", true), ("TRUNCATE", false)],
            ),
            (
                "deployment_isolation_profile",
                [("SELECT", true), ("INSERT", true), ("UPDATE", true), ("DELETE", false), ("TRUNCATE", false)],
            ),
        ] {
            for role in ["runtide_app", "runtide_bg"] {
                for (privilege, allowed) in expected {
                    let has: bool = sqlx::query_scalar(
                        "SELECT has_table_privilege($1, $2, $3)",
                    )
                    .bind(role)
                    .bind(table)
                    .bind(privilege)
                    .fetch_one(store.pool())
                    .await
                    .map_err(|error| error.to_string())?;
                    if has != allowed {
                        return Err(format!(
                            "{role} privilege {privilege} on {table}: expected {allowed}, got {has}"
                        ));
                    }
                }
            }
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("fresh authorization schema checks");
}

#[tokio::test]
async fn migration_0061_expands_data_bearing_schema_without_backfill() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_legacy").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = Store::connect(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        apply_migrations_through(&store, 60).await?;
        let workspace = unique("ws_authz_legacy");
        sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
            .bind(&workspace)
            .execute(store.pool())
            .await
            .map_err(|error| format!("workspace: {error}"))?;
        let file_id = unique("file_legacy");
        let store_id = unique("memstore_legacy");
        let dream_id = unique("drm_legacy");
        let deployment_id = unique("depl_legacy");
        let session_id = unique("sesn_legacy");
        sqlx::query(
            "INSERT INTO files (id, workspace_id, filename, mime_type, size_bytes, sha256, blob_key) \
             VALUES ($1, $2, 'legacy.txt', 'text/plain', 1, $3, 'legacy/blob')",
        )
        .bind(&file_id)
        .bind(&workspace)
        .bind("a".repeat(64))
        .execute(store.pool())
        .await
        .map_err(|error| format!("legacy file: {error}"))?;
        sqlx::query("INSERT INTO memory_stores (id, workspace_id, name) VALUES ($1, $2, 'legacy')")
            .bind(&store_id)
            .bind(&workspace)
            .execute(store.pool())
            .await
            .map_err(|error| format!("legacy memory store: {error}"))?;
        sqlx::query(
            "INSERT INTO dreams (id, workspace_id, inputs, model) \
             VALUES ($1, $2, '[]'::jsonb, '{}'::jsonb)",
        )
        .bind(&dream_id)
        .bind(&workspace)
        .execute(store.pool())
        .await
        .map_err(|error| format!("legacy dream: {error}"))?;
        sqlx::query(
            "INSERT INTO deployments \
             (id, workspace_id, name, agent_id, agent_version, environment_id, initial_events) \
             VALUES ($1, $2, 'legacy', 'agent_x', 1, 'env_x', '[]'::jsonb)",
        )
        .bind(&deployment_id)
        .bind(&workspace)
        .execute(store.pool())
        .await
        .map_err(|error| format!("legacy deployment: {error}"))?;
        sqlx::query(
            "INSERT INTO agents (id, workspace_id, name, latest_version) \
             VALUES ('agent_x', $1, 'legacy agent', 1)",
        )
        .bind(&workspace)
        .execute(store.pool())
        .await
        .map_err(|error| format!("legacy agent: {error}"))?;
        sqlx::query(
            "INSERT INTO environments (id, workspace_id, name, config) \
             VALUES ('env_x', $1, 'legacy env', '{\"type\":\"self_hosted\"}'::jsonb)",
        )
        .bind(&workspace)
        .execute(store.pool())
        .await
        .map_err(|error| format!("legacy environment: {error}"))?;
        sqlx::query(
            "INSERT INTO sessions \
             (id, workspace_id, environment_id, agent_id, agent_version, agent_snapshot) \
             VALUES ($1, $2, 'env_x', 'agent_x', 1, '{}'::jsonb)",
        )
        .bind(&session_id)
        .bind(&workspace)
        .execute(store.pool())
        .await
        .map_err(|error| format!("legacy session: {error}"))?;
        sqlx::query(
            "INSERT INTO audit_log (workspace_id, actor, action, outcome, details) \
             VALUES ($1, 'legacy', 'legacy.action', 'success', '{\"legacy\":true}'::jsonb)",
        )
        .bind(&workspace)
        .execute(store.pool())
        .await
        .map_err(|error| format!("legacy audit: {error}"))?;

        apply_migration(&store, 61).await?;

        for (table, id) in [
            ("files", &file_id),
            ("memory_stores", &store_id),
            ("dreams", &dream_id),
            ("deployments", &deployment_id),
            ("sessions", &session_id),
        ] {
            let row: (Option<String>, Option<String>, Option<String>) = sqlx::query_as(&format!(
                "SELECT owner_subject_type, owner_subject_id, created_by_principal_id \
                 FROM {table} WHERE workspace_id = $1 AND id = $2"
            ))
            .bind(&workspace)
            .bind(id)
            .fetch_one(store.pool())
            .await
            .map_err(|error| format!("read legacy {table}: {error}"))?;
            if row != (None, None, None) {
                return Err(format!("legacy {table} attribution must stay NULL: {row:?}"));
            }
        }
        let audit: (Option<String>, Option<String>, Option<String>) = sqlx::query_as(
            "SELECT principal_id, isolation_action, details->>'legacy' FROM audit_log \
             WHERE workspace_id = $1 AND actor = 'legacy'",
        )
        .bind(&workspace)
        .fetch_one(store.pool())
        .await
        .map_err(|error| format!("legacy audit read: {error}"))?;
        if audit != (None, None, Some("true".to_owned())) {
            return Err(format!("legacy audit row altered: {audit:?}"));
        }

        let pair_error = expected_constraint_error(
            &store,
            "privacy owner pair",
            "UPDATE files SET owner_subject_type = 'principal' WHERE id = $1",
            &file_id,
        )
        .await?;
        if pair_error != "23514" {
            return Err(format!("owner pair check code {pair_error}"));
        }
        let type_error = expected_constraint_error(
            &store,
            "privacy owner type",
            "UPDATE files SET owner_subject_type = 'user', owner_subject_id = 'prin_x' \
             WHERE id = $1",
            &file_id,
        )
        .await?;
        if type_error != "23514" {
            return Err(format!("owner type check code {type_error}"));
        }
        sqlx::query(
            "UPDATE files SET owner_subject_type = 'principal', owner_subject_id = 'prin_x', \
             created_by_principal_id = 'prin_x' WHERE id = $1",
        )
        .bind(&file_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("valid privacy attribution: {error}"))?;
        sqlx::query(
            "UPDATE agents SET created_by_principal_id = 'prin_x' WHERE workspace_id = $1",
        )
        .bind(&workspace)
        .execute(store.pool())
        .await
        .map_err(|error| format!("config attribution column: {error}"))?;

        sqlx::query(
            "INSERT INTO resource_grants \
             (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, role_ref, \
              created_by_principal_id) \
             VALUES ('grnt_1', $1, 'file', $2, 'principal', 'prin_x', 'builtin:viewer', 'prin_x')",
        )
        .bind(&workspace)
        .bind(&file_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("grant insert after upgrade: {error}"))?;
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("migration 0061 legacy data upgrade");
}

#[tokio::test]
async fn resource_grants_constraints_and_marker_checks_work() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_checks").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_authz_chk");
        sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
            .bind(&workspace)
            .execute(store.pool())
            .await
            .map_err(|error| format!("workspace: {error}"))?;
        let insert_grant = |id: &'static str, grantee_type: &'static str, role_ref: &'static str| {
            let pool = store.pool().clone();
            let workspace = workspace.clone();
            async move {
                let grantee_id = if grantee_type == "workspace_members" {
                    workspace.clone()
                } else {
                    "prin_grantee".to_owned()
                };
                sqlx::query(
                    "INSERT INTO resource_grants \
                     (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, \
                      role_ref, created_by_principal_id) \
                     VALUES ($1, $2, 'session', 'sesn_1', $3, $4, $5, 'prin_x')",
                )
                .bind(id)
                .bind(workspace)
                .bind(grantee_type)
                .bind(grantee_id)
                .bind(role_ref)
                .execute(&pool)
                .await
            }
        };
        insert_grant("grnt_a", "principal", "builtin:viewer")
            .await
            .map_err(|error| format!("first grant: {error}"))?;
        let duplicate = insert_grant("grnt_b", "principal", "builtin:editor").await;
        assert!(
            matches!(&duplicate, Err(error) if pg_code(error).as_deref() == Some("23505")),
            "active duplicate grant must be rejected: {duplicate:?}"
        );
        sqlx::query("UPDATE resource_grants SET revoked_at = now() WHERE id = 'grnt_a'")
            .execute(store.pool())
            .await
            .map_err(|error| format!("revoke: {error}"))?;
        insert_grant("grnt_b", "principal", "builtin:editor")
            .await
            .map_err(|error| format!("re-grant after revoke: {error}"))?;

        let null_grantee = sqlx::query(
            "INSERT INTO resource_grants \
             (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, role_ref, \
              created_by_principal_id) \
             VALUES ('grnt_c', $1, 'session', 'sesn_2', 'principal', NULL, 'builtin:viewer', 'prin_x')",
        )
        .bind(&workspace)
        .execute(store.pool())
        .await;
        assert!(
            matches!(null_grantee, Err(error) if pg_code(&error).as_deref() == Some("23502")),
            "grantee_id must be NOT NULL"
        );
        let forbidden_role = insert_grant("grnt_d", "workspace_members", "builtin:editor").await;
        assert!(
            matches!(&forbidden_role, Err(error) if pg_code(error).as_deref() == Some("23514")),
            "workspace_members grants allow only viewer/operator: {forbidden_role:?}"
        );
        insert_grant("grnt_e", "workspace_members", "builtin:operator")
            .await
            .map_err(|error| format!("workspace_members operator: {error}"))?;

        // First legacy-style grant with null grantee_id was a failing insert only.
        sqlx::query(
            "INSERT INTO deployment_isolation_profile (id, profile) \
             VALUES (1, 'workspace_shared')",
        )
        .execute(store.pool())
        .await
        .map_err(|error| format!("marker insert: {error}"))?;
        let second_row = sqlx::query(
            "INSERT INTO deployment_isolation_profile (id, profile) VALUES (2, 'owner_scoped')",
        )
        .execute(store.pool())
        .await;
        assert!(
            matches!(second_row, Err(error) if pg_code(&error).as_deref() == Some("23514")),
            "marker is a single-row table"
        );
        let invalid_profile = sqlx::query(
            "UPDATE deployment_isolation_profile SET profile = 'unknown' WHERE id = 1",
        )
        .execute(store.pool())
        .await;
        assert!(
            matches!(invalid_profile, Err(error) if pg_code(&error).as_deref() == Some("23514")),
            "marker rejects unknown profiles"
        );
        sqlx::query(
            "UPDATE deployment_isolation_profile \
             SET profile = 'owner_scoped', previous_profile = 'workspace_shared', relaxed_at = now() \
             WHERE id = 1",
        )
        .execute(store.pool())
        .await
        .map_err(|error| format!("marker update: {error}"))?;
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("resource_grants constraints and marker checks");
}
