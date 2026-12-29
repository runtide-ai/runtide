// SPDX-License-Identifier: Apache-2.0

//! Migration 0011 workspace referential-integrity checks against Postgres.
//! `MA_DATABASE_URL` is required; CI sets it.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use ma_store::{Store, StoreError};
use sqlx::Postgres;
use sqlx::Transaction;

#[path = "../../../tests/support/mod.rs"]
mod support;

#[path = "workspace_fk/partition_dryrun.rs"]
mod partition_dryrun;

use support::db::{
    apply_migration, apply_migrations_through, database_url, unique, with_temp_database,
};

fn assert_fk_violation<T: std::fmt::Debug>(result: Result<T, sqlx::Error>) {
    match result {
        Err(sqlx::Error::Database(error)) => {
            assert_eq!(
                error.code().as_deref(),
                Some("23503"),
                "expected foreign key violation, got {error:?}"
            );
        }
        other => panic!("expected foreign key violation, got {other:?}"),
    }
}

async fn setup() -> Store {
    let store = Store::connect(&database_url()).await.expect("connect");
    store.migrate().await.expect("migrate");
    store
}

async fn seed_workspace(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    agent_id: &str,
    environment_id: &str,
    store_id: &str,
) {
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $2)")
        .bind(workspace_id)
        .bind(workspace_id)
        .execute(&mut **tx)
        .await
        .expect("insert workspace");
    sqlx::query(
        "INSERT INTO agents (id, workspace_id, name, latest_version) VALUES ($1, $2, $3, 1)",
    )
    .bind(agent_id)
    .bind(workspace_id)
    .bind(agent_id)
    .execute(&mut **tx)
    .await
    .expect("insert agent");
    sqlx::query(
        "INSERT INTO environments (id, workspace_id, name, config) \
         VALUES ($1, $2, $3, '{}'::jsonb)",
    )
    .bind(environment_id)
    .bind(workspace_id)
    .bind(environment_id)
    .execute(&mut **tx)
    .await
    .expect("insert environment");
    sqlx::query("INSERT INTO memory_stores (id, workspace_id, name) VALUES ($1, $2, $3)")
        .bind(store_id)
        .bind(workspace_id)
        .bind(store_id)
        .execute(&mut **tx)
        .await
        .expect("insert memory store");
}

async fn insert_session(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    environment_id: &str,
    agent_id: &str,
) -> Result<sqlx::postgres::PgQueryResult, sqlx::Error> {
    sqlx::query(
        "INSERT INTO sessions \
         (id, workspace_id, environment_id, agent_id, agent_version, agent_snapshot) \
         VALUES ($1, $2, $3, $4, 1, '{}'::jsonb)",
    )
    .bind(session_id)
    .bind(workspace_id)
    .bind(environment_id)
    .bind(agent_id)
    .execute(&mut **tx)
    .await
}

#[tokio::test]
async fn fresh_database_applies_all_migrations() {
    with_temp_database("runtide_fresh_migrations", |fresh_url| async move {
        let store = support::db::connect_migrated(&fresh_url).await?;
        let up_to_date = store.schema_up_to_date().await?;
        assert!(up_to_date, "fresh database schema must be up to date");
        Ok::<(), StoreError>(())
    })
    .await;
}

#[tokio::test]
async fn rejects_cross_workspace_memory_store_reference() {
    let store = setup().await;
    let mut tx = store.pool().begin().await.expect("begin");
    let ws_a = unique("ws_a");
    let ws_b = unique("ws_b");
    let (agent_a, env_a, memstore_a) = (unique("agt"), unique("env"), unique("mst"));
    seed_workspace(&mut tx, &ws_a, &agent_a, &env_a, &memstore_a).await;
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $2)")
        .bind(&ws_b)
        .bind(&ws_b)
        .execute(&mut *tx)
        .await
        .expect("insert workspace b");

    let result = sqlx::query(
        "INSERT INTO memories \
         (id, workspace_id, memory_store_id, path, content, content_sha256, \
          content_size_bytes, memory_version_id) \
         VALUES ($1, $2, $3, '/note.md', 'x', 'sha', 1, 'mv1')",
    )
    .bind(unique("mem"))
    .bind(&ws_b)
    .bind(&memstore_a)
    .execute(&mut *tx)
    .await;
    assert_fk_violation(result);
    tx.rollback().await.expect("rollback");
}

#[tokio::test]
async fn rejects_cross_workspace_session_references() {
    let store = setup().await;
    let mut tx = store.pool().begin().await.expect("begin");
    let ws_a = unique("ws_a");
    let ws_b = unique("ws_b");
    let (agent_a, env_a, memstore_a) = (unique("agt"), unique("env"), unique("mst"));
    seed_workspace(&mut tx, &ws_a, &agent_a, &env_a, &memstore_a).await;
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $2)")
        .bind(&ws_b)
        .bind(&ws_b)
        .execute(&mut *tx)
        .await
        .expect("insert workspace b");

    let result = insert_session(&mut tx, &ws_b, &unique("ses"), &env_a, &agent_a).await;
    assert_fk_violation(result);
    tx.rollback().await.expect("rollback");
}

#[tokio::test]
async fn rejects_cross_workspace_session_resource_reference() {
    let store = setup().await;
    let mut tx = store.pool().begin().await.expect("begin");
    let ws_a = unique("ws_a");
    let ws_b = unique("ws_b");
    let (agent_a, env_a, memstore_a) = (unique("agt"), unique("env"), unique("mst"));
    seed_workspace(&mut tx, &ws_a, &agent_a, &env_a, &memstore_a).await;
    let (agent_b, env_b, memstore_b) = (unique("agt"), unique("env"), unique("mst"));
    seed_workspace(&mut tx, &ws_b, &agent_b, &env_b, &memstore_b).await;
    let session_b = unique("ses");
    insert_session(&mut tx, &ws_b, &session_b, &env_b, &agent_b)
        .await
        .expect("insert session b");

    let result = sqlx::query(
        "INSERT INTO session_resources \
         (id, workspace_id, session_id, type, memory_store_id, mount_path) \
         VALUES ($1, $2, $3, 'memory_store', $4, '/mnt/memory')",
    )
    .bind(unique("rsc"))
    .bind(&ws_b)
    .bind(&session_b)
    .bind(&memstore_a)
    .execute(&mut *tx)
    .await;
    assert_fk_violation(result);
    tx.rollback().await.expect("rollback");
}

#[tokio::test]
async fn zero_heartbeat_ttl_is_rejected() {
    let store = setup().await;
    let mut tx = store.pool().begin().await.expect("begin");
    let ws_a = unique("ws_a");
    let (agent_a, env_a, memstore_a) = (unique("agt"), unique("env"), unique("mst"));
    seed_workspace(&mut tx, &ws_a, &agent_a, &env_a, &memstore_a).await;
    let session_a = unique("ses");
    insert_session(&mut tx, &ws_a, &session_a, &env_a, &agent_a)
        .await
        .expect("insert session a");

    let result = sqlx::query(
        "INSERT INTO environment_work \
         (id, workspace_id, environment_id, data_id, heartbeat_ttl_seconds) \
         VALUES ($1, $2, $3, $4, 0)",
    )
    .bind(unique("wrk"))
    .bind(&ws_a)
    .bind(&env_a)
    .bind(&session_a)
    .execute(&mut *tx)
    .await;
    match result {
        Err(sqlx::Error::Database(error)) => {
            assert_eq!(
                error.code().as_deref(),
                Some("23514"),
                "expected check violation, got {error:?}"
            );
        }
        other => panic!("expected check violation, got {other:?}"),
    }
    tx.rollback().await.expect("rollback");
}

#[tokio::test]
async fn rejects_cross_workspace_deployment_references() {
    let store = setup().await;
    let mut tx = store.pool().begin().await.expect("begin");
    let ws_a = unique("ws_a");
    let ws_b = unique("ws_b");
    let (agent_a, env_a, memstore_a) = (unique("agt"), unique("env"), unique("mst"));
    let (agent_b, env_b, memstore_b) = (unique("agt"), unique("env"), unique("mst"));
    seed_workspace(&mut tx, &ws_a, &agent_a, &env_a, &memstore_a).await;
    seed_workspace(&mut tx, &ws_b, &agent_b, &env_b, &memstore_b).await;

    let cross = sqlx::query(
        "INSERT INTO deployments \
         (id, workspace_id, name, agent_id, agent_version, environment_id, initial_events) \
         VALUES ($1, $2, 'cross', $3, 1, $4, '[]'::jsonb)",
    )
    .bind(unique("depl_cross"))
    .bind(&ws_b)
    .bind(&agent_a)
    .bind(&env_a)
    .execute(&mut *tx)
    .await;
    assert_fk_violation(cross);
    tx.rollback().await.expect("rollback");

    let mut tx = store.pool().begin().await.expect("begin");
    seed_workspace(&mut tx, &ws_a, &agent_a, &env_a, &memstore_a).await;
    let deployment_id = unique("depl");
    sqlx::query(
        "INSERT INTO deployments \
         (id, workspace_id, name, agent_id, agent_version, environment_id, initial_events) \
         VALUES ($1, $2, 'owned', $3, 1, $4, '[]'::jsonb)",
    )
    .bind(&deployment_id)
    .bind(&ws_a)
    .bind(&agent_a)
    .bind(&env_a)
    .execute(&mut *tx)
    .await
    .expect("insert workspace deployment");
    let delete_environment =
        sqlx::query("DELETE FROM environments WHERE workspace_id = $1 AND id = $2")
            .bind(&ws_a)
            .bind(&env_a)
            .execute(&mut *tx)
            .await;
    assert_fk_violation(delete_environment);
    tx.rollback().await.expect("rollback");
}

#[tokio::test]
async fn migration_0079_keeps_legacy_dangling_deployments_and_enforces_new_references() {
    with_temp_database("runtide_deployment_fk_legacy", |url| async move {
        let store = Store::connect(&url)
            .await
            .map_err(|error| error.to_string())?;
        apply_migrations_through(&store, 78).await?;
        let workspace_id = unique("ws_legacy");
        sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
            .bind(&workspace_id)
            .execute(store.pool())
            .await
            .map_err(|error| format!("workspace: {error}"))?;
        let legacy_id = unique("depl_legacy");
        sqlx::query(
            "INSERT INTO deployments \
             (id, workspace_id, name, agent_id, agent_version, environment_id, initial_events) \
             VALUES ($1, $2, 'legacy', 'missing_agent', 1, 'missing_environment', '[]'::jsonb)",
        )
        .bind(&legacy_id)
        .bind(&workspace_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("legacy deployment: {error}"))?;

        apply_migration(&store, 79).await?;

        let legacy_exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM deployments WHERE id = $1)")
                .bind(&legacy_id)
                .fetch_one(store.pool())
                .await
                .map_err(|error| format!("legacy deployment check: {error}"))?;
        if !legacy_exists {
            return Err("migration must preserve legacy dangling deployment rows".to_owned());
        }
        let dangling = sqlx::query(
            "INSERT INTO deployments \
             (id, workspace_id, name, agent_id, agent_version, environment_id, initial_events) \
             VALUES ($1, $2, 'dangling', 'missing_agent', 1, 'missing_environment', '[]'::jsonb)",
        )
        .bind(unique("depl_dangling"))
        .bind(&workspace_id)
        .execute(store.pool())
        .await;
        match dangling {
            Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("23503") => {}
            other => {
                return Err(format!(
                    "new dangling deployment must violate the foreign key, got {other:?}"
                ));
            }
        }
        Ok::<(), String>(())
    })
    .await;
}

#[tokio::test]
async fn validate_constraints_leaves_no_not_valid_foreign_keys() {
    let store = setup().await;
    store
        .validate_constraints()
        .await
        .expect("validate constraints");
    let remaining: Vec<String> = sqlx::query_scalar(
        "SELECT format('%I.%I.%I', n.nspname, c.relname, con.conname) \
         FROM pg_constraint con \
         JOIN pg_class c ON c.oid = con.conrelid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE con.contype = 'f' \
           AND NOT con.convalidated \
           AND n.nspname = current_schema() \
         ORDER BY 1",
    )
    .fetch_all(store.pool())
    .await
    .expect("query unvalidated foreign keys");
    assert!(
        remaining.is_empty(),
        "unvalidated foreign keys: {remaining:?}"
    );
    let second_pass = store
        .validate_constraints()
        .await
        .expect("revalidate constraints");
    assert!(second_pass.is_empty());
}

#[test]
fn typed_memory_store_errors_are_distinct() {
    let path_conflict = StoreError::MemoryPathConflict;
    let precondition = StoreError::MemoryPreconditionFailed;
    assert_eq!(path_conflict.to_string(), "memory path conflict");
    assert_eq!(precondition.to_string(), "memory precondition failed");
    assert_ne!(path_conflict.to_string(), precondition.to_string());
}

fn sorted(mut values: Vec<String>) -> Vec<String> {
    values.sort();
    values
}

#[tokio::test]
async fn migration_0024_indexes_and_fk_cleanup_are_applied() {
    let store = setup().await;

    let new_indexes: Vec<String> = [
        "event_outbox_processed_idx",
        "event_outbox_workspace_session_idx",
        "sessions_workspace_environment_idx",
        "sessions_workspace_active_idx",
        "sessions_retention_sweep_idx",
        "audit_log_workspace_id_idx",
        "deletion_tombstones_workspace_pending_idx",
        "deployment_runs_workspace_expired_idx",
        "credentials_workspace_vault_id_idx",
        "skill_versions_workspace_skill_id_idx",
        "memory_versions_workspace_store_id_idx",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let existing: Vec<String> = sqlx::query_scalar(
        "SELECT c.relname FROM pg_class c \
         JOIN pg_index i ON i.indexrelid = c.oid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = current_schema() \
           AND c.relkind = 'i' AND c.relname = ANY($1) \
         ORDER BY 1",
    )
    .bind(&new_indexes)
    .fetch_all(store.pool())
    .await
    .expect("query new indexes");
    assert_eq!(
        existing,
        sorted(new_indexes.clone()),
        "track D replacement indexes missing"
    );
    let invalid: Vec<String> = sqlx::query_scalar(
        "SELECT c.relname FROM pg_class c \
         JOIN pg_index i ON i.indexrelid = c.oid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = current_schema() \
           AND c.relname = ANY($1) AND NOT i.indisvalid \
         ORDER BY 1",
    )
    .bind(&new_indexes)
    .fetch_all(store.pool())
    .await
    .expect("query index validity");
    assert!(
        invalid.is_empty(),
        "invalid indexes after CONCURRENTLY build: {invalid:?}"
    );

    let dropped: Vec<String> = [
        "files_workspace_idx",
        "memories_store_idx",
        "principal_roles_principal_workspace_idx",
        "user_profiles_workspace_created_asc_idx",
        "tunnels_workspace_domain_key",
        "session_events_thread_idx",
        "workspace_rate_windows_start_idx",
        "deletion_tombstones_pending_idx",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let surviving_dropped_indexes: Vec<String> = sqlx::query_scalar(
        "SELECT c.relname FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = current_schema() \
           AND c.relkind = 'i' AND c.relname = ANY($1) \
         ORDER BY 1",
    )
    .bind(&dropped)
    .fetch_all(store.pool())
    .await
    .expect("query dropped indexes");
    assert!(
        surviving_dropped_indexes.is_empty(),
        "dropped indexes still present: {surviving_dropped_indexes:?}"
    );

    let legacy_fks: Vec<String> = [
        "agent_versions_agent_id_fkey",
        "credentials_vault_id_fkey",
        "environment_keys_environment_id_fkey",
        "environment_work_environment_id_fkey",
        "environment_work_data_id_fkey",
        "environment_work_workers_environment_id_fkey",
        "harness_model_attempts_session_id_fkey",
        "harness_model_attempts_run_id_fkey",
        "harness_runs_session_id_fkey",
        "harness_tool_calls_session_id_fkey",
        "harness_tool_calls_run_id_fkey",
        "memories_memory_store_id_fkey",
        "memory_versions_store_fk",
        "skill_versions_skill_id_fkey",
        "session_events_session_id_fkey",
        "session_resources_session_id_fkey",
        "session_threads_session_id_fkey",
        "session_threads_parent_thread_id_fkey",
        "session_tokens_session_id_fkey",
        "session_tokens_work_id_fkey",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let mut removed_names = dropped;
    removed_names.extend(legacy_fks.iter().cloned());
    let surviving_constraints: Vec<String> = sqlx::query_scalar(
        "SELECT con.conname FROM pg_constraint con \
         JOIN pg_namespace n ON n.oid = con.connamespace \
         WHERE n.nspname = current_schema() AND con.conname = ANY($1) \
         ORDER BY 1",
    )
    .bind(&removed_names)
    .fetch_all(store.pool())
    .await
    .expect("query removed constraints");
    assert!(
        surviving_constraints.is_empty(),
        "dropped indexes/constraints or legacy FKs still present: {surviving_constraints:?}"
    );

    let composite_fks: Vec<String> = [
        "agent_versions_workspace_agent_fk",
        "credentials_workspace_vault_fk",
        "environment_work_workspace_session_fk",
        "harness_tool_calls_workspace_run_fk",
        "memories_workspace_store_fk",
        "session_threads_workspace_parent_fk",
        "session_tokens_workspace_work_fk",
        "skill_versions_workspace_skill_fk",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let present_composite: Vec<String> = sqlx::query_scalar(
        "SELECT con.conname FROM pg_constraint con \
         JOIN pg_namespace n ON n.oid = con.connamespace \
         WHERE n.nspname = current_schema() \
           AND con.contype = 'f' AND con.conname = ANY($1) \
         ORDER BY 1",
    )
    .bind(&composite_fks)
    .fetch_all(store.pool())
    .await
    .expect("query composite foreign keys");
    assert_eq!(
        present_composite,
        sorted(composite_fks),
        "composite workspace foreign keys missing"
    );

    let tunnels_unique: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_constraint con \
         JOIN pg_namespace n ON n.oid = con.connamespace \
         WHERE n.nspname = current_schema() \
           AND con.conname = 'tunnels_domain_key' AND con.contype = 'u'",
    )
    .fetch_one(store.pool())
    .await
    .expect("query tunnels_domain_key constraint");
    assert_eq!(
        tunnels_unique, 1,
        "tunnels_domain_key unique constraint missing"
    );
    let tunnels_index_unique: bool = sqlx::query_scalar(
        "SELECT i.indisunique FROM pg_class c \
         JOIN pg_index i ON i.indexrelid = c.oid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = current_schema() AND c.relname = 'tunnels_domain_key'",
    )
    .fetch_one(store.pool())
    .await
    .expect("query tunnels_domain_key index");
    assert!(
        tunnels_index_unique,
        "tunnels_domain_key index must stay unique"
    );

    // The surviving composite workspace FKs keep rejecting cross-workspace
    // environment_work session references.
    let mut tx = store.pool().begin().await.expect("begin");
    let ws_a = unique("ws_a");
    let ws_b = unique("ws_b");
    let (agent_a, env_a, memstore_a) = (unique("agt"), unique("env"), unique("mst"));
    let (agent_b, env_b, memstore_b) = (unique("agt"), unique("env"), unique("mst"));
    seed_workspace(&mut tx, &ws_a, &agent_a, &env_a, &memstore_a).await;
    seed_workspace(&mut tx, &ws_b, &agent_b, &env_b, &memstore_b).await;
    let session_a = unique("ses");
    insert_session(&mut tx, &ws_a, &session_a, &env_a, &agent_a)
        .await
        .expect("insert session a");
    let result = sqlx::query(
        "INSERT INTO environment_work (id, workspace_id, environment_id, data_id) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(unique("wrk"))
    .bind(&ws_b)
    .bind(&env_b)
    .bind(&session_a)
    .execute(&mut *tx)
    .await;
    assert_fk_violation(result);
    tx.rollback().await.expect("rollback");
}

#[tokio::test]
async fn validate_constraints_rolls_back_all_validations_when_one_violates() {
    with_temp_database("runtide_validate_constraints", |url| async move {
        let outcome: Result<(), Box<dyn std::error::Error>> = async {
            let store = support::db::connect_migrated(&url).await?;
            // Fresh schemas carry the documented legacy NOT VALID foreign key
            // backlog; one run validates it so the probe constraints below are
            // the only NOT VALID foreign keys in the schema.
            let backlog = store.validate_constraints().await?;
            assert!(
                !backlog.is_empty(),
                "schema is expected to ship a legacy NOT VALID backlog"
            );

            // Two NOT VALID foreign keys: one satisfiable, one already
            // violated by a dangling row.
            for statement in [
                "CREATE TABLE probe_parent_vc (id text PRIMARY KEY)",
                "CREATE TABLE probe_child_ok (id text PRIMARY KEY, parent_id text)",
                "CREATE TABLE probe_child_bad (id text PRIMARY KEY, parent_id text)",
                "INSERT INTO probe_parent_vc VALUES ('p1')",
                "INSERT INTO probe_child_ok VALUES ('c1', 'p1')",
                "INSERT INTO probe_child_bad VALUES ('c2', 'missing-parent')",
            ] {
                sqlx::query(statement).execute(store.pool()).await?;
            }
            for statement in [
                "ALTER TABLE probe_child_ok ADD CONSTRAINT probe_fk_ok \
                 FOREIGN KEY (parent_id) REFERENCES probe_parent_vc(id) NOT VALID",
                "ALTER TABLE probe_child_bad ADD CONSTRAINT probe_fk_bad \
                 FOREIGN KEY (parent_id) REFERENCES probe_parent_vc(id) NOT VALID",
            ] {
                sqlx::query(statement).execute(store.pool()).await?;
            }

            let violation = store.validate_constraints().await;
            let error = match violation {
                Ok(statements) => panic!("violated constraint must not validate: {statements:?}"),
                Err(error) => error,
            };
            assert!(
                error.to_string().contains("probe_fk_bad"),
                "failure must name the violating constraint: {error}"
            );

            // Both validations ran inside one transaction, so the constraint
            // that would have passed is still NOT VALID as well.
            let validated: Vec<(String, bool)> = sqlx::query_as(
                "SELECT conname, convalidated FROM pg_constraint \
                 WHERE conname IN ('probe_fk_ok', 'probe_fk_bad') ORDER BY conname",
            )
            .fetch_all(store.pool())
            .await?;
            assert_eq!(
                validated,
                vec![
                    ("probe_fk_bad".to_owned(), false),
                    ("probe_fk_ok".to_owned(), false),
                ],
                "a violating batch must roll back every validation in it"
            );

            // With the dangling row removed, one run validates both and
            // reports the statements it executed.
            sqlx::query("DELETE FROM probe_child_bad WHERE parent_id = 'missing-parent'")
                .execute(store.pool())
                .await?;
            let statements = store.validate_constraints().await?;
            assert!(
                statements.contains(
                    &"ALTER TABLE public.probe_child_ok VALIDATE CONSTRAINT probe_fk_ok".to_owned()
                ) && statements.contains(
                    &"ALTER TABLE public.probe_child_bad VALIDATE CONSTRAINT probe_fk_bad"
                        .to_owned()
                ),
                "successful run must report both statements: {statements:?}"
            );
            let validated: Vec<(String, bool)> = sqlx::query_as(
                "SELECT conname, convalidated FROM pg_constraint \
                 WHERE conname IN ('probe_fk_ok', 'probe_fk_bad') ORDER BY conname",
            )
            .fetch_all(store.pool())
            .await?;
            assert_eq!(
                validated,
                vec![
                    ("probe_fk_bad".to_owned(), true),
                    ("probe_fk_ok".to_owned(), true),
                ],
                "repaired data must flip both constraints to validated"
            );
            Ok(())
        }
        .await;
        outcome
    })
    .await;
}
