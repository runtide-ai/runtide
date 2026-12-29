// SPDX-License-Identifier: Apache-2.0

use super::*;

async fn remaining_retention_audit_rows(
    store: &Store,
    failing_id: &str,
    healthy_id: &str,
) -> Result<(i64, i64), String> {
    let failing: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM audit_log \
         WHERE workspace_id = $1 AND action = 'retention.isolation'",
    )
    .bind(failing_id)
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    let healthy: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM audit_log \
         WHERE workspace_id = $1 AND action = 'retention.isolation'",
    )
    .bind(healthy_id)
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    Ok((failing, healthy))
}

#[tokio::test]
async fn retention_sweep_isolates_failing_workspace_and_sweeps_later_workspaces() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_retention_isolation").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        // Fixed ids keep the failing workspace first in `ORDER BY id ASC`.
        let failing_id = "ws_retention_isolation_a";
        let healthy_id = "ws_retention_isolation_b";
        for workspace_id in [failing_id, healthy_id] {
            store
                .bootstrap_workspace(
                    workspace_id,
                    &unique("key_retention_isolation"),
                    workspace_id,
                    true,
                )
                .await
                .map_err(|error| error.to_string())?;
            sqlx::query(
                "INSERT INTO audit_log (workspace_id, actor, action, outcome, created_at) \
                 VALUES ($1, 'test', 'retention.isolation', 'success', \
                         now() - interval '200 days')",
            )
            .bind(workspace_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        }

        sqlx::raw_sql(&format!(
            "CREATE FUNCTION fail_retention_sweep() RETURNS trigger \
             LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF current_setting('app.workspace_id', true) = '{failing_id}' THEN \
                 RAISE EXCEPTION 'injected retention sweep failure'; \
               END IF; \
               RETURN OLD; \
             END \
             $$; \
             CREATE TRIGGER fail_retention_sweep BEFORE DELETE ON audit_log \
             FOR EACH ROW EXECUTE FUNCTION fail_retention_sweep();"
        ))
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;

        // The failing workspace sorts first; the healthy workspace must still
        // be swept in the same call and the error must not fail the sweep.
        let sweep = store
            .sweep_retention(10)
            .await
            .map_err(|error| error.to_string())?;
        if sweep.audit_rows_deleted != 1 {
            return Err(format!(
                "healthy workspace must be swept despite earlier failure: {sweep:?}"
            ));
        }
        let remaining = remaining_retention_audit_rows(&store, failing_id, healthy_id).await?;
        if remaining != (1, 0) {
            return Err(format!(
                "failing workspace must roll back and healthy workspace must be swept: \
                 failing={}, healthy={}",
                remaining.0, remaining.1
            ));
        }

        // Removing the failure lets the next sweep make progress on the
        // previously failing workspace.
        sqlx::raw_sql(
            "DROP TRIGGER fail_retention_sweep ON audit_log; \
             DROP FUNCTION fail_retention_sweep();",
        )
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let retried = store
            .sweep_retention(10)
            .await
            .map_err(|error| error.to_string())?;
        if retried.audit_rows_deleted != 1 {
            return Err(format!(
                "retry must delete the previously failing workspace's rows: {retried:?}"
            ));
        }
        let remaining = remaining_retention_audit_rows(&store, failing_id, healthy_id).await?;
        if remaining != (0, 0) {
            return Err(format!(
                "retried sweep must drain both workspaces: failing={}, healthy={}",
                remaining.0, remaining.1
            ));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("retention sweep workspace isolation");
}
