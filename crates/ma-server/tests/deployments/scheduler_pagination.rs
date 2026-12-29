// SPDX-License-Identifier: Apache-2.0

//! Deployment scheduler keyset pagination beyond one batch: cursor advance and
//! tail reset, deterministic `(created_at, id)` ordering, no duplicates or skips
//! across pages, and workspace isolation.

use std::collections::HashSet;

use ma_api::ids::{IdPrefix, new_id};
use ma_server::deployment_scheduler::SCHEDULER_DEPLOYMENT_BATCH;

use super::*;

const BULK_DEPLOYMENTS: i32 = 1005;

#[allow(clippy::too_many_arguments)]
async fn insert_bulk_scheduled_deployments(
    server: &TestServer,
    workspace_id: &str,
    agent_id: &str,
    environment_id: &str,
    id_prefix: &str,
    count: i32,
    created_at: OffsetDateTime,
    anchor: OffsetDateTime,
) -> Vec<String> {
    let ids = (1..=count)
        .map(|index| format!("{id_prefix}_{index:05}"))
        .collect::<Vec<_>>();
    sqlx::query(
        "INSERT INTO deployments \
         (id, workspace_id, name, agent_id, agent_version, environment_id, vault_ids, \
          initial_events, resources, metadata, schedule_expression, schedule_timezone, \
          schedule_anchor_at, status, revision, created_at, updated_at) \
         SELECT ids.id, $1, 'bulk ' || ids.id, $2, 1, $3, '{}'::text[], \
                '[]'::jsonb, '[]'::jsonb, '{}'::jsonb, '* * * * *', 'UTC', $4, \
                'active', 1, $5, $5 \
         FROM UNNEST($6::text[]) AS ids(id)",
    )
    .bind(workspace_id)
    .bind(agent_id)
    .bind(environment_id)
    .bind(anchor)
    .bind(created_at)
    .bind(&ids)
    .execute(server.store.pool())
    .await
    .expect("insert bulk scheduled deployments");
    ids
}

async fn list_page(
    server: &TestServer,
    workspace_id: &str,
    after: Option<&(OffsetDateTime, String)>,
) -> Vec<ma_store::deployments::DeploymentRow> {
    let cursor = after.map(|(created_at, id)| (*created_at, id.as_str()));
    server
        .store
        .list_active_scheduled_deployments(workspace_id, cursor, SCHEDULER_DEPLOYMENT_BATCH)
        .await
        .expect("list active scheduled deployments")
}

#[tokio::test]
async fn scheduler_listing_pages_beyond_batch_with_stable_order_and_workspace_isolation() {
    let server = setup().await;
    let deps = seed_dependencies(&server).await;
    let created_at = utc("2027-02-01T00:00:00Z");
    let future_anchor = utc("2999-01-01T00:00:00Z");
    let ids_a = insert_bulk_scheduled_deployments(
        &server,
        &server.workspace_id,
        &deps.agent_id,
        &deps.environment_id,
        &format!("depl_bulk_{}", server.workspace_id),
        BULK_DEPLOYMENTS,
        created_at,
        future_anchor,
    )
    .await;

    let workspace_b = new_id(IdPrefix::Workspace);
    server
        .store
        .bootstrap_workspace(&workspace_b, &new_id(IdPrefix::ApiKey), &workspace_b, true)
        .await
        .expect("bootstrap second workspace");
    let agent_b = new_id(IdPrefix::Agent);
    let environment_b = new_id(IdPrefix::Environment);
    for (table, id, config) in [
        ("agents", &agent_b, None),
        (
            "environments",
            &environment_b,
            Some(r#"{"type":"self_hosted"}"#),
        ),
    ] {
        let sql = match table {
            "agents" => {
                "INSERT INTO agents (id, workspace_id, name, latest_version) VALUES ($1, $2, $1, 1)"
            }
            _ => {
                "INSERT INTO environments (id, workspace_id, name, config) \
                 VALUES ($1, $2, $1, $3::jsonb)"
            }
        };
        let mut query = sqlx::query(sql).bind(id).bind(&workspace_b);
        if let Some(config) = config {
            query = query.bind(config);
        }
        query
            .execute(server.store.pool())
            .await
            .expect("seed second workspace dependency");
    }
    let ids_b = insert_bulk_scheduled_deployments(
        &server,
        &workspace_b,
        &agent_b,
        &environment_b,
        &format!("depl_bulk_{workspace_b}"),
        3,
        created_at,
        future_anchor,
    )
    .await;

    let first_page = list_page(&server, &server.workspace_id, None).await;
    let batch = usize::try_from(SCHEDULER_DEPLOYMENT_BATCH).expect("batch size");
    assert_eq!(first_page.len(), batch, "first page is one full batch");
    let first_ids = first_page
        .iter()
        .map(|row| row.id.clone())
        .collect::<Vec<_>>();
    for row in &first_page {
        assert_eq!(row.workspace_id, server.workspace_id);
    }

    // Archive a tail deployment between pages: the cursor must neither revisit
    // the first page nor skip the remaining tail rows.
    let tail_index = usize::try_from(BULK_DEPLOYMENTS).expect("bulk count") - 3;
    let archived_id = ids_a[tail_index].clone();
    sqlx::query("UPDATE deployments SET archived_at = now() WHERE workspace_id = $1 AND id = $2")
        .bind(&server.workspace_id)
        .bind(&archived_id)
        .execute(server.store.pool())
        .await
        .expect("archive tail deployment");

    let last_first = first_page.last().expect("first page row");
    let after = (last_first.created_at, last_first.id.clone());
    let second_page = list_page(&server, &server.workspace_id, Some(&after)).await;
    assert_eq!(second_page.len(), 4, "tail page skips the archived row");

    let mut seen = first_ids.clone();
    seen.extend(second_page.iter().map(|row| row.id.clone()));
    let unique = seen.iter().collect::<HashSet<_>>();
    assert_eq!(
        unique.len(),
        seen.len(),
        "no duplicate deployments across pages"
    );
    let mut ordered = seen.clone();
    ordered.sort();
    assert_eq!(seen, ordered, "equal created_at orders by id ascending");
    let mut expected = ids_a
        .iter()
        .filter(|id| **id != archived_id)
        .cloned()
        .collect::<Vec<_>>();
    expected.sort();
    assert_eq!(
        ordered, expected,
        "every active row is visited exactly once"
    );

    for id in &ids_b {
        assert!(!seen.contains(id), "workspace B deployment leaked: {id}");
    }
    let page_b = list_page(&server, &workspace_b, None).await;
    let mut seen_b = page_b.iter().map(|row| row.id.clone()).collect::<Vec<_>>();
    seen_b.sort();
    let mut expected_b = ids_b.clone();
    expected_b.sort();
    assert_eq!(seen_b, expected_b, "workspace B lists only its own rows");

    let last_tail = second_page.last().expect("tail row");
    let after_tail = (last_tail.created_at, last_tail.id.clone());
    assert!(
        list_page(&server, &server.workspace_id, Some(&after_tail))
            .await
            .is_empty(),
        "cursor past the tail returns no rows"
    );
    let reset_page = list_page(&server, &server.workspace_id, None).await;
    let reset_ids = reset_page
        .iter()
        .map(|row| row.id.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        reset_ids, first_ids,
        "resetting the cursor returns the deterministic head"
    );
}

#[tokio::test]
async fn scheduler_tick_pages_all_active_deployments_and_fires_tail_past_batch() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;
    let kms = LocalKms::new(KMS_KEY);
    let base = utc("2027-01-01T00:00:00Z");
    let tail_id = create_scheduled_deployment(&server, &deps, "* * * * *").await;
    set_schedule_anchor(&server, &tail_id, base).await;
    // Position the real deployment after every bulk row in `(created_at, id)` order.
    sqlx::query(
        "UPDATE deployments SET created_at = $3, updated_at = $3 \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&server.workspace_id)
    .bind(&tail_id)
    .bind(utc("2099-01-01T00:00:00Z"))
    .execute(server.store.pool())
    .await
    .expect("move deployment to tail");
    insert_bulk_scheduled_deployments(
        &server,
        &server.workspace_id,
        &deps.agent_id,
        &deps.environment_id,
        &format!("depl_bulk_{}", server.workspace_id),
        BULK_DEPLOYMENTS,
        utc("2026-01-01T00:00:00Z"),
        utc("2999-01-01T00:00:00Z"),
    )
    .await;

    let expected_scanned = u64::try_from(BULK_DEPLOYMENTS + 1).expect("scanned count");
    let now = base + Duration::minutes(1) + Duration::seconds(30);
    let summary = tick(&server, &kms, now).await;
    assert_eq!(summary.scanned, expected_scanned, "{summary:?}");
    assert_eq!(summary.fired, 1, "{summary:?}");
    assert_eq!(summary.failed, 0, "{summary:?}");
    let runs = runs_for(&server, &key, &tail_id).await;
    assert_eq!(runs.len(), 1, "the tail deployment fires once");
    assert_eq!(
        runs[0]["trigger_context"]["scheduled_at"],
        format_timestamp(base + Duration::minutes(1))
    );
    let total_runs: i64 =
        sqlx::query_scalar("SELECT count(*) FROM deployment_runs WHERE workspace_id = $1")
            .bind(&server.workspace_id)
            .fetch_one(server.store.pool())
            .await
            .expect("workspace run count");
    assert_eq!(
        total_runs, 1,
        "future-anchored bulk deployments do not fire"
    );

    // A second tick starts again from the head and does not duplicate the fired run.
    let summary = tick(&server, &kms, now).await;
    assert_eq!(summary.scanned, expected_scanned, "{summary:?}");
    assert_eq!(summary.fired, 0, "{summary:?}");
    assert_eq!(runs_for(&server, &key, &tail_id).await.len(), 1);
}

#[tokio::test]
async fn pending_deployment_runs_render_non_terminal_and_get_reports_in_progress() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;
    let deployment = create_deployment(&server, deployment_body(&deps)).await;
    let deployment_id = deployment["id"].as_str().expect("deployment id").to_owned();
    let revision = server
        .store
        .get_deployment(&server.workspace_id, &deployment_id)
        .await
        .expect("deployment")
        .revision;
    let run_id = new_id(IdPrefix::DeploymentRun);
    let pending = server
        .store
        .begin_manual_deployment_run(&server.workspace_id, &deployment_id, &run_id, revision)
        .await
        .expect("begin pending run");
    assert!(pending.session_id.is_none());
    assert!(pending.error.is_none());

    let (status, listed) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployment_runs?deployment_id={deployment_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let listed_runs = listed["data"].as_array().expect("runs");
    assert_eq!(listed_runs.len(), 1, "{listed}");
    assert_eq!(listed_runs[0]["id"], run_id);
    assert!(listed_runs[0]["error"].is_null(), "{listed}");
    assert!(listed_runs[0]["session_id"].is_null(), "{listed}");

    let (status, in_progress) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployment_runs/{run_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{in_progress}");
    assert_eq!(in_progress["error"]["type"], "conflict_error");

    let swept = server
        .store
        .sweep_stale_deployment_runs(
            &server.workspace_id,
            OffsetDateTime::now_utc() + Duration::seconds(1),
        )
        .await
        .expect("sweep pending run");
    assert_eq!(swept, 1);

    let (status, fetched) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployment_runs/{run_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched["error"]["type"], "unknown_error");
    let (status, listed) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployment_runs?deployment_id={deployment_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("runs").len(), 1);
}

fn identifier_suffix(workspace_id: &str) -> String {
    workspace_id
        .chars()
        .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '_' })
        .collect()
}

#[tokio::test]
async fn manual_run_retries_transient_finalize_failure() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;
    let deployment = create_deployment(&server, deployment_body(&deps)).await;
    let deployment_id = deployment["id"].as_str().expect("deployment id").to_owned();
    let workspace_id = server.workspace_id.clone();
    let suffix = identifier_suffix(&workspace_id);
    let sequence = format!("fail_finalize_seq_{suffix}");
    let function = format!("fail_finalize_once_{suffix}");
    sqlx::raw_sql(&format!(
        "CREATE SEQUENCE {sequence}; \
         CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
           IF current_setting('app.workspace_id', true) = '{workspace_id}' THEN \
             IF nextval('{sequence}') <= 1 THEN \
               RAISE EXCEPTION 'injected transient finalize failure'; \
             END IF; \
           END IF; \
           RETURN NEW; \
         END \
         $$; \
         CREATE TRIGGER {function} BEFORE UPDATE ON deployment_runs \
         FOR EACH ROW EXECUTE FUNCTION {function}();"
    ))
    .execute(server.store.pool())
    .await
    .expect("install finalize fault");

    let (status, run) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/deployments/{deployment_id}/run"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{run}");
    assert!(run["session_id"].is_string(), "{run}");
    assert!(run["error"].is_null(), "{run}");
    let (status, listed) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployment_runs?deployment_id={deployment_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(
        listed["data"][0]["id"], run["id"],
        "retried finalize commits the completed run"
    );
}

#[tokio::test]
async fn scheduled_transient_db_failure_records_error_without_auto_pause() {
    let server = setup().await;
    let deps = seed_dependencies(&server).await;
    let kms = LocalKms::new(KMS_KEY);
    let deployment_id = create_scheduled_deployment(&server, &deps, "* * * * *").await;
    let base = utc("2027-01-01T00:00:00Z");
    set_schedule_anchor(&server, &deployment_id, base).await;
    let workspace_id = server.workspace_id.clone();
    let suffix = identifier_suffix(&workspace_id);
    let function = format!("fail_session_insert_{suffix}");
    sqlx::raw_sql(&format!(
        "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
           IF current_setting('app.workspace_id', true) = '{workspace_id}' THEN \
             RAISE EXCEPTION 'injected transient session insert failure'; \
           END IF; \
           RETURN NEW; \
         END \
         $$; \
         CREATE TRIGGER {function} BEFORE INSERT ON sessions \
         FOR EACH ROW EXECUTE FUNCTION {function}();"
    ))
    .execute(server.store.pool())
    .await
    .expect("install session fault");

    let summary = tick(
        &server,
        &kms,
        base + Duration::minutes(1) + Duration::seconds(30),
    )
    .await;
    assert_eq!(summary.failed, 1, "{summary:?}");
    assert_eq!(summary.auto_paused, 0, "{summary:?}");
    let (status, deployment) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployments/{deployment_id}"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deployment}");
    assert_eq!(deployment["status"], "active", "{deployment}");
    assert!(deployment["paused_reason"].is_null(), "{deployment}");
    let runs = runs_for(&server, &server.admin_key, &deployment_id).await;
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(
        runs[0]["error"]["type"], "session_creation_transient_error",
        "{runs:?}"
    );
    assert!(runs[0]["session_id"].is_null(), "{runs:?}");
    assert!(
        runs[0]["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("database unavailable")),
        "{runs:?}"
    );
}

#[tokio::test]
async fn scheduled_kms_failure_records_transient_without_auto_pause() {
    let server = setup().await;
    let deps = seed_dependencies(&server).await;
    let kms = LocalKms::new(KMS_KEY);
    let deployment_id = create_scheduled_deployment(&server, &deps, "* * * * *").await;
    let base = utc("2027-01-01T00:00:00Z");
    set_schedule_anchor(&server, &deployment_id, base).await;
    let workspace_id = server.workspace_id.clone();
    server
        .store
        .with_workspace_context(workspace_id.as_str(), async {
            sqlx::query(
                "UPDATE deployment_resource_secrets SET token_encryption_version = 2 \
                 WHERE workspace_id = $1 AND deployment_id = $2",
            )
            .bind(&workspace_id)
            .bind(&deployment_id)
            .execute(server.store.pool())
            .await
            .expect("corrupt secret encryption version");
        })
        .await;

    let summary = tick(
        &server,
        &kms,
        base + Duration::minutes(1) + Duration::seconds(30),
    )
    .await;
    assert_eq!(summary.failed, 1, "{summary:?}");
    assert_eq!(summary.auto_paused, 0, "{summary:?}");
    let (status, deployment) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployments/{deployment_id}"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deployment}");
    assert_eq!(deployment["status"], "active", "{deployment}");
    let runs = runs_for(&server, &server.admin_key, &deployment_id).await;
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(
        runs[0]["error"]["type"], "session_creation_transient_error",
        "{runs:?}"
    );
    assert!(
        runs[0]["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("secret decryption unavailable")),
        "{runs:?}"
    );
}

#[tokio::test]
async fn future_schedule_reference_is_reported_and_recovers() {
    let server = setup().await;
    let deps = seed_dependencies(&server).await;
    let kms = LocalKms::new(KMS_KEY);
    let deployment_id = create_scheduled_deployment(&server, &deps, "* * * * *").await;
    let anchor = utc("2027-01-01T00:10:00Z");
    set_schedule_anchor(&server, &deployment_id, anchor).await;

    let summary = tick(&server, &kms, anchor - Duration::seconds(30)).await;
    assert_eq!(summary.future_reference, 1, "{summary:?}");
    assert_eq!(summary.fired, 0, "{summary:?}");
    assert!(
        runs_for(&server, &server.admin_key, &deployment_id)
            .await
            .is_empty()
    );

    let summary = tick(
        &server,
        &kms,
        anchor + Duration::minutes(1) + Duration::seconds(30),
    )
    .await;
    assert_eq!(summary.future_reference, 0, "{summary:?}");
    assert_eq!(summary.fired, 1, "{summary:?}");
}

#[tokio::test]
async fn auto_pause_cas_miss_reports_conflict_and_retries_next_tick() {
    support::db::with_temp_database(
        "runtide_deployment_auto_pause_cas",
        |fresh_url| async move {
            let server = fresh_server(&fresh_url).await;
            let key = server.admin_key.clone();
            let deps = seed_dependencies(&server).await;
            let kms = LocalKms::new(KMS_KEY);
            let base = utc("2027-01-01T00:00:00Z");
            let (status, environment) = srv_key_send(
                &server,
                "POST",
                "/v1/environments",
                &key,
                Some(json!({"name": "cas-env", "config": {"type": "self_hosted"}})),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{environment}");
            let environment_id = environment["id"].as_str().expect("env id").to_owned();
            let fatal_deps = Dependencies {
                agent_id: deps.agent_id.clone(),
                environment_id: environment_id.clone(),
                vault_id: deps.vault_id.clone(),
            };
            let deployment_id =
                create_scheduled_deployment(&server, &fatal_deps, "* * * * *").await;
            let (status, _) = srv_key_send(
                &server,
                "POST",
                &format!("/v1/environments/{environment_id}/archive"),
                &key,
                None,
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            set_schedule_anchor(&server, &deployment_id, base).await;

            // Bump the deployment revision once, during the first scheduled claim's run
            // insert, simulating a concurrent edit between scan and auto-pause CAS.
            sqlx::raw_sql(&format!(
                "CREATE FUNCTION bump_deployment_revision() RETURNS trigger \
                 LANGUAGE plpgsql AS $$ \
                 BEGIN \
                   IF NEW.deployment_id = '{deployment_id}' \
                      AND (SELECT revision FROM deployments WHERE id = NEW.deployment_id) = 1 \
                   THEN \
                     UPDATE deployments SET revision = revision + 1 \
                     WHERE workspace_id = NEW.workspace_id AND id = NEW.deployment_id; \
                   END IF; \
                   RETURN NEW; \
                 END \
                 $$; \
                 CREATE TRIGGER bump_deployment_revision AFTER INSERT ON deployment_runs \
                 FOR EACH ROW EXECUTE FUNCTION bump_deployment_revision();"
            ))
            .execute(server.store.pool())
            .await
            .expect("install revision bump trigger");

            let first_now = base + Duration::minutes(1) + Duration::seconds(30);
            let summary = tick(&server, &kms, first_now).await;
            assert_eq!(summary.failed, 1, "{summary:?}");
            assert_eq!(summary.auto_paused, 0, "{summary:?}");
            assert_eq!(summary.auto_pause_conflicts, 1, "{summary:?}");
            let (status, deployment) = srv_key_send(
                &server,
                "GET",
                &format!("/v1/deployments/{deployment_id}"),
                &key,
                None,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{deployment}");
            assert_eq!(deployment["status"], "active", "{deployment}");

            let second_now = base + Duration::minutes(2) + Duration::seconds(30);
            let summary = tick(&server, &kms, second_now).await;
            assert_eq!(summary.failed, 1, "{summary:?}");
            assert_eq!(summary.auto_paused, 1, "{summary:?}");
            assert_eq!(summary.auto_pause_conflicts, 0, "{summary:?}");
            let (status, deployment) = srv_key_send(
                &server,
                "GET",
                &format!("/v1/deployments/{deployment_id}"),
                &key,
                None,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{deployment}");
            assert_eq!(deployment["status"], "paused", "{deployment}");
            Ok::<(), String>(())
        },
    )
    .await;
}

#[tokio::test]
async fn swept_run_success_session_is_linked_on_finalize_conflict() {
    let server = setup().await;
    let deps = seed_dependencies(&server).await;
    let kms = LocalKms::new(KMS_KEY);
    let deployment_id = create_scheduled_deployment(&server, &deps, "* * * * *").await;
    let deployment = server
        .store
        .get_deployment(&server.workspace_id, &deployment_id)
        .await
        .expect("deployment");
    let occurrence = utc("2027-01-02T00:00:00Z");
    let claim_now = occurrence + Duration::seconds(10);
    let run_id = new_id(IdPrefix::DeploymentRun);
    let run = server
        .store
        .claim_scheduled_deployment_run(
            &server.workspace_id,
            &deployment_id,
            &run_id,
            deployment.revision,
            occurrence,
            claim_now,
        )
        .await
        .expect("claim run")
        .expect("claimed run");
    let swept = server
        .store
        .sweep_stale_deployment_runs(&server.workspace_id, claim_now + Duration::seconds(1))
        .await
        .expect("sweep run");
    assert_eq!(swept, 1);

    let workspace_id = server.workspace_id.clone();
    let execution = server
        .store
        .with_workspace_context(workspace_id.as_str(), async {
            ma_server::deployments::execute_deployment_run(
                &server.store,
                &kms,
                &workspace_id,
                &deployment,
                &run,
                "test",
            )
            .await
        })
        .await
        .expect("execute swept run");
    assert_eq!(
        execution.auto_pause,
        ma_server::deployments::AutoPauseStatus::NotAttempted
    );
    assert!(execution.run.error.is_none());
    assert!(execution.run.session_id.is_some());
    assert_eq!(execution.run.revision, 3);
    let session_id = execution.run.session_id.expect("session id");
    let runs = runs_for(&server, &server.admin_key, &deployment_id).await;
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0]["session_id"], session_id.as_str(), "{runs:?}");
    assert!(runs[0]["error"].is_null(), "{runs:?}");
    let (status, session) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["deployment_id"], deployment_id);
}
