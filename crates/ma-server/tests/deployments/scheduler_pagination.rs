// SPDX-License-Identifier: Apache-2.0

//! Deployment scheduler keyset pagination beyond one batch: cursor advance and
//! tail reset, deterministic `(created_at, id)` ordering, no duplicates or skips
//! across pages, and workspace isolation.

use std::collections::HashSet;

use ma_server::deployment_scheduler::SCHEDULER_DEPLOYMENT_BATCH;

use super::*;

const BULK_DEPLOYMENTS: i32 = 1005;

async fn insert_bulk_scheduled_deployments(
    server: &TestServer,
    workspace_id: &str,
    deps: &Dependencies,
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
    .bind(&deps.agent_id)
    .bind(&deps.environment_id)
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
        &deps,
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
    let ids_b = insert_bulk_scheduled_deployments(
        &server,
        &workspace_b,
        &deps,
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
        &deps,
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
