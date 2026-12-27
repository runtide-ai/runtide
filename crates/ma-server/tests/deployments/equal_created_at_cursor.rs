// SPDX-License-Identifier: Apache-2.0

//! Composite `(created_at, id)` keyset cursor stability: rows sharing one
//! `created_at` timestamp must still page exactly once per record.

use super::*;

async fn paginate_all_ids(server: &TestServer, key: &str, base_uri: &str) -> Vec<String> {
    let separator = if base_uri.contains('?') { '&' } else { '?' };
    let mut ids = Vec::new();
    let mut uri = format!("{base_uri}{separator}limit=1");
    loop {
        let (status, page) = srv_key_send(server, "GET", &uri, key, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {page}");
        for item in page["data"].as_array().expect("data") {
            ids.push(item["id"].as_str().expect("id").to_owned());
        }
        let Some(next) = page["next_page"].as_str() else {
            return ids;
        };
        assert!(
            ids.len() <= 64,
            "pagination did not terminate for {base_uri}"
        );
        uri = format!("{base_uri}{separator}limit=1&page={next}");
    }
}

fn assert_each_id_once(seen: Vec<String>, expected: Vec<String>) {
    let mut sorted_seen = seen.clone();
    sorted_seen.sort();
    let mut sorted_expected = expected;
    sorted_expected.sort();
    assert_eq!(
        sorted_seen, sorted_expected,
        "pagination must visit every row exactly once, saw {seen:?}"
    );
}

#[tokio::test]
async fn equal_created_at_rows_paginate_exactly_once() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;

    let mut deployment_ids = Vec::new();
    for name in ["Cursor first", "Cursor second", "Cursor third"] {
        let mut body = deployment_body(&deps);
        body["name"] = json!(name);
        body["schedule"] = json!(null);
        let created = create_deployment(&server, body).await;
        deployment_ids.push(created["id"].as_str().expect("id").to_owned());
    }

    // Archiving the environment makes every manual run fail fast while still
    // persisting one deployment_runs row per invocation.
    let deployment_id = deployment_ids[0].clone();
    let (status, _) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/environments/{}/archive", deps.environment_id),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let mut run_ids = Vec::new();
    for _ in 0..3 {
        let (status, run) = srv_key_send(
            &server,
            "POST",
            &format!("/v1/deployments/{deployment_id}/run"),
            &key,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{run}");
        run_ids.push(run["id"].as_str().expect("run id").to_owned());
    }

    // Collapse the primary sort key so every page boundary must be broken by
    // the id tiebreaker in the composite (created_at, id) cursor.
    for table in ["deployments", "deployment_runs"] {
        sqlx::query(&format!(
            "UPDATE {table} SET created_at = '2026-01-01T00:00:00Z' WHERE workspace_id = $1"
        ))
        .bind(&server.workspace_id)
        .execute(server.store.pool())
        .await
        .unwrap_or_else(|error| panic!("equalize {table} created_at: {error}"));
    }

    let seen = paginate_all_ids(&server, &key, "/v1/deployments?beta=true").await;
    assert_each_id_once(seen, deployment_ids.clone());
    let seen = paginate_all_ids(
        &server,
        &key,
        &format!("/v1/deployment_runs?deployment_id={deployment_id}&beta=true"),
    )
    .await;
    assert_each_id_once(seen, run_ids);
}
