// SPDX-License-Identifier: Apache-2.0

//! Composite `(created_at, id)` keyset cursor stability: rows sharing one
//! `created_at` timestamp must still page exactly once per record.

use super::*;

async fn paginate_all_ids(server: &TestServer, base_uri: &str, tunnel: bool) -> Vec<String> {
    let separator = if base_uri.contains('?') { '&' } else { '?' };
    let mut ids = Vec::new();
    let mut uri = format!("{base_uri}{separator}limit=1");
    loop {
        let (status, page) = if tunnel {
            send_tunnel(server, "GET", &uri, None).await
        } else {
            srv_send(server, "GET", &uri, None).await
        };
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

    let mut dream_ids = Vec::new();
    for name in ["cursor-alpha", "cursor-beta", "cursor-gamma"] {
        let memory_store = seed_memory_store(&server, name).await;
        let (status, dream) = srv_send(
            &server,
            "POST",
            "/v1/dreams?beta=true",
            Some(json!({
                "inputs": [{"type": "memory_store", "memory_store_id": memory_store}],
                "model": "m",
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{dream}");
        dream_ids.push(dream["id"].as_str().expect("dream id").to_owned());
    }

    let mut tunnel_ids = Vec::new();
    for name in ["cursor-t1", "cursor-t2", "cursor-t3"] {
        let (status, tunnel) = send_tunnel(
            &server,
            "POST",
            "/v1/tunnels",
            Some(json!({"display_name": name})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{tunnel}");
        tunnel_ids.push(tunnel["id"].as_str().expect("tunnel id").to_owned());
    }

    let mut profile_ids = Vec::new();
    for index in 0..3 {
        let (status, profile) = srv_send(
            &server,
            "POST",
            "/v1/user_profiles",
            Some(json!({
                "relationship": "external",
                "external_id": format!("cursor-profile-{index}"),
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{profile}");
        profile_ids.push(profile["id"].as_str().expect("profile id").to_owned());
    }

    // Collapse the primary sort key so every page boundary must be broken by
    // the id tiebreaker in the composite (created_at, id) cursor.
    for table in ["dreams", "tunnels", "user_profiles"] {
        sqlx::query(&format!(
            "UPDATE {table} SET created_at = '2026-01-01T00:00:00Z' WHERE workspace_id = $1"
        ))
        .bind(&server.workspace_id)
        .execute(server.store.pool())
        .await
        .unwrap_or_else(|error| panic!("equalize {table} created_at: {error}"));
    }

    let seen = paginate_all_ids(&server, "/v1/dreams", false).await;
    assert_each_id_once(seen, dream_ids);
    let seen = paginate_all_ids(&server, "/v1/tunnels", true).await;
    assert_each_id_once(seen, tunnel_ids);
    for order in ["desc", "asc"] {
        let seen =
            paginate_all_ids(&server, &format!("/v1/user_profiles?order={order}"), false).await;
        assert_each_id_once(seen, profile_ids.clone());
    }
}
