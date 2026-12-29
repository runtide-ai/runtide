// SPDX-License-Identifier: Apache-2.0

//! Skill list source-filter contracts: `source=custom`, `source=anthropic` (always an empty
//! collection), pagination, validation errors, and workspace isolation.

use super::*;

async fn upload_skill(router: &Router, key: &str, boundary: &str, directory: &str) -> Value {
    let skill_file = format!("{directory}/SKILL.md");
    let response = router
        .clone()
        .oneshot(multipart_request(
            "/v1/skills",
            key,
            boundary,
            &[(
                "files",
                Some(skill_file.as_str()),
                "text/markdown",
                b"# Skill\n",
            )],
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    serde_json::from_slice(&bytes).expect("json")
}

#[tokio::test]
async fn skills_list_source_filter_contracts() {
    let (router, _workspace, key) = setup().await;
    let (other_router, _other_workspace, other_key) = setup().await;

    let first = upload_skill(&router, &key, "skillsource1", "alpha-skill").await;
    let second = upload_skill(&router, &key, "skillsource2", "beta-skill").await;
    let first_id = first["id"].as_str().expect("first id").to_owned();
    let second_id = second["id"].as_str().expect("second id").to_owned();
    let mut expected_ids = [first_id.as_str(), second_id.as_str()];
    expected_ids.sort_unstable();

    let (status, listed) = key_send(&router, "GET", "/v1/skills?source=custom", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["has_more"], false, "{listed}");
    assert!(listed["next_page"].is_null(), "{listed}");
    let data = listed["data"].as_array().expect("data");
    assert_eq!(data.len(), 2, "{listed}");
    assert_eq!(data[0]["id"], expected_ids[0], "{listed}");
    assert_eq!(data[1]["id"], expected_ids[1], "{listed}");
    assert!(
        data.iter().all(|skill| skill["source"] == "custom"),
        "{listed}"
    );

    let (status, defaulted) = key_send(&router, "GET", "/v1/skills", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{defaulted}");
    assert_eq!(
        defaulted, listed,
        "omitting the source filter matches source=custom"
    );

    let (status, anthropic) =
        key_send(&router, "GET", "/v1/skills?source=anthropic", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{anthropic}");
    assert_eq!(
        anthropic,
        json!({"data": [], "has_more": false, "next_page": null}),
        "anthropic source must be an empty collection: {anthropic}"
    );

    let (status, first_page) = key_send(
        &router,
        "GET",
        "/v1/skills?source=custom&limit=1",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first_page}");
    assert_eq!(first_page["data"].as_array().expect("data").len(), 1);
    assert_eq!(first_page["has_more"], true, "{first_page}");
    let cursor = first_page["next_page"]
        .as_str()
        .expect("next page cursor")
        .to_owned();

    let (status, second_page) = key_send(
        &router,
        "GET",
        &format!("/v1/skills?source=custom&limit=1&page={cursor}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second_page}");
    assert_eq!(
        second_page["data"][0]["id"], expected_ids[1],
        "the cursor filter must continue after the first page: {second_page}"
    );
    assert_eq!(second_page["has_more"], false, "{second_page}");

    let (status, paged_anthropic) = key_send(
        &router,
        "GET",
        &format!("/v1/skills?source=anthropic&limit=1&page={cursor}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{paged_anthropic}");
    assert_eq!(
        paged_anthropic,
        json!({"data": [], "has_more": false, "next_page": null}),
        "a valid cursor must still yield an empty anthropic page: {paged_anthropic}"
    );

    let (status, bad_cursor) = key_send(
        &router,
        "GET",
        "/v1/skills?source=anthropic&page=not-a-cursor",
        &key,
        None,
    )
    .await;
    common::assert_error(
        status,
        StatusCode::BAD_REQUEST,
        &bad_cursor,
        "invalid_request_error",
        "invalid page cursor",
    );

    let (status, unknown_source) =
        key_send(&router, "GET", "/v1/skills?source=third_party", &key, None).await;
    common::assert_error(
        status,
        StatusCode::BAD_REQUEST,
        &unknown_source,
        "invalid_request_error",
        "source filter must be `custom` or `anthropic`",
    );

    let (status, other_custom) = key_send(
        &other_router,
        "GET",
        "/v1/skills?source=custom",
        &other_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{other_custom}");
    assert!(
        other_custom["data"].as_array().expect("data").is_empty(),
        "workspace list must not expose foreign skills: {other_custom}"
    );
    let (status, other_anthropic) = key_send(
        &other_router,
        "GET",
        "/v1/skills?source=anthropic",
        &other_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{other_anthropic}");
    assert_eq!(
        other_anthropic,
        json!({"data": [], "has_more": false, "next_page": null}),
        "{other_anthropic}"
    );
}

#[tokio::test]
async fn environments_and_skill_version_lists_honor_the_pinned_limit_maximum() {
    let (router, _workspace, key) = setup().await;
    let skill = upload_skill(&router, &key, "limitboundary", "limit-skill").await;
    let skill_id = skill["id"].as_str().expect("skill id").to_owned();
    for base in [
        "/v1/environments".to_owned(),
        format!("/v1/skills/{skill_id}/versions"),
    ] {
        for query in ["limit=0", "limit=1001"] {
            let (status, body) =
                key_send(&router, "GET", &format!("{base}?{query}"), &key, None).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{base}?{query}: {body}");
        }
        let (status, body) =
            key_send(&router, "GET", &format!("{base}?limit=1000"), &key, None).await;
        assert_eq!(status, StatusCode::OK, "{base}?limit=1000: {body}");
    }
}
