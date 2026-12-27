// SPDX-License-Identifier: Apache-2.0

//! Upload request rejection contracts: skill bundles must reject traversal and
//! malformed layout before anything is stored, and file uploads must reject
//! bodies that do not carry the required part.

use super::*;

/// One `multipart/form-data` part: field name, optional filename, content type,
/// and bytes.
type Part<'a> = (&'a str, Option<&'a str>, &'a str, &'a [u8]);

async fn post_multipart(
    router: &Router,
    key: &str,
    uri: &str,
    boundary: &str,
    parts: &[Part<'_>],
) -> (StatusCode, Value) {
    let response = router
        .clone()
        .oneshot(multipart_request(uri, key, boundary, parts))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).expect("json envelope"),
    )
}

const SKILL_FILE: &[u8] = b"# Skill\n";

#[tokio::test]
async fn skill_bundles_reject_unsafe_paths_and_missing_parts() {
    let (router, _workspace, key) = setup().await;
    let cases: Vec<(&str, Vec<Part<'_>>, &str)> = vec![
        (
            "no files part",
            vec![("display_title", None, "text/plain", b"Title")],
            "multipart field `files` is required",
        ),
        (
            "files part without a filename",
            vec![("files", None, "text/markdown", SKILL_FILE)],
            "each files part requires a filename",
        ),
        (
            "parent traversal",
            vec![("files", Some("../../etc/passwd"), "text/plain", SKILL_FILE)],
            "invalid skill file path",
        ),
        (
            "nested traversal",
            vec![(
                "files",
                Some("skill/../escape.md"),
                "text/plain",
                SKILL_FILE,
            )],
            "invalid skill file path",
        ),
        (
            "absolute path",
            vec![("files", Some("/etc/passwd"), "text/plain", SKILL_FILE)],
            "invalid skill file path",
        ),
        (
            "windows separator",
            vec![("files", Some("skill\\SKILL.md"), "text/plain", SKILL_FILE)],
            "invalid skill file path",
        ),
        (
            "control character",
            vec![("files", Some("skill/SKIL\tL.md"), "text/plain", SKILL_FILE)],
            "invalid skill file path",
        ),
        (
            "bare file name",
            vec![("files", Some("SKILL.md"), "text/markdown", SKILL_FILE)],
            "must be under one top-level directory",
        ),
        (
            "empty file name under a directory",
            vec![("files", Some("skill/"), "text/markdown", SKILL_FILE)],
            "must have a directory and file name",
        ),
        (
            "two top-level directories",
            vec![
                ("files", Some("alpha/SKILL.md"), "text/markdown", SKILL_FILE),
                ("files", Some("beta/SKILL.md"), "text/markdown", SKILL_FILE),
            ],
            "must share one top-level directory",
        ),
        (
            "missing SKILL.md",
            vec![
                (
                    "files",
                    Some("alpha/README.md"),
                    "text/markdown",
                    SKILL_FILE,
                ),
                ("files", Some("alpha/notes.md"), "text/markdown", SKILL_FILE),
            ],
            "must include SKILL.md",
        ),
        (
            "unexpected multipart field",
            vec![
                ("files", Some("alpha/SKILL.md"), "text/markdown", SKILL_FILE),
                ("bundle", None, "text/plain", SKILL_FILE),
            ],
            "unexpected multipart field",
        ),
    ];
    for (label, parts, message) in &cases {
        let (status, body) =
            post_multipart(&router, &key, "/v1/skills", "skillreject", parts).await;
        common::assert_error(
            status,
            StatusCode::BAD_REQUEST,
            &body,
            "invalid_request_error",
            message,
        );
        let (status, listed) = key_send(&router, "GET", "/v1/skills", &key, None).await;
        assert_eq!(status, StatusCode::OK, "{label}: {listed}");
        assert!(
            listed["data"].as_array().expect("data").is_empty(),
            "{label} must not create a skill: {listed}"
        );
    }

    // A non-multipart body is rejected before any bundle handling.
    let (status, body) = key_send(
        &router,
        "POST",
        "/v1/skills",
        &key,
        Some(json!({"files": ["alpha/SKILL.md"]})),
    )
    .await;
    common::assert_error(
        status,
        StatusCode::BAD_REQUEST,
        &body,
        "invalid_request_error",
        "boundary",
    );

    // A well-formed bundle is accepted, proving the rejections above are not
    // caused by the fixture itself.
    let (status, created) = post_multipart(
        &router,
        &key,
        "/v1/skills",
        "skillaccept",
        &[(
            "files",
            Some("alpha-skill/SKILL.md"),
            "text/markdown",
            SKILL_FILE,
        )],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["display_title"], Value::Null, "{created}");
    let (status, titled) = post_multipart(
        &router,
        &key,
        "/v1/skills",
        "skilltitle",
        &[
            ("display_title", None, "text/plain", b"Alpha Skill"),
            (
                "files",
                Some("beta-skill/SKILL.md"),
                "text/markdown",
                SKILL_FILE,
            ),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{titled}");
    assert_eq!(titled["display_title"], "Alpha Skill", "{titled}");
}

#[tokio::test]
async fn skill_version_routes_reject_the_same_unsafe_paths() {
    let (router, _workspace, key) = setup().await;
    let (status, created) = post_multipart(
        &router,
        &key,
        "/v1/skills",
        "versionbase",
        &[(
            "files",
            Some("versioned-skill/SKILL.md"),
            "text/markdown",
            SKILL_FILE,
        )],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let skill_id = created["id"].as_str().expect("skill id").to_owned();

    for (label, parts, message) in [
        (
            "traversal in a new version",
            vec![(
                "files",
                Some("versioned-skill/../../escape.md"),
                "text/plain",
                SKILL_FILE,
            )],
            "invalid skill file path",
        ),
        (
            "missing SKILL.md in a new version",
            vec![(
                "files",
                Some("versioned-skill/notes.md"),
                "text/markdown",
                SKILL_FILE,
            )],
            "must include SKILL.md",
        ),
        (
            "empty version body",
            vec![("display_title", None, "text/plain", b"untitled")],
            "multipart field `files` is required",
        ),
    ] {
        let (status, body) = post_multipart(
            &router,
            &key,
            &format!("/v1/skills/{skill_id}/versions"),
            "versionreject",
            &parts,
        )
        .await;
        common::assert_error(
            status,
            StatusCode::BAD_REQUEST,
            &body,
            "invalid_request_error",
            message,
        );
        let (status, versions) = key_send(
            &router,
            "GET",
            &format!("/v1/skills/{skill_id}/versions"),
            &key,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{label}: {versions}");
        assert_eq!(
            versions["data"].as_array().expect("data").len(),
            1,
            "{label} must not add a version: {versions}"
        );
    }
}

#[tokio::test]
async fn file_upload_requires_a_file_part_and_a_multipart_body() {
    let (router, _workspace, key) = setup().await;

    let (status, body) = post_multipart(
        &router,
        &key,
        "/v1/files",
        "filereject",
        &[("attachment", Some("notes.txt"), "text/plain", b"notes")],
    )
    .await;
    common::assert_error(
        status,
        StatusCode::BAD_REQUEST,
        &body,
        "invalid_request_error",
        "multipart field `file` is required",
    );

    let (status, body) = post_multipart(
        &router,
        &key,
        "/v1/files",
        "filerejectempty",
        &[("file", Some("empty.txt"), "text/plain", b"")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["size_bytes"], 0, "{body}");

    let (status, body) = key_send(
        &router,
        "POST",
        "/v1/files",
        &key,
        Some(json!({"name": "notes.txt", "content": "notes"})),
    )
    .await;
    common::assert_error(
        status,
        StatusCode::BAD_REQUEST,
        &body,
        "invalid_request_error",
        "boundary",
    );

    let (status, listed) = key_send(&router, "GET", "/v1/files", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(
        listed["data"].as_array().expect("data").len(),
        1,
        "{listed}"
    );
}
