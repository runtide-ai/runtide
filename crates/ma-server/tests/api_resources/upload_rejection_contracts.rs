// SPDX-License-Identifier: Apache-2.0

//! Upload request rejection contracts: skill bundles must reject traversal and
//! malformed layout before anything is stored, and file uploads must reject
//! bodies that do not carry the required part.

use ma_api::media::normalize_file_upload_metadata;
use ma_api::resources::{MAX_SKILL_BUNDLE_ENTRIES, MAX_SKILL_ENTRY_BYTES, validate_skill_bundle};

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

#[tokio::test]
async fn skill_bundles_enforce_entry_limits_duplicates_and_title_bounds() {
    let (router, _workspace, key) = setup().await;

    let oversized_names: Vec<String> = std::iter::once("oversized-skill/SKILL.md".to_owned())
        .chain((0..MAX_SKILL_BUNDLE_ENTRIES).map(|index| format!("oversized-skill/f{index}.txt")))
        .collect();
    let oversized_parts: Vec<Part<'_>> = oversized_names
        .iter()
        .map(|name| ("files", Some(name.as_str()), "text/plain", b"x" as &[u8]))
        .collect();
    let (status, body) = post_multipart(
        &router,
        &key,
        "/v1/skills",
        "skilltoomany",
        &oversized_parts,
    )
    .await;
    common::assert_error(
        status,
        StatusCode::BAD_REQUEST,
        &body,
        "invalid_request_error",
        "too many entries",
    );

    for (label, boundary, parts) in [
        (
            "case-insensitive duplicate",
            "skilldupcases",
            vec![
                (
                    "files",
                    Some("dup-skill/SKILL.md"),
                    "text/markdown",
                    SKILL_FILE,
                ),
                (
                    "files",
                    Some("dup-skill/readme.md"),
                    "text/plain",
                    b"one" as &[u8],
                ),
                ("files", Some("dup-skill/README.md"), "text/plain", b"two"),
            ],
        ),
        (
            "empty-segment duplicate",
            "skilldupsegments",
            vec![
                (
                    "files",
                    Some("segment-skill/SKILL.md"),
                    "text/markdown",
                    SKILL_FILE,
                ),
                (
                    "files",
                    Some("segment-skill//notes.md"),
                    "text/plain",
                    b"one",
                ),
                (
                    "files",
                    Some("segment-skill/notes.md"),
                    "text/plain",
                    b"two",
                ),
            ],
        ),
    ] {
        let (status, body) = post_multipart(&router, &key, "/v1/skills", boundary, &parts).await;
        common::assert_error(
            status,
            StatusCode::BAD_REQUEST,
            &body,
            "invalid_request_error",
            "duplicate paths",
        );
        let (status, listed) = key_send(&router, "GET", "/v1/skills", &key, None).await;
        assert_eq!(status, StatusCode::OK, "{label}: {listed}");
        assert!(
            listed["data"].as_array().expect("data").is_empty(),
            "{label} must not create a skill: {listed}"
        );
    }

    let long_title = "t".repeat(256);
    let (status, body) = post_multipart(
        &router,
        &key,
        "/v1/skills",
        "skilllongtitle",
        &[
            (
                "files",
                Some("titled-skill/SKILL.md"),
                "text/markdown",
                SKILL_FILE,
            ),
            ("display_title", None, "text/plain", long_title.as_bytes()),
        ],
    )
    .await;
    common::assert_error(
        status,
        StatusCode::BAD_REQUEST,
        &body,
        "invalid_request_error",
        "display_title must be at most",
    );

    assert!(matches!(
        validate_skill_bundle(&[(
            "too-big-skill/SKILL.md",
            MAX_SKILL_ENTRY_BYTES.saturating_add(1)
        )]),
        Err(ma_api::resources::SkillBundleError::EntryTooLarge(_))
    ));
    assert!(matches!(
        validate_skill_bundle(&[
            ("too-big-skill/SKILL.md", MAX_SKILL_ENTRY_BYTES),
            ("too-big-skill/a.md", MAX_SKILL_ENTRY_BYTES),
            ("too-big-skill/b.md", MAX_SKILL_ENTRY_BYTES),
            ("too-big-skill/c.md", MAX_SKILL_ENTRY_BYTES),
            ("too-big-skill/d.md", 1),
        ]),
        Err(ma_api::resources::SkillBundleError::BundleTooLarge(_))
    ));
}

#[tokio::test]
async fn skill_uploads_reject_colliding_sanitized_directories() {
    let (router, _workspace, key) = setup().await;
    let (status, first) = post_multipart(
        &router,
        &key,
        "/v1/skills",
        "skillcollision1",
        &[(
            "files",
            Some("collision-dir/SKILL.md"),
            "text/markdown",
            SKILL_FILE,
        )],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let skill_id = first["id"].as_str().expect("skill id").to_owned();

    for boundary in ["skillcollision2", "skillcollision3"] {
        let (status, body) = post_multipart(
            &router,
            &key,
            "/v1/skills",
            boundary,
            &[(
                "files",
                Some("Collision-Dir/SKILL.md"),
                "text/markdown",
                SKILL_FILE,
            )],
        )
        .await;
        common::assert_error(
            status,
            StatusCode::CONFLICT,
            &body,
            "conflict_error",
            "already used by another skill",
        );
    }

    // Versions of the same skill may keep the same directory.
    let (status, version) = post_multipart(
        &router,
        &key,
        &format!("/v1/skills/{skill_id}/versions"),
        "skillcollisionversion",
        &[(
            "files",
            Some("collision-dir/SKILL.md"),
            "text/markdown",
            SKILL_FILE,
        )],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{version}");
}

#[tokio::test]
async fn file_upload_metadata_is_bounded_and_normalized() {
    let (router, _workspace, key) = setup().await;

    for (label, filename, content_type, message) in [
        (
            "long filename",
            "a".repeat(256),
            "text/plain".to_owned(),
            "filename must be at most",
        ),
        (
            "long mime type",
            "ok.txt".to_owned(),
            format!("text/{}", "a".repeat(251)),
            "mime_type must be at most",
        ),
    ] {
        let parts = [(
            "file",
            Some(filename.as_str()),
            content_type.as_str(),
            b"x" as &[u8],
        )];
        let (status, body) =
            post_multipart(&router, &key, "/v1/files", "filemetareject", &parts).await;
        common::assert_error(
            status,
            StatusCode::BAD_REQUEST,
            &body,
            "invalid_request_error",
            message,
        );
        assert_eq!(status, StatusCode::BAD_REQUEST, "{label}");
    }

    let (status, created) = post_multipart(
        &router,
        &key,
        "/v1/files",
        "filemetanormalize",
        &[(
            "file",
            Some("dir/evil\\name.txt"),
            "Text/Plain; Charset=UTF-8",
            b"content" as &[u8],
        )],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["filename"], "dir_evil_name.txt", "{created}");
    assert_eq!(created["mime_type"], "text/plain", "{created}");

    assert_eq!(
        normalize_file_upload_metadata("dir/evil\\name.txt", "Text/Plain; Charset=UTF-8")
            .expect("normalized metadata"),
        ("dir_evil_name.txt".to_owned(), "text/plain".to_owned())
    );
    assert!(normalize_file_upload_metadata("bad\tname.txt", "text/plain").is_err());
    assert!(normalize_file_upload_metadata("ok.txt", "text/plain\n").is_err());
    assert!(normalize_file_upload_metadata("ok.txt", "").is_ok());
}
