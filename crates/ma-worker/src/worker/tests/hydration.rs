// SPDX-License-Identifier: Apache-2.0

//! Session resource hydration failure branches.
//!
//! Hydration runs before the model sees the sandbox: a resource whose reference was detached
//! (its attached file or memory store was deleted) is skipped without failing admission, while a
//! resource whose content fetch or layout is invalid fails the claim with a typed error and never
//! leaves a half-written file or a partial skill tree behind.

use std::sync::Arc;

use ma_api::resources::MAX_MEMORY_CONTENT_BYTES;
use serde_json::{Value, json};

use crate::client::WorkerError;
use crate::client::tests::mock_server::{MockServer, Reply, Route};
use crate::sandbox::{LocalSandbox, LocalSandboxOptions, Sandbox};

use super::harness::*;

async fn local_sandbox(label: &str) -> LocalSandbox {
    LocalSandbox::create(temp_work_root(label), LocalSandboxOptions::default())
        .await
        .expect("local sandbox")
}

fn session(resources: Value, skills: Option<Value>) -> Value {
    match skills {
        Some(skills) => {
            json!({"id": SESSION_ID, "resources": resources, "agent": {"skills": skills}})
        }
        None => json!({"id": SESSION_ID, "resources": resources}),
    }
}

/// Runs one claimed session with `session` plus `extra` routes, and reports the outcome together
/// with the sandbox it hydrated into.
async fn hydrate(
    label: &str,
    session: Value,
    extra: Vec<Route>,
) -> (MockServer, Result<String, WorkerError>, Arc<LocalSandbox>) {
    let mut routes = vec![
        route(
            "GET",
            "/v1/sessions/session_1",
            vec![Reply::json(200, session)],
        ),
        route(
            "GET",
            "/v1/sessions/session_1/events",
            vec![Reply::json(200, json!({"data": []}))],
        ),
    ];
    routes.extend(extra);
    routes.extend(claim_lifecycle_routes());
    routes.push(stream_route(vec![Reply::Stream(vec![terminated(1)])]));
    let server = MockServer::start(routes).await;
    let worker = dev_worker(|_| {});
    let sandbox = Arc::new(local_sandbox(label).await);
    let outcome = match drive_claimed_session(&worker, &server, sandbox.clone()).await {
        Ok(end) => Ok(outcome(&end).to_owned()),
        Err(error) => Err(error),
    };
    (server, outcome, sandbox)
}

fn skill_zip(raw_directory: &str) -> Vec<u8> {
    use std::io::Write as _;

    let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let options = zip::write::SimpleFileOptions::default();
    writer
        .start_file(format!("{raw_directory}/SKILL.md"), options)
        .expect("start file");
    writer.write_all(b"# Skill body").expect("write skill");
    writer.finish().expect("finish zip").into_inner()
}

/// Paths of every request whose path contains `needle`.
fn paths_containing(server: &MockServer, needle: &str) -> Vec<String> {
    server
        .requests()
        .iter()
        .filter(|request| request.path.contains(needle))
        .map(|request| request.path.clone())
        .collect()
}

#[tokio::test]
async fn file_resource_without_a_file_id_is_skipped() {
    let (server, outcome, sandbox) = hydrate(
        "missing-id",
        session(json!([{"type": "file", "mount_path": "/data/a.txt"}]), None),
        vec![],
    )
    .await;
    assert_eq!(
        outcome.expect("detached file must not fail admission"),
        "terminated"
    );
    assert!(
        !sandbox.workdir().join("data/a.txt").exists(),
        "no partial file may be created"
    );
    assert!(
        paths_containing(&server, "/files/").is_empty(),
        "a detached file reference must not fetch file content"
    );
}

#[tokio::test]
async fn memory_store_resource_without_a_store_id_is_skipped() {
    let (server, outcome, sandbox) = hydrate(
        "missing-store-id",
        session(
            json!([{
                "type": "memory_store",
                "mount_path": "/mnt/memory/notes",
                "access": "read_write"
            }]),
            None,
        ),
        vec![],
    )
    .await;
    assert_eq!(
        outcome.expect("detached memory store must not fail admission"),
        "terminated"
    );
    assert!(
        !sandbox.workdir().join("mnt/memory/notes").exists(),
        "no partial memory mount may be created"
    );
    assert!(
        paths_containing(&server, "/memory_stores/").is_empty(),
        "a detached memory store reference must not fetch memories"
    );
}

#[tokio::test]
async fn file_resource_without_a_mount_path_is_rejected() {
    let (_server, outcome, _sandbox) = hydrate(
        "missing-mount",
        session(json!([{"type": "file", "file_id": "file_1"}]), None),
        vec![],
    )
    .await;
    let error = match outcome {
        Err(error) => error,
        Ok(end) => panic!("hydration must reject a file resource without a mount, got {end}"),
    };
    assert!(error.to_string().contains("missing mount_path"), "{error}");
}

#[tokio::test]
async fn deleted_attached_file_fails_the_claim_without_writing() {
    let extra = vec![route(
        "GET",
        "/v1/files/file_1/content",
        vec![Reply::envelope(404, "not_found_error", "file was deleted")],
    )];
    let (server, outcome, sandbox) = hydrate(
        "deleted-file",
        session(
            json!([{"type": "file", "file_id": "file_1", "mount_path": "/data/a.txt"}]),
            None,
        ),
        extra,
    )
    .await;
    let error = match outcome {
        Err(error) => error,
        Ok(end) => panic!("a 404 attachment must fail the claim, got {end}"),
    };
    assert_eq!(error.status(), Some(404));
    assert!(
        error.is_session_fatal(),
        "a deleted attachment makes the claim unusable"
    );
    assert!(
        !sandbox.workdir().join("data/a.txt").exists(),
        "no half-written attachment may remain"
    );
    assert_eq!(server.count("GET", "/v1/files/file_1/content"), 1);
    assert_eq!(
        server.count("GET", "*/events/stream"),
        0,
        "the session must not start streaming when hydration failed"
    );
}

#[tokio::test]
async fn attached_file_is_written_to_its_mount() {
    let extra = vec![route(
        "GET",
        "/v1/files/file_1/content",
        vec![Reply::Body(200, b"attached bytes".to_vec())],
    )];
    let (_server, outcome, sandbox) = hydrate(
        "attached-file",
        session(
            json!([{"type": "file", "file_id": "file_1", "mount_path": "/data/a.txt"}]),
            None,
        ),
        extra,
    )
    .await;
    assert_eq!(outcome.expect("hydrated"), "terminated");
    assert_eq!(
        std::fs::read(sandbox.workdir().join("data/a.txt")).expect("attachment"),
        b"attached bytes"
    );
}

#[tokio::test]
async fn attached_file_mount_under_workspace_prefix_is_written_once() {
    let extra = vec![route(
        "GET",
        "/v1/files/file_1/content",
        vec![Reply::Body(200, b"workspace bytes".to_vec())],
    )];
    let (_server, outcome, sandbox) = hydrate(
        "workspace-file",
        session(
            json!([{
                "type": "file",
                "file_id": "file_1",
                "mount_path": "/workspace/repo/a.txt"
            }]),
            None,
        ),
        extra,
    )
    .await;
    assert_eq!(outcome.expect("hydrated"), "terminated");
    assert_eq!(
        std::fs::read(sandbox.workdir().join("repo/a.txt")).expect("canonical attachment"),
        b"workspace bytes"
    );
    assert!(
        !sandbox.workdir().join("workspace").exists(),
        "/workspace/repo must not become workspace/repo under the root"
    );
}

#[tokio::test]
async fn unknown_resource_type_is_skipped_without_failing_the_session() {
    let (server, outcome, _sandbox) = hydrate(
        "unknown-resource",
        session(
            json!([{"type": "postgres_database", "name": "analytics"}]),
            None,
        ),
        vec![],
    )
    .await;
    assert_eq!(outcome.expect("session ran"), "terminated");
    // Nothing outside the session lifecycle is contacted for an unknown resource kind.
    let paths: Vec<String> = server
        .requests()
        .iter()
        .map(|request| request.path.clone())
        .filter(|path| path.starts_with("/v1/sessions/"))
        .collect();
    assert_eq!(
        paths,
        vec![
            "/v1/sessions/session_1".to_owned(),
            "/v1/sessions/session_1/events".to_owned(),
            "/v1/sessions/session_1/events/stream".to_owned(),
        ]
    );
}

#[tokio::test]
async fn non_scalar_skill_version_is_rejected_without_a_request() {
    let (_server, outcome, _sandbox) = hydrate(
        "bad-skill-version",
        session(
            json!([]),
            Some(json!([{"skill_id": "skill_1", "version": true}])),
        ),
        vec![],
    )
    .await;
    let error = match outcome {
        Err(error) => error,
        Ok(end) => panic!("a boolean skill version must be rejected, got {end}"),
    };
    assert!(
        error.to_string().contains("skill version must be a string"),
        "{error}"
    );
    assert!(
        paths_containing(&_server, "/versions/").is_empty(),
        "an unusable version must not be fetched"
    );
}

#[tokio::test]
async fn missing_and_numeric_skill_versions_resolve_to_the_requested_segment() {
    for (skill, segment) in [
        (json!({"skill_id": "skill_1"}), "latest"),
        (json!({"skill_id": "skill_1", "version": 3}), "3"),
        (json!({"skill_id": "skill_1", "version": "v2"}), "v2"),
    ] {
        let extra = vec![
            route(
                "GET",
                format!("/v1/skills/skill_1/versions/{segment}"),
                vec![Reply::json(
                    200,
                    json!({"skill_id": "skill_1", "version": segment, "directory": "search-tool"}),
                )],
            ),
            route(
                "GET",
                format!("/v1/skills/skill_1/versions/{segment}/content"),
                vec![Reply::Body(200, skill_zip("search-tool"))],
            ),
        ];
        let (server, outcome, sandbox) = hydrate(
            &format!("skill-{segment}"),
            session(json!([]), Some(json!([skill]))),
            extra,
        )
        .await;
        assert_eq!(
            outcome.expect("skill hydrated"),
            "terminated",
            "segment {segment}"
        );
        let metadata = paths_containing(&server, &format!("/versions/{segment}"));
        assert_eq!(
            metadata,
            vec![
                format!("/v1/skills/skill_1/versions/{segment}"),
                format!("/v1/skills/skill_1/versions/{segment}/content"),
            ],
            "version {segment} must be requested verbatim"
        );
        let skill_file = sandbox
            .workdir()
            .join("skills")
            .join("search-tool")
            .join("SKILL.md");
        assert!(
            skill_file.exists(),
            "skill {segment} should be extracted to {}",
            skill_file.display()
        );
    }
}

#[tokio::test]
async fn missing_skill_version_metadata_stops_hydration() {
    let extra = vec![route(
        "GET",
        "/v1/skills/skill_1/versions/latest",
        vec![Reply::envelope(
            404,
            "not_found_error",
            "skill version was deleted",
        )],
    )];
    let (server, outcome, sandbox) = hydrate(
        "deleted-skill",
        session(json!([]), Some(json!([{"skill_id": "skill_1"}]))),
        extra,
    )
    .await;
    let error = match outcome {
        Err(error) => error,
        Ok(end) => panic!("a deleted skill version must fail hydration, got {end}"),
    };
    assert_eq!(error.status(), Some(404));
    assert!(
        paths_containing(&server, "/content").is_empty(),
        "the bundle must not be downloaded when metadata failed"
    );
    assert!(
        !sandbox.workdir().join("skills").exists(),
        "no partial skill tree may be created"
    );
}

#[tokio::test]
async fn anthropic_and_unidentified_skills_are_skipped() {
    let skills = json!([
        {"type": "anthropic", "skill_id": "skill_pdf"},
        {"name": "not a skill reference"},
    ]);
    let (server, outcome, _sandbox) =
        hydrate("skipped-skills", session(json!([]), Some(skills)), vec![]).await;
    assert_eq!(outcome.expect("session ran"), "terminated");
    assert!(paths_containing(&server, "/versions/").is_empty());
}

#[tokio::test]
async fn final_memory_sync_timeout_surfaces_as_a_memory_sync_error() {
    // The sandbox holds a file the store has never seen, so the final sync must POST it. The
    // control plane never answers, and the bounded final-sync window turns that into a typed
    // memory-sync error instead of an unbounded shutdown.
    let extra = vec![
        route(
            "GET",
            "/v1/memory_stores/store_1/memories",
            vec![Reply::json(
                200,
                json!({"data": [{"id": "mem_1", "path": "/a.md", "content": "original"}], "next_page": null}),
            )],
        ),
        route(
            "POST",
            "/v1/memory_stores/store_1/memories",
            vec![Reply::Hang],
        ),
    ];
    let session = json!({
        "id": SESSION_ID,
        "resources": [{
            "type": "memory_store",
            "memory_store_id": "store_1",
            "mount_path": "/mnt/memory/notes",
            "access": "read_write",
        }],
    });
    let mut routes = vec![
        route(
            "GET",
            "/v1/sessions/session_1",
            vec![Reply::json(200, session)],
        ),
        route(
            "GET",
            "/v1/sessions/session_1/events",
            vec![Reply::json(200, json!({"data": []}))],
        ),
    ];
    routes.extend(extra);
    routes.extend(claim_lifecycle_routes());
    routes.push(stream_route(vec![Reply::Stream(vec![terminated(1)])]));
    let server = MockServer::start(routes).await;
    let worker = dev_worker(|_| {});
    let sandbox = Arc::new(local_sandbox("final-sync").await);
    sandbox
        .write_file("mnt/memory/notes/new.md", b"written by the agent")
        .await
        .expect("stage local memory");
    let error = match drive_claimed_session(&worker, &server, sandbox.clone()).await {
        Ok(end) => panic!("a hanging sync must time out, got {}", outcome(&end)),
        Err(error) => error,
    };
    match error {
        WorkerError::MemorySync(message) => assert!(message.contains("timed out"), "{message}"),
        other => panic!("expected a memory sync error, got {other}"),
    }
    assert_eq!(
        server.count("POST", "/v1/memory_stores/store_1/memories"),
        1
    );
}

#[tokio::test]
async fn memory_store_full_page_larger_than_default_json_cap_hydrates() {
    let content = "\u{1}".repeat(MAX_MEMORY_CONTENT_BYTES);
    let data: Vec<Value> = (0..20)
        .map(|index| {
            json!({
                "id": format!("mem_{index}"),
                "path": format!("/notes/{index}.md"),
                "content": content,
            })
        })
        .collect();
    let extra = vec![route(
        "GET",
        "/v1/memory_stores/store_1/memories",
        vec![Reply::json(200, json!({"data": data, "next_page": null}))],
    )];
    let session = json!({
        "id": SESSION_ID,
        "resources": [{
            "type": "memory_store",
            "memory_store_id": "store_1",
            "mount_path": "/mnt/memory/notes",
            "access": "read_write",
        }],
    });
    let (server, outcome, sandbox) = hydrate("memory-large-page", session, extra).await;
    assert_eq!(
        outcome.expect("a large legal memory page must hydrate"),
        "terminated"
    );
    let requests = server.matching("GET", "/v1/memory_stores/store_1/memories");
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert!(
        requests[0].query.contains("limit=20"),
        "memory list page must stay within the read budget: {}",
        requests[0].query
    );
    assert!(
        requests[0].query.contains("view=full"),
        "{}",
        requests[0].query
    );
    let written = tokio::fs::read_to_string(sandbox.workdir().join("mnt/memory/notes/notes/0.md"))
        .await
        .expect("hydrated memory file");
    assert_eq!(written, content);
}

#[tokio::test]
async fn multiagent_roster_skills_hydrate_as_deduplicated_union() {
    let session = json!({
        "id": SESSION_ID,
        "resources": [],
        "agent": {
            "skills": [{"type": "custom", "skill_id": "skill_a", "version": "1"}],
            "multiagent": {
                "type": "multiagent_20261001",
                "subagents": {
                    "type": "enabled",
                    "inline_agents": {"type": "enabled"},
                    "predefined_agents": [{
                        "type": "agent",
                        "id": "agt_sub",
                        "version": 1,
                        "name": "Sub",
                        "description": null,
                        "model": {"id": "claude-sonnet-4-6"},
                        "system": "",
                        "tools": [],
                        "mcp_servers": [],
                        "skills": [
                            {"type": "custom", "skill_id": "skill_a", "version": "1"},
                            {"type": "custom", "skill_id": "skill_b", "version": "2"}
                        ],
                        "execution_identity": {"type": "service_account"}
                    }]
                },
                "workflows": {"type": "disabled"},
                "advisor": {"type": "disabled"}
            }
        }
    });
    let extra = vec![
        route(
            "GET",
            "/v1/skills/skill_a/versions/1",
            vec![Reply::json(200, json!({"directory": "skill_a"}))],
        ),
        route(
            "GET",
            "/v1/skills/skill_a/versions/1/content",
            vec![Reply::Body(200, skill_zip("skill_a"))],
        ),
        route(
            "GET",
            "/v1/skills/skill_b/versions/2",
            vec![Reply::json(200, json!({"directory": "skill_b"}))],
        ),
        route(
            "GET",
            "/v1/skills/skill_b/versions/2/content",
            vec![Reply::Body(200, skill_zip("skill_b"))],
        ),
    ];
    let (server, outcome, sandbox) = hydrate("multiagent-skills-union", session, extra).await;
    assert_eq!(
        outcome.expect("union hydration should succeed"),
        "terminated"
    );
    assert_eq!(server.count("GET", "/v1/skills/skill_a/versions/1"), 1);
    assert_eq!(server.count("GET", "/v1/skills/skill_b/versions/2"), 1);
    assert!(sandbox.workdir().join("skills/skill_a/SKILL.md").exists());
    assert!(sandbox.workdir().join("skills/skill_b/SKILL.md").exists());
}

#[tokio::test]
async fn multiagent_roster_conflicting_skill_versions_fail_closed() {
    let session = json!({
        "id": SESSION_ID,
        "resources": [],
        "agent": {
            "skills": [{"type": "custom", "skill_id": "skill_a", "version": "1"}],
            "multiagent": {
                "type": "multiagent_20261001",
                "subagents": {
                    "type": "enabled",
                    "inline_agents": {"type": "enabled"},
                    "predefined_agents": [{
                        "type": "agent",
                        "id": "agt_sub",
                        "version": 1,
                        "name": "Sub",
                        "description": null,
                        "model": {"id": "claude-sonnet-4-6"},
                        "system": "",
                        "tools": [],
                        "mcp_servers": [],
                        "skills": [{"type": "custom", "skill_id": "skill_a", "version": "2"}],
                        "execution_identity": {"type": "service_account"}
                    }]
                },
                "workflows": {"type": "disabled"},
                "advisor": {"type": "disabled"}
            }
        }
    });
    let (_server, outcome, sandbox) = hydrate("multiagent-skills-conflict", session, vec![]).await;
    let error = outcome.expect_err("conflicting versions must fail closed");
    assert!(
        matches!(error, WorkerError::InvalidResponse(ref msg) if msg.contains("conflicting versions")),
        "unexpected error: {error}"
    );
    assert!(!sandbox.workdir().join("skills").exists());
}
