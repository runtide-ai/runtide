// SPDX-License-Identifier: Apache-2.0

//! Provider reaper matching, sandbox binding verification, and full rehydration tests.

use std::io::Write as _;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::client::tests::mock_server::{Reply, Route, route};
use crate::sandbox::{
    HYDRATION_MARKER_PATH, LocalSandboxFactory, ReapedSandbox, Sandbox, SandboxBindingState,
    SandboxFactory, ToolExecution,
};

use super::fakes::{fake_factory, production_capabilities};
use super::harness::{SESSION_ID, WAIT_TIMEOUT, WORK_ID, empty_session, tool_use, work_item};
use super::runtime::{
    await_outcome, claim, claim_routes, fixture, session_routes, wait_snapshot, work,
};

fn skill_zip() -> Vec<u8> {
    let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let options = zip::write::SimpleFileOptions::default();
    writer
        .start_file("skill-one/SKILL.md", options)
        .expect("start skill");
    writer.write_all(b"# Skill").expect("write skill");
    writer.finish().expect("finish zip").into_inner()
}

fn rich_session() -> Value {
    json!({
        "id": SESSION_ID,
        "resources": [
            {"type": "file", "file_id": "file_1", "mount_path": "/data/a.txt"},
            {
                "type": "memory_store",
                "memory_store_id": "store_1",
                "mount_path": "/mnt/memory/notes",
                "access": "read_only"
            }
        ],
        "agent": {"skills": [{"type": "custom", "skill_id": "skill_1", "version": "v1"}]}
    })
}

fn rich_routes(gate: Arc<Notify>) -> Vec<Route> {
    let mut routes = vec![
        route(
            "GET",
            "/v1/files/file_1/content",
            vec![Reply::Body(200, b"file-bytes".to_vec())],
        ),
        route(
            "GET",
            "/v1/memory_stores/store_1/memories",
            vec![Reply::json(
                200,
                json!({
                    "data": [{"id": "mem_1", "path": "/a.md", "content": "mem-bytes"}],
                    "next_page": null
                }),
            )],
        ),
        route(
            "GET",
            "/v1/skills/skill_1/versions/v1",
            vec![Reply::json(200, json!({"directory": "skill-one"}))],
        ),
        route(
            "GET",
            "/v1/skills/skill_1/versions/v1/content",
            vec![Reply::Body(200, skill_zip())],
        ),
    ];
    routes.extend(claim_routes());
    routes.extend(session_routes(
        SESSION_ID,
        rich_session(),
        Reply::GatedKeepOpen(gate, vec![tool_use(1, "sevt_rehydrate", "echo rehydrate")]),
    ));
    routes
}

#[tokio::test]
async fn reaper_report_matches_live_attachment_and_rehydrates_under_same_claim() {
    let gate = Arc::new(Notify::new());
    let runtime = fixture(rich_routes(Arc::clone(&gate)), 1, Some(2), |_| {}).await;
    let (_id, done) = claim(&runtime.manager, work_item()).await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 1).await;
    let first = runtime.factory.sandboxes()[0].clone();
    assert_eq!(
        first.file("data/a.txt").as_deref(),
        Some(b"file-bytes".as_slice())
    );
    assert_eq!(
        first.file("mnt/memory/notes/a.md").as_deref(),
        Some(b"mem-bytes".as_slice())
    );
    assert!(first.file("skills/skill-one/SKILL.md").is_some());
    assert!(first.file(HYDRATION_MARKER_PATH).is_some());
    assert_eq!(
        first.read_only_roots.lock().expect("roots").as_slice(),
        &["mnt/memory/notes".to_owned()]
    );
    let claim_info = runtime.factory.claims.lock().expect("claims")[0].clone();
    let identity = first.instance_identity().expect("identity");

    runtime
        .manager
        .handle_reaper_reports(vec![ReapedSandbox {
            work_id: "unknown".to_owned(),
            claim_generation: claim_info.claim_generation,
            session_id: SESSION_ID.to_owned(),
            instance_identity: identity.clone(),
        }])
        .await;
    runtime
        .manager
        .handle_reaper_reports(vec![ReapedSandbox {
            work_id: WORK_ID.to_owned(),
            claim_generation: claim_info.claim_generation + 1,
            session_id: SESSION_ID.to_owned(),
            instance_identity: identity.clone(),
        }])
        .await;
    runtime
        .manager
        .handle_reaper_reports(vec![ReapedSandbox {
            work_id: WORK_ID.to_owned(),
            claim_generation: claim_info.claim_generation,
            session_id: "session_other".to_owned(),
            instance_identity: identity.clone(),
        }])
        .await;
    runtime
        .manager
        .handle_reaper_reports(vec![ReapedSandbox {
            work_id: WORK_ID.to_owned(),
            claim_generation: claim_info.claim_generation,
            session_id: SESSION_ID.to_owned(),
            instance_identity: "different-instance".to_owned(),
        }])
        .await;
    assert_eq!(runtime.metrics.reaper_reports(), 4);
    assert_eq!(runtime.metrics.reaper_matched(), 0);
    assert_eq!(runtime.metrics.reaper_ignored(), 4);
    assert_eq!(runtime.metrics.reaper_ignored_unmatched_count(), 2);
    assert_eq!(runtime.metrics.reaper_ignored_stale_count(), 1);
    assert_eq!(runtime.metrics.reaper_ignored_replaced_count(), 1);
    assert_eq!(runtime.metrics.reaper_ignored_inactive_count(), 0);
    let snapshot = runtime.manager.snapshot();
    assert!(!snapshot.entries[0].binding_missing);
    assert_eq!(snapshot.parked, 1);
    assert_eq!(runtime.factory.created.load(Ordering::SeqCst), 1);

    runtime
        .manager
        .handle_reaper_reports(vec![ReapedSandbox {
            work_id: WORK_ID.to_owned(),
            claim_generation: claim_info.claim_generation,
            session_id: SESSION_ID.to_owned(),
            instance_identity: identity,
        }])
        .await;
    let snapshot = wait_snapshot(&runtime.manager, |snapshot| {
        snapshot.entries[0].binding_missing
    })
    .await;
    assert_eq!(
        snapshot.entries[0].state,
        super::super::attachment::AttachmentState::Parked
    );
    assert_eq!(snapshot.parked, 1);
    assert_eq!(runtime.metrics.reaper_matched(), 1);
    assert_eq!(runtime.factory.created.load(Ordering::SeqCst), 1);

    gate.notify_one();
    wait_snapshot(&runtime.manager, |snapshot| {
        snapshot.parked == 1
            && snapshot.executing_units == 0
            && snapshot.waiting_permit == 0
            && !snapshot.entries[0].binding_missing
    })
    .await;
    assert_eq!(runtime.factory.created.load(Ordering::SeqCst), 2);
    let claims = runtime.factory.claims.lock().expect("claims").clone();
    assert_eq!(claims.len(), 2);
    assert_eq!(claims[1].work_id, claim_info.work_id);
    assert_eq!(claims[1].claim_generation, claim_info.claim_generation);
    assert_eq!(claims[1].session_id, claim_info.session_id);
    let second = runtime.factory.sandboxes()[1].clone();
    assert_eq!(second.executed(), vec!["bash echo rehydrate"]);
    assert_eq!(
        second.file("data/a.txt").as_deref(),
        Some(b"file-bytes".as_slice())
    );
    assert_eq!(
        second.file("mnt/memory/notes/a.md").as_deref(),
        Some(b"mem-bytes".as_slice())
    );
    assert!(second.file("skills/skill-one/SKILL.md").is_some());
    assert_eq!(
        second.read_only_roots.lock().expect("roots").as_slice(),
        &["mnt/memory/notes".to_owned()],
        "rehydration must not duplicate read-only mounts"
    );
    assert_eq!(runtime.factory.cleanup_calls.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.server.count("GET", "/v1/sessions/session_1"), 2);
    assert_eq!(runtime.server.count("GET", "/v1/files/file_1/content"), 2);
    assert_eq!(
        runtime
            .server
            .count("GET", "/v1/memory_stores/store_1/memories"),
        2
    );
    assert_eq!(
        runtime
            .server
            .count("GET", "/v1/skills/skill_1/versions/v1"),
        2
    );
    assert_eq!(
        runtime
            .server
            .count("POST", "/v1/sessions/session_1/events"),
        1
    );
    runtime.manager.shutdown(Duration::from_secs(2)).await;
    assert!(
        tokio::time::timeout(WAIT_TIMEOUT, done)
            .await
            .expect("outcome")
            .expect("channel")
            .error
            .is_none()
    );
    let ignored_before = runtime.metrics.reaper_ignored();
    runtime
        .manager
        .handle_reaper_reports(vec![ReapedSandbox {
            work_id: WORK_ID.to_owned(),
            claim_generation: claim_info.claim_generation,
            session_id: SESSION_ID.to_owned(),
            instance_identity: "fake-instance-1".to_owned(),
        }])
        .await;
    assert_eq!(runtime.metrics.reaper_ignored(), ignored_before + 1);
    assert_eq!(runtime.factory.cleanup_calls.load(Ordering::SeqCst), 2);
}

fn verify_routes(gate: Arc<Notify>) -> Vec<Route> {
    let session = json!({
        "id": SESSION_ID,
        "resources": [{"type": "file", "file_id": "file_1", "mount_path": "/data/a.txt"}]
    });
    let mut routes = vec![route(
        "GET",
        "/v1/files/file_1/content",
        vec![Reply::Body(200, b"file-bytes".to_vec())],
    )];
    routes.extend(claim_routes());
    routes.extend(session_routes(
        SESSION_ID,
        session,
        Reply::GatedKeepOpen(gate, vec![tool_use(1, "sevt_verify", "echo verify")]),
    ));
    routes
}

#[tokio::test]
async fn execution_verifies_missing_replaced_and_incomplete_bindings() {
    for state in [
        SandboxBindingState::Missing,
        SandboxBindingState::Replaced {
            expected: "fake-instance-1".to_owned(),
            actual: "external-container".to_owned(),
        },
        SandboxBindingState::Incomplete,
    ] {
        let gate = Arc::new(Notify::new());
        let runtime = fixture(verify_routes(Arc::clone(&gate)), 1, Some(2), |_| {}).await;
        let (_id, done) = claim(&runtime.manager, work_item()).await;
        wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 1).await;
        let first = runtime.factory.sandboxes()[0].clone();
        first.set_verify(Some(state.clone()));
        gate.notify_one();
        wait_snapshot(&runtime.manager, |snapshot| {
            snapshot.parked == 1
                && snapshot.executing_units == 0
                && snapshot.entries[0].instance_identity.as_deref() == Some("fake-instance-2")
        })
        .await;
        assert_eq!(
            runtime.factory.created.load(Ordering::SeqCst),
            2,
            "state {state:?} must re-admit the sandbox"
        );
        let second = runtime.factory.sandboxes()[1].clone();
        assert_eq!(second.executed(), vec!["bash echo verify"]);
        assert_eq!(
            second.file("data/a.txt").as_deref(),
            Some(b"file-bytes".as_slice())
        );
        assert_eq!(runtime.server.count("GET", "/v1/sessions/session_1"), 2);
        assert_eq!(
            runtime
                .server
                .count("POST", "/v1/sessions/session_1/events"),
            1
        );
        runtime.manager.shutdown(Duration::from_secs(2)).await;
        let outcome = tokio::time::timeout(WAIT_TIMEOUT, done)
            .await
            .expect("outcome")
            .expect("channel");
        assert!(outcome.error.is_none(), "{state:?}");
    }
}

#[tokio::test]
async fn mid_tool_sandbox_disappearance_is_an_error_result_and_not_replayed() {
    let gate = Arc::new(Notify::new());
    let runtime = fixture(verify_routes(Arc::clone(&gate)), 1, Some(2), |_| {}).await;
    runtime
        .factory
        .set_execution(ToolExecution::error("sandbox disappeared mid-tool"));
    let (_id, done) = claim(&runtime.manager, work_item()).await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 1).await;
    gate.notify_one();
    runtime
        .server
        .await_request_count("POST", "/v1/sessions/session_1/events", 1)
        .await;
    wait_snapshot(&runtime.manager, |snapshot| {
        snapshot.parked == 1 && snapshot.executing_units == 0
    })
    .await;
    let posted = runtime
        .server
        .matching("POST", "/v1/sessions/session_1/events");
    assert_eq!(posted.len(), 1);
    assert_eq!(posted[0].json()["events"][0]["is_error"], true);
    assert_eq!(runtime.factory.created.load(Ordering::SeqCst), 1);
    let sandbox = runtime.factory.sandboxes()[0].clone();
    assert_eq!(sandbox.executed().len(), 1, "tool must not be replayed");
    runtime.manager.shutdown(Duration::from_secs(2)).await;
    assert!(
        tokio::time::timeout(WAIT_TIMEOUT, done)
            .await
            .expect("outcome")
            .expect("channel")
            .error
            .is_none()
    );
}

#[tokio::test]
async fn reaped_parked_cleanup_and_empty_provider_reaper_reports() {
    let routes = verify_routes(Arc::new(Notify::new()));
    let runtime = fixture(routes, 1, Some(2), |_| {}).await;
    let (_id, done) = claim(&runtime.manager, work_item()).await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 1).await;
    let claim_info = runtime.factory.claims.lock().expect("claims")[0].clone();
    let sandbox = runtime.factory.sandboxes()[0].clone();
    let identity = sandbox.instance_identity().expect("identity");
    runtime
        .manager
        .handle_reaper_reports(vec![ReapedSandbox {
            work_id: claim_info.work_id.clone(),
            claim_generation: claim_info.claim_generation,
            session_id: claim_info.session_id.clone(),
            instance_identity: identity,
        }])
        .await;
    runtime.manager.shutdown(Duration::from_secs(2)).await;
    assert!(
        tokio::time::timeout(WAIT_TIMEOUT, done)
            .await
            .expect("outcome")
            .expect("channel")
            .error
            .is_none()
    );
    assert_eq!(runtime.metrics.cleanup_failures(), 0);
    assert_eq!(runtime.metrics.reaper_matched(), 1);
    assert_eq!(runtime.factory.cleanup_calls.load(Ordering::SeqCst), 1);

    assert!(
        LocalSandboxFactory::default()
            .reap_idle()
            .await
            .expect("local reap")
            .is_empty()
    );
    let (factory, _created, _cleaned) = fake_factory(production_capabilities());
    assert!(factory.reap_idle().await.expect("fake reap").is_empty());
}

#[tokio::test]
async fn reaper_matches_same_work_by_claim_generation_when_generations_coexist() {
    let mut routes = claim_routes();
    routes.extend(session_routes(
        SESSION_ID,
        empty_session(),
        Reply::KeepOpen(Vec::new()),
    ));
    let runtime = fixture(routes, 1, Some(3), |_| {}).await;
    let (first_id, done_one) = claim(&runtime.manager, work("work_1", SESSION_ID, "token_1")).await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 1).await;
    let (second_id, done_two) =
        claim(&runtime.manager, work("work_1", SESSION_ID, "token_2")).await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 2).await;
    let claims = runtime.factory.claims.lock().expect("claims").clone();
    assert_eq!(claims.len(), 2);
    assert_eq!(claims[0].work_id, claims[1].work_id);
    assert!(claims[1].claim_generation > claims[0].claim_generation);
    let first_identity = runtime.factory.sandboxes()[0]
        .instance_identity()
        .expect("first identity");
    let second_identity = runtime.factory.sandboxes()[1]
        .instance_identity()
        .expect("second identity");

    runtime
        .manager
        .handle_reaper_reports(vec![ReapedSandbox {
            work_id: claims[1].work_id.clone(),
            claim_generation: claims[1].claim_generation,
            session_id: SESSION_ID.to_owned(),
            instance_identity: second_identity.clone(),
        }])
        .await;
    let snapshot = runtime.manager.snapshot();
    assert_eq!(runtime.metrics.reaper_matched(), 1);
    assert!(
        snapshot
            .entries
            .iter()
            .find(|entry| entry.id == second_id)
            .expect("second entry")
            .binding_missing
    );
    assert!(
        !snapshot
            .entries
            .iter()
            .find(|entry| entry.id == first_id)
            .expect("first entry")
            .binding_missing
    );

    runtime
        .manager
        .handle_reaper_reports(vec![ReapedSandbox {
            work_id: claims[0].work_id.clone(),
            claim_generation: claims[0].claim_generation,
            session_id: SESSION_ID.to_owned(),
            instance_identity: first_identity,
        }])
        .await;
    let snapshot = runtime.manager.snapshot();
    assert_eq!(runtime.metrics.reaper_matched(), 2);
    assert!(
        snapshot
            .entries
            .iter()
            .find(|entry| entry.id == first_id)
            .expect("first entry")
            .binding_missing
    );

    runtime
        .manager
        .handle_reaper_reports(vec![ReapedSandbox {
            work_id: claims[1].work_id.clone(),
            claim_generation: claims[1].claim_generation + 1,
            session_id: SESSION_ID.to_owned(),
            instance_identity: second_identity,
        }])
        .await;
    assert_eq!(runtime.metrics.reaper_matched(), 2);
    assert_eq!(runtime.metrics.reaper_ignored_stale_count(), 1);

    runtime.manager.shutdown(Duration::from_secs(2)).await;
    assert!(matches!(
        await_outcome(done_one).await,
        Ok(super::super::attachment::SessionEnd::Stopped)
    ));
    assert!(matches!(
        await_outcome(done_two).await,
        Ok(super::super::attachment::SessionEnd::Stopped)
    ));
}
