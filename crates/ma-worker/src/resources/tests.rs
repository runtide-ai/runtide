// SPDX-License-Identifier: Apache-2.0

use super::*;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn mount(path: &str) -> Value {
    json!({"type": "file", "mount_path": path})
}

#[test]
fn mount_paths_normalize_under_the_workspace_root() {
    assert_eq!(
        normalize_mount_root("/workspace/repo").expect("workspace"),
        "repo"
    );
    assert_eq!(normalize_mount_root("/repo").expect("absolute"), "repo");
    assert_eq!(
        normalize_mount_root("/data/a.txt").expect("data"),
        "data/a.txt"
    );
    assert_eq!(
        normalize_mount_root("mnt/memory/ro").expect("relative"),
        "mnt/memory/ro"
    );
    assert_eq!(
        normalize_mount_root("/workspace/mnt/memory/ro").expect("workspace mount"),
        "mnt/memory/ro"
    );
    for invalid in ["", "/workspace", "/", "/workspace/..", "/workspace/a\0b"] {
        assert!(
            normalize_mount_root(invalid).is_err(),
            "{invalid:?} should be rejected"
        );
    }
}

#[test]
fn resource_mounts_reject_reserved_internal_paths() {
    for path in [
        "skills",
        "skills/my-skill",
        "/SKILLS/demo",
        ".tmp",
        ".TMP/cache",
        "/workspace/skills",
        "/workspace/.tmp",
    ] {
        assert!(
            validate_resource_mounts(&[mount(path)]).is_err(),
            "{path} should be rejected"
        );
    }
    assert!(validate_resource_mounts(&[mount("/mnt/my-skill")]).is_ok());
    assert!(validate_resource_mounts(&[mount("/mnt/.tmp-data")]).is_ok());
}

#[test]
fn resource_mounts_detect_overlap_after_workspace_normalization() {
    assert!(validate_resource_mounts(&[mount("/workspace/repo"), mount("/repo")]).is_err());
    assert!(
        validate_resource_mounts(&[mount("/workspace/repo"), mount("/workspace/repo/sub")])
            .is_err()
    );
    assert!(validate_resource_mounts(&[mount("/data/a.txt"), mount("data/a.txt")]).is_err());
    assert!(validate_resource_mounts(&[mount("/A/B"), mount("/a/b")]).is_err());
    assert!(validate_resource_mounts(&[mount("/A"), mount("/B")]).is_ok());
    assert!(validate_resource_mounts(&[mount("/workspace-one"), mount("/workspace-two")]).is_ok());
}

async fn serve_file_once(body: &'static [u8]) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut request = [0u8; 4096];
        let _ = stream.read(&mut request).await;
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream
            .write_all(header.as_bytes())
            .await
            .expect("write header");
        stream.write_all(body).await.expect("write body");
    });
    (format!("http://{addr}"), task)
}

#[tokio::test]
async fn hydrate_file_uses_canonical_workspace_display_path() {
    let (base_url, server) = serve_file_once(b"attached bytes").await;
    let root = std::env::temp_dir().join(format!("ma-worker-file-mount-{}", uuid::Uuid::now_v7()));
    let sandbox =
        crate::sandbox::LocalSandbox::create(root, crate::sandbox::LocalSandboxOptions::default())
            .await
            .expect("sandbox");
    let client = WorkerClient::new(&base_url).expect("client");
    let resource = json!({
        "type": "file",
        "file_id": "file_1",
        "mount_path": "/workspace/repo/file.txt"
    });
    let (_stop_tx, mut stop_rx) = watch::channel(false);
    hydrate_file(&client, &resource, "token", &sandbox, &mut stop_rx)
        .await
        .expect("hydrate");
    assert_eq!(
        tokio::fs::read(sandbox.workdir().join("repo/file.txt"))
            .await
            .expect("canonical path"),
        b"attached bytes"
    );
    assert!(
        tokio::fs::metadata(sandbox.workdir().join("workspace"))
            .await
            .is_err(),
        "/workspace/repo must not become workspace/repo under the root"
    );
    server.await.expect("server");
    let _ = sandbox.cleanup().await;
}

#[tokio::test]
async fn hydrate_file_cancels_inflight_download_on_stop() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let accepted = std::sync::Arc::new(tokio::sync::Notify::new());
    let accepted_clone = accepted.clone();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut buffer = [0u8; 1024];
        let _ = stream.read(&mut buffer).await;
        accepted_clone.notify_one();
        std::future::pending::<()>().await;
    });
    let root = std::env::temp_dir().join(format!("ma-worker-file-cancel-{}", uuid::Uuid::now_v7()));
    let sandbox =
        crate::sandbox::LocalSandbox::create(root, crate::sandbox::LocalSandboxOptions::default())
            .await
            .expect("sandbox");
    let client = WorkerClient::new(&format!("http://{addr}")).expect("client");
    let resource = json!({"type": "file", "file_id": "file_1", "mount_path": "/file.txt"});
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let stopper = tokio::spawn(async move {
        accepted.notified().await;
        stop_tx.send(true).expect("stop");
    });
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        hydrate_file(&client, &resource, "token", &sandbox, &mut stop_rx),
    )
    .await
    .expect("hydration should observe stop");
    assert!(result.is_ok(), "{result:?}");
    stopper.await.expect("stopper");
    assert!(
        tokio::fs::metadata(sandbox.workdir().join("file.txt"))
            .await
            .is_err()
    );
    server.abort();
    let _ = sandbox.cleanup().await;
}
