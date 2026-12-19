// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::client::{WorkItem, WorkerClient};
use crate::resources::HydratedResources;
use crate::sandbox::{LocalSandbox, LocalSandboxOptions};

use super::*;

#[test]
fn read_only_mount_blocks_write_and_edit_only() {
    let hydrated = HydratedResources {
        memory_mounts: Vec::new(),
        read_only_paths: vec!["mnt/memory/ro".to_owned()],
    };
    assert!(
        hydrated
            .check_tool("write", &json!({"file_path": "/mnt/memory/ro/notes.md"}))
            .is_err()
    );
    assert!(
        hydrated
            .check_tool("edit", &json!({"file_path": "mnt/memory/ro/notes.md"}))
            .is_err()
    );
    assert!(
        hydrated
            .check_tool("read", &json!({"file_path": "/mnt/memory/ro/notes.md"}))
            .is_ok()
    );
    assert!(
        hydrated
            .check_tool("write", &json!({"file_path": "/workspace/notes.md"}))
            .is_ok()
    );
    assert!(is_safe_relative_memory_path(r"dir/file\with\slashes.md"));
    assert!(!is_safe_relative_memory_path("../escape.md"));
}
#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    path: String,
    query: String,
    body: Value,
    idempotency_key: Option<String>,
}

async fn start_memory_server(
    replies: Vec<(u16, Value)>,
) -> (
    String,
    Arc<Mutex<Vec<RecordedRequest>>>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = seen.clone();
    let replies = Arc::new(Mutex::new(
        replies
            .into_iter()
            .collect::<std::collections::VecDeque<_>>(),
    ));
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let mut buffer = Vec::new();
            let mut chunk = [0u8; 4096];
            let mut header_end = None;
            while header_end.is_none() {
                let Ok(read) = stream.read(&mut chunk).await else {
                    break;
                };
                if read == 0 {
                    break;
                }
                buffer.extend_from_slice(&chunk[..read]);
                header_end = buffer.windows(4).position(|window| window == b"\r\n\r\n");
            }
            let Some(header_end) = header_end else {
                continue;
            };
            let head = String::from_utf8_lossy(&buffer[..header_end]).to_string();
            let mut lines = head.lines();
            let request_line = lines.next().unwrap_or_default();
            let mut parts = request_line.split_whitespace();
            let method = parts.next().unwrap_or_default().to_owned();
            let target = parts.next().unwrap_or("/");
            let (path, query) = match target.split_once('?') {
                Some((path, query)) => (path.to_owned(), query.to_owned()),
                None => (target.to_owned(), String::new()),
            };
            let idempotency_key = head.lines().find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("idempotency-key")
                    .then(|| value.trim().to_owned())
            });
            let content_length = head
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            let mut body_bytes = buffer[header_end + 4..].to_vec();
            while body_bytes.len() < content_length {
                let Ok(read) = stream.read(&mut chunk).await else {
                    break;
                };
                if read == 0 {
                    break;
                }
                body_bytes.extend_from_slice(&chunk[..read]);
            }
            let body = serde_json::from_slice(&body_bytes[..body_bytes.len().min(content_length)])
                .unwrap_or(Value::Null);
            seen_clone.lock().expect("seen lock").push(RecordedRequest {
                method,
                path,
                query,
                body,
                idempotency_key,
            });
            let (status, reply) = replies
                .lock()
                .expect("replies lock")
                .pop_front()
                .unwrap_or((
                    500,
                    json!({"error": {"type": "test_error", "message": "no reply"}}),
                ));
            let body = if reply.is_null() {
                Vec::new()
            } else {
                reply.to_string().into_bytes()
            };
            let reason = match status {
                200 => "OK",
                404 => "Not Found",
                409 => "Conflict",
                _ => "Internal Server Error",
            };
            let response_head = format!(
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(response_head.as_bytes()).await;
            let _ = stream.write_all(&body).await;
            let _ = stream.shutdown().await;
        }
    });
    (format!("http://{addr}"), seen, task)
}

fn memory_mount(
    relative_root: &str,
    baselines: BTreeMap<String, MemoryBaseline>,
) -> HydratedResources {
    HydratedResources {
        memory_mounts: vec![MemoryMount {
            store_id: "store_1".to_owned(),
            relative_root: relative_root.to_owned(),
            baselines,
            blocked: false,
            suppressed_errors: BTreeMap::new(),
            pending: BTreeMap::new(),
        }],
        read_only_paths: Vec::new(),
    }
}

#[tokio::test]
async fn sync_memory_deletes_stale_baselines_before_creating_files() {
    let root = std::env::temp_dir().join(format!(
        "ma-worker-sync-order-{}",
        uuid::Uuid::now_v7().simple()
    ));
    let sandbox = LocalSandbox::create(root, LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    sandbox
        .write_file("mnt/memory/notes/a.md/b.md", b"child")
        .await
        .expect("write child");
    let (base_url, seen, server) = start_memory_server(vec![
        (200, Value::Null),
        (200, Value::Null),
        (200, json!({"id": "mem_new"})),
    ])
    .await;
    let client = WorkerClient::new(&base_url).expect("client");
    let work = WorkItem {
        id: "work_1".to_owned(),
        session_id: "session_1".to_owned(),
        session_token: "token_1".into(),
    };
    let mut hydrated = memory_mount(
        "mnt/memory/notes",
        BTreeMap::from([
            (
                "a.md".to_owned(),
                MemoryBaseline {
                    memory_id: "mem_a".to_owned(),
                    sha256: sha256_hex("old"),
                },
            ),
            (
                "gone.md".to_owned(),
                MemoryBaseline {
                    memory_id: "mem_gone".to_owned(),
                    sha256: sha256_hex("gone"),
                },
            ),
        ]),
    );
    hydrated
        .sync_memory(&client, &work, &sandbox, None, true)
        .await
        .expect("sync");
    let requests = seen.lock().expect("seen lock").clone();
    assert_eq!(requests.len(), 3, "{requests:?}");
    assert_eq!(requests[0].method, "DELETE");
    assert_eq!(requests[1].method, "DELETE");
    assert!(requests[0].query.contains("expected_content_sha256="));
    assert!(requests[1].query.contains("expected_content_sha256="));
    assert_eq!(requests[2].method, "POST");
    assert_eq!(requests[2].path, "/v1/memory_stores/store_1/memories");
    assert_eq!(requests[2].body["path"], "/a.md/b.md");
    assert_eq!(requests[2].body["content"], "child");
    let mount = &hydrated.memory_mounts[0];
    assert!(mount.baselines.contains_key("a.md/b.md"));
    assert!(!mount.baselines.contains_key("a.md"));
    assert!(!mount.baselines.contains_key("gone.md"));
    assert_eq!(mount.baselines["a.md/b.md"].memory_id, "mem_new");
    server.abort();
    let _ = sandbox.cleanup().await;
}

#[tokio::test]
async fn sync_memory_recreates_after_update_404_and_handles_delete_404() {
    let root = std::env::temp_dir().join(format!(
        "ma-worker-sync-404-{}",
        uuid::Uuid::now_v7().simple()
    ));
    let sandbox = LocalSandbox::create(root, LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    sandbox
        .write_file("mnt/memory/notes/a.md", b"new")
        .await
        .expect("write");
    let (base_url, seen, server) = start_memory_server(vec![
        (200, Value::Null),
        (
            404,
            json!({"error": {"type": "not_found_error", "message": "gone"}}),
        ),
        (200, json!({"id": "mem_recreated"})),
    ])
    .await;
    let client = WorkerClient::new(&base_url).expect("client");
    let work = WorkItem {
        id: "work_1".to_owned(),
        session_id: "session_1".to_owned(),
        session_token: "token_1".into(),
    };
    let mut hydrated = memory_mount(
        "mnt/memory/notes",
        BTreeMap::from([
            (
                "a.md".to_owned(),
                MemoryBaseline {
                    memory_id: "mem_old".to_owned(),
                    sha256: sha256_hex("old"),
                },
            ),
            (
                "deleted.md".to_owned(),
                MemoryBaseline {
                    memory_id: "mem_deleted".to_owned(),
                    sha256: sha256_hex("deleted"),
                },
            ),
        ]),
    );
    hydrated
        .sync_memory(&client, &work, &sandbox, None, true)
        .await
        .expect("sync");
    let requests = seen.lock().expect("seen lock").clone();
    assert_eq!(requests.len(), 3, "{requests:?}");
    assert_eq!(requests[0].method, "DELETE");
    assert_eq!(requests[1].method, "POST");
    assert!(requests[1].path.ends_with("/mem_old"), "{requests:?}");
    assert_eq!(requests[2].method, "POST");
    assert_eq!(requests[2].body["path"], "/a.md");
    assert_eq!(requests[2].body["content"], "new");
    let mount = &hydrated.memory_mounts[0];
    assert!(!mount.baselines.contains_key("deleted.md"));
    assert_eq!(mount.baselines["a.md"].memory_id, "mem_recreated");
    server.abort();
    let _ = sandbox.cleanup().await;
}

#[tokio::test]
async fn sync_memory_skips_invalid_utf8_and_suppresses_repeated_errors() {
    let root = std::env::temp_dir().join(format!(
        "ma-worker-sync-utf8-{}",
        uuid::Uuid::now_v7().simple()
    ));
    let sandbox = LocalSandbox::create(root, LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    sandbox
        .write_file("mnt/memory/notes/bad.bin", &[0xff, 0xfe])
        .await
        .expect("write bad");
    sandbox
        .write_file("mnt/memory/notes/good.md", b"good")
        .await
        .expect("write good");
    let (base_url, seen, server) =
        start_memory_server(vec![(200, json!({"id": "mem_good"}))]).await;
    let client = WorkerClient::new(&base_url).expect("client");
    let work = WorkItem {
        id: "work_1".to_owned(),
        session_id: "session_1".to_owned(),
        session_token: "token_1".into(),
    };
    let mut hydrated = memory_mount(
        "mnt/memory/notes",
        BTreeMap::from([(
            "bad.bin".to_owned(),
            MemoryBaseline {
                memory_id: "mem_bad".to_owned(),
                sha256: sha256_hex("old-bad"),
            },
        )]),
    );
    let first = hydrated
        .sync_memory(&client, &work, &sandbox, None, false)
        .await;
    assert!(first.is_err());
    assert!(first.unwrap_err().contains("UTF-8"));
    let requests = seen.lock().expect("seen lock").clone();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert_eq!(requests[0].body["path"], "/good.md");
    assert!(hydrated.memory_mounts[0].baselines.contains_key("bad.bin"));
    let second = hydrated
        .sync_memory(&client, &work, &sandbox, None, false)
        .await;
    assert!(second.is_ok(), "{second:?}");
    assert_eq!(seen.lock().expect("seen lock").len(), 1);
    server.abort();
    let _ = sandbox.cleanup().await;
}

#[tokio::test]
async fn sync_memory_conflict_blocks_mount_without_overwriting() {
    let root = std::env::temp_dir().join(format!(
        "ma-worker-sync-conflict-{}",
        uuid::Uuid::now_v7().simple()
    ));
    let sandbox = LocalSandbox::create(root, LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    sandbox
        .write_file("mnt/memory/notes/a.md", b"local-change")
        .await
        .expect("write");
    let (base_url, seen, server) = start_memory_server(vec![(
        409,
        json!({"error": {"type": "memory_precondition_failed_error", "message": "conflict"}}),
    )])
    .await;
    let client = WorkerClient::new(&base_url).expect("client");
    let work = WorkItem {
        id: "work_1".to_owned(),
        session_id: "session_1".to_owned(),
        session_token: "token_1".into(),
    };
    let mut hydrated = memory_mount(
        "mnt/memory/notes",
        BTreeMap::from([(
            "a.md".to_owned(),
            MemoryBaseline {
                memory_id: "mem_a".to_owned(),
                sha256: sha256_hex("server"),
            },
        )]),
    );
    let first = hydrated
        .sync_memory(&client, &work, &sandbox, None, false)
        .await;
    assert!(first.unwrap_err().contains("conflict"));
    assert!(hydrated.memory_mounts[0].blocked);
    assert_eq!(
        tokio::fs::read_to_string(sandbox.workdir().join("mnt/memory/notes/a.md"))
            .await
            .expect("local preserved"),
        "local-change"
    );
    let requests = seen.lock().expect("seen lock").clone();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[1].method, "GET");
    let second = hydrated
        .sync_memory(&client, &work, &sandbox, None, false)
        .await;
    assert!(second.is_ok());
    assert_eq!(seen.lock().expect("seen lock").len(), 2);
    server.abort();
    let _ = sandbox.cleanup().await;
}

#[cfg(unix)]
#[tokio::test]
async fn sync_memory_rejects_symlink_mount_root_without_uploading_host_files() {
    let root = std::env::temp_dir().join(format!(
        "ma-worker-sync-symlink-{}",
        uuid::Uuid::now_v7().simple()
    ));
    let sandbox = LocalSandbox::create(root, LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    sandbox
        .ensure_mount_root("mnt/memory/notes")
        .await
        .expect("mount root");
    let outside = std::env::temp_dir().join(format!(
        "ma-worker-sync-outside-{}",
        uuid::Uuid::now_v7().simple()
    ));
    tokio::fs::create_dir_all(&outside)
        .await
        .expect("outside dir");
    tokio::fs::write(outside.join("leak.md"), b"host-secret")
        .await
        .expect("outside file");
    tokio::fs::remove_dir_all(sandbox.workdir().join("mnt/memory/notes"))
        .await
        .expect("remove");
    std::os::unix::fs::symlink(&outside, sandbox.workdir().join("mnt/memory/notes"))
        .expect("symlink");
    let (base_url, seen, server) = start_memory_server(Vec::new()).await;
    let client = WorkerClient::new(&base_url).expect("client");
    let work = WorkItem {
        id: "work_1".to_owned(),
        session_id: "session_1".to_owned(),
        session_token: "token_1".into(),
    };
    let mut hydrated = memory_mount("mnt/memory/notes", BTreeMap::new());
    let result = hydrated
        .sync_memory(&client, &work, &sandbox, None, true)
        .await;
    assert!(result.is_err());
    assert!(seen.lock().expect("seen lock").is_empty());
    server.abort();
    let _ = tokio::fs::remove_dir_all(&outside).await;
    let _ = sandbox.cleanup().await;
}

#[tokio::test]
async fn sync_memory_aligns_local_file_size_with_server_limit() {
    let root = std::env::temp_dir().join(format!(
        "ma-worker-sync-size-{}",
        uuid::Uuid::now_v7().simple()
    ));
    let sandbox = LocalSandbox::create(root, LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    let over_limit = vec![b'a'; MAX_MEMORY_CONTENT_BYTES + 1];
    sandbox
        .write_file("mnt/memory/notes/big.md", &over_limit)
        .await
        .expect("write big");
    let (base_url, seen, server) = start_memory_server(vec![(200, json!({"id": "mem_ok"}))]).await;
    let client = WorkerClient::new(&base_url).expect("client");
    let work = WorkItem {
        id: "work_1".to_owned(),
        session_id: "session_1".to_owned(),
        session_token: "token_1".into(),
    };
    let mut hydrated = memory_mount("mnt/memory/notes", BTreeMap::new());
    let first = hydrated
        .sync_memory(&client, &work, &sandbox, None, true)
        .await;
    let error = first.expect_err("over-limit file should be rejected");
    assert!(error.contains("too large"), "{error}");
    assert!(seen.lock().expect("seen lock").is_empty());

    let at_limit = vec![b'a'; MAX_MEMORY_CONTENT_BYTES];
    sandbox
        .write_file("mnt/memory/notes/big.md", &at_limit)
        .await
        .expect("rewrite");
    hydrated
        .sync_memory(&client, &work, &sandbox, None, true)
        .await
        .expect("at-limit file syncs");
    let requests = seen.lock().expect("seen lock").clone();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert_eq!(
        requests[0].body["content"].as_str().map(str::len),
        Some(MAX_MEMORY_CONTENT_BYTES)
    );
    server.abort();
    let _ = sandbox.cleanup().await;
}

#[tokio::test]
async fn sync_memory_retains_idempotency_key_across_cancelled_inflight_write() {
    use tokio::sync::{Notify, oneshot};

    let root = std::env::temp_dir().join(format!(
        "ma-worker-sync-cancel-{}",
        uuid::Uuid::now_v7().simple()
    ));
    let sandbox = LocalSandbox::create(root, LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    sandbox
        .write_file("mnt/memory/notes/a.md", b"new")
        .await
        .expect("write");

    async fn read_idempotency_key(stream: &mut tokio::net::TcpStream) -> String {
        let mut buffer = Vec::new();
        let mut chunk = [0u8; 1024];
        let header_end = loop {
            let read = stream.read(&mut chunk).await.expect("read");
            if read == 0 {
                break None;
            }
            buffer.extend_from_slice(&chunk[..read]);
            if let Some(index) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                break Some(index);
            }
        };
        let header_end = header_end.expect("headers");
        let head = String::from_utf8_lossy(&buffer[..header_end]).to_string();
        let content_length = head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().ok())
                    .flatten()
            })
            .unwrap_or(0);
        let mut body = buffer[header_end + 4..].to_vec();
        while body.len() < content_length {
            let read = stream.read(&mut chunk).await.expect("read body");
            if read == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..read]);
        }
        head.lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("idempotency-key")
                    .then(|| value.trim().to_owned())
            })
            .expect("idempotency key")
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let seen_key = Arc::new(tokio::sync::Mutex::new(None));
    let seen_key_clone = seen_key.clone();
    let release_first = Arc::new(Notify::new());
    let release_clone = release_first.clone();
    let (first_key_tx, first_key_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.expect("accept first");
        let first_key = read_idempotency_key(&mut first).await;
        let _ = first_key_tx.send(first_key);
        release_clone.notified().await;
        drop(first);
        let (mut second, _) = listener.accept().await.expect("accept second");
        let second_key = read_idempotency_key(&mut second).await;
        *seen_key_clone.lock().await = Some(second_key);
        let body = json!({"id": "mem_1"}).to_string();
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = second.write_all(response.as_bytes()).await;
        let _ = second.shutdown().await;
    });

    let client = WorkerClient::new(&format!("http://{addr}")).expect("client");
    let work = WorkItem {
        id: "work_1".to_owned(),
        session_id: "session_1".to_owned(),
        session_token: "token_1".into(),
    };
    let mut hydrated = memory_mount("mnt/memory/notes", BTreeMap::new());
    let (stop_tx, stop_rx) = watch::channel(false);
    let cancel_task = tokio::spawn(async move {
        let key = first_key_rx.await.expect("first key");
        stop_tx.send(true).expect("stop");
        key
    });
    let cancelled = hydrated
        .sync_memory(&client, &work, &sandbox, Some(&stop_rx), false)
        .await;
    assert_eq!(cancelled.expect_err("cancelled"), "memory sync cancelled");
    let first_key = cancel_task.await.expect("cancel task");
    assert!(!first_key.is_empty());
    assert!(hydrated.memory_mounts[0].pending.contains_key("a.md"));
    assert!(hydrated.memory_mounts[0].baselines.is_empty());

    release_first.notify_one();
    hydrated
        .sync_memory(&client, &work, &sandbox, None, true)
        .await
        .expect("retry sync");
    let second_key = seen_key
        .lock()
        .await
        .clone()
        .expect("second idempotency key");
    assert_eq!(first_key, second_key);
    assert!(hydrated.memory_mounts[0].pending.is_empty());
    assert_eq!(
        hydrated.memory_mounts[0].baselines["a.md"].memory_id,
        "mem_1"
    );
    server.await.expect("server");
    let _ = sandbox.cleanup().await;
}

#[tokio::test]
async fn sync_memory_reconciles_create_conflict_when_server_matches_local_content() {
    let root = std::env::temp_dir().join(format!(
        "ma-worker-sync-reconcile-create-{}",
        uuid::Uuid::now_v7().simple()
    ));
    let sandbox = LocalSandbox::create(root, LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    sandbox
        .write_file("mnt/memory/notes/a.md", b"new")
        .await
        .expect("write");
    let (base_url, seen, server) = start_memory_server(vec![
        (
            409,
            json!({"error": {"type": "memory_path_conflict_error", "message": "exists"}}),
        ),
        (
            200,
            json!({"data": [{"id": "mem_1", "path": "/a.md", "content": "new"}], "next_page": null}),
        ),
    ])
    .await;
    let client = WorkerClient::new(&base_url).expect("client");
    let work = WorkItem {
        id: "work_1".to_owned(),
        session_id: "session_1".to_owned(),
        session_token: "token_1".into(),
    };
    let mut hydrated = memory_mount("mnt/memory/notes", BTreeMap::new());
    hydrated
        .sync_memory(&client, &work, &sandbox, None, true)
        .await
        .expect("conflict reconciles");
    let requests = seen.lock().expect("seen lock").clone();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(requests[0].method, "POST");
    assert!(requests[0].idempotency_key.is_some());
    assert_eq!(requests[1].method, "GET");
    assert_eq!(requests[1].path, "/v1/memory_stores/store_1/memories");
    let mount = &hydrated.memory_mounts[0];
    assert!(!mount.blocked);
    assert_eq!(mount.baselines["a.md"].memory_id, "mem_1");
    assert_eq!(mount.baselines["a.md"].sha256, sha256_hex("new"));
    server.abort();
    let _ = sandbox.cleanup().await;
}

#[tokio::test]
async fn sync_memory_reconciles_update_conflict_when_server_matches_local_content() {
    let root = std::env::temp_dir().join(format!(
        "ma-worker-sync-reconcile-update-{}",
        uuid::Uuid::now_v7().simple()
    ));
    let sandbox = LocalSandbox::create(root, LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    sandbox
        .write_file("mnt/memory/notes/a.md", b"new")
        .await
        .expect("write");
    let (base_url, seen, server) = start_memory_server(vec![
        (
            409,
            json!({"error": {"type": "memory_precondition_failed_error", "message": "conflict"}}),
        ),
        (
            200,
            json!({"id": "mem_a", "path": "/a.md", "content": "new"}),
        ),
    ])
    .await;
    let client = WorkerClient::new(&base_url).expect("client");
    let work = WorkItem {
        id: "work_1".to_owned(),
        session_id: "session_1".to_owned(),
        session_token: "token_1".into(),
    };
    let mut hydrated = memory_mount(
        "mnt/memory/notes",
        BTreeMap::from([(
            "a.md".to_owned(),
            MemoryBaseline {
                memory_id: "mem_a".to_owned(),
                sha256: sha256_hex("old"),
            },
        )]),
    );
    hydrated
        .sync_memory(&client, &work, &sandbox, None, true)
        .await
        .expect("conflict reconciles");
    let requests = seen.lock().expect("seen lock").clone();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(requests[0].method, "POST");
    assert!(requests[0].idempotency_key.is_some());
    assert_eq!(requests[1].method, "GET");
    assert_eq!(requests[1].path, "/v1/memory_stores/store_1/memories/mem_a");
    let mount = &hydrated.memory_mounts[0];
    assert!(!mount.blocked);
    assert_eq!(mount.baselines["a.md"].sha256, sha256_hex("new"));
    server.abort();
    let _ = sandbox.cleanup().await;
}

#[test]
fn pending_memory_helpers_match_snapshots_and_validate_responses() {
    let mut mount = MemoryMount {
        store_id: "store_1".to_owned(),
        relative_root: "mnt/memory".to_owned(),
        baselines: BTreeMap::new(),
        blocked: false,
        suppressed_errors: BTreeMap::new(),
        pending: BTreeMap::new(),
    };
    let create = PendingMemoryOp::Create {
        path: "notes/a.md".to_owned(),
        content_sha256: "content-sha".to_owned(),
    };
    let key = begin_pending_write(&mut mount, "notes/a.md", &create);
    let again = begin_pending_write(&mut mount, "notes/a.md", &create);
    assert_eq!(key, again);
    let changed = PendingMemoryOp::Create {
        path: "notes/a.md".to_owned(),
        content_sha256: "other-sha".to_owned(),
    };
    let new_key = begin_pending_write(&mut mount, "notes/a.md", &changed);
    assert_ne!(key, new_key);

    mount.pending.insert(
        "notes/a.md".to_owned(),
        PendingMemoryWrite {
            idempotency_key: "idem".to_owned(),
            op: create.clone(),
        },
    );
    let matching = BTreeMap::from([(
        "notes/a.md".to_owned(),
        LocalMemoryFile {
            content: "hello".to_owned(),
            sha256: "content-sha".to_owned(),
        },
    )]);
    assert!(pending_matches_snapshot(
        &mount,
        "notes/a.md",
        &matching,
        &BTreeSet::new()
    ));
    assert!(!pending_matches_snapshot(
        &mount,
        "notes/a.md",
        &BTreeMap::new(),
        &BTreeSet::new()
    ));
    assert!(!pending_matches_snapshot(
        &mount,
        "notes/missing.md",
        &matching,
        &BTreeSet::new()
    ));

    mount.baselines.insert(
        "notes/b.md".to_owned(),
        MemoryBaseline {
            memory_id: "mem_b".to_owned(),
            sha256: "old-sha".to_owned(),
        },
    );
    mount.pending.insert(
        "notes/b.md".to_owned(),
        PendingMemoryWrite {
            idempotency_key: "idem-delete".to_owned(),
            op: PendingMemoryOp::Delete {
                memory_id: "mem_b".to_owned(),
                expected_sha256: "old-sha".to_owned(),
            },
        },
    );
    assert!(pending_matches_snapshot(
        &mount,
        "notes/b.md",
        &BTreeMap::new(),
        &BTreeSet::new()
    ));
    assert!(!pending_matches_snapshot(
        &mount,
        "notes/b.md",
        &BTreeMap::new(),
        &BTreeSet::from(["notes/b.md".to_owned()])
    ));

    mount.baselines.insert(
        "notes/c.md".to_owned(),
        MemoryBaseline {
            memory_id: "mem_c".to_owned(),
            sha256: "old-sha".to_owned(),
        },
    );
    mount.pending.insert(
        "notes/c.md".to_owned(),
        PendingMemoryWrite {
            idempotency_key: "idem-update".to_owned(),
            op: PendingMemoryOp::Update {
                memory_id: "mem_c".to_owned(),
                expected_sha256: "old-sha".to_owned(),
                new_sha256: "new-sha".to_owned(),
            },
        },
    );
    assert!(pending_matches_snapshot(
        &mount,
        "notes/c.md",
        &BTreeMap::from([(
            "notes/c.md".to_owned(),
            LocalMemoryFile {
                content: "new".to_owned(),
                sha256: "new-sha".to_owned(),
            },
        )]),
        &BTreeSet::new()
    ));
    assert!(!pending_matches_snapshot(
        &mount,
        "notes/c.md",
        &BTreeMap::from([(
            "notes/c.md".to_owned(),
            LocalMemoryFile {
                content: "old".to_owned(),
                sha256: "old-sha".to_owned(),
            },
        )]),
        &BTreeSet::new()
    ));

    clear_pending_unless_ambiguous(
        &mut mount,
        "notes/c.md",
        &WorkerError::Api {
            status: 503,
            kind: "api_error".to_owned(),
            message: "transient".to_owned(),
        },
    );
    assert!(mount.pending.contains_key("notes/c.md"));
    clear_pending_unless_ambiguous(
        &mut mount,
        "notes/c.md",
        &WorkerError::Api {
            status: 409,
            kind: "conflict_error".to_owned(),
            message: "conflict".to_owned(),
        },
    );
    assert!(!mount.pending.contains_key("notes/c.md"));

    assert_eq!(
        memory_content_sha256(&json!({"content": "hello"})).expect("sha"),
        sha256_hex("hello")
    );
    assert!(matches!(
        memory_content_sha256(&json!({})),
        Err(SyncAbort::Fatal(message)) if message.contains("missing content")
    ));
    assert_eq!(memory_id_of(&json!({"id": "mem_1"})).expect("id"), "mem_1");
    assert!(matches!(
        memory_id_of(&json!({"id": ""})),
        Err(SyncAbort::Fatal(message)) if message.contains("missing id")
    ));
}
