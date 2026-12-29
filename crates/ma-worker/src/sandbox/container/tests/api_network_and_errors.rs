// SPDX-License-Identifier: Apache-2.0

//! Hermetic Docker HTTP API network management, probe, inspect, and error-path tests.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bollard::Docker;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::watch;

use super::*;
use crate::sandbox::container::api::DockerApiBackend;
use crate::sandbox::container::backend::{ContainerRuntime, ExecChunk};
use crate::sandbox::runtime::{ContainerRuntimeAvailability, ContainerRuntimeUnavailableReason};

type Handler = Arc<dyn Fn(&str, &str) -> (u16, String, Vec<u8>) + Send + Sync>;

struct CustomMockDocker {
    socket_path: PathBuf,
    shutdown: watch::Sender<bool>,
}

impl CustomMockDocker {
    fn start(name: &str, handler: Handler) -> Self {
        let short = &uuid::Uuid::now_v7().simple().to_string()[..12];
        let dir = PathBuf::from(format!("/tmp/rt-{name}-{short}"));
        std::fs::create_dir_all(&dir).expect("socket dir");
        let socket_path = dir.join("d.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind unix socket");
        let (shutdown, mut shutdown_rx) = watch::channel(false);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => break,
                    accepted = listener.accept() => {
                        let Ok((mut stream, _)) = accepted else { break; };
                        let handler = handler.clone();
                        tokio::spawn(async move {
                            handle_http(&mut stream, handler).await;
                        });
                    }
                }
            }
        });
        Self {
            socket_path,
            shutdown,
        }
    }

    fn backend(&self) -> DockerApiBackend {
        let docker = Docker::connect_with_unix(
            self.socket_path.to_str().expect("utf8 socket path"),
            10,
            bollard::API_DEFAULT_VERSION,
        )
        .expect("connect unix docker");
        DockerApiBackend::new(docker)
    }

    fn stop(self) {
        let _ = self.shutdown.send(true);
        if let Some(parent) = self.socket_path.parent() {
            let _ = std::fs::remove_dir_all(parent);
        }
    }
}

async fn handle_http(stream: &mut UnixStream, handler: Handler) {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 2048];
    loop {
        let Ok(read) = stream.read(&mut chunk).await else {
            return;
        };
        if read == 0 {
            return;
        }
        buffer.extend_from_slice(&chunk[..read]);
        let Some(header_end) = buffer.windows(4).position(|w| w == b"\r\n\r\n") else {
            continue;
        };
        let head = String::from_utf8_lossy(&buffer[..header_end]).to_string();
        let content_length = head
            .lines()
            .find_map(|line| {
                let (k, v) = line.split_once(':')?;
                k.eq_ignore_ascii_case("content-length")
                    .then(|| v.trim().parse::<usize>().ok())
                    .flatten()
            })
            .unwrap_or(0);
        let body_start = header_end + 4;
        while buffer.len() < body_start + content_length {
            let Ok(read) = stream.read(&mut chunk).await else {
                return;
            };
            if read == 0 {
                break;
            }
            buffer.extend_from_slice(&chunk[..read]);
        }
        let body = String::from_utf8_lossy(
            &buffer[body_start..(body_start + content_length).min(buffer.len())],
        )
        .into_owned();
        let req_line = head.lines().next().unwrap_or_default().to_owned();
        let mut parts = req_line.split_whitespace();
        let method = parts.next().unwrap_or_default();
        let path = parts.next().unwrap_or_default();
        let (status, content_type, resp_body) = handler(method, path);
        let _ = body;
        let mut response = if status == 101 {
            "HTTP/1.1 101 UPGRADED\r\nContent-Type: application/vnd.docker.multiplexed-stream\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n"
                .to_owned()
                .into_bytes()
        } else {
            format!(
                "HTTP/1.1 {status} Mock\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                resp_body.len()
            )
            .into_bytes()
        };
        response.extend_from_slice(&resp_body);
        let _ = stream.write_all(&response).await;
        return;
    }
}

fn json_resp(status: u16, value: Value) -> (u16, String, Vec<u8>) {
    (
        status,
        "application/json".to_owned(),
        serde_json::to_vec(&value).expect("json"),
    )
}

fn multiplexed(stream_type: u8, data: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(8 + data.len());
    frame.push(stream_type);
    frame.extend_from_slice(&[0, 0, 0]);
    frame.extend_from_slice(&(u32::try_from(data.len()).expect("len")).to_be_bytes());
    frame.extend_from_slice(data);
    frame
}

#[tokio::test]
async fn docker_api_network_lifecycle_and_validation() {
    let inspects = Arc::new(AtomicUsize::new(0));
    let inspects_clone = inspects.clone();
    let mock = CustomMockDocker::start(
        "api-net-ok",
        Arc::new(move |method, path| match (method, path) {
            ("GET", p) if p.contains("/networks/runtide-net-existing") => json_resp(
                200,
                json!({
                    "Name": "runtide-net-existing",
                    "IPAM": { "Config": [{ "Gateway": "172.30.1.1" }] }
                }),
            ),
            ("GET", p) if p.contains("/networks/runtide-net-new") => {
                let n = inspects_clone.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    json_resp(404, json!({ "message": "not found" }))
                } else {
                    json_resp(
                        200,
                        json!({
                            "Name": "runtide-net-new",
                            "IPAM": { "Config": [{ "Gateway": "172.30.2.1" }] }
                        }),
                    )
                }
            }
            ("POST", p) if p.contains("/networks/create") => {
                json_resp(201, json!({ "Id": "net_123", "Warning": "" }))
            }
            ("GET", p) if p.contains("/networks") => json_resp(
                200,
                json!([
                    { "Name": "net-b", "Labels": { "runtide.managed": "true" } },
                    { "Labels": { "runtide.managed": "true" } },
                    { "Name": "net-a", "Labels": { "runtide.managed": "true", "runtide.worker_id": "w1" } }
                ]),
            ),
            ("DELETE", p) if p.contains("/networks/runtide-net-missing") => {
                json_resp(404, json!({ "message": "not found" }))
            }
            ("DELETE", p) if p.contains("/networks/runtide-net-fail") => {
                json_resp(500, json!({ "message": "busy" }))
            }
            ("DELETE", p) if p.contains("/networks/") => (204, "text/plain".to_owned(), Vec::new()),
            _ => json_resp(
                500,
                json!({ "message": format!("unexpected {method} {path}") }),
            ),
        }),
    );
    let backend = mock.backend();
    let mut net_labels = BTreeMap::new();
    net_labels.insert("runtide.managed".to_owned(), "true".to_owned());

    // Invalid names rejected before daemon contact.
    assert!(
        backend
            .ensure_internal_network("bad name!", &net_labels)
            .await
            .is_err()
    );
    assert!(
        backend
            .ensure_internal_network("-leading-dash", &net_labels)
            .await
            .is_err()
    );
    assert!(backend.remove_network("bad name!").await.is_err());

    // Reuse existing network gateway.
    let existing_gw = backend
        .ensure_internal_network("runtide-net-existing", &net_labels)
        .await
        .expect("existing gateway");
    assert_eq!(existing_gw, "172.30.1.1".parse::<IpAddr>().expect("ip"));

    // Create new network when absent, then read gateway.
    let new_gw = backend
        .ensure_internal_network("runtide-net-new", &net_labels)
        .await
        .expect("new gateway");
    assert_eq!(new_gw, "172.30.2.1".parse::<IpAddr>().expect("ip"));

    // List managed networks sorted and unnamed entries filtered out.
    let listed = backend
        .list_managed_networks()
        .await
        .expect("list networks");
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].name, "net-a");
    assert_eq!(listed[1].name, "net-b");

    // Remove network: 204 ok, 404 idempotent, 500 error.
    backend
        .remove_network("runtide-net-new")
        .await
        .expect("remove 204");
    backend
        .remove_network("runtide-net-missing")
        .await
        .expect("remove 404");
    assert!(backend.remove_network("runtide-net-fail").await.is_err());

    mock.stop();
}

#[tokio::test]
async fn docker_api_network_and_container_error_paths() {
    let inspects_409 = Arc::new(AtomicUsize::new(0));
    let inspects_409_clone = inspects_409.clone();
    let mock = CustomMockDocker::start(
        "api-errs",
        Arc::new(move |method, path| match (method, path) {
            ("GET", p) if p.contains("/_ping") => json_resp(500, json!({ "message": "down" })),
            ("GET", p) if p.contains("/networks/no-gw") => {
                json_resp(200, json!({ "Name": "no-gw", "IPAM": {} }))
            }
            ("GET", p) if p.contains("/networks/inspect-err") => {
                json_resp(500, json!({ "message": "boom" }))
            }
            ("GET", p) if p.contains("/networks/vanish") => {
                json_resp(404, json!({ "message": "gone" }))
            }
            ("POST", p) if p.contains("/networks/create") => {
                json_resp(201, json!({ "Id": "vanish_id", "Warning": "" }))
            }
            ("GET", p) if p.contains("/networks") => {
                json_resp(500, json!({ "message": "list failed" }))
            }
            ("GET", p) if p.contains("/containers/missing/json") => {
                json_resp(404, json!({ "message": "no such container" }))
            }
            ("GET", p) if p.contains("/containers/broken/json") => {
                json_resp(500, json!({ "message": "inspect boom" }))
            }
            ("GET", p) if p.contains("/containers/racing/json") => {
                let n = inspects_409_clone.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    json_resp(200, json!({ "State": { "Running": true } }))
                } else {
                    json_resp(404, json!({ "message": "removed" }))
                }
            }
            ("DELETE", p) if p.contains("/containers/missing") => {
                json_resp(404, json!({ "message": "gone" }))
            }
            ("DELETE", p) if p.contains("/containers/racing") => {
                json_resp(409, json!({ "message": "removal in progress" }))
            }
            ("DELETE", p) if p.contains("/containers/broken") => {
                json_resp(500, json!({ "message": "rm failed" }))
            }
            ("GET", p) if p.contains("/containers/json") => {
                json_resp(500, json!({ "message": "list failed" }))
            }
            ("POST", p) if p.contains("/containers/create") => {
                json_resp(404, json!({ "message": "no such image" }))
            }
            ("POST", p) if p.contains("/images/create") => {
                json_resp(500, json!({ "message": "registry down" }))
            }
            _ => json_resp(
                500,
                json!({ "message": format!("unhandled {method} {path}") }),
            ),
        }),
    );
    let backend = mock.backend();
    let empty_labels = BTreeMap::new();

    // Probe connection failure.
    assert_eq!(
        backend.probe().await,
        ContainerRuntimeAvailability::Unavailable(
            ContainerRuntimeUnavailableReason::ConnectionFailed
        )
    );

    // Network error paths.
    assert!(
        backend
            .ensure_internal_network("no-gw", &empty_labels)
            .await
            .is_err()
    );
    assert!(
        backend
            .ensure_internal_network("inspect-err", &empty_labels)
            .await
            .is_err()
    );
    assert!(
        backend
            .ensure_internal_network("vanish", &empty_labels)
            .await
            .is_err()
    );
    assert!(backend.list_managed_networks().await.is_err());

    // Container inspect, list, pull, remove_force (404, 409 race, 500).
    assert!(
        backend
            .inspect("missing")
            .await
            .expect("404 none")
            .is_none()
    );
    assert!(backend.inspect("broken").await.is_err());
    assert!(backend.list_managed().await.is_err());
    backend.remove_force("missing").await.expect("404 ok");
    backend.remove_force("racing").await.expect("409 polled ok");
    assert!(backend.remove_force("broken").await.is_err());

    let spec = spec::build_session_spec(
        &options(),
        "ma-worker-pull-fail",
        Path::new("/tmp/root"),
        "1000:1000",
        &[],
        &labels(),
    )
    .expect("spec");
    assert!(backend.create_and_start(&spec).await.is_err());

    mock.stop();
}

#[tokio::test]
async fn docker_api_remove_force_409_requires_confirmed_gone() {
    let inspects = Arc::new(AtomicUsize::new(0));
    let inspects_clone = inspects.clone();
    let mock = CustomMockDocker::start(
        "api-remove-409",
        Arc::new(move |method, path| match (method, path) {
            ("DELETE", p) if p.contains("/containers/race") => {
                json_resp(409, json!({ "message": "removal in progress" }))
            }
            ("GET", p) if p.contains("/containers/race/json") => {
                let n = inspects_clone.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    json_resp(500, json!({ "message": "daemon restarting" }))
                } else {
                    json_resp(404, json!({ "message": "removed" }))
                }
            }
            ("DELETE", p) if p.contains("/containers/stuck") => {
                json_resp(409, json!({ "message": "removal in progress" }))
            }
            ("GET", p) if p.contains("/containers/stuck/json") => {
                json_resp(500, json!({ "message": "daemon down" }))
            }
            _ => json_resp(
                500,
                json!({ "message": format!("unhandled {method} {path}") }),
            ),
        }),
    );
    let backend = mock.backend();
    backend
        .remove_force("race")
        .await
        .expect("transient inspect failure is retried until 404 confirms removal");
    assert!(inspects.load(Ordering::SeqCst) >= 2);
    let stuck =
        tokio::time::timeout(Duration::from_millis(100), backend.remove_force("stuck")).await;
    assert!(
        stuck.is_err(),
        "non-404 inspect failures must never report successful removal"
    );
    mock.stop();
}

#[tokio::test]
async fn docker_api_ensure_image_inspects_then_pulls_only_when_missing() {
    let pulls = Arc::new(AtomicUsize::new(0));
    let pulls_clone = pulls.clone();
    let mock = CustomMockDocker::start(
        "api-ensure-image",
        Arc::new(move |method, path| match (method, path) {
            ("GET", p) if p.contains("/images/present/json") => {
                json_resp(200, json!({ "Id": "sha256:present" }))
            }
            ("GET", p) if p.contains("/images/missing/json") => {
                json_resp(404, json!({ "message": "no such image" }))
            }
            ("GET", p) if p.contains("/images/broken/json") => {
                json_resp(500, json!({ "message": "daemon error" }))
            }
            ("POST", p) if p.contains("/images/create") => {
                pulls_clone.fetch_add(1, Ordering::SeqCst);
                (
                    200,
                    "application/json".to_owned(),
                    b"{\"status\":\"Done\"}\n".to_vec(),
                )
            }
            _ => json_resp(
                500,
                json!({ "message": format!("unhandled {method} {path}") }),
            ),
        }),
    );
    let backend = mock.backend();
    backend
        .ensure_image("present")
        .await
        .expect("present image");
    assert_eq!(pulls.load(Ordering::SeqCst), 0);
    backend
        .ensure_image("missing")
        .await
        .expect("missing image pulls");
    assert_eq!(pulls.load(Ordering::SeqCst), 1);
    assert!(backend.ensure_image("broken").await.is_err());
    mock.stop();
}

#[tokio::test]
async fn image_pull_stream_bounds_stalls_and_drains_progress() {
    use futures_util::stream;
    let stalling =
        stream::pending::<Result<bollard::models::CreateImageInfo, bollard::errors::Error>>();
    let error = tokio::time::timeout(
        Duration::from_secs(1),
        api::consume_image_pull("img", stalling, Duration::from_millis(50)),
    )
    .await
    .expect("stall is bounded")
    .expect_err("stalled pull fails");
    assert!(error.to_string().contains("stalled"), "{error}");
    let immediate = stream::iter(vec![Ok(bollard::models::CreateImageInfo::default())]);
    api::consume_image_pull("img", immediate, Duration::from_millis(50))
        .await
        .expect("progress stream drains");
}

#[tokio::test]
async fn docker_api_exec_stderr_and_inspect_errors_and_ping_ok() {
    use futures_util::StreamExt;

    let exec_calls = Arc::new(AtomicUsize::new(0));
    let exec_calls_clone = exec_calls.clone();
    let mock = CustomMockDocker::start(
        "api-exec-errs",
        Arc::new(move |method, path| match (method, path) {
            ("GET", p) if p.contains("/_ping") => (200, "text/plain".to_owned(), b"OK".to_vec()),
            ("GET", p) if p.contains("/containers/json") => json_resp(
                200,
                json!([
                    { "Id": "cid_2", "Names": [], "Labels": { "runtide.managed": "true" } },
                    { "Id": "cid_1", "Names": ["/alpha"], "Labels": { "runtide.managed": "true" } }
                ]),
            ),
            ("POST", p) if p.contains("/containers/fail-start/exec") => {
                json_resp(201, json!({ "Id": "exec_start_fail" }))
            }
            ("POST", p) if p.contains("/exec/exec_start_fail/start") => {
                json_resp(500, json!({ "message": "start error" }))
            }
            ("POST", p) if p.contains("/containers/gone-exec/exec") => {
                json_resp(201, json!({ "Id": "exec_gone" }))
            }
            ("POST", p) if p.contains("/exec/exec_gone/start") => (
                101,
                "application/vnd.docker.raw-stream".to_owned(),
                [multiplexed(1, b"out"), multiplexed(2, b"err")].concat(),
            ),
            ("GET", p) if p.contains("/exec/exec_gone/json") => {
                let n = exec_calls_clone.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    json_resp(200, json!({ "Running": true, "ExitCode": 0 }))
                } else {
                    json_resp(404, json!({ "message": "exec vanished" }))
                }
            }
            ("POST", p) if p.contains("/containers/err-inspect/exec") => {
                json_resp(201, json!({ "Id": "exec_inspect_err" }))
            }
            ("POST", p) if p.contains("/exec/exec_inspect_err/start") => (
                101,
                "application/vnd.docker.raw-stream".to_owned(),
                multiplexed(2, b"warn"),
            ),
            ("GET", p) if p.contains("/exec/exec_inspect_err/json") => {
                json_resp(500, json!({ "message": "daemon err" }))
            }
            _ => json_resp(
                500,
                json!({ "message": format!("unhandled {method} {path}") }),
            ),
        }),
    );
    let backend = mock.backend();

    assert_eq!(
        backend.probe().await,
        ContainerRuntimeAvailability::Available
    );

    // list_managed falls back to container Id when Names is empty.
    let containers = backend.list_managed().await.expect("list");
    assert_eq!(containers.len(), 2);
    assert_eq!(containers[0].name, "alpha");
    assert_eq!(containers[1].name, "cid_2");

    // start_exec fails on /exec/<id>/start 500.
    let spec_fail = tool_exec_spec("fail-start", "1000:1000", "/workspace", vec![], "echo hi");
    assert!(backend.start_exec(&spec_fail).await.is_err());

    // start_exec reads stdout + stderr chunks and surfaces 404 on inspect_exec after running=true.
    let spec_gone = tool_exec_spec("gone-exec", "1000:1000", "/workspace", vec![], "echo hi");
    let mut proc_gone = backend.start_exec(&spec_gone).await.expect("start gone");
    let mut chunks = Vec::new();
    while let Some(item) = proc_gone.output.next().await {
        chunks.push(item.expect("chunk"));
    }
    assert!(
        matches!(chunks.as_slice(), [ExecChunk::Stdout(o), ExecChunk::Stderr(e)] if o == b"out" && e == b"err")
    );
    assert!(proc_gone.exit.await.is_err());

    // start_exec surfaces 500 on inspect_exec.
    let spec_err = tool_exec_spec("err-inspect", "1000:1000", "/workspace", vec![], "echo hi");
    let mut proc_err = backend.start_exec(&spec_err).await.expect("start err");
    while let Some(item) = proc_err.output.next().await {
        let _ = item.expect("chunk");
    }
    assert!(proc_err.exit.await.is_err());

    mock.stop();
}
