// SPDX-License-Identifier: Apache-2.0

//! Hermetic Docker HTTP API backend tests backed by a mock Unix-socket daemon.

use super::*;

use futures_util::StreamExt;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use bollard::Docker;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};

// ---------------------------------------------------------------------------
// Hermetic Docker HTTP API tests
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct MockDockerConfig {
    create_status: u16,
    create_404_first: bool,
    pull_status: u16,
    start_status: u16,
    remove_status: u16,
    inspect_status: u16,
    inspect_running: bool,
    inspect_exit: i64,
    inspect_labels: Vec<(String, String)>,
    list: Vec<(String, Vec<(String, String)>)>,
    exec_stdout: Vec<u8>,
    exec_stderr: Vec<u8>,
    exec_exit: i64,
    exec_hang_first: bool,
    exec_create_status: u16,
}

impl Default for MockDockerConfig {
    fn default() -> Self {
        Self {
            create_status: 201,
            create_404_first: false,
            pull_status: 200,
            start_status: 204,
            remove_status: 204,
            inspect_status: 200,
            inspect_running: true,
            inspect_exit: 0,
            inspect_labels: Vec::new(),
            list: Vec::new(),
            exec_stdout: Vec::new(),
            exec_stderr: Vec::new(),
            exec_exit: 0,
            exec_hang_first: false,
            exec_create_status: 201,
        }
    }
}

fn multiplexed_frame(stream_type: u8, data: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(8 + data.len());
    frame.push(stream_type);
    frame.extend_from_slice(&[0, 0, 0]);
    frame.extend_from_slice(&(u32::try_from(data.len()).expect("len")).to_be_bytes());
    frame.extend_from_slice(data);
    frame
}

struct MockDockerState {
    config: MockDockerConfig,
    calls: Mutex<Vec<String>>,
    bodies: Mutex<Vec<(String, String)>>,
    creates: AtomicUsize,
    execs: AtomicUsize,
    shutdown: watch::Sender<bool>,
}

impl MockDockerState {
    fn calls(&self) -> Vec<String> {
        self.calls.lock().expect("calls").clone()
    }

    fn bodies(&self) -> Vec<(String, String)> {
        self.bodies.lock().expect("bodies").clone()
    }

    fn stop(&self) {
        let _ = self.shutdown.send(true);
    }
}

async fn read_http_request(stream: &mut UnixStream) -> Option<(String, String, String)> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 2048];
    loop {
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
        let Some(header_end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") else {
            continue;
        };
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
        let body_start = header_end + 4;
        while buffer.len() < body_start + content_length {
            let read = stream.read(&mut chunk).await.ok()?;
            if read == 0 {
                break;
            }
            buffer.extend_from_slice(&chunk[..read]);
        }
        let body = String::from_utf8_lossy(
            &buffer[body_start..(body_start + content_length).min(buffer.len())],
        )
        .into_owned();
        let request_line = head.lines().next().unwrap_or_default().to_owned();
        return Some((head, request_line, body));
    }
}

async fn write_mock_response(
    stream: &mut UnixStream,
    status: u16,
    content_type: Option<&str>,
    body: &[u8],
) {
    let mut response = format!("HTTP/1.1 {status} Mock\r\n");
    if let Some(content_type) = content_type {
        response.push_str(&format!("Content-Type: {content_type}\r\n"));
    }
    response.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    ));
    let _ = stream.write_all(response.as_bytes()).await;
    if !body.is_empty() {
        let _ = stream.write_all(body).await;
    }
    let _ = stream.shutdown().await;
}

fn json_labels(pairs: &[(String, String)]) -> String {
    pairs
        .iter()
        .map(|(key, value)| format!("\"{key}\":\"{value}\""))
        .collect::<Vec<_>>()
        .join(",")
}

fn path_suffix(path: &str, suffix: &str) -> bool {
    path.split('?').next().unwrap_or(path).ends_with(suffix)
}

async fn handle_mock_docker(mut stream: UnixStream, state: Arc<MockDockerState>) {
    let Some((head, request_line, body)) = read_http_request(&mut stream).await else {
        return;
    };
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_owned();
    let path = parts.next().unwrap_or_default().to_owned();
    state
        .calls
        .lock()
        .expect("calls")
        .push(format!("{method} {path}"));
    if !body.is_empty() {
        state
            .bodies
            .lock()
            .expect("bodies")
            .push((format!("{method} {path}"), body));
    }
    let _ = head;
    if path_suffix(&path, "/_ping") {
        write_mock_response(&mut stream, 200, Some("text/plain"), b"OK").await;
        return;
    }
    if path_suffix(&path, "/images/create") {
        let status = state.config.pull_status;
        if (200..300).contains(&status) {
            write_mock_response(&mut stream, status, Some("application/json"), b"{}\r\n").await;
        } else {
            write_mock_response(
                &mut stream,
                status,
                Some("application/json"),
                b"{\"errorDetail\":{\"message\":\"denied\"}}\r\n",
            )
            .await;
        }
        return;
    }
    if method == "POST" && path_suffix(&path, "/containers/create") {
        let attempt = state.creates.fetch_add(1, Ordering::SeqCst) + 1;
        let status = if state.config.create_404_first && attempt == 1 {
            404
        } else {
            state.config.create_status
        };
        if (200..300).contains(&status) {
            write_mock_response(
                &mut stream,
                201,
                Some("application/json"),
                b"{\"Id\":\"container-id\",\"Warnings\":[]}",
            )
            .await;
        } else {
            write_mock_response(
                &mut stream,
                status,
                Some("application/json"),
                b"{\"message\":\"mock create failure\"}",
            )
            .await;
        }
        return;
    }
    if method == "POST" && path_suffix(&path, "/exec") {
        if !(200..300).contains(&state.config.exec_create_status) {
            write_mock_response(
                &mut stream,
                state.config.exec_create_status,
                Some("application/json"),
                b"{\"message\":\"mock exec create failure\"}",
            )
            .await;
            return;
        }
        let index = state.execs.fetch_add(1, Ordering::SeqCst) + 1;
        let body = format!("{{\"Id\":\"exec-{index}\"}}");
        write_mock_response(&mut stream, 201, Some("application/json"), body.as_bytes()).await;
        return;
    }
    if method == "POST" && path.contains("/exec/") && path_suffix(&path, "/start") {
        let exec_id = path
            .split("/exec/")
            .nth(1)
            .and_then(|tail| tail.split('/').next())
            .unwrap_or_default()
            .to_owned();
        let headers = "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: tcp\r\nContent-Type: application/vnd.docker.multiplexed-stream\r\n\r\n";
        let _ = stream.write_all(headers.as_bytes()).await;
        if exec_id == "exec-1" {
            if state.config.exec_hang_first {
                let mut shutdown = state.shutdown.subscribe();
                let _ = shutdown.wait_for(|value| *value).await;
                return;
            }
            let mut body = Vec::new();
            if !state.config.exec_stdout.is_empty() {
                body.extend_from_slice(&multiplexed_frame(1, &state.config.exec_stdout));
            }
            if !state.config.exec_stderr.is_empty() {
                body.extend_from_slice(&multiplexed_frame(2, &state.config.exec_stderr));
            }
            let _ = stream.write_all(&body).await;
        }
        let _ = stream.shutdown().await;
        return;
    }
    if method == "GET" && path.contains("/exec/") && path_suffix(&path, "/json") {
        let exec_id = path
            .split("/exec/")
            .nth(1)
            .and_then(|tail| tail.split('/').next())
            .unwrap_or_default();
        let exit_code = if exec_id == "exec-1" {
            state.config.exec_exit
        } else {
            0
        };
        let body = format!("{{\"Running\":false,\"ExitCode\":{exit_code}}}");
        write_mock_response(&mut stream, 200, Some("application/json"), body.as_bytes()).await;
        return;
    }
    if method == "POST" && path_suffix(&path, "/start") {
        let status = state.config.start_status;
        if (200..300).contains(&status) {
            write_mock_response(&mut stream, 204, None, b"").await;
        } else {
            write_mock_response(
                &mut stream,
                status,
                Some("application/json"),
                b"{\"message\":\"mock start failure\"}",
            )
            .await;
        }
        return;
    }
    if method == "GET" && path_suffix(&path, "/containers/json") {
        let entries: Vec<String> = state
            .config
            .list
            .iter()
            .map(|(name, labels)| {
                format!(
                    "{{\"Id\":\"{name}\",\"Names\":[\"/{name}\"],\"Labels\":{{{}}}}}",
                    json_labels(labels)
                )
            })
            .collect();
        let body = format!("[{}]", entries.join(","));
        write_mock_response(&mut stream, 200, Some("application/json"), body.as_bytes()).await;
        return;
    }
    if method == "GET" && path.contains("/containers/") && path_suffix(&path, "/json") {
        if !(200..300).contains(&state.config.inspect_status) {
            write_mock_response(
                &mut stream,
                state.config.inspect_status,
                Some("application/json"),
                b"{\"message\":\"mock inspect failure\"}",
            )
            .await;
            return;
        }
        let body = format!(
            "{{\"State\":{{\"Running\":{},\"ExitCode\":{}}},\"Config\":{{\"Labels\":{{{}}}}}}}",
            state.config.inspect_running,
            state.config.inspect_exit,
            json_labels(&state.config.inspect_labels)
        );
        write_mock_response(&mut stream, 200, Some("application/json"), body.as_bytes()).await;
        return;
    }
    if method == "DELETE" && path.contains("/containers/") {
        let status = state.config.remove_status;
        if (200..300).contains(&status) {
            write_mock_response(&mut stream, status, None, b"").await;
        } else {
            write_mock_response(
                &mut stream,
                status,
                Some("application/json"),
                b"{\"message\":\"mock remove failure\"}",
            )
            .await;
        }
        return;
    }
    write_mock_response(
        &mut stream,
        404,
        Some("application/json"),
        b"{\"message\":\"unknown mock route\"}",
    )
    .await;
}

struct MockDockerServer {
    socket: PathBuf,
    state: Arc<MockDockerState>,
    task: tokio::task::JoinHandle<()>,
}

async fn start_mock_docker(config: MockDockerConfig) -> MockDockerServer {
    static MOCK_ID: AtomicUsize = AtomicUsize::new(0);
    let socket = std::env::temp_dir().join(format!(
        "ma-worker-docker-{}-{}.sock",
        std::process::id(),
        MOCK_ID.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_file(&socket);
    let listener = UnixListener::bind(&socket).expect("bind docker mock");
    let (shutdown, _) = watch::channel(false);
    let state = Arc::new(MockDockerState {
        config,
        calls: Mutex::new(Vec::new()),
        bodies: Mutex::new(Vec::new()),
        creates: AtomicUsize::new(0),
        execs: AtomicUsize::new(0),
        shutdown,
    });
    let accept_state = Arc::clone(&state);
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let connection_state = Arc::clone(&accept_state);
            tokio::spawn(async move {
                handle_mock_docker(stream, connection_state).await;
            });
        }
    });
    MockDockerServer {
        socket,
        state,
        task,
    }
}

impl MockDockerServer {
    fn docker(&self) -> Docker {
        Docker::connect_with_socket(
            &self.socket.to_string_lossy(),
            5,
            bollard::API_DEFAULT_VERSION,
        )
        .expect("mock docker client")
    }

    fn stop(self) {
        self.state.stop();
        self.task.abort();
        let _ = std::fs::remove_file(&self.socket);
    }
}

fn api_spec(name: &str) -> ContainerSpec {
    spec::build_session_spec(
        &options(),
        name,
        Path::new("/tmp/api-root"),
        "1000:1000",
        &[],
        &labels(),
    )
    .expect("spec")
}

fn api_runtime(server: &MockDockerServer) -> Arc<dyn backend::ContainerRuntime> {
    Arc::new(api::DockerApiBackend::new(server.docker()))
}

#[tokio::test]
async fn docker_api_creates_starts_inspects_lists_and_removes() {
    let server = start_mock_docker(MockDockerConfig {
        create_404_first: true,
        inspect_labels: vec![
            ("runtide.managed".to_owned(), "true".to_owned()),
            ("runtide.worker_id".to_owned(), "worker-1".to_owned()),
            ("runtide.work_id".to_owned(), "work-42".to_owned()),
            ("runtide.claim_generation".to_owned(), "3".to_owned()),
        ],
        list: vec![(
            "ma-worker-list".to_owned(),
            vec![
                ("runtide.managed".to_owned(), "true".to_owned()),
                ("runtide.worker_id".to_owned(), "worker-1".to_owned()),
            ],
        )],
        ..MockDockerConfig::default()
    })
    .await;
    let runtime = api_runtime(&server);
    let spec = api_spec("ma-worker-api-create");
    runtime.create_and_start(&spec).await.expect("create");
    let calls = server.state.calls();
    assert!(
        calls.iter().any(|call| call.contains("/images/create")),
        "{calls:?}"
    );
    assert_eq!(server.state.creates.load(Ordering::SeqCst), 2);
    assert!(
        calls.iter().any(|call| call.ends_with("/start")),
        "{calls:?}"
    );
    let bodies = server.state.bodies();
    let create_body = bodies
        .iter()
        .find(|(path, _)| path.contains("/containers/create"))
        .map(|(_, body)| body.clone())
        .expect("create body");
    assert!(
        create_body.contains("\"runtide.managed\":\"true\""),
        "{create_body}"
    );
    assert!(
        create_body.contains("\"runtide.claim_generation\":\"3\""),
        "{create_body}"
    );
    assert!(
        create_body.contains("\"NetworkMode\":\"none\""),
        "{create_body}"
    );
    assert!(
        create_body.contains("\"ReadonlyRootfs\":true"),
        "{create_body}"
    );
    assert!(
        create_body.contains("\"CapDrop\":[\"ALL\"]"),
        "{create_body}"
    );
    assert!(
        create_body.contains("\"StorageOpt\":{\"size\":\"1024m\"}"),
        "{create_body}"
    );

    let inspected = runtime
        .inspect("ma-worker-api-create")
        .await
        .expect("inspect")
        .expect("present");
    assert!(inspected.running);
    assert_eq!(inspected.labels.len(), 4);
    let managed = runtime.list_managed().await.expect("list");
    assert_eq!(managed.len(), 1);
    assert_eq!(managed[0].name, "ma-worker-list");
    runtime
        .remove_force("ma-worker-api-create")
        .await
        .expect("remove");
    server.stop();
}

#[tokio::test]
async fn docker_api_maps_create_start_inspect_list_and_remove_failures() {
    let create_fail = start_mock_docker(MockDockerConfig {
        create_status: 500,
        ..MockDockerConfig::default()
    })
    .await;
    let error = api_runtime(&create_fail)
        .create_and_start(&api_spec("ma-worker-create-fail"))
        .await
        .expect_err("create fails");
    assert!(
        error.to_string().contains("container create failed"),
        "{error}"
    );
    create_fail.stop();

    let pull_fail = start_mock_docker(MockDockerConfig {
        create_404_first: true,
        pull_status: 500,
        ..MockDockerConfig::default()
    })
    .await;
    let error = api_runtime(&pull_fail)
        .create_and_start(&api_spec("ma-worker-pull-fail"))
        .await
        .expect_err("pull fails");
    assert!(error.to_string().contains("container image"), "{error}");
    pull_fail.stop();

    let start_fail = start_mock_docker(MockDockerConfig {
        start_status: 500,
        ..MockDockerConfig::default()
    })
    .await;
    let error = api_runtime(&start_fail)
        .create_and_start(&api_spec("ma-worker-start-fail"))
        .await
        .expect_err("start fails");
    assert!(
        error.to_string().contains("container start failed"),
        "{error}"
    );
    start_fail.stop();

    for (status, expected) in [(404, Ok(())), (500, Err("force removal"))] {
        let server = start_mock_docker(MockDockerConfig {
            remove_status: status,
            ..MockDockerConfig::default()
        })
        .await;
        let outcome = api_runtime(&server).remove_force("ma-worker-remove").await;
        match expected {
            Ok(()) => outcome.expect("404 is already removed"),
            Err(needle) => assert!(
                outcome
                    .expect_err("remove error")
                    .to_string()
                    .contains(needle)
            ),
        }
        server.stop();
    }

    let inspect_404 = start_mock_docker(MockDockerConfig {
        inspect_status: 404,
        ..MockDockerConfig::default()
    })
    .await;
    assert!(
        api_runtime(&inspect_404)
            .inspect("missing")
            .await
            .expect("inspect 404")
            .is_none()
    );
    inspect_404.stop();

    let list_fail = start_mock_docker(MockDockerConfig {
        remove_status: 500,
        start_status: 500,
        inspect_status: 500,
        ..MockDockerConfig::default()
    })
    .await;
    let runtime = api_runtime(&list_fail);
    assert!(runtime.inspect("broken").await.is_err());
    list_fail.stop();
}

#[tokio::test]
async fn docker_api_exec_streams_output_and_exit_code() {
    let server = start_mock_docker(MockDockerConfig {
        exec_stdout: b"api-out\n".to_vec(),
        exec_stderr: b"api-err\n".to_vec(),
        exec_exit: 7,
        ..MockDockerConfig::default()
    })
    .await;
    let runtime = api_runtime(&server);
    let spec = tool_exec_spec(
        "ma-worker-exec",
        "1000:1000",
        "/workspace",
        vec![],
        "exit 7",
    );
    let mut process = runtime.start_exec(&spec).await.expect("exec");
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    while let Some(item) = process.output.next().await {
        match item.expect("chunk") {
            backend::ExecChunk::Stdout(bytes) => stdout.extend_from_slice(&bytes),
            backend::ExecChunk::Stderr(bytes) => stderr.extend_from_slice(&bytes),
        }
    }
    assert_eq!(process.exit.await.expect("exit"), 7);
    assert_eq!(stdout, b"api-out\n");
    assert_eq!(stderr, b"api-err\n");
    let calls = server.state.calls();
    assert!(calls.iter().any(|call| call.contains("/exec")), "{calls:?}");
    assert!(
        calls.iter().any(|call| call.ends_with("/json")),
        "{calls:?}"
    );
    assert!(
        !calls.iter().any(|call| call.starts_with("DELETE")),
        "{calls:?}"
    );
    server.stop();
}

#[tokio::test]
async fn docker_api_kill_exec_starts_tree_kill_and_keeps_container() {
    let server = start_mock_docker(MockDockerConfig::default()).await;
    let runtime = api_runtime(&server);
    runtime
        .kill_exec(
            "ma-worker-timeout",
            "/tmp/.runtide-exec-test.pid",
            Duration::from_secs(10),
        )
        .await
        .expect("kill exec");
    let calls = server.state.calls();
    let exec_starts = calls
        .iter()
        .filter(|call| call.contains("/exec/") && call.ends_with("/start"))
        .count();
    assert!(exec_starts >= 1, "kill exec must start an exec: {calls:?}");
    let bodies = server.state.bodies();
    assert!(
        bodies.iter().any(|(_, body)| body.contains("runtide-kill")),
        "kill exec must run the process-tree kill script: {bodies:?}"
    );
    assert!(
        !calls.iter().any(|call| call.starts_with("DELETE")),
        "kill exec must not remove the healthy container: {calls:?}"
    );
    server.stop();
}

#[tokio::test]
async fn docker_api_shell_exec_attaches_stdin_and_returns_input_stream() {
    let server = start_mock_docker(MockDockerConfig::default()).await;
    let runtime = api_runtime(&server);
    let spec = ExecSpec::shell(
        "ma-worker-shell",
        "1000:1000",
        "/workspace",
        vec!["PS1=".to_owned()],
        "/tmp/.runtide-shell-test.pid",
    );
    let process = runtime.start_exec(&spec).await.expect("shell exec");
    assert!(
        process.stdin.is_some(),
        "interactive shell exec must expose its stdin stream"
    );
    let bodies = server.state.bodies();
    let create = bodies
        .iter()
        .find(|(path, _)| path.contains("/exec"))
        .map(|(_, body)| body.clone())
        .expect("exec create body");
    assert!(
        create.contains("\"AttachStdin\":true"),
        "shell exec must request an attached stdin: {create}"
    );
    assert!(
        create.contains("runtide-shell"),
        "shell exec must record its pid file before execing bash: {create}"
    );
    server.stop();
}

#[tokio::test]
async fn docker_api_remove_force_handles_409_remove_race() {
    let server = start_mock_docker(MockDockerConfig {
        remove_status: 409,
        inspect_status: 404,
        ..MockDockerConfig::default()
    })
    .await;
    api_runtime(&server)
        .remove_force("ma-worker-removing")
        .await
        .expect("409 removal race resolves when inspect reports gone");
    let calls = server.state.calls();
    assert!(
        calls.iter().any(|call| call.starts_with("DELETE /")),
        "{calls:?}"
    );
    assert!(
        calls
            .iter()
            .any(|call| call.starts_with("GET /") && call.ends_with("/json")),
        "{calls:?}"
    );
    server.stop();
}
