// SPDX-License-Identifier: Apache-2.0

//! Offline contract tests for the real Kubernetes API runtime against a local HTTP/WebSocket
//! double: hardened Pod/NetworkPolicy manifests, token auth, exec channel framing, cleanup order,
//! exit-code mapping, handshake verification, and fail-closed probes.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use base64::Engine;
use ma_worker::LocalSandboxOptions;
use ma_worker::Sandbox;
use ma_worker::sandbox::{
    KubernetesPodSandbox, KubernetesPodSandboxFactory, KubernetesPodSandboxOptions,
    KubernetesWorkVolume, SandboxFactory,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;

const NAMESPACE: &str = "runtide-sandboxes";
const POD_PATH: &str = "/api/v1/namespaces/runtide-sandboxes/pods";
const POLICY_PATH: &str = "/apis/networking.k8s.io/v1/namespaces/runtide-sandboxes/networkpolicies";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExecMode {
    Success,
    Exit7,
    BadAccept,
}

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    target: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

#[derive(Debug, Default)]
struct ServerState {
    requests: Vec<RecordedRequest>,
    created_pod: Option<Value>,
    pod_deleted: bool,
    policy_deleted: bool,
}

impl ServerState {
    fn find(&self, method: &str, target_prefix: &str) -> Option<&RecordedRequest> {
        self.requests
            .iter()
            .find(|request| request.method == method && request.target.starts_with(target_prefix))
    }

    fn position(&self, method: &str, target_prefix: &str) -> Option<usize> {
        self.requests.iter().position(|request| {
            request.method == method && request.target.starts_with(target_prefix)
        })
    }
}

struct ApiDouble {
    base_url: String,
    state: Arc<Mutex<ServerState>>,
    accept_loop: JoinHandle<()>,
}

impl Drop for ApiDouble {
    fn drop(&mut self) {
        self.accept_loop.abort();
    }
}

fn fresh_base(label: &str) -> PathBuf {
    let base = std::env::temp_dir().join(format!(
        "runtide-kubernetes-api-{label}-{}",
        uuid::Uuid::now_v7().simple()
    ));
    std::fs::create_dir_all(&base).expect("base dir");
    base
}

async fn start_double(mode: ExecMode, list_status: u16) -> ApiDouble {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("addr");
    let state = Arc::new(Mutex::new(ServerState::default()));
    let shared = Arc::clone(&state);
    let accept_loop = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let state = Arc::clone(&shared);
            tokio::spawn(async move {
                let _ = handle_connection(stream, state, mode, list_status).await;
            });
        }
    });
    ApiDouble {
        base_url: format!("http://127.0.0.1:{}", address.port()),
        state,
        accept_loop,
    }
}

fn find_header_end(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|window| window == b"\r\n\r\n")
}

async fn read_request(
    stream: &mut TcpStream,
) -> Option<(String, String, BTreeMap<String, String>, Vec<u8>)> {
    let mut buffer = Vec::new();
    let header_end = loop {
        if let Some(index) = find_header_end(&buffer) {
            break index;
        }
        let mut chunk = [0u8; 4096];
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    let head = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
    let mut lines = head.split("\r\n");
    let request_line = lines.next()?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next()?.to_owned();
    let target = parts.next()?.to_owned();
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }
    let content_length = headers
        .get("content-length")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = buffer[header_end + 4..].to_vec();
    while body.len() < content_length {
        let mut chunk = [0u8; 4096];
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..read]);
    }
    body.truncate(content_length);
    Some((method, target, headers, body))
}

async fn write_http(stream: &mut TcpStream, status: u16, body: &str) -> std::io::Result<()> {
    let response = format!(
        "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await?;
    stream.shutdown().await
}

fn websocket_frame(opcode: u8, payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(payload.len() + 10);
    frame.push(0x80 | opcode);
    if payload.len() < 126 {
        frame.push(payload.len() as u8);
    } else {
        frame.push(126);
        frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    }
    frame.extend_from_slice(payload);
    frame
}

fn accepted_key(key: &str) -> String {
    let digest = ring::digest::digest(
        &ring::digest::SHA1_FOR_LEGACY_USE_ONLY,
        format!("{key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11").as_bytes(),
    );
    base64::engine::general_purpose::STANDARD.encode(digest.as_ref())
}

async fn read_exact_or_eof(stream: &mut TcpStream, buf: &mut [u8]) -> std::io::Result<bool> {
    let mut filled = 0;
    while filled < buf.len() {
        let read = stream.read(&mut buf[filled..]).await?;
        if read == 0 {
            return Ok(false);
        }
        filled += read;
    }
    Ok(true)
}

async fn read_client_frame(stream: &mut TcpStream) -> std::io::Result<Option<(u8, Vec<u8>)>> {
    let mut head = [0u8; 2];
    if !read_exact_or_eof(stream, &mut head).await? {
        return Ok(None);
    }
    let opcode = head[0] & 0x0f;
    let masked = head[1] & 0x80 != 0;
    let mut length = u64::from(head[1] & 0x7f);
    if length == 126 {
        let mut ext = [0u8; 2];
        if !read_exact_or_eof(stream, &mut ext).await? {
            return Ok(None);
        }
        length = u64::from(u16::from_be_bytes(ext));
    } else if length == 127 {
        let mut ext = [0u8; 8];
        if !read_exact_or_eof(stream, &mut ext).await? {
            return Ok(None);
        }
        length = u64::from_be_bytes(ext);
    }
    let mut mask = [0u8; 4];
    if masked && !read_exact_or_eof(stream, &mut mask).await? {
        return Ok(None);
    }
    let mut payload = vec![0u8; length as usize];
    if !payload.is_empty() && !read_exact_or_eof(stream, &mut payload).await? {
        return Ok(None);
    }
    if masked {
        for (index, byte) in payload.iter_mut().enumerate() {
            *byte ^= mask[index % 4];
        }
    }
    Ok(Some((opcode, payload)))
}

fn extract_sentinel_nonce(bytes: &[u8]) -> Option<String> {
    let prefix = b"__ANT_CM ";
    let start = bytes
        .windows(prefix.len())
        .position(|window| window == prefix)?;
    let rest = &bytes[start + prefix.len()..];
    let end = rest.iter().position(|byte| byte.is_ascii_whitespace())?;
    let suffix = std::str::from_utf8(&rest[..end]).ok()?;
    if !suffix.starts_with("D_") || !suffix.ends_with("_DONE__") {
        return None;
    }
    Some(format!("__ANT_CM{suffix}"))
}

fn channel_frame(channel: u8, payload: &[u8]) -> Vec<u8> {
    let mut body = vec![channel];
    body.extend_from_slice(payload);
    websocket_frame(0x2, &body)
}

fn success_status_frame() -> Vec<u8> {
    let mut payload = vec![3u8];
    payload.extend_from_slice(json!({ "status": "Success" }).to_string().as_bytes());
    websocket_frame(0x2, &payload)
}

fn failure_status_frame(code: &str) -> Vec<u8> {
    let mut payload = vec![3u8];
    payload.extend_from_slice(
        json!({
            "status": "Failure",
            "reason": "NonZeroExitCode",
            "details": { "causes": [{ "reason": "ExitCode", "message": code }] }
        })
        .to_string()
        .as_bytes(),
    );
    websocket_frame(0x2, &payload)
}

async fn handle_websocket(
    mut stream: TcpStream,
    key: &str,
    mode: ExecMode,
    interactive: bool,
) -> std::io::Result<()> {
    let accept = if mode == ExecMode::BadAccept {
        "invalid-accept-key".to_owned()
    } else {
        accepted_key(key)
    };
    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: v4.channel.k8s.io\r\n\r\n"
    );
    stream.write_all(response.as_bytes()).await?;
    if mode == ExecMode::BadAccept {
        stream.flush().await?;
        return Ok(());
    }
    if !interactive {
        stream.write_all(&success_status_frame()).await?;
        stream.flush().await?;
        return Ok(());
    }
    let mut stdin = Vec::new();
    let mut setup_acked = false;
    let mut handled: Vec<String> = Vec::new();
    loop {
        let Some((opcode, payload)) = read_client_frame(&mut stream).await? else {
            return Ok(());
        };
        match opcode {
            0x8 => return Ok(()),
            0x9 => {
                let pong = websocket_frame(0xa, &payload);
                stream.write_all(&pong).await?;
                stream.flush().await?;
                continue;
            }
            0x2 => {
                if payload.first() == Some(&0) {
                    stdin.extend_from_slice(&payload[1..]);
                }
            }
            _ => continue,
        }
        if !setup_acked
            && stdin
                .windows(b"exec 10>&-".len())
                .any(|w| w == b"exec 10>&-")
        {
            setup_acked = true;
            stream.write_all(&channel_frame(2, b"\0")).await?;
            stream.flush().await?;
        }
        if !setup_acked {
            continue;
        }
        let Some(nonce) = extract_sentinel_nonce(&stdin) else {
            continue;
        };
        if handled.iter().any(|value| value == &nonce) {
            continue;
        }
        handled.push(nonce.clone());
        if mode == ExecMode::Exit7 {
            stream.write_all(&channel_frame(1, b"hello\n")).await?;
            stream.write_all(&failure_status_frame("7")).await?;
            stream.flush().await?;
            let _ = stream.shutdown().await;
            return Ok(());
        }
        stream.write_all(&channel_frame(1, b"hello\n")).await?;
        stream.write_all(&channel_frame(2, b"err\n")).await?;
        let report = format!("\n{nonce}0\n");
        stream
            .write_all(&channel_frame(1, report.as_bytes()))
            .await?;
        stream
            .write_all(&channel_frame(2, report.as_bytes()))
            .await?;
        stream.flush().await?;
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    state: Arc<Mutex<ServerState>>,
    mode: ExecMode,
    list_status: u16,
) -> std::io::Result<()> {
    let Some((method, target, headers, body)) = read_request(&mut stream).await else {
        return Ok(());
    };
    let path = target.split('?').next().unwrap_or_default().to_owned();
    {
        let mut guard = state.lock().expect("state lock");
        guard.requests.push(RecordedRequest {
            method: method.clone(),
            target: target.clone(),
            headers: headers.clone(),
            body: body.clone(),
        });
    }
    if path.ends_with("/exec") && headers.contains_key("sec-websocket-key") {
        let key = headers
            .get("sec-websocket-key")
            .cloned()
            .unwrap_or_default();
        let interactive = target.contains("stdin=true");
        return handle_websocket(stream, &key, mode, interactive).await;
    }
    let (status, response) = match (method.as_str(), path.as_str()) {
        ("POST", POLICY_PATH) => (201, "{}".to_owned()),
        ("GET", POLICY_PATH) => (200, json!({ "items": [] }).to_string()),
        ("POST", POD_PATH) => {
            let value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let mut guard = state.lock().expect("state lock");
            guard.created_pod = Some(value);
            (201, "{}".to_owned())
        }
        ("GET", POD_PATH) => {
            if list_status != 200 {
                (list_status, "{}".to_owned())
            } else {
                let guard = state.lock().expect("state lock");
                let items: Vec<Value> = match &guard.created_pod {
                    Some(pod) if !guard.pod_deleted => vec![json!({
                        "metadata": {
                            "name": pod.pointer("/metadata/name").cloned().unwrap_or(Value::Null),
                            "labels": pod.pointer("/metadata/labels").cloned().unwrap_or(json!({})),
                        }
                    })],
                    _ => Vec::new(),
                };
                (200, json!({ "items": items }).to_string())
            }
        }
        ("GET", _) if path.starts_with(POD_PATH) && path != POD_PATH => {
            let name = path.rsplit('/').next().unwrap_or_default();
            let guard = state.lock().expect("state lock");
            match &guard.created_pod {
                Some(pod)
                    if !guard.pod_deleted
                        && pod.pointer("/metadata/name").and_then(Value::as_str) == Some(name) =>
                {
                    let labels = pod
                        .pointer("/metadata/labels")
                        .cloned()
                        .unwrap_or(json!({}));
                    let response = json!({
                        "metadata": { "name": name, "labels": labels },
                        "status": {
                            "phase": "Running",
                            "containerStatuses": [{ "name": "sandbox", "ready": true }]
                        }
                    });
                    (200, response.to_string())
                }
                _ => (404, "{}".to_owned()),
            }
        }
        ("DELETE", _) if path.starts_with(POD_PATH) && path != POD_PATH => {
            state.lock().expect("state lock").pod_deleted = true;
            (202, "{}".to_owned())
        }
        ("DELETE", _) if path.starts_with(POLICY_PATH) => {
            state.lock().expect("state lock").policy_deleted = true;
            (200, "{}".to_owned())
        }
        _ => (404, "{}".to_owned()),
    };
    write_http(&mut stream, status, &response).await
}

fn options(base: &Path, api_url: &str, token_file: &Path) -> KubernetesPodSandboxOptions {
    let mut options = KubernetesPodSandboxOptions::new(
        "alpine:3.20",
        base.to_path_buf(),
        LocalSandboxOptions::default(),
    );
    options.namespace = NAMESPACE.to_owned();
    options.api_url = api_url.to_owned();
    options.service_account_token_file = token_file.to_path_buf();
    options.ca_cert_file = None;
    options.work_volume = KubernetesWorkVolume::HostPath {
        path: base.to_string_lossy().into_owned(),
    };
    options.node_name = Some("node-1".to_owned());
    options.quota_enforcement_acknowledged = true;
    options.allow_insecure_http = true;
    options
}

fn write_token(base: &Path) -> PathBuf {
    let path = base.join("token");
    std::fs::write(&path, "synthetic-token\n").expect("write token");
    path
}

#[tokio::test]
async fn kubernetes_api_runtime_creates_hardened_resources_and_execs_offline() {
    let double = start_double(ExecMode::Success, 200).await;
    let base = fresh_base("success");
    let token = write_token(&base);
    let factory = KubernetesPodSandboxFactory::new(options(&base, &double.base_url, &token))
        .expect("factory");
    let root = base.join("root");
    let sandbox =
        KubernetesPodSandbox::create(root.clone(), options(&base, &double.base_url, &token))
            .await
            .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = sandbox
        .execute("bash", &json!({"command": "printf ignored"}), &mut stop)
        .await;
    assert!(!result.is_error, "{}", result.content);
    assert_eq!(result.content, "hello\nerr\n");
    sandbox.cleanup().await.expect("cleanup");
    factory.shutdown().await.expect("shutdown");
    assert!(!root.exists());

    let state = double.state.lock().expect("state lock");
    assert!(state.requests.len() >= 5);
    for request in &state.requests {
        assert_eq!(
            request.headers.get("authorization").map(String::as_str),
            Some("Bearer synthetic-token"),
            "every request carries the ServiceAccount bearer token"
        );
    }
    let policy = state
        .find("POST", POLICY_PATH)
        .expect("network policy POST");
    let policy_body: Value = serde_json::from_slice(&policy.body).expect("policy json");
    assert_eq!(policy_body["kind"], "NetworkPolicy");
    assert_eq!(policy_body["metadata"]["namespace"], NAMESPACE);
    assert_eq!(
        policy_body["spec"]["policyTypes"],
        json!(["Ingress", "Egress"])
    );
    assert!(policy_body["spec"].get("ingress").is_none());
    assert!(policy_body["spec"].get("egress").is_none());
    assert_eq!(
        policy_body["spec"]["podSelector"]["matchLabels"]["runtide.managed"],
        "true"
    );

    let pod = state.find("POST", POD_PATH).expect("pod POST");
    let pod_body: Value = serde_json::from_slice(&pod.body).expect("pod json");
    let pod_name = pod_body["metadata"]["name"]
        .as_str()
        .expect("pod name")
        .to_owned();
    assert_eq!(pod_body["metadata"]["namespace"], NAMESPACE);
    assert_eq!(pod_body["metadata"]["labels"]["runtide.managed"], "true");
    let spec = &pod_body["spec"];
    assert_eq!(spec["restartPolicy"], "Never");
    assert_eq!(spec["automountServiceAccountToken"], false);
    assert_eq!(spec["enableServiceLinks"], false);
    assert_eq!(spec["nodeName"], "node-1");
    assert_eq!(spec["securityContext"]["runAsNonRoot"], true);
    assert_eq!(
        spec["securityContext"]["seccompProfile"]["type"],
        "RuntimeDefault"
    );
    let container = &spec["containers"][0];
    assert_eq!(container["name"], "sandbox");
    assert_eq!(container["workingDir"], "/workspace");
    assert_eq!(container["securityContext"]["readOnlyRootFilesystem"], true);
    assert_eq!(
        container["securityContext"]["allowPrivilegeEscalation"],
        false
    );
    assert_eq!(
        container["securityContext"]["capabilities"]["drop"],
        json!(["ALL"])
    );
    assert_eq!(container["resources"]["limits"]["cpu"], "1000m");
    assert_eq!(container["resources"]["limits"]["memory"], "512Mi");
    assert_eq!(
        container["resources"]["limits"]["ephemeral-storage"],
        "1024Mi"
    );
    let env_names: Vec<&str> = container["env"]
        .as_array()
        .expect("env array")
        .iter()
        .filter_map(|entry| entry["name"].as_str())
        .collect();
    assert!(env_names.contains(&"PATH"));
    assert!(
        !env_names
            .iter()
            .any(|name| name.contains("TOKEN") || name.contains("KEY"))
    );
    let mounts = container["volumeMounts"].as_array().expect("mounts");
    assert!(
        mounts
            .iter()
            .any(|mount| mount["mountPath"] == "/workspace" && mount["subPath"] == "root")
    );
    assert!(
        mounts
            .iter()
            .any(|mount| mount["mountPath"] == "/tmp" && mount["name"] == "tmp")
    );
    let volumes = spec["volumes"].as_array().expect("volumes");
    let work = volumes
        .iter()
        .find(|volume| volume["name"] == "work")
        .expect("work volume");
    assert_eq!(work["hostPath"]["path"], base.to_string_lossy().as_ref());
    assert_eq!(work["hostPath"]["type"], "Directory");
    let tmp = volumes
        .iter()
        .find(|volume| volume["name"] == "tmp")
        .expect("tmp volume");
    assert_eq!(tmp["emptyDir"]["sizeLimit"], "64Mi");

    let exec = state
        .find("GET", &format!("{POD_PATH}/{pod_name}/exec"))
        .expect("exec request");
    assert_eq!(
        exec.headers
            .get("sec-websocket-protocol")
            .map(String::as_str),
        Some("v4.channel.k8s.io")
    );
    for expected in [
        "container=sandbox",
        "stdout=true",
        "stderr=true",
        "stdin=true",
        "tty=false",
        "command=%2Fbin%2Fbash",
    ] {
        assert!(
            exec.target.contains(expected),
            "missing {expected} in {}",
            exec.target
        );
    }
    let policy_create = state.position("POST", POLICY_PATH).expect("policy create");
    let pod_create = state.position("POST", POD_PATH).expect("pod create");
    let pod_delete = state
        .position("DELETE", &format!("{POD_PATH}/{pod_name}"))
        .expect("pod delete");
    let policy_delete = state
        .position("DELETE", POLICY_PATH)
        .expect("policy delete");
    assert!(policy_create < pod_create, "policy created before Pod");
    assert!(pod_create < pod_delete, "Pod created before delete");
    assert!(
        pod_delete < policy_delete,
        "Pod deleted before its NetworkPolicy"
    );
    assert!(state.pod_deleted);
    assert!(state.policy_deleted);
    drop(state);
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn kubernetes_api_runtime_reports_nonzero_exit_and_rejects_bad_accept() {
    let double = start_double(ExecMode::Exit7, 200).await;
    let base = fresh_base("exit");
    let token = write_token(&base);
    let sandbox =
        KubernetesPodSandbox::create(base.join("root"), options(&base, &double.base_url, &token))
            .await
            .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = sandbox
        .execute("bash", &json!({"command": "exit 7"}), &mut stop)
        .await;
    assert!(result.is_error);
    assert!(result.content.contains("exit code 7"), "{}", result.content);
    assert!(result.content.contains("hello"), "{}", result.content);
    sandbox.cleanup().await.expect("cleanup");
    let _ = std::fs::remove_dir_all(&base);

    let bad = start_double(ExecMode::BadAccept, 200).await;
    let base = fresh_base("bad-accept");
    let token = write_token(&base);
    let sandbox =
        KubernetesPodSandbox::create(base.join("root"), options(&base, &bad.base_url, &token))
            .await
            .expect("sandbox");
    let result = sandbox
        .execute("bash", &json!({"command": "printf nope"}), &mut stop)
        .await;
    assert!(result.is_error);
    assert!(result.content.contains("accept"), "{}", result.content);
    sandbox.cleanup().await.expect("cleanup");
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn kubernetes_api_runtime_probe_and_admission_fail_closed() {
    let double = start_double(ExecMode::Success, 403).await;
    let base = fresh_base("probe");
    let token = write_token(&base);
    let factory = KubernetesPodSandboxFactory::new(options(&base, &double.base_url, &token))
        .expect("factory");
    let error = factory
        .reconcile_startup("worker-1")
        .await
        .expect_err("403 must fail closed");
    assert!(error.to_string().contains("unavailable"), "{error}");
    let sandbox = factory
        .create(base.join("root"))
        .await
        .expect("sandbox creation");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = sandbox
        .execute("bash", &json!({"command": "printf nope"}), &mut stop)
        .await;
    assert!(result.is_error);
    assert!(result.content.contains("unavailable"), "{}", result.content);
    sandbox.cleanup().await.expect("cleanup");
    let _ = std::fs::remove_dir_all(base);
}
