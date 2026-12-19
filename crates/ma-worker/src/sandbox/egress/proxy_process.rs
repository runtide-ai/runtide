// SPDX-License-Identifier: Apache-2.0

//! Independent worker-managed egress proxy process and shared proxy-handle trait.
//!
//! Production container provisioning spawns the worker executable with a hidden child argument
//! (`__egress_proxy_child`). The child runs with a cleared environment, `/` as working directory,
//! no sandbox workdir or Docker socket paths in arguments, and a newline-delimited JSON control
//! channel over stdin/stdout. Credentials travel only over the pipe into child memory and are
//! never placed in argv, environment, files, or logs.

use std::fmt;
use std::net::SocketAddr;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use secrecy::SecretString;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout};
use tokio::sync::Mutex as AsyncMutex;

use super::egress::{
    CredentialBinding, EgressAllowEntry, EgressConfig, EgressProxyError, EgressProxyIdentity,
    EgressProxySession,
};

const CHILD_ARG: &str = "__egress_proxy_child";
const IPC_TIMEOUT: Duration = Duration::from_secs(10);

/// Runs the hidden proxy child mode when invoked by the worker binary.
///
/// Returns `None` for normal worker invocations and `Some(result)` for the hidden child mode.
pub async fn run_egress_proxy_child_if_requested() -> Option<Result<(), String>> {
    let mut args = std::env::args_os();
    let _executable = args.next();
    if args.next().as_deref() != Some(std::ffi::OsStr::new(CHILD_ARG)) {
        return None;
    }
    Some(run_child().await)
}

/// Common host-side operations for an in-process or child-process session proxy.
#[async_trait]
pub(crate) trait SessionProxyHandle: Send + Sync + fmt::Debug {
    async fn register_credential(
        &self,
        host: &str,
        port: u16,
        binding: CredentialBinding,
        secret: SecretString,
    ) -> Result<(), EgressProxyError>;
    async fn start_on(&self, bind_addr: SocketAddr) -> Result<SocketAddr, EgressProxyError>;
    fn ca_pem(&self) -> Result<String, EgressProxyError>;
    async fn shutdown(&self) -> Result<(), EgressProxyError>;
    fn is_running(&self) -> bool;
}

#[async_trait]
impl SessionProxyHandle for EgressProxySession {
    async fn register_credential(
        &self,
        host: &str,
        port: u16,
        binding: CredentialBinding,
        secret: SecretString,
    ) -> Result<(), EgressProxyError> {
        EgressProxySession::register_credential(self, host, port, binding, secret)
    }

    async fn start_on(&self, bind_addr: SocketAddr) -> Result<SocketAddr, EgressProxyError> {
        EgressProxySession::start_on(self, bind_addr).await
    }

    fn ca_pem(&self) -> Result<String, EgressProxyError> {
        EgressProxySession::ca_pem(self)
    }

    async fn shutdown(&self) -> Result<(), EgressProxyError> {
        EgressProxySession::shutdown(self).await
    }

    fn is_running(&self) -> bool {
        EgressProxySession::is_running(self)
    }
}

struct ProcessIo {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

/// Child-process proxy handle owned by one provisioned session container.
pub(crate) struct ProxyProcess {
    io: AsyncMutex<ProcessIo>,
    ca_pem: String,
    running: AtomicBool,
}

impl fmt::Debug for ProxyProcess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyProcess")
            .field("running", &self.running.load(Ordering::SeqCst))
            .finish()
    }
}

impl ProxyProcess {
    /// Spawns the isolated proxy child process and performs the initialization handshake.
    pub(crate) async fn spawn(
        executable: &Path,
        identity: EgressProxyIdentity,
        config: EgressConfig,
    ) -> Result<Self, EgressProxyError> {
        config.validate()?;
        let mut command = tokio::process::Command::new(executable);
        command
            .arg(CHILD_ARG)
            .env_clear()
            .current_dir("/")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        #[cfg(unix)]
        command.process_group(0);
        let mut child = command.spawn().map_err(|_| EgressProxyError::Process)?;
        let stdin = child.stdin.take().ok_or(EgressProxyError::Process)?;
        let stdout = child.stdout.take().ok_or(EgressProxyError::Process)?;
        let io = AsyncMutex::new(ProcessIo {
            child,
            stdin,
            stdout: BufReader::new(stdout),
        });
        let init = json!({
            "type": "init",
            "identity": identity_json(&identity),
            "config": config_json(&config),
        });
        let response = send_command(&io, &init).await?;
        let ca_pem = response
            .get("ca_pem")
            .and_then(Value::as_str)
            .ok_or(EgressProxyError::Process)?
            .to_owned();
        Ok(Self {
            io,
            ca_pem,
            running: AtomicBool::new(false),
        })
    }

    async fn command(&self, value: Value) -> Result<Value, EgressProxyError> {
        send_command(&self.io, &value).await
    }
}

async fn send_command(
    io: &AsyncMutex<ProcessIo>,
    command: &Value,
) -> Result<Value, EgressProxyError> {
    let mut io = io.lock().await;
    let line = serde_json::to_string(command).map_err(|_| EgressProxyError::Process)?;
    io.stdin
        .write_all(line.as_bytes())
        .await
        .map_err(|_| EgressProxyError::Process)?;
    io.stdin
        .write_all(b"\n")
        .await
        .map_err(|_| EgressProxyError::Process)?;
    io.stdin
        .flush()
        .await
        .map_err(|_| EgressProxyError::Process)?;
    let mut response = String::new();
    let read = tokio::time::timeout(IPC_TIMEOUT, io.stdout.read_line(&mut response))
        .await
        .map_err(|_| EgressProxyError::Process)?
        .map_err(|_| EgressProxyError::Process)?;
    if read == 0 {
        return Err(EgressProxyError::Process);
    }
    let parsed: Value =
        serde_json::from_str(response.trim()).map_err(|_| EgressProxyError::Process)?;
    if parsed.get("ok").and_then(Value::as_bool) != Some(true) {
        return Err(EgressProxyError::Process);
    }
    Ok(parsed)
}

#[async_trait]
impl SessionProxyHandle for ProxyProcess {
    async fn register_credential(
        &self,
        host: &str,
        port: u16,
        binding: CredentialBinding,
        secret: SecretString,
    ) -> Result<(), EgressProxyError> {
        use secrecy::ExposeSecret;
        let command = json!({
            "type": "register_credential",
            "host": host,
            "port": port,
            "credential_id": binding.credential_id(),
            "header": binding.header_name(),
            "secret": secret.expose_secret(),
        });
        self.command(command).await.map(|_| ())
    }

    async fn start_on(&self, bind_addr: SocketAddr) -> Result<SocketAddr, EgressProxyError> {
        let response = self
            .command(json!({"type": "start", "bind_addr": bind_addr.to_string()}))
            .await?;
        let addr = response
            .get("addr")
            .and_then(Value::as_str)
            .and_then(|raw| raw.parse::<SocketAddr>().ok())
            .ok_or(EgressProxyError::Process)?;
        self.running.store(true, Ordering::SeqCst);
        Ok(addr)
    }

    fn ca_pem(&self) -> Result<String, EgressProxyError> {
        Ok(self.ca_pem.clone())
    }

    async fn shutdown(&self) -> Result<(), EgressProxyError> {
        self.running.store(false, Ordering::SeqCst);
        let _ = self.command(json!({"type": "shutdown"})).await;
        let mut io = self.io.lock().await;
        let _ = io.child.start_kill();
        let _ = io.child.wait().await;
        Ok(())
    }

    fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }
}

pub(in crate::sandbox) fn identity_json(identity: &EgressProxyIdentity) -> Value {
    json!({
        "worker_id": identity.worker_id,
        "session_id": identity.session_id,
        "work_id": identity.work_id,
        "claim_generation": identity.claim_generation,
    })
}

pub(in crate::sandbox) fn config_json(config: &EgressConfig) -> Value {
    json!({
        "allowed": config.allowed.iter().map(|entry| json!({
            "host": entry.host(),
            "port": entry.port(),
        })).collect::<Vec<_>>(),
        "allow_plaintext_http": config.allow_plaintext_http,
        "dns_timeout_ms": duration_ms(config.dns_timeout),
        "connect_timeout_ms": duration_ms(config.connect_timeout),
        "request_timeout_ms": duration_ms(config.request_timeout),
        "max_connections": config.max_connections,
        "max_header_bytes": config.max_header_bytes,
        "max_request_bytes": config.max_request_bytes,
        "max_response_bytes": config.max_response_bytes,
        "ca_validity_ms": duration_ms(config.ca_validity),
        "proxy_port": config.proxy_port,
    })
}

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

async fn run_child() -> Result<(), String> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .try_init();
    let mut reader = BufReader::new(tokio::io::stdin());
    let mut stdout = tokio::io::stdout();
    let mut session: Option<EgressProxySession> = None;
    loop {
        let mut line = String::new();
        let read = reader
            .read_line(&mut line)
            .await
            .map_err(|_| "read control command failed".to_owned())?;
        if read == 0 {
            break;
        }
        let command: Value = match serde_json::from_str(line.trim()) {
            Ok(value) => value,
            Err(_) => {
                write_response(&mut stdout, &json!({"ok": false})).await?;
                continue;
            }
        };
        let (response, stop) = handle_child_command(&mut session, &command).await;
        write_response(&mut stdout, &response).await?;
        if stop {
            break;
        }
    }
    if let Some(session) = session {
        let _ = session.shutdown().await;
    }
    Ok(())
}

async fn write_response(stdout: &mut tokio::io::Stdout, response: &Value) -> Result<(), String> {
    let line = serde_json::to_string(response).map_err(|_| "encode response failed".to_owned())?;
    stdout
        .write_all(line.as_bytes())
        .await
        .map_err(|_| "write control response failed".to_owned())?;
    stdout
        .write_all(b"\n")
        .await
        .map_err(|_| "write control response failed".to_owned())?;
    stdout
        .flush()
        .await
        .map_err(|_| "flush control response failed".to_owned())
}

pub(in crate::sandbox) async fn handle_child_command(
    session: &mut Option<EgressProxySession>,
    command: &Value,
) -> (Value, bool) {
    let kind = command
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    match kind {
        "init" => match init_session(command) {
            Ok((created, ca_pem)) => {
                *session = Some(created);
                let env_cleared = [
                    "PATH",
                    "HOME",
                    "RUST_LOG",
                    "MA_WORKER_ENVIRONMENT_KEY",
                    "DOCKER_HOST",
                    "HTTP_PROXY",
                    "HTTPS_PROXY",
                ]
                .into_iter()
                .all(|name| std::env::var_os(name).is_none());
                let cwd_root = std::env::current_dir()
                    .ok()
                    .is_some_and(|cwd| cwd == Path::new("/"));
                (
                    json!({
                        "ok": true,
                        "ca_pem": ca_pem,
                        "env_cleared": env_cleared,
                        "cwd_root": cwd_root,
                    }),
                    false,
                )
            }
            Err(_) => (json!({"ok": false}), false),
        },
        "register_credential" => {
            let Some(active) = session.as_ref() else {
                return (json!({"ok": false}), false);
            };
            match register_command(active, command) {
                Ok(()) => (json!({"ok": true}), false),
                Err(_) => (json!({"ok": false}), false),
            }
        }
        "start" => {
            let Some(active) = session.as_ref() else {
                return (json!({"ok": false}), false);
            };
            let Some(addr) = command
                .get("bind_addr")
                .and_then(Value::as_str)
                .and_then(|raw| raw.parse::<SocketAddr>().ok())
            else {
                return (json!({"ok": false}), false);
            };
            match active.start_on(addr).await {
                Ok(addr) => (json!({"ok": true, "addr": addr.to_string()}), false),
                Err(_) => (json!({"ok": false}), false),
            }
        }
        "shutdown" => {
            if let Some(active) = session.as_ref() {
                let _ = active.shutdown().await;
            }
            (json!({"ok": true}), true)
        }
        _ => (json!({"ok": false}), false),
    }
}

fn init_session(command: &Value) -> Result<(EgressProxySession, String), ()> {
    let identity = parse_identity(command.get("identity").ok_or(())?)?;
    let config = parse_config(command.get("config").ok_or(())?)?;
    let session = EgressProxySession::new(identity, config).map_err(|_| ())?;
    let ca_pem = session.ca_pem().map_err(|_| ())?;
    Ok((session, ca_pem))
}

fn parse_identity(value: &Value) -> Result<EgressProxyIdentity, ()> {
    Ok(EgressProxyIdentity {
        worker_id: value
            .get("worker_id")
            .and_then(Value::as_str)
            .ok_or(())?
            .to_owned(),
        session_id: value
            .get("session_id")
            .and_then(Value::as_str)
            .ok_or(())?
            .to_owned(),
        work_id: value
            .get("work_id")
            .and_then(Value::as_str)
            .ok_or(())?
            .to_owned(),
        claim_generation: value
            .get("claim_generation")
            .and_then(Value::as_u64)
            .ok_or(())?,
    })
}

fn parse_config(value: &Value) -> Result<EgressConfig, ()> {
    let mut config = EgressConfig::default();
    if let Some(entries) = value.get("allowed").and_then(Value::as_array) {
        for entry in entries {
            let host = entry.get("host").and_then(Value::as_str).ok_or(())?;
            let port = entry.get("port").and_then(Value::as_u64).ok_or(())?;
            let port = u16::try_from(port).map_err(|_| ())?;
            config
                .allowed
                .insert(EgressAllowEntry::new(host, port).map_err(|_| ())?);
        }
    } else {
        return Err(());
    }
    config.allow_plaintext_http = value
        .get("allow_plaintext_http")
        .and_then(Value::as_bool)
        .ok_or(())?;
    config.dns_timeout = parse_ms(value, "dns_timeout_ms")?;
    config.connect_timeout = parse_ms(value, "connect_timeout_ms")?;
    config.request_timeout = parse_ms(value, "request_timeout_ms")?;
    config.max_connections = parse_usize(value, "max_connections")?;
    config.max_header_bytes = parse_usize(value, "max_header_bytes")?;
    config.max_request_bytes = parse_usize(value, "max_request_bytes")?;
    config.max_response_bytes = parse_usize(value, "max_response_bytes")?;
    config.ca_validity = parse_ms(value, "ca_validity_ms")?;
    config.proxy_port = value
        .get("proxy_port")
        .and_then(Value::as_u64)
        .and_then(|port| u16::try_from(port).ok())
        .ok_or(())?;
    config.validate().map_err(|_| ())?;
    Ok(config)
}

fn parse_ms(value: &Value, field: &str) -> Result<Duration, ()> {
    Ok(Duration::from_millis(
        value.get(field).and_then(Value::as_u64).ok_or(())?,
    ))
}

fn parse_usize(value: &Value, field: &str) -> Result<usize, ()> {
    let raw = value.get(field).and_then(Value::as_u64).ok_or(())?;
    usize::try_from(raw).map_err(|_| ())
}

fn register_command(session: &EgressProxySession, command: &Value) -> Result<(), ()> {
    let host = command.get("host").and_then(Value::as_str).ok_or(())?;
    let port = command.get("port").and_then(Value::as_u64).ok_or(())?;
    let port = u16::try_from(port).map_err(|_| ())?;
    let credential_id = command
        .get("credential_id")
        .and_then(Value::as_str)
        .ok_or(())?;
    let header = command.get("header").and_then(Value::as_str).ok_or(())?;
    let secret = command.get("secret").and_then(Value::as_str).ok_or(())?;
    let binding = CredentialBinding::new(credential_id, header).map_err(|_| ())?;
    session
        .register_credential(host, port, binding, SecretString::from(secret.to_owned()))
        .map_err(|_| ())
}
