// SPDX-License-Identifier: Apache-2.0

//! Per-process runtime, JSON-RPC pumps, and routing for the pooled ACP stdio transport.

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use agent_client_protocol_schema::v1::AgentCapabilities;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{mpsc, oneshot};

use super::io::{
    MAX_STDIO_FRAME_BYTES, collect_stderr, decode_line, env_values, read_bounded_line,
    stderr_suffix, write_line,
};
use super::pool_state::{PoolInner, PoolKey};
use super::{AbortOnDrop, AcpStepEvent, AcpTransportError, StdioAcpConfig};
use crate::acp::protocol::{JsonRpcFrame, JsonRpcRequest, RequestId};
use crate::acp::standard::{
    AcpPermissionMode, parse_permission_request, parse_prompt_response, parse_session_notification,
    permission_response_frame, unsupported_method_response,
};

const MAX_CONSECUTIVE_DECODE_FAILURES: usize = 8;

/// Lock a standard mutex, recovering the inner value if a prior holder panicked.
pub(super) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Message delivered to one active ACP session stream.
pub(super) enum SessionInbound {
    Event(AcpStepEvent),
    Error(AcpTransportError),
}

/// Outbound request wait state tracked by JSON-RPC id within one process.
pub(super) enum PendingResponse {
    Setup(oneshot::Sender<Result<JsonRpcFrame, AcpTransportError>>),
    Prompt { session_id: String },
}

/// Mutable per-process session, capacity, and request-routing state.
pub(super) struct ProcessRuntime {
    pub(super) ready: bool,
    pub(super) capabilities: Option<AgentCapabilities>,
    pub(super) used_slots: usize,
    pub(super) reservations: usize,
    pub(super) active: HashMap<String, mpsc::UnboundedSender<SessionInbound>>,
    pub(super) pending: HashMap<RequestId, PendingResponse>,
    pub(super) last_activity: tokio::time::Instant,
}

impl ProcessRuntime {
    pub(super) fn new() -> Self {
        Self {
            ready: false,
            capabilities: None,
            used_slots: 0,
            reservations: 0,
            active: HashMap::new(),
            pending: HashMap::new(),
            last_activity: tokio::time::Instant::now(),
        }
    }
}

/// One persistent stdio ACP child process and its pump handles.
pub(super) struct ProcessEntry {
    pub(super) id: u64,
    pub(super) key: PoolKey,
    pub(super) alive: AtomicBool,
    pub(super) next_request_id: AtomicU64,
    pub(super) write_tx: mpsc::UnboundedSender<JsonRpcFrame>,
    pub(super) child: Mutex<Option<Child>>,
    pub(super) stderr_task: Mutex<Option<AbortOnDrop>>,
    pub(super) pump_tasks: Mutex<Vec<AbortOnDrop>>,
    pub(super) runtime: Mutex<ProcessRuntime>,
}

impl ProcessEntry {
    pub(super) fn next_id(&self) -> RequestId {
        RequestId::Number(self.next_request_id.fetch_add(1, Ordering::SeqCst))
    }
}

/// Spawns one persistent child process, its stderr collector, and its read/write pumps.
pub(super) fn spawn_process_entry(
    inner: &Arc<PoolInner>,
    id: u64,
    key: PoolKey,
    config: &StdioAcpConfig,
) -> Result<Arc<ProcessEntry>, AcpTransportError> {
    let mut command = Command::new(&config.command);
    command
        .args(&config.args)
        .current_dir(&config.cwd)
        .env_clear()
        .envs(&config.env)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = command.spawn().map_err(|error| {
        AcpTransportError::retryable(format!("failed to spawn ACP subprocess: {error}"))
    })?;
    let Some(stdin) = child.stdin.take() else {
        return Err(AcpTransportError::terminal(
            "ACP subprocess did not expose stdin",
        ));
    };
    let Some(stdout) = child.stdout.take() else {
        return Err(AcpTransportError::terminal(
            "ACP subprocess did not expose stdout",
        ));
    };
    let Some(stderr) = child.stderr.take() else {
        return Err(AcpTransportError::terminal(
            "ACP subprocess did not expose stderr",
        ));
    };
    let stderr_text = Arc::new(Mutex::new(String::new()));
    let stderr_capture = Arc::clone(&stderr_text);
    let stderr_task = AbortOnDrop(tokio::spawn(async move {
        collect_stderr(stderr, stderr_capture).await;
    }));
    let (write_tx, write_rx) = mpsc::unbounded_channel();
    let values = env_values(&config.env);
    let writer_task = spawn_writer(Arc::downgrade(inner), id, stdin, write_rx);
    let reader_task = spawn_reader(
        Arc::downgrade(inner),
        id,
        stdout,
        config.permission_mode,
        stderr_text,
        values,
    );
    let entry = Arc::new(ProcessEntry {
        id,
        key,
        alive: AtomicBool::new(true),
        next_request_id: AtomicU64::new(1),
        write_tx,
        child: Mutex::new(Some(child)),
        stderr_task: Mutex::new(Some(stderr_task)),
        pump_tasks: Mutex::new(vec![AbortOnDrop(reader_task), AbortOnDrop(writer_task)]),
        runtime: Mutex::new(ProcessRuntime::new()),
    });
    Ok(entry)
}

fn spawn_writer(
    inner: Weak<PoolInner>,
    process_id: u64,
    mut stdin: ChildStdin,
    mut rx: mpsc::UnboundedReceiver<JsonRpcFrame>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(frame) = rx.recv().await {
            if let Err(error) = write_line(&mut stdin, &frame).await {
                if let Some(inner) = inner.upgrade() {
                    inner.fail_process(process_id, error).await;
                }
                return;
            }
            if inner.strong_count() == 0 {
                break;
            }
        }
        let _ = stdin.shutdown().await;
    })
}

fn spawn_reader(
    inner: Weak<PoolInner>,
    process_id: u64,
    stdout: ChildStdout,
    permission_mode: AcpPermissionMode,
    stderr: Arc<Mutex<String>>,
    env_values: Vec<String>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut reader = BufReader::new(stdout);
        let mut decode_failures = 0usize;
        loop {
            let line = match read_bounded_line(&mut reader, MAX_STDIO_FRAME_BYTES).await {
                Ok(Some(line)) => line,
                Ok(None) => {
                    let suffix = stderr_suffix(&stderr, &env_values);
                    fail_reader(
                        &inner,
                        process_id,
                        AcpTransportError::terminal(format!(
                            "ACP subprocess closed stdout before response{suffix}"
                        )),
                    )
                    .await;
                    return;
                }
                Err(error) => {
                    fail_reader(&inner, process_id, error).await;
                    return;
                }
            };
            let frame = match decode_line(&line) {
                Ok(frame) => {
                    decode_failures = 0;
                    frame
                }
                Err(error) => {
                    decode_failures += 1;
                    if decode_failures >= MAX_CONSECUTIVE_DECODE_FAILURES {
                        fail_reader(&inner, process_id, error).await;
                        return;
                    }
                    tracing::warn!(
                        process_id,
                        error = %error,
                        "ignoring undecodable ACP subprocess output line"
                    );
                    continue;
                }
            };
            let Some(inner) = inner.upgrade() else {
                return;
            };
            if !dispatch_frame(&inner, process_id, frame, permission_mode) {
                return;
            }
        }
    })
}

async fn fail_reader(inner: &Weak<PoolInner>, process_id: u64, error: AcpTransportError) {
    if let Some(inner) = inner.upgrade() {
        inner.fail_process(process_id, error).await;
    }
}

/// Routes one decoded inbound frame to its pending request or active session.
/// Returns `false` when the process is no longer tracked and the reader should stop.
pub(super) fn dispatch_frame(
    inner: &PoolInner,
    process_id: u64,
    frame: JsonRpcFrame,
    permission_mode: AcpPermissionMode,
) -> bool {
    let entry = {
        let state = lock(&inner.state);
        let Some(entry) = state.processes.get(&process_id).cloned() else {
            return false;
        };
        entry
    };
    match frame {
        JsonRpcFrame::Response { id, result } => {
            dispatch_response(&entry, JsonRpcFrame::Response { id, result });
            true
        }
        JsonRpcFrame::Error { id, error } => {
            dispatch_response(&entry, JsonRpcFrame::Error { id, error });
            true
        }
        JsonRpcFrame::Notification { method, params } => {
            dispatch_notification(&entry, &method, params);
            true
        }
        JsonRpcFrame::Request(request) => {
            let active = request
                .params
                .as_ref()
                .and_then(|params| params.get("sessionId"))
                .and_then(serde_json::Value::as_str)
                .is_some_and(|session_id| lock(&entry.runtime).active.contains_key(session_id));
            let response = if request.method == "session/request_permission" && !active {
                unsupported_method_response(request.id.clone(), &request.method)
            } else {
                reverse_response(&request, permission_mode)
            };
            if entry.write_tx.send(response).is_err() {
                tracing::debug!(process_id, "failed to queue reverse ACP response");
            }
            true
        }
    }
}

fn dispatch_response(entry: &ProcessEntry, frame: JsonRpcFrame) {
    let id = match &frame {
        JsonRpcFrame::Response { id, .. } | JsonRpcFrame::Error { id, .. } => id.clone(),
        _ => return,
    };
    let pending = {
        let mut runtime = lock(&entry.runtime);
        runtime.pending.remove(&id)
    };
    match pending {
        Some(PendingResponse::Setup(tx)) => {
            let _ = tx.send(Ok(frame));
        }
        Some(PendingResponse::Prompt { session_id }) => {
            let sender = {
                let runtime = lock(&entry.runtime);
                runtime.active.get(&session_id).cloned()
            };
            let Some(sender) = sender else {
                tracing::debug!(
                    session_id,
                    "ACP prompt response for inactive session ignored"
                );
                return;
            };
            let inbound = match frame {
                JsonRpcFrame::Response { result, .. } => match parse_prompt_response(&result) {
                    Ok(result) => SessionInbound::Event(AcpStepEvent::Finished(result)),
                    Err(error) => {
                        SessionInbound::Error(AcpTransportError::terminal(error.to_string()))
                    }
                },
                JsonRpcFrame::Error { error, .. } => {
                    SessionInbound::Error(AcpTransportError::terminal(format!(
                        "ACP session/prompt failed ({}): {}",
                        error.code, error.message
                    )))
                }
                _ => return,
            };
            let _ = sender.send(inbound);
        }
        None => tracing::debug!(%id, "ignoring ACP response for unknown request id"),
    }
}

fn dispatch_notification(entry: &ProcessEntry, method: &str, params: Option<serde_json::Value>) {
    if method != "session/update" {
        tracing::debug!(%method, "ignoring ACP notification");
        return;
    }
    let Some(params) = params else {
        tracing::debug!("ignoring ACP session/update without params");
        return;
    };
    let Some(session_id) = params
        .get("sessionId")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
    else {
        tracing::debug!("ignoring ACP session/update without sessionId");
        return;
    };
    let sender = {
        let runtime = lock(&entry.runtime);
        runtime.active.get(&session_id).cloned()
    };
    let Some(sender) = sender else {
        tracing::debug!(session_id, "ignoring ACP update for inactive session");
        return;
    };
    let inbound = match parse_session_notification(&params, session_id.as_str()) {
        Ok(Some(update)) => SessionInbound::Event(AcpStepEvent::Update(Box::new(update))),
        Ok(None) => return,
        Err(error) => SessionInbound::Error(AcpTransportError::terminal(error.to_string())),
    };
    let _ = sender.send(inbound);
}

fn reverse_response(request: &JsonRpcRequest, permission_mode: AcpPermissionMode) -> JsonRpcFrame {
    if request.method == "session/request_permission" {
        let Some(params) = request.params.as_ref() else {
            return unsupported_method_response(request.id.clone(), &request.method);
        };
        return match parse_permission_request(params) {
            Ok(permission) => {
                permission_response_frame(request.id.clone(), &permission, permission_mode)
                    .unwrap_or_else(|_| {
                        unsupported_method_response(request.id.clone(), &request.method)
                    })
            }
            Err(_) => unsupported_method_response(request.id.clone(), &request.method),
        };
    }
    unsupported_method_response(request.id.clone(), &request.method)
}

/// Sends one setup request and waits for its matching response frame.
pub(super) async fn setup_exchange(
    entry: &Arc<ProcessEntry>,
    frame: JsonRpcFrame,
    request_id: RequestId,
    timeout: std::time::Duration,
) -> Result<JsonRpcFrame, AcpTransportError> {
    let (tx, rx) = oneshot::channel();
    {
        let mut runtime = lock(&entry.runtime);
        if !entry.alive.load(Ordering::SeqCst) {
            return Err(AcpTransportError::terminal("ACP subprocess is not running"));
        }
        runtime
            .pending
            .insert(request_id.clone(), PendingResponse::Setup(tx));
    }
    let guard = SetupGuard {
        entry: Arc::clone(entry),
        id: request_id,
    };
    entry.write_tx.send(frame).map_err(|_| {
        AcpTransportError::retryable("failed to write ACP subprocess stdin: channel closed")
    })?;
    match tokio::time::timeout(timeout, rx).await {
        Ok(Ok(Ok(frame))) => {
            drop(guard);
            Ok(frame)
        }
        Ok(Ok(Err(error))) => Err(error),
        Ok(Err(_)) => Err(AcpTransportError::terminal(
            "ACP subprocess closed before response",
        )),
        Err(_) => Err(AcpTransportError::retryable(
            "ACP subprocess timed out awaiting response",
        )),
    }
}

struct SetupGuard {
    entry: Arc<ProcessEntry>,
    id: RequestId,
}

impl Drop for SetupGuard {
    fn drop(&mut self) {
        let mut runtime = lock(&self.entry.runtime);
        runtime.pending.remove(&self.id);
    }
}
