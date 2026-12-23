// SPDX-License-Identifier: Apache-2.0

//! ACP stdio subprocess transport with full-duplex JSON-RPC pump (one process per step).

use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_client_protocol_schema::v1::SessionId;
use async_trait::async_trait;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

use super::io::{
    CLOSE_TIMEOUT, collect_stderr, decode_line, env_values, read_bounded_line, response_result,
    shutdown_child, stderr_suffix, write_line,
};
use super::{
    AbortOnDrop, AcpOpenRequest, AcpStepEvent, AcpStepStream, AcpTransport, AcpTransportError,
    StdioAcpConfig, prompt_outcome_unknown,
};
use crate::acp::protocol::{JsonRpcFrame, JsonRpcRequest, RequestId};
use crate::acp::standard::{
    AcpPermissionMode, build_cancel_notification, build_initialize_request,
    build_new_session_request, build_prompt_request, build_set_model_request,
    parse_initialize_response, parse_new_session, parse_permission_request, parse_prompt_response,
    parse_session_notification, permission_response_frame, unsupported_method_response,
};

/// Stdio subprocess transport.
#[derive(Debug, Clone)]
pub struct StdioAcpTransport {
    config: StdioAcpConfig,
}

impl StdioAcpTransport {
    /// Creates a stdio transport after validating its configuration.
    pub fn new(config: StdioAcpConfig) -> Result<Self, AcpTransportError> {
        config.validate()?;
        Ok(Self { config })
    }
}

struct SpawnedChild {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    stderr: Arc<Mutex<String>>,
    stderr_task: AbortOnDrop,
    env_values: Vec<String>,
}

impl SpawnedChild {
    async fn exchange(
        &mut self,
        frame: &JsonRpcFrame,
        permission_mode: AcpPermissionMode,
    ) -> Result<JsonRpcFrame, AcpTransportError> {
        write_line(&mut self.stdin, frame).await?;
        await_response(&mut self.stdin, &mut self.stdout, permission_mode).await
    }

    async fn shutdown(mut self) {
        shutdown_child(&mut self.child, None, self.stderr_task).await;
    }
}

async fn spawn_child(config: &StdioAcpConfig) -> Result<SpawnedChild, AcpTransportError> {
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
    Ok(SpawnedChild {
        child,
        stdin,
        stdout: BufReader::new(stdout),
        stderr: stderr_text,
        stderr_task,
        env_values: env_values(&config.env),
    })
}

fn open_timeout_error() -> AcpTransportError {
    AcpTransportError::retryable("ACP stdio transport open timed out")
}

async fn setup_session(
    spawned: &mut SpawnedChild,
    config: &StdioAcpConfig,
    request: &AcpOpenRequest,
) -> Result<(SessionId, RequestId), AcpTransportError> {
    let initialize =
        build_initialize_request(RequestId::Number(1)).map_err(AcpTransportError::from_protocol)?;
    let init_frame = spawned
        .exchange(&initialize, config.permission_mode)
        .await?;
    let init_result = response_result(&init_frame, &RequestId::Number(1), "initialize")?;
    let initialized =
        parse_initialize_response(&init_result).map_err(AcpTransportError::from_protocol)?;
    tracing::debug!(
        load_session = initialized.agent_capabilities.load_session,
        "ACP stdio session initialized"
    );

    let new_session = build_new_session_request(RequestId::Number(2), &config.cwd)
        .map_err(AcpTransportError::from_protocol)?;
    let session_frame = spawned
        .exchange(&new_session, config.permission_mode)
        .await?;
    let session_result = response_result(&session_frame, &RequestId::Number(2), "session/new")?;
    let session = parse_new_session(&session_result).map_err(AcpTransportError::from_protocol)?;
    let session_id = session.session_id;
    let mut next_id = 3u64;

    if let Some(model) = request.model.as_deref() {
        let options = session.config_options.as_deref().unwrap_or(&[]);
        let model_request =
            build_set_model_request(RequestId::Number(next_id), &session_id, options, model)
                .map_err(AcpTransportError::from_protocol)?;
        match model_request {
            Some(frame) => {
                let expected = RequestId::Number(next_id);
                let response = spawned.exchange(&frame, config.permission_mode).await?;
                match response {
                    JsonRpcFrame::Response { id, .. } if id == expected => {}
                    JsonRpcFrame::Error { id, error } if id == expected => {
                        tracing::debug!(
                            code = error.code,
                            message = %error.message,
                            model,
                            "ACP model configuration not applied; continuing with agent default"
                        );
                    }
                    _ => {
                        return Err(AcpTransportError::terminal(
                            "ACP session/set_config_option response id mismatch",
                        ));
                    }
                }
                next_id += 1;
            }
            None => tracing::debug!(
                model,
                "ACP agent did not advertise requested model via session/set_config_option"
            ),
        }
    }
    Ok((session_id, RequestId::Number(next_id)))
}

#[async_trait]
impl AcpTransport for StdioAcpTransport {
    async fn open(
        &self,
        request: AcpOpenRequest,
        timeout: Duration,
    ) -> Result<Box<dyn AcpStepStream>, AcpTransportError> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut stream = self.open_session(request, timeout).await?;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if let Err(error) = stream.start_prompt(remaining).await {
            let _ = stream.close().await;
            return Err(error);
        }
        Ok(stream)
    }

    async fn open_session(
        &self,
        request: AcpOpenRequest,
        timeout: Duration,
    ) -> Result<Box<dyn AcpStepStream>, AcpTransportError> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut spawned = match tokio::time::timeout_at(deadline, spawn_child(&self.config)).await {
            Ok(result) => result?,
            Err(_) => return Err(open_timeout_error()),
        };
        let opened = tokio::time::timeout_at(
            deadline,
            setup_session(&mut spawned, &self.config, &request),
        )
        .await;
        let (session_id, prompt_id) = match opened {
            Ok(Ok(opened)) => opened,
            Ok(Err(error)) => {
                spawned.shutdown().await;
                return Err(error);
            }
            Err(_) => {
                spawned.shutdown().await;
                return Err(open_timeout_error());
            }
        };
        let prompt_frame =
            match build_prompt_request(prompt_id.clone(), &session_id, request.replay_prompt) {
                Ok(frame) => frame,
                Err(error) => {
                    spawned.shutdown().await;
                    return Err(AcpTransportError::from_protocol(error));
                }
            };
        Ok(Box::new(StdioAcpStream {
            child: spawned.child,
            stdin: Some(spawned.stdin),
            stdout: spawned.stdout,
            session_id,
            prompt_id,
            prompt_frame: Some(prompt_frame),
            prompt_started: false,
            permission_mode: self.config.permission_mode,
            stderr: spawned.stderr,
            stderr_task: spawned.stderr_task,
            env_values: spawned.env_values,
        }))
    }
}

async fn await_response(
    stdin: &mut ChildStdin,
    stdout: &mut BufReader<ChildStdout>,
    permission_mode: AcpPermissionMode,
) -> Result<JsonRpcFrame, AcpTransportError> {
    loop {
        let Some(line) = read_bounded_line(stdout, super::io::MAX_STDIO_FRAME_BYTES).await? else {
            return Err(AcpTransportError::terminal(
                "ACP subprocess closed stdout before response",
            ));
        };
        let frame = decode_line(&line)?;
        match frame {
            JsonRpcFrame::Response { .. } | JsonRpcFrame::Error { .. } => return Ok(frame),
            JsonRpcFrame::Request(request) => {
                let response = handle_reverse_request(&request, permission_mode, None)?;
                write_line(stdin, &response).await?;
            }
            JsonRpcFrame::Notification { method, .. } => {
                tracing::debug!(%method, "ignoring ACP notification during setup");
            }
        }
    }
}

fn handle_reverse_request(
    request: &JsonRpcRequest,
    permission_mode: AcpPermissionMode,
    expected_session: Option<&SessionId>,
) -> Result<JsonRpcFrame, AcpTransportError> {
    if request.method == "session/request_permission" {
        let params = request.params.as_ref().ok_or_else(|| {
            AcpTransportError::terminal("session/request_permission missing params")
        })?;
        let permission =
            parse_permission_request(params).map_err(AcpTransportError::from_protocol)?;
        if let Some(expected) = expected_session
            && permission.session_id != *expected
        {
            return Err(AcpTransportError::terminal(
                "session/request_permission targets a different session",
            ));
        }
        return permission_response_frame(request.id.clone(), &permission, permission_mode)
            .map_err(AcpTransportError::from_protocol);
    }
    Ok(unsupported_method_response(
        request.id.clone(),
        &request.method,
    ))
}

struct StdioAcpStream {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    session_id: SessionId,
    prompt_id: RequestId,
    prompt_frame: Option<JsonRpcFrame>,
    prompt_started: bool,
    permission_mode: AcpPermissionMode,
    stderr: Arc<Mutex<String>>,
    stderr_task: AbortOnDrop,
    env_values: Vec<String>,
}

#[async_trait]
impl AcpStepStream for StdioAcpStream {
    async fn next_event(&mut self) -> Result<Option<AcpStepEvent>, AcpTransportError> {
        loop {
            let Some(line) =
                read_bounded_line(&mut self.stdout, super::io::MAX_STDIO_FRAME_BYTES).await?
            else {
                let suffix = stderr_suffix(&self.stderr, &self.env_values);
                return Err(AcpTransportError::terminal(format!(
                    "ACP subprocess closed stdout before prompt response{suffix}"
                )));
            };
            let frame = decode_line(&line)?;
            match frame {
                JsonRpcFrame::Notification { method, params } => {
                    if method == "session/update" {
                        let Some(params) = params else {
                            return Err(AcpTransportError::terminal(
                                "session/update missing params",
                            ));
                        };
                        if let Some(update) =
                            parse_session_notification(&params, self.session_id.0.as_ref())
                                .map_err(AcpTransportError::from_protocol)?
                        {
                            return Ok(Some(AcpStepEvent::Update(Box::new(update))));
                        }
                    } else {
                        tracing::debug!(%method, "ignoring ACP notification");
                    }
                }
                JsonRpcFrame::Request(request) => {
                    let response = handle_reverse_request(
                        &request,
                        self.permission_mode,
                        Some(&self.session_id),
                    )?;
                    let Some(stdin) = self.stdin.as_mut() else {
                        return Err(AcpTransportError::terminal(
                            "ACP subprocess stdin is closed",
                        ));
                    };
                    write_line(stdin, &response).await?;
                }
                JsonRpcFrame::Response { id, result } if id == self.prompt_id => {
                    let result =
                        parse_prompt_response(&result).map_err(AcpTransportError::from_protocol)?;
                    return Ok(Some(AcpStepEvent::Finished(result)));
                }
                JsonRpcFrame::Response { id, .. } => {
                    return Err(AcpTransportError::terminal(format!(
                        "ACP session/prompt response id {id} does not match request id {}",
                        self.prompt_id
                    )));
                }
                JsonRpcFrame::Error { id, error } if id == self.prompt_id => {
                    return Err(AcpTransportError::terminal(format!(
                        "ACP session/prompt failed ({}): {}",
                        error.code, error.message
                    )));
                }
                JsonRpcFrame::Error { id, .. } => {
                    return Err(AcpTransportError::terminal(format!(
                        "ACP session/prompt error id {id} does not match request id {}",
                        self.prompt_id
                    )));
                }
            }
        }
    }

    async fn start_prompt(&mut self, timeout: Duration) -> Result<(), AcpTransportError> {
        if self.prompt_started {
            return Err(AcpTransportError::terminal(
                "ACP stdio prompt was already started",
            ));
        }
        let Some(prompt_frame) = self.prompt_frame.take() else {
            return Err(AcpTransportError::terminal(
                "ACP stdio prompt frame is missing",
            ));
        };
        self.prompt_started = true;
        let Some(stdin) = self.stdin.as_mut() else {
            return Err(prompt_outcome_unknown(
                "ACP subprocess stdin is closed before prompt dispatch",
            ));
        };
        match tokio::time::timeout(timeout, write_line(stdin, &prompt_frame)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(prompt_outcome_unknown(error.message)),
            Err(_) => Err(prompt_outcome_unknown("ACP stdio prompt write timed out")),
        }
    }

    async fn cancel(&mut self) -> Result<(), AcpTransportError> {
        let Some(stdin) = self.stdin.as_mut() else {
            return Ok(());
        };
        let frame = build_cancel_notification(&self.session_id)
            .map_err(AcpTransportError::from_protocol)?;
        write_line(stdin, &frame).await
    }

    async fn close(&mut self) -> Result<(), AcpTransportError> {
        if let Some(mut stdin) = self.stdin.take() {
            let _ = stdin.shutdown().await;
        }
        let waited = tokio::time::timeout(CLOSE_TIMEOUT, self.child.wait()).await;
        if waited.is_err() {
            let _ = self.child.kill().await;
            let _ = self.child.wait().await;
        }
        self.stderr_task.abort();
        Ok(())
    }
}
