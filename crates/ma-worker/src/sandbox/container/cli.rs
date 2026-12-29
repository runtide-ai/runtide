// SPDX-License-Identifier: Apache-2.0

//! Runtime CLI fallback backend (`docker`/`podman`/absolute path) for session containers.

mod network;

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::pin::Pin;
use std::process::Stdio;
use std::time::Duration;

use futures_util::stream;
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;

use super::ContainerSandboxOptions;
use super::backend::{
    ContainerInspect, ContainerRuntime, ContainerSpec, ExecChunk, ExecProcess, ExecSpec,
    ExitFuture, OutputStream, RuntimeError,
};
use super::spec::{build_container_create_args, build_exec_args};
use crate::sandbox::runtime::{
    ContainerRuntimeAvailability, ContainerRuntimeUnavailableReason, DOCKER_PROBE_TIMEOUT,
};
use crate::sandbox::session::{ObservedContainer, ObservedNetwork};

const RUNTIME_PATH: &str = "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin";
const IMAGE_PULL_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const IMAGE_INSPECT_TIMEOUT: Duration = Duration::from_secs(30);

/// CLI backend invoking the configured container runtime binary.
#[derive(Debug, Clone)]
pub(super) struct CliBackend {
    options: ContainerSandboxOptions,
}

impl CliBackend {
    /// Creates a CLI backend using `options`.
    pub(super) fn new(options: ContainerSandboxOptions) -> Self {
        Self { options }
    }

    fn command(&self, args: &[String]) -> Command {
        let mut command = Command::new(&self.options.runtime);
        command
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env_clear()
            .env("PATH", RUNTIME_PATH)
            .kill_on_drop(true);
        if let Some(host) = self.options.docker_host.as_deref() {
            command.env("DOCKER_HOST", host);
        }
        if let Some(host) = self.options.container_host.as_deref() {
            command.env("CONTAINER_HOST", host);
        }
        command
    }

    async fn run(
        &self,
        args: &[String],
        timeout: Option<Duration>,
    ) -> Result<std::process::Output, RuntimeError> {
        let mut command = self.command(args);
        let child = spawn_with_busy_retry(&mut command).await.map_err(|error| {
            RuntimeError::Message(format!(
                "container runtime {} failed to start: {error}",
                self.options.runtime
            ))
        })?;
        let wait = child.wait_with_output();
        match timeout {
            Some(limit) => match tokio::time::timeout(limit, wait).await {
                Ok(result) => result.map_err(|error| {
                    RuntimeError::Message(format!("container runtime command failed: {error}"))
                }),
                Err(_) => Err(RuntimeError::TimedOut(format!(
                    "container runtime command {} timed out",
                    args.first().map(String::as_str).unwrap_or("unknown")
                ))),
            },
            None => wait.await.map_err(|error| {
                RuntimeError::Message(format!("container runtime command failed: {error}"))
            }),
        }
    }

    async fn ensure_image(&self, image: &str) -> Result<(), RuntimeError> {
        let args = vec!["image".to_owned(), "inspect".to_owned(), image.to_owned()];
        let output = self.run(&args, Some(IMAGE_INSPECT_TIMEOUT)).await?;
        if output.status.success() {
            return Ok(());
        }
        self.pull_image(image).await
    }

    async fn pull_image(&self, image: &str) -> Result<(), RuntimeError> {
        let args = vec!["pull".to_owned(), image.to_owned()];
        let output = self.run(&args, Some(IMAGE_PULL_TIMEOUT)).await?;
        if output.status.success() {
            return Ok(());
        }
        Err(RuntimeError::Message(format!(
            "container image {image} unavailable: {}",
            bounded_detail(&output.stderr)
        )))
    }

    async fn create_and_start(&self, spec: &ContainerSpec) -> Result<(), RuntimeError> {
        let args = build_container_create_args(spec);
        let mut created = self.run(&args, None).await?;
        if !created.status.success() && missing_image(&created.stderr) {
            self.pull_image(&spec.image).await?;
            created = self.run(&args, None).await?;
        }
        if !created.status.success() {
            return Err(RuntimeError::Message(format!(
                "container create failed: {}",
                bounded_detail(&created.stderr)
            )));
        }
        let start = vec!["start".to_owned(), spec.name.clone()];
        let started = self.run(&start, None).await?;
        if !started.status.success() {
            return Err(RuntimeError::Message(format!(
                "container start failed: {}",
                bounded_detail(&started.stderr)
            )));
        }
        Ok(())
    }

    async fn inspect(&self, name: &str) -> Result<Option<ContainerInspect>, RuntimeError> {
        let args = vec!["inspect".to_owned(), name.to_owned()];
        let output = self.run(&args, None).await?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr).to_ascii_lowercase();
            if stderr.contains("no such") || stderr.contains("not found") {
                return Ok(None);
            }
            return Err(RuntimeError::Message(format!(
                "container inspect failed: {}",
                bounded_detail(&output.stderr)
            )));
        }
        let value: Value = serde_json::from_slice(&output.stdout).map_err(|error| {
            RuntimeError::Message(format!("container inspect returned invalid JSON: {error}"))
        })?;
        let object = match &value {
            Value::Array(items) => items.first().unwrap_or(&Value::Null),
            other => other,
        };
        let running = object
            .pointer("/State/Running")
            .and_then(Value::as_bool)
            .unwrap_or_else(|| {
                object
                    .pointer("/State/Status")
                    .and_then(Value::as_str)
                    .is_some_and(|status| status == "running")
            });
        let mut labels = BTreeMap::new();
        if let Some(map) = object.pointer("/Config/Labels").and_then(Value::as_object) {
            for (key, value) in map {
                if let Some(value) = value.as_str() {
                    labels.insert(key.clone(), value.to_owned());
                }
            }
        }
        let id = object
            .pointer("/Id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        Ok(Some(ContainerInspect {
            running,
            id,
            labels,
        }))
    }

    async fn list_managed(&self) -> Result<Vec<ObservedContainer>, RuntimeError> {
        let args = vec![
            "ps".to_owned(),
            "-a".to_owned(),
            "--filter".to_owned(),
            "label=runtide.managed=true".to_owned(),
            "--format".to_owned(),
            "{{.Names}}".to_owned(),
        ];
        let output = self.run(&args, None).await?;
        if !output.status.success() {
            return Err(RuntimeError::Message(format!(
                "container list failed: {}",
                bounded_detail(&output.stderr)
            )));
        }
        let mut names: Vec<String> = String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(|line| line.trim().trim_start_matches('/').to_owned())
            .filter(|line| !line.is_empty())
            .collect();
        names.sort();
        names.dedup();
        let mut observed = Vec::new();
        for name in names {
            if let Some(info) = self.inspect(&name).await? {
                observed.push(ObservedContainer {
                    name,
                    labels: info.labels,
                });
            }
        }
        Ok(observed)
    }

    #[allow(clippy::cognitive_complexity)]
    async fn start_exec(&self, spec: &ExecSpec) -> Result<ExecProcess, RuntimeError> {
        let args = build_exec_args(spec);
        let mut command = self.command(&args);
        if spec.attach_stdin {
            command.stdin(Stdio::piped());
        }
        // The exec client must stay attached until the in-container process tree is killed;
        // dropping the future alone must not orphan the in-container wrapper.
        command.kill_on_drop(false);
        let mut child = spawn_with_busy_retry(&mut command).await.map_err(|error| {
            RuntimeError::Message(format!("container exec failed to start: {error}"))
        })?;
        let stdin = child
            .stdin
            .take()
            .map(|stdin| Box::pin(stdin) as Pin<Box<dyn tokio::io::AsyncWrite + Send>>);
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let output = stream::unfold((stdout, stderr), |(stdout, stderr)| async move {
            let mut out_buf = [0u8; 8192];
            let mut err_buf = [0u8; 8192];
            let mut state = (stdout, stderr);
            loop {
                if state.0.is_none() && state.1.is_none() {
                    return None;
                }
                let out_open = state.0.is_some();
                let err_open = state.1.is_some();
                enum ReadEvent {
                    Out(std::io::Result<usize>),
                    Err(std::io::Result<usize>),
                }
                let event = tokio::select! {
                    result = read_pipe(&mut state.0, &mut out_buf), if out_open => ReadEvent::Out(result),
                    result = read_pipe(&mut state.1, &mut err_buf), if err_open => ReadEvent::Err(result),
                };
                match event {
                    ReadEvent::Out(Ok(0)) => state.0 = None,
                    ReadEvent::Out(Ok(read)) => {
                        return Some((Ok(ExecChunk::Stdout(out_buf[..read].to_vec())), state));
                    }
                    ReadEvent::Out(Err(error)) => {
                        return Some((
                            Err(RuntimeError::Message(format!(
                                "container exec stdout read failed: {error}"
                            ))),
                            state,
                        ));
                    }
                    ReadEvent::Err(Ok(0)) => state.1 = None,
                    ReadEvent::Err(Ok(read)) => {
                        return Some((Ok(ExecChunk::Stderr(err_buf[..read].to_vec())), state));
                    }
                    ReadEvent::Err(Err(error)) => {
                        return Some((
                            Err(RuntimeError::Message(format!(
                                "container exec stderr read failed: {error}"
                            ))),
                            state,
                        ));
                    }
                }
            }
        });
        let output: OutputStream = Box::pin(output);
        let exit: ExitFuture = Box::pin(async move {
            let status = child.wait().await.map_err(|error| {
                RuntimeError::Message(format!("container exec wait failed: {error}"))
            })?;
            Ok(status.code().map(i64::from).unwrap_or(-1))
        });
        Ok(ExecProcess {
            output,
            exit,
            stdin,
        })
    }

    async fn remove_force(&self, name: &str) -> Result<(), RuntimeError> {
        let args = vec!["rm".to_owned(), "-f".to_owned(), name.to_owned()];
        let output = self.run(&args, None).await?;
        if output.status.success() {
            return Ok(());
        }
        let stderr = String::from_utf8_lossy(&output.stderr).to_ascii_lowercase();
        if stderr.contains("no such")
            || stderr.contains("not found")
            || stderr.contains("being removed")
        {
            return Ok(());
        }
        Err(RuntimeError::Message(format!(
            "container force removal failed: {}",
            bounded_detail(&output.stderr)
        )))
    }
}

fn missing_image(stderr: &[u8]) -> bool {
    let lowered = String::from_utf8_lossy(stderr).to_ascii_lowercase();
    lowered.contains("no such image")
        || lowered.contains("unable to find image")
        || lowered.contains("image not known")
        || lowered.contains("not found")
}

pub(super) fn bounded_detail(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    let trimmed = text.trim();
    let mut end = trimmed.len().min(1024);
    while end > 0 && !trimmed.is_char_boundary(end) {
        end -= 1;
    }
    trimmed[..end].to_owned()
}

/// Retries `Command::spawn` briefly on Linux `ETXTBSY` (`ExecutableFileBusy`) when another thread
/// concurrently forked while a freshly written script/binary descriptor was closing.
async fn spawn_with_busy_retry(command: &mut Command) -> std::io::Result<tokio::process::Child> {
    const MAX_ATTEMPTS: usize = 8;
    for attempt in 0..MAX_ATTEMPTS {
        match command.spawn() {
            Ok(child) => return Ok(child),
            Err(error)
                if error.kind() == std::io::ErrorKind::ExecutableFileBusy
                    && attempt + 1 < MAX_ATTEMPTS =>
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err(error) => return Err(error),
        }
    }
    command.spawn()
}

async fn read_pipe<R: AsyncRead + Unpin>(
    reader: &mut Option<R>,
    buffer: &mut [u8],
) -> std::io::Result<usize> {
    match reader {
        Some(pipe) => pipe.read(buffer).await,
        None => Ok(0),
    }
}

#[async_trait::async_trait]
impl ContainerRuntime for CliBackend {
    async fn probe(&self) -> ContainerRuntimeAvailability {
        let args = vec!["ps".to_owned(), "-aq".to_owned()];
        match self.run(&args, Some(DOCKER_PROBE_TIMEOUT)).await {
            Ok(output) if output.status.success() => ContainerRuntimeAvailability::Available,
            Ok(_) => ContainerRuntimeAvailability::Unavailable(
                ContainerRuntimeUnavailableReason::ConnectionFailed,
            ),
            Err(RuntimeError::TimedOut(_)) => ContainerRuntimeAvailability::Unavailable(
                ContainerRuntimeUnavailableReason::TimedOut,
            ),
            Err(_) => ContainerRuntimeAvailability::Unavailable(
                ContainerRuntimeUnavailableReason::ConnectionFailed,
            ),
        }
    }

    async fn ensure_image(&self, image: &str) -> Result<(), RuntimeError> {
        CliBackend::ensure_image(self, image).await
    }

    async fn create_and_start(&self, spec: &ContainerSpec) -> Result<(), RuntimeError> {
        CliBackend::create_and_start(self, spec).await
    }

    async fn inspect(&self, name: &str) -> Result<Option<ContainerInspect>, RuntimeError> {
        CliBackend::inspect(self, name).await
    }

    async fn list_managed(&self) -> Result<Vec<ObservedContainer>, RuntimeError> {
        CliBackend::list_managed(self).await
    }

    async fn start_exec(&self, spec: &ExecSpec) -> Result<ExecProcess, RuntimeError> {
        CliBackend::start_exec(self, spec).await
    }

    async fn remove_force(&self, name: &str) -> Result<(), RuntimeError> {
        CliBackend::remove_force(self, name).await
    }

    async fn ensure_internal_network(
        &self,
        name: &str,
        labels: &BTreeMap<String, String>,
    ) -> Result<IpAddr, RuntimeError> {
        self.ensure_internal_network_impl(name, labels).await
    }

    async fn remove_network(&self, name: &str) -> Result<(), RuntimeError> {
        self.remove_network_impl(name).await
    }

    async fn list_managed_networks(&self) -> Result<Vec<ObservedNetwork>, RuntimeError> {
        self.list_managed_networks_impl().await
    }
}
