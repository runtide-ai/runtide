// SPDX-License-Identifier: Apache-2.0

//! `local-process` provider: spawns the configured worker executable directly
//! with no shell, applies profile `worker_env` and provider labels, and
//! delivers the launch credential only through the per-launch `0600` file.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use ma_domain::worker_contract::WorkerInvocation;
use tokio::process::{Child, Command};

use self::registry::{LocalChild, LocalExit, LocalRegistry};
use super::{
    LABEL_LAUNCH_REQUEST_ID, LABEL_PROFILE, OwnedResource, Provider, ProviderError,
    ProviderResource, ProviderStatus, StartRequest, StartedResource, provider_labels,
};
use crate::config::ProfileConfig;
use crate::placeholder::{PlaceholderValues, is_label_safe, render_args};
use crate::work_root::{ProviderFile, read_provider_file, write_provider_file};

mod process;
mod registry;

const STOP_TIMEOUT: Duration = Duration::from_secs(5);

/// Runs the reference worker binary as a child process.
#[derive(Debug)]
pub struct LocalProcessProvider {
    worker_binary: PathBuf,
    profile: ProfileConfig,
    work_root: PathBuf,
    registry: Arc<LocalRegistry>,
}

impl LocalProcessProvider {
    /// Creates a provider for one `local-process` profile.
    #[must_use]
    pub fn new(worker_binary: PathBuf, profile: ProfileConfig, work_root: PathBuf) -> Self {
        Self {
            worker_binary,
            profile,
            work_root,
            registry: Arc::new(LocalRegistry::new()),
        }
    }

    /// Waits for the tracked child process of a launch to exit.
    ///
    /// Returns `None` when the launch is not tracked by this provider instance.
    pub async fn wait_for_exit(&self, launch_id: &str) -> Option<Option<i32>> {
        self.registry.wait_for_exit(launch_id).await
    }

    fn labels(&self, request: &StartRequest) -> BTreeMap<String, String> {
        provider_labels(
            &request.workspace_id,
            &request.environment_id,
            &request.launch_request_id,
            &self.profile.name,
        )
    }

    fn build_command(&self, request: &StartRequest) -> Result<Command, ProviderError> {
        let mut values = PlaceholderValues::new();
        values.set("launch_request_id", request.launch_request_id.clone());
        values.set("environment_id", request.environment_id.clone());
        values.set("workspace_id", request.workspace_id.clone());
        values.set("worker_id", request.worker_id.clone());
        values.set(
            "credential_file",
            request.credential_file.to_string_lossy().into_owned(),
        );
        values.set("api_url", request.api_url.clone());
        let worker_args = render_args(&self.profile.worker_args, &values)?;
        let labels = self.labels(request);
        let invocation = WorkerInvocation {
            base_url: request.api_url.clone(),
            environment_id: request.environment_id.clone(),
            worker_id: request.worker_id.clone(),
            environment_key_file: request.credential_file.clone(),
            deployment_profile: self.profile.deployment_profile,
            sandbox_provider: self.profile.sandbox_provider,
        };
        let mut command = Command::new(&self.worker_binary);
        command.args(invocation.argv()).args(worker_args);
        for (key, value) in invocation.env_vars() {
            command.env(key, value);
        }
        for (key, value) in &self.profile.worker_env {
            command.env(key, value);
        }
        for (key, value) in &labels {
            command.env(key, value);
        }
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        Ok(command)
    }

    async fn spawn_and_track(
        &self,
        request: &StartRequest,
        mut child: Child,
    ) -> Result<StartedResource, ProviderError> {
        let pid = child.id().ok_or_else(|| ProviderError::Spawn {
            program: self.worker_binary.clone(),
            reason: "spawned process has no pid".to_owned(),
        })?;
        let provider_ref = format!("local-{pid}");
        let labels = self.labels(request);
        let generation = self.registry.next_generation();
        {
            let mut children = self.registry.children.lock().await;
            children.insert(
                request.launch_request_id.clone(),
                LocalChild {
                    pid,
                    generation,
                    exit: LocalExit::Running,
                },
            );
        }
        let file = ProviderFile {
            provider_ref: provider_ref.clone(),
            labels: labels.clone(),
            profile: self.profile.name.clone(),
            worker_id: request.worker_id.clone(),
        };
        if let Err(error) =
            write_provider_file(&self.work_root, &request.launch_request_id, &file).await
        {
            let _ = child.kill().await;
            let mut children = self.registry.children.lock().await;
            children.remove(&request.launch_request_id);
            return Err(ProviderError::WorkRoot(error));
        }
        let registry = Arc::clone(&self.registry);
        let launch_id = request.launch_request_id.clone();
        let watched_pid = pid;
        tokio::spawn(async move {
            let code = match child.wait().await {
                Ok(status) => status.code(),
                Err(_) => None,
            };
            {
                let mut children = registry.children.lock().await;
                if let Some(entry) = children.get_mut(&launch_id)
                    && entry.pid == watched_pid
                    && entry.generation == generation
                {
                    entry.exit = LocalExit::Exited(code);
                }
            }
            registry.notify();
        });
        Ok(StartedResource {
            provider_ref,
            worker_id: request.worker_id.clone(),
            labels,
        })
    }
}

fn validate_request_labels(request: &StartRequest) -> Result<(), ProviderError> {
    for (field, value) in [
        ("launch_request_id", request.launch_request_id.as_str()),
        ("environment_id", request.environment_id.as_str()),
        ("workspace_id", request.workspace_id.as_str()),
        ("worker_id", request.worker_id.as_str()),
    ] {
        if !is_label_safe(value) {
            return Err(ProviderError::InvalidLabel { field });
        }
    }
    Ok(())
}

fn parse_provider_ref_pid(provider_ref: &str) -> Option<u32> {
    provider_ref
        .strip_prefix("local-")
        .and_then(|pid| pid.parse::<u32>().ok())
}

#[cfg(unix)]
async fn kill_pid(pid: u32) -> Result<(), ProviderError> {
    let status = Command::new("kill")
        .arg("-KILL")
        .arg(pid.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .map_err(|error| ProviderError::Spawn {
            program: PathBuf::from("kill"),
            reason: if error.kind() == std::io::ErrorKind::NotFound {
                "command not found".to_owned()
            } else {
                "could not spawn signal command".to_owned()
            },
        })?;
    if status.success() {
        Ok(())
    } else {
        Err(ProviderError::Command {
            program: PathBuf::from("kill"),
            reason: format!("exit status {}", status.code().unwrap_or(-1)),
        })
    }
}

#[cfg(not(unix))]
async fn kill_pid(_pid: u32) -> Result<(), ProviderError> {
    Err(ProviderError::Command {
        program: PathBuf::from("kill"),
        reason: "local-process stop is only supported on unix".to_owned(),
    })
}

#[cfg(unix)]
async fn pid_alive(pid: u32) -> Result<bool, ProviderError> {
    let status = Command::new("kill")
        .arg("-0")
        .arg(pid.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .map_err(|error| ProviderError::Spawn {
            program: PathBuf::from("kill"),
            reason: if error.kind() == std::io::ErrorKind::NotFound {
                "command not found".to_owned()
            } else {
                "could not spawn signal probe".to_owned()
            },
        })?;
    Ok(status.success())
}

#[cfg(not(unix))]
async fn pid_alive(_pid: u32) -> Result<bool, ProviderError> {
    Err(ProviderError::Command {
        program: PathBuf::from("kill"),
        reason: "local-process probe is only supported on unix".to_owned(),
    })
}

#[async_trait]
impl Provider for LocalProcessProvider {
    async fn start(&self, request: &StartRequest) -> Result<StartedResource, ProviderError> {
        validate_request_labels(request)?;
        let mut command = self.build_command(request)?;
        let child = command.spawn().map_err(|error| ProviderError::Spawn {
            program: self.worker_binary.clone(),
            reason: match error.kind() {
                std::io::ErrorKind::NotFound => "command not found".to_owned(),
                std::io::ErrorKind::PermissionDenied => "permission denied".to_owned(),
                _ => "could not spawn process".to_owned(),
            },
        })?;
        self.spawn_and_track(request, child).await
    }

    async fn probe(&self, resource: &ProviderResource) -> ProviderStatus {
        {
            let children = self.registry.children.lock().await;
            if let Some(child) = children.get(&resource.launch_request_id) {
                return match child.exit {
                    LocalExit::Running => ProviderStatus::Running,
                    LocalExit::Exited(code) => ProviderStatus::Exited { code },
                };
            }
        }
        let Some(pid) = parse_provider_ref_pid(&resource.provider_ref) else {
            return ProviderStatus::Missing;
        };
        let worker_id = resource.worker_id.as_deref().unwrap_or("");
        match process::pid_matches_worker(
            &self.worker_binary,
            pid,
            worker_id,
            &resource.launch_request_id,
        )
        .await
        {
            Ok(true) => ProviderStatus::Running,
            Ok(false) => ProviderStatus::Missing,
            Err(_) => ProviderStatus::Unreachable,
        }
    }

    async fn stop(&self, resource: &ProviderResource) -> Result<(), ProviderError> {
        let tracked = {
            let children = self.registry.children.lock().await;
            children.get(&resource.launch_request_id).map(|child| {
                (
                    child.pid,
                    child.generation,
                    matches!(child.exit, LocalExit::Running),
                )
            })
        };
        if let Some((pid, generation, running)) = tracked {
            if running {
                kill_pid(pid).await?;
                let reaped = tokio::time::timeout(
                    STOP_TIMEOUT,
                    self.registry
                        .wait_for_generation_exit(&resource.launch_request_id, generation),
                )
                .await;
                let exited = match reaped {
                    Ok(Some(_)) | Ok(None) => true,
                    Err(_) => matches!(pid_alive(pid).await, Ok(false)),
                };
                if !exited {
                    return Err(ProviderError::Command {
                        program: self.worker_binary.clone(),
                        reason: format!(
                            "child process {pid} was not reaped within {}s",
                            STOP_TIMEOUT.as_secs()
                        ),
                    });
                }
            }
            let mut children = self.registry.children.lock().await;
            children.remove(&resource.launch_request_id);
            return Ok(());
        }
        let Some(pid) = parse_provider_ref_pid(&resource.provider_ref) else {
            return Ok(());
        };
        let worker_id = resource.worker_id.as_deref().unwrap_or("");
        match process::pid_matches_worker(
            &self.worker_binary,
            pid,
            worker_id,
            &resource.launch_request_id,
        )
        .await
        {
            Ok(false) => Ok(()),
            Ok(true) => {
                kill_pid(pid).await?;
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    async fn list_owned(&self) -> Result<Vec<OwnedResource>, ProviderError> {
        let mut owned = Vec::new();
        let mut entries = match tokio::fs::read_dir(&self.work_root).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(owned),
            Err(error) => {
                return Err(ProviderError::WorkRoot(
                    crate::work_root::WorkRootError::Io {
                        path: self.work_root.clone(),
                        reason: error.to_string(),
                    },
                ));
            }
        };
        while let Ok(Some(entry)) = entries.next_entry().await {
            let is_dir = matches!(entry.file_type().await, Ok(file_type) if file_type.is_dir());
            if !is_dir {
                continue;
            }
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if crate::work_root::validate_launch_id(&name).is_err() {
                continue;
            }
            let file: Option<ProviderFile> = match read_provider_file(&self.work_root, &name).await
            {
                Ok(file) => file,
                Err(error) => {
                    tracing::warn!(%name, %error, "skipping unreadable provider metadata");
                    continue;
                }
            };
            let Some(file) = file else {
                continue;
            };
            if file.profile != self.profile.name || !is_label_safe(&file.provider_ref) {
                continue;
            }
            let launch_label = file
                .labels
                .get(LABEL_LAUNCH_REQUEST_ID)
                .cloned()
                .unwrap_or_else(|| name.clone());
            if launch_label != name || !is_label_safe(&launch_label) {
                continue;
            }
            if file.labels.get(LABEL_PROFILE).map(String::as_str)
                != Some(self.profile.name.as_str())
            {
                continue;
            }
            owned.push(OwnedResource {
                launch_request_id: name,
                provider_ref: file.provider_ref,
                worker_id: Some(file.worker_id),
                labels: file.labels,
            });
        }
        owned.sort_by(|left, right| left.launch_request_id.cmp(&right.launch_request_id));
        Ok(owned)
    }
}

/// Returns the work root used by a provider for tests and diagnostics.
impl LocalProcessProvider {
    /// Returns the configured profile name.
    #[must_use]
    pub fn profile_name(&self) -> &str {
        &self.profile.name
    }

    /// Returns the work root path.
    #[must_use]
    pub fn work_root(&self) -> &Path {
        &self.work_root
    }
}
