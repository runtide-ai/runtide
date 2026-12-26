// SPDX-License-Identifier: Apache-2.0

//! `external-spec` provider: renders and executes an operator-authored runtime
//! command template (absolute binary, no shell). Standard output of the run
//! command is recorded as `provider_ref`; inspect/remove/list templates drive
//! probe, stop, and orphan discovery. Profile `worker_env` and deployment /
//! sandbox settings are not injected into the runtime process environment;
//! operator templates pass them explicitly (for example Docker `-e` flags).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use tokio::process::Command;

use super::{
    LABEL_LAUNCH_REQUEST_ID, OwnedResource, Provider, ProviderError, ProviderResource,
    ProviderStatus, StartRequest, StartedResource, provider_labels,
};
use crate::config::ProfileConfig;
use crate::placeholder::{PlaceholderValues, is_label_safe, render_args};
use crate::work_root::{ProviderFile, write_provider_file};

const COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
const OUTPUT_REASON_MAX_BYTES: usize = 512;

/// Runs an operator-configured runtime command template.
#[derive(Debug)]
pub struct ExternalSpecProvider {
    profile: ProfileConfig,
    work_root: PathBuf,
    api_url: String,
}

struct CommandOutput {
    success: bool,
    stdout: String,
    stderr: String,
    exit_code: Option<i32>,
}

impl ExternalSpecProvider {
    /// Creates a provider for one `external-spec` profile.
    #[must_use]
    pub fn new(profile: ProfileConfig, work_root: PathBuf, api_url: String) -> Self {
        Self {
            profile,
            work_root,
            api_url,
        }
    }

    fn command(&self) -> Result<(PathBuf, Command), ProviderError> {
        let command_path = self
            .profile
            .command
            .clone()
            .ok_or_else(|| ProviderError::Command {
                program: PathBuf::new(),
                reason: "external-spec profile has no command".to_owned(),
            })?;
        let mut command = Command::new(&command_path);
        command
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        Ok((command_path, command))
    }

    fn base_values(&self) -> PlaceholderValues {
        let mut values = PlaceholderValues::new();
        values.set("api_url", self.api_url.clone());
        if let Some(image) = &self.profile.image {
            values.set("image", image.clone());
        }
        values
    }

    fn resource_values(&self, resource: &ProviderResource) -> PlaceholderValues {
        let mut values = self.base_values();
        values.set("launch_request_id", resource.launch_request_id.clone());
        if let Some(workspace_id) = &resource.workspace_id {
            values.set("workspace_id", workspace_id.clone());
        }
        if let Some(environment_id) = &resource.environment_id {
            values.set("environment_id", environment_id.clone());
        }
        if let Some(worker_id) = &resource.worker_id {
            values.set("worker_id", worker_id.clone());
        }
        values.set("provider_ref", resource.provider_ref.clone());
        if let Ok(credential) =
            crate::work_root::credential_path(&self.work_root, &resource.launch_request_id)
        {
            values.set("credential_file", credential.to_string_lossy().into_owned());
        }
        values
    }

    async fn run_template(
        &self,
        arguments: &[String],
        label: &str,
    ) -> Result<CommandOutput, ProviderError> {
        let (program, mut command) = self.command()?;
        command.args(arguments);
        let output = tokio::time::timeout(COMMAND_TIMEOUT, command.output())
            .await
            .map_err(|_| ProviderError::Command {
                program: program.clone(),
                reason: format!("{label} command timed out"),
            })?
            .map_err(|error| ProviderError::Spawn {
                program: program.clone(),
                reason: match error.kind() {
                    std::io::ErrorKind::NotFound => "command not found".to_owned(),
                    std::io::ErrorKind::PermissionDenied => "permission denied".to_owned(),
                    _ => "could not spawn command".to_owned(),
                },
            })?;
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        Ok(CommandOutput {
            success: output.status.success(),
            stdout,
            stderr,
            exit_code: output.status.code(),
        })
    }
}

fn bounded_reason(text: &str) -> String {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return "no diagnostic output".to_owned();
    }
    let mut bounded: String = trimmed.chars().take(OUTPUT_REASON_MAX_BYTES).collect();
    if trimmed.chars().count() > OUTPUT_REASON_MAX_BYTES {
        bounded.push_str("...");
    }
    bounded
}

fn output_indicates_missing(stderr: &str) -> bool {
    let lowered = stderr.to_ascii_lowercase();
    [
        "no such",
        "not found",
        "notfound",
        "does not exist",
        "absent",
    ]
    .iter()
    .any(|needle| lowered.contains(needle))
}

fn parse_inspect_status(stdout: &str) -> ProviderStatus {
    let trimmed = stdout.trim();
    if trimmed.is_empty() {
        return ProviderStatus::Unreachable;
    }
    let first_line = trimmed.lines().next().unwrap_or_default().trim();
    let lowered = first_line.to_ascii_lowercase();
    if matches!(lowered.as_str(), "running" | "up" | "active") {
        return ProviderStatus::Running;
    }
    if matches!(
        lowered.as_str(),
        "missing" | "not-found" | "notfound" | "absent"
    ) {
        return ProviderStatus::Missing;
    }
    if matches!(lowered.as_str(), "exited" | "dead" | "stopped") || lowered.starts_with("exited") {
        let mut parts = lowered.split([':', ' ', '(']);
        let _status = parts.next();
        let code = parts
            .filter(|part| !part.is_empty())
            .find_map(|part| part.trim_end_matches(')').parse::<i32>().ok());
        return ProviderStatus::Exited { code };
    }
    ProviderStatus::Unreachable
}

fn parse_list_line(line: &str) -> Option<(String, String)> {
    let (launch_id, provider_ref) = line.trim().split_once('\t')?;
    let launch_id = launch_id.trim();
    let provider_ref = provider_ref.trim();
    if !launch_id.starts_with("launch_")
        || !is_label_safe(launch_id)
        || !is_label_safe(provider_ref)
    {
        return None;
    }
    Some((launch_id.to_owned(), provider_ref.to_owned()))
}

#[async_trait]
impl Provider for ExternalSpecProvider {
    async fn start(&self, request: &StartRequest) -> Result<StartedResource, ProviderError> {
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
        let mut values = self.base_values();
        values.set("launch_request_id", request.launch_request_id.clone());
        values.set("environment_id", request.environment_id.clone());
        values.set("workspace_id", request.workspace_id.clone());
        values.set("worker_id", request.worker_id.clone());
        values.set(
            "credential_file",
            request.credential_file.to_string_lossy().into_owned(),
        );
        values.set("api_url", request.api_url.clone());
        let arguments = render_args(&self.profile.run_args, &values)?;
        let output = self.run_template(&arguments, "run").await?;
        if !output.success {
            return Err(ProviderError::Command {
                program: self.profile.command.clone().unwrap_or_default(),
                reason: format!(
                    "exit status {}: {}",
                    output.exit_code.unwrap_or(-1),
                    bounded_reason(&output.stderr)
                ),
            });
        }
        let provider_ref = output.stdout.trim().to_owned();
        if provider_ref.is_empty() || !is_label_safe(&provider_ref) {
            return Err(ProviderError::InvalidOutput(
                "run stdout must be one label-safe provider_ref value".to_owned(),
            ));
        }
        let labels = provider_labels(
            &request.workspace_id,
            &request.environment_id,
            &request.launch_request_id,
            &self.profile.name,
        );
        let file = ProviderFile {
            provider_ref: provider_ref.clone(),
            labels: labels.clone(),
            profile: self.profile.name.clone(),
            worker_id: request.worker_id.clone(),
        };
        write_provider_file(&self.work_root, &request.launch_request_id, &file).await?;
        Ok(StartedResource {
            provider_ref,
            worker_id: request.worker_id.clone(),
            labels,
        })
    }

    async fn probe(&self, resource: &ProviderResource) -> ProviderStatus {
        let values = self.resource_values(resource);
        let arguments = match render_args(&self.profile.inspect_args, &values) {
            Ok(arguments) => arguments,
            Err(error) => {
                tracing::warn!(%error, launch_request_id = %resource.launch_request_id, "invalid inspect template");
                return ProviderStatus::Unreachable;
            }
        };
        match self.run_template(&arguments, "inspect").await {
            Ok(output) if output.success => parse_inspect_status(&output.stdout),
            Ok(output) if output_indicates_missing(&output.stderr) => ProviderStatus::Missing,
            Ok(_) => ProviderStatus::Unreachable,
            Err(_) => ProviderStatus::Unreachable,
        }
    }

    async fn stop(&self, resource: &ProviderResource) -> Result<(), ProviderError> {
        let values = self.resource_values(resource);
        let arguments = render_args(&self.profile.remove_args, &values)?;
        let output = self.run_template(&arguments, "remove").await?;
        if output.success || output_indicates_missing(&output.stderr) {
            return Ok(());
        }
        Err(ProviderError::Command {
            program: self.profile.command.clone().unwrap_or_default(),
            reason: format!(
                "exit status {}: {}",
                output.exit_code.unwrap_or(-1),
                bounded_reason(&output.stderr)
            ),
        })
    }

    async fn list_owned(&self) -> Result<Vec<OwnedResource>, ProviderError> {
        let Some(list_args) = &self.profile.list_args else {
            return Ok(Vec::new());
        };
        let values = self.base_values();
        let arguments = render_args(list_args, &values)?;
        let output = self.run_template(&arguments, "list").await?;
        if !output.success {
            return Err(ProviderError::Command {
                program: self.profile.command.clone().unwrap_or_default(),
                reason: format!(
                    "exit status {}: {}",
                    output.exit_code.unwrap_or(-1),
                    bounded_reason(&output.stderr)
                ),
            });
        }
        let mut owned = Vec::new();
        for (index, line) in output.stdout.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let Some((launch_id, provider_ref)) = parse_list_line(line) else {
                return Err(ProviderError::InvalidOutput(format!(
                    "list output line {} must be <launch_request_id>\\t<provider_ref>",
                    index + 1
                )));
            };
            let labels = BTreeMap::from([(LABEL_LAUNCH_REQUEST_ID.to_owned(), launch_id.clone())]);
            owned.push(OwnedResource {
                launch_request_id: launch_id,
                provider_ref,
                worker_id: None,
                labels,
            });
        }
        Ok(owned)
    }
}

/// Returns the work root path used by the provider.
impl ExternalSpecProvider {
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
