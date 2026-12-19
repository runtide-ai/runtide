// SPDX-License-Identifier: Apache-2.0

//! Git repository resource validation, cloning, and checkout.

use std::path::Path;
use std::process::{Output, Stdio};
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use tokio::sync::watch;
use url::{Host, Url};

use crate::client::{GitCredential, WorkerClient, WorkerError};
use crate::config::DeploymentProfile;
use crate::sandbox::Sandbox;

use self::repo_url::{
    Checkout, credential_secret_markers, git_header_config, parse_checkout, validate_git_url,
};
#[cfg(test)]
use self::repo_url::{git_curlopt_resolve, ip_is_global};
use super::{run_unless_stopped, wait_for_stop};
#[cfg(test)]
use base64::Engine;
#[cfg(test)]
use std::net::IpAddr;

mod repo_url;

const GIT_PATH: &str = "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin";
const GIT_CLONE_TIMEOUT: Duration = Duration::from_secs(120);
const GIT_CHECKOUT_TIMEOUT: Duration = Duration::from_secs(60);
const GIT_VERIFY_TIMEOUT: Duration = Duration::from_secs(30);
const MIN_GIT_CURLOPT_RESOLVE_VERSION: (u32, u32) = (2, 37);
const MAX_GIT_OUTPUT_BYTES: usize = 1024 * 1024;
const MAX_REPOSITORY_BYTES: u64 = 512 * 1024 * 1024;

/// Host-side credential material for an allowlisted Git repository destination.
pub(super) struct GitEgressMaterial {
    pub(super) host: String,
    pub(super) port: u16,
    pub(super) resource_id: String,
    pub(super) username: String,
    pub(super) password: secrecy::SecretString,
}

pub(super) async fn hydrate_github_repository(
    client: &WorkerClient,
    resource: &Value,
    token: &str,
    sandbox: &dyn Sandbox,
    profile: DeploymentProfile,
    stop_rx: &mut watch::Receiver<bool>,
) -> Result<Option<GitEgressMaterial>, WorkerError> {
    let resource_id = resource.get("id").and_then(Value::as_str).ok_or_else(|| {
        WorkerError::InvalidResponse("github_repository resource missing id".to_owned())
    })?;
    let url = resource.get("url").and_then(Value::as_str).ok_or_else(|| {
        WorkerError::InvalidResponse("github_repository resource missing url".to_owned())
    })?;
    let mount_path = resource
        .get("mount_path")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            WorkerError::InvalidResponse("github_repository resource missing mount_path".to_owned())
        })?;
    let checkout = resource.get("checkout");
    let (parsed, resolve) = match run_unless_stopped(stop_rx, validate_git_url(url, profile)).await
    {
        Some(result) => result?,
        None => return Ok(None),
    };
    if *stop_rx.borrow() {
        return Ok(None);
    }
    let credential =
        match run_unless_stopped(stop_rx, client.get_git_credential(resource_id, token)).await {
            Some(result) => result?,
            None => return Ok(None),
        };
    if *stop_rx.borrow() {
        return Ok(None);
    }
    clone_repository_validated(
        sandbox,
        url,
        &parsed,
        resolve.as_deref(),
        mount_path,
        checkout,
        &credential,
        stop_rx,
    )
    .await?;
    let material = match parsed.host() {
        Some(Host::Domain(domain)) if parsed.scheme() == "https" => Some(GitEgressMaterial {
            host: domain.to_ascii_lowercase(),
            port: parsed.port_or_known_default().unwrap_or(443),
            resource_id: resource_id.to_owned(),
            username: credential.username,
            password: credential.password,
        }),
        _ => None,
    };
    Ok(material)
}

fn spawn_git_reader<R>(pipe: Option<R>) -> tokio::task::JoinHandle<Vec<u8>>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let Some(mut pipe) = pipe else {
            return Vec::new();
        };
        let mut buffer = Vec::new();
        let mut chunk = [0u8; 8192];
        loop {
            match pipe.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(read) => {
                    if buffer.len() < MAX_GIT_OUTPUT_BYTES {
                        let remaining = MAX_GIT_OUTPUT_BYTES - buffer.len();
                        buffer.extend_from_slice(&chunk[..read.min(remaining)]);
                    }
                }
            }
        }
        buffer
    })
}

fn kill_git_process_group(pid: Option<i32>) {
    #[cfg(unix)]
    if let Some(pid) = pid {
        let _ = nix::sys::signal::killpg(
            nix::unistd::Pid::from_raw(pid),
            nix::sys::signal::Signal::SIGKILL,
        );
    }
    #[cfg(not(unix))]
    let _ = pid;
}

struct GitProcessGroupGuard(Option<i32>);

impl Drop for GitProcessGroupGuard {
    fn drop(&mut self) {
        kill_git_process_group(self.0);
    }
}

fn git_version_supports_curlopt_resolve(version_output: &str) -> bool {
    let Some(line) = version_output
        .lines()
        .map(str::trim)
        .find(|line| line.starts_with("git version "))
    else {
        return false;
    };
    let token = line
        .trim_start_matches("git version ")
        .split_whitespace()
        .next()
        .unwrap_or_default();
    let mut parts = token.split('.');
    let (Some(major), Some(minor)) = (parts.next(), parts.next()) else {
        return false;
    };
    let (Ok(major), Ok(minor)) = (major.parse::<u32>(), minor.parse::<u32>()) else {
        return false;
    };
    (major, minor) >= MIN_GIT_CURLOPT_RESOLVE_VERSION
}

async fn ensure_git_supports_curlopt_resolve() -> Result<(), WorkerError> {
    let output = tokio::time::timeout(
        GIT_VERIFY_TIMEOUT,
        Command::new("git")
            .arg("--version")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env_clear()
            .env("PATH", GIT_PATH)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .map_err(|_| WorkerError::Repository("git version probe timed out".to_owned()))?
    .map_err(|error| WorkerError::Repository(format!("failed to start git: {error}")))?;
    if !output.status.success() {
        return Err(WorkerError::Repository(
            "git version probe failed".to_owned(),
        ));
    }
    let version_output = String::from_utf8_lossy(&output.stdout);
    if !git_version_supports_curlopt_resolve(&version_output) {
        return Err(WorkerError::Repository(
            "git does not support http.curloptResolve; refusing to resolve repository hosts without pinning"
                .to_owned(),
        ));
    }
    Ok(())
}

async fn run_git(
    sandbox: &dyn Sandbox,
    args: &[&str],
    extra_config: &[(String, String)],
    timeout: Duration,
    stop_rx: &mut watch::Receiver<bool>,
) -> Result<Output, WorkerError> {
    if *stop_rx.borrow() {
        return Err(WorkerError::Repository("git command cancelled".to_owned()));
    }
    let xdg = sandbox.workdir().join(".tmp").join("git-xdg");
    tokio::fs::create_dir_all(&xdg)
        .await
        .map_err(|error| WorkerError::Repository(format!("git config dir failed: {error}")))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = tokio::fs::set_permissions(&xdg, std::fs::Permissions::from_mode(0o700)).await;
    }
    let mut config_entries: Vec<(String, String)> = vec![
        ("http.followRedirects".to_owned(), "false".to_owned()),
        ("core.hooksPath".to_owned(), "/dev/null".to_owned()),
        ("core.attributesFile".to_owned(), "/dev/null".to_owned()),
    ];
    config_entries.extend(extra_config.iter().cloned());

    let mut command = Command::new("git");
    command
        .args(args)
        .current_dir(sandbox.workdir())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env_clear()
        .env("PATH", GIT_PATH)
        .env("HOME", sandbox.workdir())
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_SYSTEM", "/dev/null")
        .env("GIT_ATTR_NOSYSTEM", "1")
        .env("XDG_CONFIG_HOME", &xdg)
        .env("GIT_CONFIG_COUNT", config_entries.len().to_string())
        .kill_on_drop(true);
    for (index, (key, value)) in config_entries.iter().enumerate() {
        command.env(format!("GIT_CONFIG_KEY_{index}"), key);
        command.env(format!("GIT_CONFIG_VALUE_{index}"), value);
    }
    #[cfg(unix)]
    command.process_group(0);

    let mut child = command
        .spawn()
        .map_err(|error| WorkerError::Repository(format!("failed to start git: {error}")))?;
    let pid = child.id().map(|id| id as i32);
    let _process_group_guard = GitProcessGroupGuard(pid);
    let stdout_task = spawn_git_reader(child.stdout.take());
    let stderr_task = spawn_git_reader(child.stderr.take());
    let stdout_abort = stdout_task.abort_handle();
    let stderr_abort = stderr_task.abort_handle();
    let mut stop_wait = stop_rx.clone();
    let deadline = tokio::time::sleep(timeout);
    tokio::pin!(deadline);
    enum GitWait {
        Exited(std::io::Result<std::process::ExitStatus>),
        TimedOut,
        Cancelled,
    }
    let outcome = tokio::select! {
        status = child.wait() => GitWait::Exited(status),
        () = &mut deadline => GitWait::TimedOut,
        () = wait_for_stop(&mut stop_wait) => GitWait::Cancelled,
    };
    let timed_out = matches!(&outcome, GitWait::TimedOut);
    let status = match outcome {
        GitWait::Exited(status) => {
            kill_git_process_group(pid);
            status
        }
        GitWait::TimedOut | GitWait::Cancelled => {
            kill_git_process_group(pid);
            let _ = child.kill().await;
            let _ = child.wait().await;
            stdout_abort.abort();
            stderr_abort.abort();
            return Err(WorkerError::Repository(if timed_out {
                "git command timed out".to_owned()
            } else {
                "git command cancelled".to_owned()
            }));
        }
    };
    let status = status
        .map_err(|error| WorkerError::Repository(format!("git process wait failed: {error}")))?;
    let stdout = match tokio::time::timeout(Duration::from_secs(5), stdout_task).await {
        Ok(Ok(bytes)) => bytes,
        _ => Vec::new(),
    };
    let stderr = match tokio::time::timeout(Duration::from_secs(5), stderr_task).await {
        Ok(Ok(bytes)) => bytes,
        _ => Vec::new(),
    };
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}

fn git_failure_with_secrets(stage: &str, output: &Output, secrets: &[String]) -> WorkerError {
    let mut snippet: String = String::from_utf8_lossy(&output.stderr)
        .chars()
        .take(1024)
        .collect();
    for secret in secrets {
        if !secret.is_empty() {
            snippet = snippet.replace(secret, "<redacted>");
        }
    }
    WorkerError::Repository(format!("{stage} failed: {}", snippet.trim()))
}

fn git_failure(stage: &str, output: &Output) -> WorkerError {
    git_failure_with_secrets(stage, output, &[])
}

async fn verify_repository_size(target: &Path) -> Result<(), WorkerError> {
    let target = target.to_path_buf();
    let too_large = tokio::task::spawn_blocking(move || -> std::io::Result<bool> {
        let mut total = 0u64;
        let mut stack = vec![target];
        while let Some(dir) = stack.pop() {
            let entries = match std::fs::read_dir(&dir) {
                Ok(entries) => entries,
                Err(_) => continue,
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let Ok(metadata) = std::fs::symlink_metadata(&path) else {
                    continue;
                };
                if metadata.file_type().is_symlink() {
                    continue;
                }
                if metadata.is_dir() {
                    stack.push(path);
                } else if metadata.is_file() {
                    total = total.saturating_add(metadata.len());
                    if total > MAX_REPOSITORY_BYTES {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    })
    .await
    .map_err(|error| WorkerError::Repository(format!("repository size check failed: {error}")))?
    .map_err(|error| WorkerError::Repository(format!("repository size check failed: {error}")))?;
    if too_large {
        return Err(WorkerError::Repository(
            "cloned repository exceeds the size limit".to_owned(),
        ));
    }
    Ok(())
}

async fn verify_head_commit(
    sandbox: &dyn Sandbox,
    relative_target: &str,
    expected_commit: &str,
    mismatch_message: &str,
    stop_rx: &mut watch::Receiver<bool>,
) -> Result<(), WorkerError> {
    let head = run_git(
        sandbox,
        &["-C", relative_target, "rev-parse", "HEAD"],
        &[],
        GIT_VERIFY_TIMEOUT,
        stop_rx,
    )
    .await?;
    if !head.status.success() || String::from_utf8_lossy(&head.stdout).trim() != expected_commit {
        return Err(WorkerError::Repository(mismatch_message.to_owned()));
    }
    Ok(())
}

#[cfg(test)]
async fn clone_repository(
    sandbox: &dyn Sandbox,
    raw_url: &str,
    mount_path: &str,
    checkout: Option<&Value>,
    credential: &GitCredential,
    profile: DeploymentProfile,
    stop_rx: &mut watch::Receiver<bool>,
) -> Result<(), WorkerError> {
    let (parsed, resolve) = validate_git_url(raw_url, profile).await?;
    clone_repository_validated(
        sandbox,
        raw_url,
        &parsed,
        resolve.as_deref(),
        mount_path,
        checkout,
        credential,
        stop_rx,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn clone_repository_validated(
    sandbox: &dyn Sandbox,
    raw_url: &str,
    parsed: &Url,
    resolve: Option<&str>,
    mount_path: &str,
    checkout: Option<&Value>,
    credential: &GitCredential,
    stop_rx: &mut watch::Receiver<bool>,
) -> Result<(), WorkerError> {
    let checkout = parse_checkout(checkout).map_err(WorkerError::Repository)?;
    if *stop_rx.borrow() {
        return Err(WorkerError::Repository("git command cancelled".to_owned()));
    }
    if resolve.is_some() {
        ensure_git_supports_curlopt_resolve().await?;
    }
    if *stop_rx.borrow() {
        return Err(WorkerError::Repository("git command cancelled".to_owned()));
    }
    let (target, relative_target) = sandbox
        .prepare_mount_target(mount_path)
        .await
        .map_err(|error| WorkerError::Repository(error.to_string()))?;
    let (config_key, config_value) = git_header_config(parsed, credential);
    let mut extra_config = vec![(config_key, config_value)];
    if let Some(resolve) = resolve {
        extra_config.push(("http.curloptResolve".to_owned(), resolve.to_owned()));
    }
    let secrets = credential_secret_markers(credential);
    let clone_output = match run_git(
        sandbox,
        &["clone", "--quiet", "--", raw_url, &relative_target],
        &extra_config,
        GIT_CLONE_TIMEOUT,
        stop_rx,
    )
    .await
    {
        Ok(output) => output,
        Err(error) => {
            let _ = sandbox.remove_mount_target(&target).await;
            return Err(error);
        }
    };
    if !clone_output.status.success() {
        let _ = sandbox.remove_mount_target(&target).await;
        return Err(git_failure_with_secrets(
            "git clone",
            &clone_output,
            &secrets,
        ));
    }
    if let Err(error) = verify_repository_size(&target).await {
        let _ = sandbox.remove_mount_target(&target).await;
        return Err(error);
    }
    let result = finish_checkout(
        sandbox,
        &relative_target,
        &target,
        raw_url,
        checkout.as_ref(),
        credential,
        stop_rx,
    )
    .await;
    if result.is_err() {
        let _ = sandbox.remove_mount_target(&target).await;
    }
    result
}

fn is_full_commit_sha(value: &str) -> bool {
    matches!(value.len(), 40 | 64)
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

async fn finish_checkout(
    sandbox: &dyn Sandbox,
    relative_target: &str,
    target: &Path,
    raw_url: &str,
    checkout: Option<&Checkout>,
    credential: &GitCredential,
    stop_rx: &mut watch::Receiver<bool>,
) -> Result<(), WorkerError> {
    match checkout {
        Some(Checkout::Branch(name)) => {
            let refspec = format!("refs/remotes/origin/{name}^{{commit}}");
            let resolved = run_git(
                sandbox,
                &[
                    "-C",
                    relative_target,
                    "rev-parse",
                    "--verify",
                    "--quiet",
                    &refspec,
                ],
                &[],
                GIT_VERIFY_TIMEOUT,
                stop_rx,
            )
            .await?;
            if !resolved.status.success() {
                return Err(WorkerError::Repository(format!(
                    "requested branch {name:?} does not exist on origin"
                )));
            }
            let commit = String::from_utf8_lossy(&resolved.stdout).trim().to_owned();
            if !is_full_commit_sha(&commit) {
                return Err(WorkerError::Repository(
                    "requested branch did not resolve to a commit".to_owned(),
                ));
            }
            let checkout_output = run_git(
                sandbox,
                &[
                    "-C",
                    relative_target,
                    "checkout",
                    "--quiet",
                    "-B",
                    name,
                    &commit,
                ],
                &[],
                GIT_CHECKOUT_TIMEOUT,
                stop_rx,
            )
            .await?;
            if !checkout_output.status.success() {
                return Err(git_failure("git checkout", &checkout_output));
            }
            let symbolic = run_git(
                sandbox,
                &["-C", relative_target, "symbolic-ref", "--short", "HEAD"],
                &[],
                GIT_VERIFY_TIMEOUT,
                stop_rx,
            )
            .await?;
            if !symbolic.status.success()
                || String::from_utf8_lossy(&symbolic.stdout).trim() != name
            {
                return Err(WorkerError::Repository(format!(
                    "checkout branch mismatch: expected {name:?}"
                )));
            }
            verify_head_commit(
                sandbox,
                relative_target,
                &commit,
                "checkout branch resolved commit mismatch",
                stop_rx,
            )
            .await?;
        }
        Some(Checkout::Commit(sha)) => {
            let spec = format!("{sha}^{{commit}}");
            let resolved = run_git(
                sandbox,
                &[
                    "-C",
                    relative_target,
                    "rev-parse",
                    "--verify",
                    "--quiet",
                    &spec,
                ],
                &[],
                GIT_VERIFY_TIMEOUT,
                stop_rx,
            )
            .await?;
            if !resolved.status.success() {
                return Err(WorkerError::Repository(format!(
                    "requested commit {sha} does not resolve"
                )));
            }
            let commit = String::from_utf8_lossy(&resolved.stdout).trim().to_owned();
            if !is_full_commit_sha(&commit) || !commit.starts_with(sha.as_str()) {
                return Err(WorkerError::Repository(
                    "requested commit does not match the resolved commit".to_owned(),
                ));
            }
            let checkout_output = run_git(
                sandbox,
                &[
                    "-C",
                    relative_target,
                    "checkout",
                    "--quiet",
                    "--detach",
                    &commit,
                ],
                &[],
                GIT_CHECKOUT_TIMEOUT,
                stop_rx,
            )
            .await?;
            if !checkout_output.status.success() {
                return Err(git_failure("git checkout", &checkout_output));
            }
            verify_head_commit(
                sandbox,
                relative_target,
                &commit,
                "checkout commit mismatch after checkout",
                stop_rx,
            )
            .await?;
        }
        None => {}
    }
    let remote_url = run_git(
        sandbox,
        &["-C", relative_target, "remote", "get-url", "origin"],
        &[],
        GIT_VERIFY_TIMEOUT,
        stop_rx,
    )
    .await?;
    if !remote_url.status.success() {
        return Err(git_failure("git remote get-url", &remote_url));
    }
    if String::from_utf8_lossy(&remote_url.stdout).trim() != raw_url {
        return Err(WorkerError::Repository(
            "cloned repository origin does not match the resource URL".to_owned(),
        ));
    }
    verify_cloned_git_config(target, raw_url, credential).await?;
    verify_repository_size(target).await?;
    Ok(())
}

async fn read_git_config_file(path: &Path) -> Result<Option<String>, WorkerError> {
    match tokio::fs::symlink_metadata(path).await {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_file() {
                return Err(WorkerError::Repository(
                    "git config is not a regular file".to_owned(),
                ));
            }
            let bytes = tokio::fs::read(path).await.map_err(|error| {
                WorkerError::Repository(format!("cannot read git config: {error}"))
            })?;
            let text = String::from_utf8(bytes)
                .map_err(|_| WorkerError::Repository("git config is not valid UTF-8".to_owned()))?;
            Ok(Some(text))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(WorkerError::Repository(format!(
            "cannot read git config: {error}"
        ))),
    }
}

async fn verify_cloned_git_config(
    target: &Path,
    raw_url: &str,
    credential: &GitCredential,
) -> Result<(), WorkerError> {
    let git_dir = target.join(".git");
    let config = read_git_config_file(&git_dir.join("config"))
        .await?
        .ok_or_else(|| WorkerError::Repository("git config is missing".to_owned()))?;
    verify_git_config_text(&config, credential, Some(raw_url))?;
    if let Some(worktree) = read_git_config_file(&git_dir.join("config.worktree")).await? {
        verify_git_config_text(&worktree, credential, None)?;
    }
    Ok(())
}

fn verify_git_config_text(
    contents: &str,
    credential: &GitCredential,
    expected_origin: Option<&str>,
) -> Result<(), WorkerError> {
    for secret in credential_secret_markers(credential) {
        if !secret.is_empty() && contents.contains(&secret) {
            return Err(WorkerError::Repository(
                "git config contains credential material".to_owned(),
            ));
        }
    }
    let mut section = String::new();
    let mut origin_seen = false;
    for raw_line in contents.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            section = line[1..line.len() - 1].trim().to_ascii_lowercase();
            continue;
        }
        let (key, value) = match line.split_once('=') {
            Some((key, value)) => (key.trim(), value.trim()),
            None => (line, ""),
        };
        let key_lower = key.to_ascii_lowercase();
        if key_lower.contains("extraheader") {
            return Err(WorkerError::Repository(
                "git config contains an extraheader entry".to_owned(),
            ));
        }
        if key_lower == "credential.helper"
            || (section.contains("credential") && key_lower == "helper")
            || (key_lower.contains("credential") && key_lower.contains("helper"))
        {
            return Err(WorkerError::Repository(
                "git config contains a credential helper".to_owned(),
            ));
        }
        if section == "remote \"origin\"" && key_lower == "url" {
            origin_seen = true;
            if let Some(expected) = expected_origin
                && value != expected
            {
                return Err(WorkerError::Repository(
                    "cloned repository origin does not match the resource URL".to_owned(),
                ));
            }
        }
    }
    if expected_origin.is_some() && !origin_seen {
        return Err(WorkerError::Repository(
            "cloned repository origin does not match the resource URL".to_owned(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
