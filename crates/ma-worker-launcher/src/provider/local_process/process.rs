// SPDX-License-Identifier: Apache-2.0

//! Process identity verification for the `local-process` provider.

use std::path::{Path, PathBuf};

use super::super::ProviderError;

const WORKER_ID_FLAG: &str = "--worker-id";

/// Returns whether the live process at `pid` is the worker for a launch.
///
/// A persisted `local-<pid>` reference alone is not an identity because PIDs
/// are reused. Before adopting or signaling an untracked PID, the command line
/// must name this launcher's worker binary and the launch's worker id.
pub(super) async fn pid_matches_worker(
    worker_binary: &Path,
    pid: u32,
    worker_id: &str,
    launch_request_id: &str,
) -> Result<bool, ProviderError> {
    let Some(args) = process_args(pid).await? else {
        return Ok(false);
    };
    let expected_worker_id = if worker_id.is_empty() {
        ma_domain::worker_launch::derived_worker_id(launch_request_id)
    } else {
        worker_id.to_owned()
    };
    let expected_binary = worker_binary.to_string_lossy();
    let has_binary = args.iter().any(|arg| arg == expected_binary.as_ref());
    let has_worker_id = args
        .windows(2)
        .any(|pair| pair[0] == WORKER_ID_FLAG && pair[1] == expected_worker_id);
    Ok(has_binary && has_worker_id)
}

#[cfg(target_os = "linux")]
async fn process_args(pid: u32) -> Result<Option<Vec<String>>, ProviderError> {
    let path = format!("/proc/{pid}/cmdline");
    match tokio::fs::read(&path).await {
        Ok(bytes) => {
            let args: Vec<String> = bytes
                .split(|byte| *byte == 0)
                .filter(|part| !part.is_empty())
                .map(|part| String::from_utf8_lossy(part).into_owned())
                .collect();
            Ok((!args.is_empty()).then_some(args))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(ProviderError::Command {
            program: PathBuf::from(path),
            reason: "could not read process command line".to_owned(),
        }),
    }
}

#[cfg(all(unix, not(target_os = "linux")))]
async fn process_args(pid: u32) -> Result<Option<Vec<String>>, ProviderError> {
    use tokio::process::Command;

    let output = match Command::new("ps")
        .args(["-ww", "-o", "command=", "-p", &pid.to_string()])
        .output()
        .await
    {
        Ok(output) => output,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => {
            return Err(ProviderError::Command {
                program: PathBuf::from("ps"),
                reason: "could not run process command-line probe".to_owned(),
            });
        }
    };
    if !output.status.success() {
        return Ok(None);
    }
    let command = String::from_utf8_lossy(&output.stdout);
    let args: Vec<String> = command.split_whitespace().map(str::to_owned).collect();
    Ok((!args.is_empty()).then_some(args))
}

#[cfg(not(unix))]
async fn process_args(_pid: u32) -> Result<Option<Vec<String>>, ProviderError> {
    Ok(None)
}
