// SPDX-License-Identifier: Apache-2.0

//! Live session-container reuse and timeout process-tree checks.

use super::*;

pub(super) async fn check_persistent_reuse(
    sandbox: &ContainerSandbox,
    runtime: &str,
    workdir: &Path,
) -> Result<String, String> {
    let first = run_bash(
        sandbox,
        "printf persisted > persist-marker && printf ready",
        PROCESS_CHECK_TIMEOUT_MS,
    )
    .await;
    if first.is_error || first.content.trim() != "ready" {
        return Err(format!("persistent marker write failed: {}", first.content));
    }
    let second = run_bash(sandbox, "cat persist-marker", PROCESS_CHECK_TIMEOUT_MS).await;
    if second.is_error || second.content.trim() != "persisted" {
        return Err(format!(
            "persistent state did not survive across exec calls: {}",
            second.content
        ));
    }
    let containers = containers_using_workdir(runtime, workdir).await?;
    if containers.len() != 1 {
        return Err(format!(
            "expected one reused session container for the workdir, found {containers:?}"
        ));
    }
    Ok(format!(
        "one session container {} reused across exec calls with persistent workspace state",
        containers[0]
    ))
}

pub(super) async fn check_timeout_cleanup(
    sandbox: &ContainerSandbox,
    runtime: &str,
    workdir: &Path,
) -> Result<String, String> {
    let command =
        ": > timeout-started\nsleep 30 &\nprintf '%s\\n' \"$!\" > timeout-child.pid\nsleep 30\n";
    let started = Instant::now();
    let outcome = run_bash(sandbox, command, TIMEOUT_PROBE_MS).await;
    let elapsed = started.elapsed();
    if !outcome.is_error || !outcome.content.contains("timed out") {
        return Err(format!(
            "timeout probe returned an unexpected result after {} ms: {}",
            elapsed.as_millis(),
            outcome.content
        ));
    }
    if !tokio::fs::try_exists(workdir.join("timeout-started"))
        .await
        .unwrap_or(false)
    {
        return Err(format!(
            "timed-out command did not start before the {TIMEOUT_PROBE_MS} ms deadline; check runtime startup latency"
        ));
    }
    let pid_text = tokio::fs::read_to_string(workdir.join("timeout-child.pid"))
        .await
        .map_err(|error| format!("failed to read timeout child pid marker: {error}"))?;
    let child_pid: u32 = pid_text
        .trim()
        .parse()
        .map_err(|_| format!("invalid timeout child pid marker: {pid_text:?}"))?;
    let retained = containers_using_workdir(runtime, workdir).await?;
    if retained.len() != 1 {
        return Err(format!(
            "timeout must keep exactly one healthy persistent session container, found {retained:?}"
        ));
    }
    let child_check = format!(
        "i=0; while [ $i -lt 50 ]; do if [ ! -d /proc/{child_pid} ]; then printf 'CHILD=gone\\n'; exit 0; fi; i=$((i+1)); sleep 0.1; done; printf 'CHILD=alive\\n'"
    );
    let child = run_bash(sandbox, &child_check, PROCESS_CHECK_TIMEOUT_MS).await;
    if child.is_error
        || !child.content.contains("CHILD=gone")
        || child.content.contains("CHILD=alive")
    {
        return Err(format!(
            "timed-out background child pid {child_pid} survived: {}",
            child.content
        ));
    }
    let after = run_bash(sandbox, "printf post-timeout-ok", PROCESS_CHECK_TIMEOUT_MS).await;
    if after.is_error || after.content.trim() != "post-timeout-ok" {
        return Err(format!(
            "sandbox unusable after timeout process cleanup: {}",
            after.content
        ));
    }
    Ok(format!(
        "timed out after {} ms; background child pid {child_pid} terminated; healthy container retained and reused",
        elapsed.as_millis()
    ))
}
