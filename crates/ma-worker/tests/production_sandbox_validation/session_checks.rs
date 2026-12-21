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

fn child_exit_check_command(child_pid: u32) -> String {
    format!(
        "i=0; gone=0; while [ $i -lt 50 ]; do if [ ! -d /proc/{child_pid} ]; then printf 'CHILD=gone\\n'; gone=1; break; fi; i=$((i+1)); sleep 0.1; done; if [ \"$gone\" -eq 0 ]; then printf 'CHILD=alive\\n'; fi"
    )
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
    let rejected = execute_tool(
        sandbox,
        "bash",
        json!({"command": "printf should-not-run", "timeout_ms": PROCESS_CHECK_TIMEOUT_MS}),
    )
    .await;
    if !rejected.is_error || !rejected.content.contains("shell is gone") {
        return Err(format!(
            "post-timeout command was not rejected until restart: {}",
            rejected.content
        ));
    }
    let child_check = child_exit_check_command(child_pid);
    let child = execute_tool(
        sandbox,
        "bash",
        json!({"command": child_check, "restart": true, "timeout_ms": PROCESS_CHECK_TIMEOUT_MS}),
    )
    .await;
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

pub(super) async fn check_cancellation_cleanup(
    sandbox: Arc<ContainerSandbox>,
    runtime: &str,
    workdir: &Path,
) -> Result<String, String> {
    let (_stop_tx, mut pre_stop) = watch::channel(true);
    let pre = sandbox
        .execute(
            "bash",
            &json!({"command": ": > pre-cancel-marker"}),
            &mut pre_stop,
        )
        .await;
    if !pre.is_error || !pre.content.contains("cancelled") {
        return Err(format!(
            "pre-cancelled execution did not fail closed: {}",
            pre.content
        ));
    }
    if tokio::fs::try_exists(workdir.join("pre-cancel-marker"))
        .await
        .unwrap_or(false)
    {
        return Err("pre-cancelled command ran inside the container".to_owned());
    }

    let (stop_tx, mut stop_rx) = watch::channel(false);
    let command =
        ": > cancel-started\nsleep 30 &\nprintf '%s\\n' \"$!\" > cancel-child.pid\nsleep 30\n";
    let task_sandbox = sandbox.clone();
    let task = tokio::spawn(async move {
        task_sandbox
            .execute("bash", &json!({"command": command}), &mut stop_rx)
            .await
    });
    let started = wait::wait_until(Duration::from_secs(30), || async {
        tokio::fs::try_exists(workdir.join("cancel-started"))
            .await
            .unwrap_or(false)
            && tokio::fs::try_exists(workdir.join("cancel-child.pid"))
                .await
                .unwrap_or(false)
    })
    .await;
    if !started {
        let _ = stop_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(30), task).await;
        return Err("cancellation probe command did not start within 30s".to_owned());
    }

    let cancel_started = Instant::now();
    stop_tx
        .send(true)
        .map_err(|_| "failed to signal cancellation to sandbox command".to_owned())?;
    let outcome = tokio::time::timeout(Duration::from_secs(30), task)
        .await
        .map_err(|_| "cancelled sandbox command did not finish within 30s".to_owned())?
        .map_err(|error| format!("cancelled sandbox task join failed: {error}"))?;
    let elapsed = cancel_started.elapsed();
    if !outcome.is_error || !outcome.content.contains("cancelled") {
        return Err(format!(
            "cancellation did not return a cancelled error result: {}",
            outcome.content
        ));
    }
    let pid_text = tokio::fs::read_to_string(workdir.join("cancel-child.pid"))
        .await
        .map_err(|error| format!("failed to read cancel child pid marker: {error}"))?;
    let child_pid: u32 = pid_text
        .trim()
        .parse()
        .map_err(|_| format!("invalid cancel child pid marker: {pid_text:?}"))?;
    let retained = containers_using_workdir(runtime, workdir).await?;
    if retained.len() != 1 {
        return Err(format!(
            "cancellation must keep exactly one healthy persistent session container, found {retained:?}"
        ));
    }
    let child_check = child_exit_check_command(child_pid);
    let child = execute_tool(
        sandbox.as_ref(),
        "bash",
        json!({"command": child_check, "restart": true, "timeout_ms": PROCESS_CHECK_TIMEOUT_MS}),
    )
    .await;
    if child.is_error
        || !child.content.contains("CHILD=gone")
        || child.content.contains("CHILD=alive")
    {
        return Err(format!(
            "cancelled background child pid {child_pid} survived: {}",
            child.content
        ));
    }
    let after = run_bash(
        sandbox.as_ref(),
        "printf post-cancel-ok",
        PROCESS_CHECK_TIMEOUT_MS,
    )
    .await;
    if after.is_error || after.content.trim() != "post-cancel-ok" {
        return Err(format!(
            "sandbox unusable after cancellation process cleanup: {}",
            after.content
        ));
    }
    Ok(format!(
        "pre-cancel rejected; cancelled after {} ms; background child pid {child_pid} terminated; healthy container retained and reused",
        elapsed.as_millis()
    ))
}
