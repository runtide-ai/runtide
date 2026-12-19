// SPDX-License-Identifier: Apache-2.0

//! Built-in sandbox tool implementations and process helpers.

use std::process::Stdio;
use std::time::Duration;

use regex::Regex;
use serde_json::Value;
use tokio::process::Command;
use tokio::sync::watch;

use super::contract::{MAX_TOOL_TIMEOUT_MS, ToolExecution};
use super::local::{EditOutcome, LocalSandbox};
use super::truncate;

const DEFAULT_PATH: &str = "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin";
const MAX_READ_LINES: usize = 2_000;
const MAX_READ_BYTES: usize = 50 * 1024;
const MAX_GREP_FILE_BYTES: u64 = 2 * 1024 * 1024;
pub(super) const MAX_FILE_READ_BYTES: usize = 10 * 1024 * 1024;

impl LocalSandbox {
    pub(super) fn truncate_output(&self, text: String) -> String {
        truncate::truncate_head(&text, self.options.max_output_bytes, "\n[output truncated]")
    }

    pub(super) async fn truncate_bash_output(
        &self,
        text: String,
        total_bytes: u64,
        capture_truncated: bool,
    ) -> String {
        truncate::bash_output(
            &self.root,
            self.options.max_output_bytes,
            text,
            total_bytes,
            capture_truncated,
        )
        .await
    }

    fn read_output(&self, content: String, hint: Option<String>) -> ToolExecution {
        let hint = hint.unwrap_or_default();
        let budget = self.options.max_output_bytes.saturating_sub(hint.len());
        let mut output = truncate::truncate_head(&content, budget, "\n[output truncated]");
        output.push_str(&hint);
        ToolExecution::ok(output)
    }

    #[allow(clippy::too_many_lines, clippy::cognitive_complexity)]
    async fn bash_tool(&self, input: &Value, stop: &mut watch::Receiver<bool>) -> ToolExecution {
        let Some(command) = input.get("command").and_then(Value::as_str) else {
            return ToolExecution::error("bash requires a string command");
        };
        if command.trim().is_empty() {
            return ToolExecution::error("bash command must not be empty");
        }
        let default_timeout_ms = self.options.bash_timeout_ms.clamp(1, MAX_TOOL_TIMEOUT_MS);
        let timeout_ms = match input.get("timeout_ms") {
            None | Some(Value::Null) => default_timeout_ms,
            Some(value) => match value.as_u64() {
                Some(0) => default_timeout_ms,
                Some(ms) => ms.clamp(1, MAX_TOOL_TIMEOUT_MS),
                None => return ToolExecution::error("timeout_ms must be an integer"),
            },
        };
        if *stop.borrow() {
            return ToolExecution::error("command cancelled");
        }
        if let Err(error) = tokio::fs::create_dir_all(self.root.join(".tmp")).await {
            return ToolExecution::error(format!("failed to prepare sandbox tmp: {error}"));
        }
        // Anchor the process group with a child we do not reap until after every group signal.
        // While the anchor is unreaped its PID (and therefore the PGID) cannot be reused, so
        // killpg cannot misfire onto an unrelated process if the shell exits first.
        let anchor_stdin = self.spawn_group_anchor().await;
        let (pgid, anchor, anchor_stdin) = match anchor_stdin {
            Ok(value) => value,
            Err(error) => {
                return ToolExecution::error(format!(
                    "failed to start sandbox process guard: {error}"
                ));
            }
        };
        let mut guard = ProcessGroupGuard {
            pgid: Some(pgid),
            anchor: Some(anchor),
            anchor_stdin,
        };
        let mut command_builder = Command::new("/bin/bash");
        command_builder
            .arg("-c")
            .arg(command)
            .current_dir(&self.root)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env_clear()
            .env("PATH", DEFAULT_PATH)
            .env("HOME", &self.root)
            .env("PWD", &self.root)
            .env("TMPDIR", self.root.join(".tmp"))
            .env("TERM", "dumb")
            .kill_on_drop(true);
        #[cfg(unix)]
        command_builder.process_group(pgid);
        let mut child = match command_builder.spawn() {
            Ok(child) => child,
            Err(error) => {
                guard.reap_anchor().await;
                return ToolExecution::error(format!("failed to start bash: {error}"));
            }
        };
        let pid = child.id().map(|id| id as i32);
        let capture_limit = truncate::bash_capture_limit(self.options.max_output_bytes);
        let stdout_task = truncate::spawn_pipe_reader(child.stdout.take(), capture_limit);
        let stderr_task = truncate::spawn_pipe_reader(child.stderr.take(), capture_limit);
        let stdout_abort = stdout_task.abort_handle();
        let stderr_abort = stderr_task.abort_handle();
        let mut stop_wait = stop.clone();
        let deadline_at = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
        let deadline = tokio::time::sleep_until(deadline_at);
        tokio::pin!(deadline);
        enum WaitOutcome {
            Exited(std::io::Result<std::process::ExitStatus>),
            TimedOut,
            Cancelled,
        }
        let outcome = tokio::select! {
            status = child.wait() => WaitOutcome::Exited(status),
            () = &mut deadline => WaitOutcome::TimedOut,
            () = wait_for_stop(&mut stop_wait) => WaitOutcome::Cancelled,
        };
        let mut cancelled_by_stop = matches!(outcome, WaitOutcome::Cancelled);
        let mut timed_out = matches!(outcome, WaitOutcome::TimedOut);
        let mut child_reaped = matches!(outcome, WaitOutcome::Exited(_));
        if child_reaped {
            // Kill any descendants left in the process group, including background jobs started
            // by a shell that already exited.
            guard.signal_group();
        } else {
            // The shell is still alive here, so best-effort descendant collection can also see
            // children that started a new session. Kill the group first, then escaped children,
            // then reap the shell.
            let descendants = collect_descendants(pid).await;
            guard.signal_group();
            kill_tracked_descendants(&descendants);
            let _ = child.start_kill();
            let _ = child.wait().await;
            child_reaped = true;
        }
        let mut readers_done = false;
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut stdout_total = 0u64;
        let mut stderr_total = 0u64;
        if !timed_out && !cancelled_by_stop {
            let mut stop_wait = stop.clone();
            tokio::select! {
                () = async {
                    (stdout, stdout_total) = stdout_task.await.unwrap_or_default();
                    (stderr, stderr_total) = stderr_task.await.unwrap_or_default();
                    readers_done = true;
                } => {}
                () = &mut deadline => { timed_out = true; }
                () = wait_for_stop(&mut stop_wait) => { cancelled_by_stop = true; }
            }
        }
        if !readers_done {
            stdout_abort.abort();
            stderr_abort.abort();
            guard.signal_group();
            if !child_reaped {
                let _ = child.start_kill();
                let _ = child.wait().await;
            }
        }
        guard.reap_anchor().await;
        let mut text = String::new();
        if !stdout.is_empty() {
            text.push_str(&String::from_utf8_lossy(&stdout));
        }
        if !stderr.is_empty() {
            if !text.is_empty() && !text.ends_with('\n') {
                text.push('\n');
            }
            text.push_str(&String::from_utf8_lossy(&stderr));
        }
        let capture_truncated =
            stdout_total > capture_limit as u64 || stderr_total > capture_limit as u64;
        let text = self
            .truncate_bash_output(text, stdout_total + stderr_total, capture_truncated)
            .await;
        if cancelled_by_stop {
            return ToolExecution::error(if text.is_empty() {
                "command cancelled".to_owned()
            } else {
                format!("command cancelled\n{text}")
            });
        }
        if timed_out {
            return ToolExecution::error(if text.is_empty() {
                format!("command timed out after {timeout_ms} ms")
            } else {
                format!("command timed out after {timeout_ms} ms\n{text}")
            });
        }
        match outcome {
            WaitOutcome::Exited(Ok(status)) if status.success() => ToolExecution::ok(text),
            WaitOutcome::Exited(Ok(status)) => {
                let code = status.code().unwrap_or(-1);
                ToolExecution::error(if text.is_empty() {
                    format!("command failed with exit code {code}")
                } else {
                    format!("{text}\nexit code {code}")
                })
            }
            WaitOutcome::Exited(Err(error)) => {
                ToolExecution::error(format!("bash wait failed: {error}"))
            }
            WaitOutcome::TimedOut | WaitOutcome::Cancelled => unreachable!("handled above"),
        }
    }

    async fn read_tool(&self, input: &Value) -> ToolExecution {
        let Some(raw_path) = input.get("file_path").and_then(Value::as_str) else {
            return ToolExecution::error("read requires a string file_path");
        };
        let (display, bytes) = match self.read_existing(raw_path, MAX_FILE_READ_BYTES).await {
            Ok(value) => value,
            Err(error) => return ToolExecution::error(error),
        };
        if bytes.len() > MAX_FILE_READ_BYTES {
            return ToolExecution::error(format!("file is too large to read: {display}"));
        }
        if bytes.contains(&0) {
            return ToolExecution::error(format!("Cannot read binary file: {display}"));
        }
        let content = match std::str::from_utf8(&bytes) {
            Ok(content) => content,
            Err(_) => {
                return ToolExecution::error(format!("Cannot read non-UTF-8 file: {display}"));
            }
        };
        let range = match input.get("view_range") {
            None | Some(Value::Null) => None,
            Some(Value::Array(values)) if values.len() == 2 => {
                let start = values[0].as_i64();
                let end = values[1].as_i64();
                match (start, end) {
                    (Some(start), Some(end)) if start >= 1 && (end <= 0 || end >= start) => {
                        let end = (end > 0).then_some(end as usize);
                        Some((start as usize, end))
                    }
                    _ => {
                        return ToolExecution::error(
                            "view_range must be [start, end] with start >= 1 and either end >= start or end <= 0 to read to end of file",
                        );
                    }
                }
            }
            Some(_) => {
                return ToolExecution::error("view_range must be a two-element integer array");
            }
        };
        let lines: Vec<&str> = content.split('\n').collect();
        let physical_lines = if lines.last() == Some(&"") {
            lines.len().saturating_sub(1)
        } else {
            lines.len()
        };
        if let Some((start, end)) = range {
            if start > physical_lines {
                return ToolExecution::error(format!(
                    "view_range start {start} is beyond end of file ({physical_lines} lines)"
                ));
            }
            let end = end.map_or(physical_lines, |end| end.min(physical_lines).max(start));
            let mut selected: Vec<&str> = lines[start - 1..end].to_vec();
            let shown_end = start + selected.len().min(MAX_READ_LINES) - 1;
            if selected.len() > MAX_READ_LINES {
                selected.truncate(MAX_READ_LINES);
            }
            let output = selected.join("\n");
            let hint = (shown_end < physical_lines)
                .then(|| truncate::read_range_hint(start, shown_end, physical_lines));
            return self.read_output(output, hint);
        }
        if physical_lines <= MAX_READ_LINES && content.len() <= MAX_READ_BYTES {
            return ToolExecution::ok(self.truncate_output(content.to_owned()));
        }
        let mut output = String::new();
        let mut used = 0usize;
        let mut shown = 0usize;
        for (count, line) in lines.iter().take(MAX_READ_LINES).enumerate() {
            let extra = line.len() + usize::from(count > 0);
            if used + extra > MAX_READ_BYTES && count > 0 {
                break;
            }
            if count > 0 {
                output.push('\n');
                used += 1;
            }
            output.push_str(line);
            used += line.len();
            shown = count + 1;
        }
        let hint =
            (shown < physical_lines).then(|| truncate::read_range_hint(1, shown, physical_lines));
        self.read_output(output, hint)
    }

    async fn write_tool(&self, input: &Value) -> ToolExecution {
        let Some(raw_path) = input.get("file_path").and_then(Value::as_str) else {
            return ToolExecution::error("write requires a string file_path");
        };
        let Some(content) = input.get("content").and_then(Value::as_str) else {
            return ToolExecution::error("write requires string content");
        };
        if self.lexical_read_only(raw_path) {
            return ToolExecution::error(format!(
                "write denied: {raw_path} is under a read_only memory store mount"
            ));
        }
        match self.write_existing(raw_path, content.as_bytes()).await {
            Ok(display) => ToolExecution::ok(format!("Wrote {} bytes to {display}", content.len())),
            Err(error) => ToolExecution::error(error),
        }
    }

    async fn edit_tool(&self, input: &Value) -> ToolExecution {
        let Some(raw_path) = input.get("file_path").and_then(Value::as_str) else {
            return ToolExecution::error("edit requires a string file_path");
        };
        let Some(old_string) = input.get("old_string").and_then(Value::as_str) else {
            return ToolExecution::error("edit requires string old_string");
        };
        let Some(new_string) = input.get("new_string").and_then(Value::as_str) else {
            return ToolExecution::error("edit requires string new_string");
        };
        if old_string.is_empty() {
            return ToolExecution::error("old_string must not be empty");
        }
        let replace_all = input
            .get("replace_all")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        match self
            .edit_existing(
                raw_path,
                old_string,
                new_string,
                replace_all,
                MAX_FILE_READ_BYTES,
            )
            .await
        {
            Ok(EditOutcome::Edited(display)) => ToolExecution::ok(format!("Edited {display}")),
            Ok(EditOutcome::NotFound(display)) => {
                ToolExecution::error(format!("old_string not found in {display}"))
            }
            Ok(EditOutcome::Ambiguous { display, matches }) => ToolExecution::error(format!(
                "old_string matched {matches} times in {display}; provide a unique old_string or set replace_all"
            )),
            Ok(EditOutcome::TooLarge(display)) => {
                ToolExecution::error(format!("file is too large to edit: {display}"))
            }
            Ok(EditOutcome::Binary(display)) => {
                ToolExecution::error(format!("Cannot edit binary file: {display}"))
            }
            Ok(EditOutcome::NonUtf8(display)) => {
                ToolExecution::error(format!("Cannot edit non-UTF-8 file: {display}"))
            }
            Err(error) => ToolExecution::error(error),
        }
    }

    async fn glob_tool(&self, input: &Value) -> ToolExecution {
        let Some(pattern) = input.get("pattern").and_then(Value::as_str) else {
            return ToolExecution::error("glob requires a string pattern");
        };
        let raw_search = input
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let regex = match glob_regex(pattern) {
            Ok(regex) => regex,
            Err(error) => return ToolExecution::error(error),
        };
        let files = match self.walk_search_files(raw_search).await {
            Ok(files) => files,
            Err(error) => return ToolExecution::error(error),
        };
        let mut matches = Vec::new();
        let mut truncated = false;
        for (relative, _) in files {
            if regex.is_match(&relative) {
                if matches.len() >= self.options.max_search_results {
                    truncated = true;
                    break;
                }
                matches.push(relative);
            }
        }
        let mut output = if matches.is_empty() {
            "No files found.".to_owned()
        } else {
            matches.join("\n")
        };
        if truncated {
            output.push_str("\n[results truncated]");
        }
        ToolExecution::ok(self.truncate_output(output))
    }

    async fn grep_tool(&self, input: &Value) -> ToolExecution {
        let Some(pattern) = input.get("pattern").and_then(Value::as_str) else {
            return ToolExecution::error("grep requires a string pattern");
        };
        let regex = match Regex::new(pattern) {
            Ok(regex) => regex,
            Err(error) => return ToolExecution::error(format!("invalid regex: {error}")),
        };
        let raw_search = input
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let files = match self.walk_search_files(raw_search).await {
            Ok(files) => files,
            Err(error) => return ToolExecution::error(error),
        };
        let max_results = self.options.max_search_results;
        let max_line_chars = self.options.max_output_bytes.max(256);
        let mut matches = Vec::new();
        let mut truncated = false;
        for (relative, parts) in files {
            let Ok(bytes) = self
                .read_relative(&parts, &relative, MAX_GREP_FILE_BYTES as usize)
                .await
            else {
                continue;
            };
            if bytes.len() as u64 > MAX_GREP_FILE_BYTES || bytes.contains(&0) {
                continue;
            }
            let content = String::from_utf8_lossy(&bytes);
            for (index, line) in content.lines().enumerate() {
                if regex.is_match(line) {
                    if matches.len() >= max_results {
                        truncated = true;
                        break;
                    }
                    let prefix = relative.chars().count() + (index + 1).to_string().len() + 2;
                    let clipped =
                        truncate::clip_grep_line(line, max_line_chars.saturating_sub(prefix));
                    matches.push(format!("{relative}:{}:{clipped}", index + 1));
                }
            }
            if truncated {
                break;
            }
        }
        let output =
            truncate::assemble_grep_output(matches, self.options.max_output_bytes, truncated);
        ToolExecution::ok(output)
    }

    pub(super) async fn execute_tool(
        &self,
        tool: &str,
        input: &Value,
        stop: &mut watch::Receiver<bool>,
    ) -> ToolExecution {
        if *stop.borrow() {
            return ToolExecution::error("tool execution cancelled");
        }
        match tool {
            "bash" => self.bash_tool(input, stop).await,
            "read" => self.read_tool(input).await,
            "write" => self.write_tool(input).await,
            "edit" => self.edit_tool(input).await,
            "glob" => self.glob_tool(input).await,
            "grep" => self.grep_tool(input).await,
            other => ToolExecution::error(format!("unsupported tool: {other}")),
        }
    }
}

pub(super) async fn wait_for_stop(stop: &mut watch::Receiver<bool>) {
    loop {
        if *stop.borrow() {
            return;
        }
        match stop.changed().await {
            Ok(()) => {
                if *stop.borrow() {
                    return;
                }
            }
            Err(_) => std::future::pending::<()>().await,
        }
    }
}

impl LocalSandbox {
    /// Spawns a sleeping process-group anchor and returns its PID as the group id.
    ///
    /// The anchor is kept unreaped until every group signal has been sent. On Unix an unreaped
    /// child keeps its PID allocated, so the PGID cannot be recycled onto an unrelated process.
    pub(super) async fn spawn_group_anchor(
        &self,
    ) -> std::io::Result<(
        i32,
        tokio::process::Child,
        Option<tokio::process::ChildStdin>,
    )> {
        let mut anchor = Command::new("/bin/bash");
        anchor
            .arg("-c")
            .arg("read -r _")
            .current_dir(&self.root)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .env_clear()
            .env("PATH", DEFAULT_PATH)
            .kill_on_drop(true);
        #[cfg(unix)]
        anchor.process_group(0);
        let mut child = anchor.spawn()?;
        let stdin = child.stdin.take();
        let Some(pid) = child.id().map(|id| id as i32) else {
            let _ = child.start_kill();
            let _ = child.wait().await;
            return Err(std::io::Error::other("sandbox process guard has no PID"));
        };
        Ok((pid, child, stdin))
    }
}

pub(super) struct ProcessGroupGuard {
    pgid: Option<i32>,
    anchor: Option<tokio::process::Child>,
    anchor_stdin: Option<tokio::process::ChildStdin>,
}

impl ProcessGroupGuard {
    pub(super) fn signal_group(&self) {
        #[cfg(unix)]
        if let Some(pgid) = self.pgid {
            let _ = nix::sys::signal::killpg(
                nix::unistd::Pid::from_raw(pgid),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
        #[cfg(not(unix))]
        let _ = self.pgid;
    }

    pub(super) async fn reap_anchor(&mut self) {
        // Send the final group signal while the anchor is still unreaped, then disarm before
        // reaping so a later Drop cannot signal a recycled PGID.
        self.signal_group();
        self.pgid = None;
        self.anchor_stdin.take();
        if let Some(mut anchor) = self.anchor.take() {
            let _ = anchor.start_kill();
            let _ = anchor.wait().await;
        }
    }
}

impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        self.signal_group();
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct TrackedProcess {
    #[cfg(target_os = "linux")]
    pid: i32,
    #[cfg(target_os = "linux")]
    start_time: u64,
}

/// Collects descendants that may have left the sandbox process group (for example via `setsid`).
///
/// Linux walks `/proc` while the shell is still alive and records each child's start time so the
/// kill can be guarded against PID reuse. Other Unix targets only have process-group cleanup.
pub(super) async fn collect_descendants(root_pid: Option<i32>) -> Vec<TrackedProcess> {
    #[cfg(target_os = "linux")]
    {
        let Some(root_pid) = root_pid else {
            return Vec::new();
        };
        tokio::task::spawn_blocking(move || linux_descendants(root_pid))
            .await
            .unwrap_or_default()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = root_pid;
        Vec::new()
    }
}

#[cfg(target_os = "linux")]
fn linux_proc_stat(pid: i32) -> Option<(i32, u64)> {
    let contents = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let close = contents.rfind(')')?;
    let rest = contents.get(close + 1..)?.trim_start();
    let fields: Vec<&str> = rest.split_whitespace().collect();
    // Field 3 is state, field 4 is ppid, and field 22 is starttime.
    let ppid = fields.get(1)?.parse().ok()?;
    let start_time = fields.get(19)?.parse().ok()?;
    Some((ppid, start_time))
}

#[cfg(target_os = "linux")]
fn linux_descendants(root_pid: i32) -> Vec<TrackedProcess> {
    use std::collections::{HashMap, HashSet};

    let Ok(entries) = std::fs::read_dir("/proc") else {
        return Vec::new();
    };
    let mut children: HashMap<i32, Vec<i32>> = HashMap::new();
    let mut starts: HashMap<i32, u64> = HashMap::new();
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        let Ok(pid) = name.parse::<i32>() else {
            continue;
        };
        let Some((ppid, start_time)) = linux_proc_stat(pid) else {
            continue;
        };
        children.entry(ppid).or_default().push(pid);
        starts.insert(pid, start_time);
    }
    let mut seen = HashSet::new();
    let mut stack = vec![root_pid];
    let mut descendants = Vec::new();
    while let Some(parent) = stack.pop() {
        let Some(kids) = children.get(&parent) else {
            continue;
        };
        for &pid in kids {
            if pid == root_pid || !seen.insert(pid) {
                continue;
            }
            if let Some(&start_time) = starts.get(&pid) {
                descendants.push(TrackedProcess { pid, start_time });
            }
            stack.push(pid);
        }
    }
    descendants
}

pub(super) fn kill_tracked_descendants(processes: &[TrackedProcess]) {
    #[cfg(target_os = "linux")]
    {
        use nix::sys::signal::{Signal, kill};
        use nix::unistd::Pid;

        for process in processes {
            let Some((_, start_time)) = linux_proc_stat(process.pid) else {
                continue;
            };
            if start_time != process.start_time {
                continue;
            }
            let _ = kill(Pid::from_raw(process.pid), Signal::SIGKILL);
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = processes;
}

fn glob_regex(pattern: &str) -> Result<Regex, String> {
    let mut output = String::from("^");
    let chars: Vec<char> = pattern.trim_start_matches("./").chars().collect();
    let mut index = 0usize;
    while index < chars.len() {
        match chars[index] {
            '*' => {
                if index + 1 < chars.len() && chars[index + 1] == '*' {
                    index += 2;
                    if index < chars.len() && chars[index] == '/' {
                        output.push_str("(?:.*/)?");
                        index += 1;
                    } else {
                        output.push_str(".*");
                    }
                } else {
                    output.push_str("[^/]*");
                    index += 1;
                }
            }
            '?' => {
                output.push_str("[^/]");
                index += 1;
            }
            character => {
                output.push_str(&regex::escape(&character.to_string()));
                index += 1;
            }
        }
    }
    output.push('$');
    Regex::new(&output).map_err(|error| format!("invalid glob pattern: {error}"))
}
