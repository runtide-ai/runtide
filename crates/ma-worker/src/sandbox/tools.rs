// SPDX-License-Identifier: Apache-2.0

//! Built-in sandbox tool implementations and process helpers.

use regex::Regex;
use serde_json::Value;
use tokio::sync::watch;

use super::contract::ToolExecution;
use super::local::{EditOutcome, LocalSandbox};
use super::truncate;

const MAX_READ_LINES: usize = 2_000;
const MAX_READ_BYTES: usize = 50 * 1024;
const MAX_GREP_FILE_BYTES: u64 = 2 * 1024 * 1024;
pub(super) const MAX_FILE_READ_BYTES: usize = 10 * 1024 * 1024;

impl LocalSandbox {
    pub(super) fn truncate_output(&self, text: String) -> String {
        truncate::truncate_head(&text, self.options.max_output_bytes, "\n[output truncated]")
    }

    fn read_output(&self, content: String, hint: Option<String>) -> ToolExecution {
        let hint = hint.unwrap_or_default();
        let budget = self.options.max_output_bytes.saturating_sub(hint.len());
        let mut output = truncate::truncate_head(&content, budget, "\n[output truncated]");
        output.push_str(&hint);
        ToolExecution::ok(output)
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
        let mut matches: Vec<(String, Option<std::time::SystemTime>)> = files
            .into_iter()
            .filter(|(relative, _, _)| regex.is_match(relative))
            .map(|(relative, _, metadata)| (relative, metadata.modified().ok()))
            .collect();
        matches.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0)));
        let truncated = matches.len() > self.options.max_search_results;
        matches.truncate(self.options.max_search_results);
        let matches: Vec<&str> = matches.iter().map(|(path, _)| path.as_str()).collect();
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
        for (relative, parts, _) in files {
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
