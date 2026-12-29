// SPDX-License-Identifier: Apache-2.0

//! Bounded UTF-8-safe output truncation and bash output spill management.

use std::path::Path;

use tokio::io::AsyncWriteExt;

/// Maximum `read`/`bash` retained lines.
pub(super) const MAX_TAIL_LINES: usize = 2_000;
/// Maximum bash tail output bytes retained for the model.
pub(super) const MAX_BASH_BYTES: usize = 50 * 1024;
/// Maximum bytes captured per bash stream for spill support.
const MAX_BASH_STREAM_CAPTURE_BYTES: usize = 2 * 1024 * 1024;
/// Maximum bytes written to one spill file.
const MAX_BASH_SPILL_FILE_BYTES: usize = 4 * 1024 * 1024;
/// Maximum retained spill files per sandbox.
const MAX_BASH_SPILL_FILES: usize = 8;
/// Maximum retained spill bytes per sandbox.
const MAX_BASH_SPILL_TOTAL_BYTES: u64 = 16 * 1024 * 1024;
const BASH_SPILL_PREFIX: &str = "bash-output-";
/// Explicit boundary inserted between raw stdout and stderr bytes in a spill file.
const BASH_SPILL_STDERR_BOUNDARY: &[u8] = b"\n----- stderr -----\n";

/// Returns the per-stream capture cap for bash output (bounded so spill is bounded).
pub(super) fn bash_capture_limit(max_output_bytes: usize) -> usize {
    max_output_bytes.max(MAX_BASH_STREAM_CAPTURE_BYTES)
}

/// Returns the longest prefix of `text` fitting `max_bytes` on a char boundary.
pub(super) fn utf8_prefix(text: &str, max_bytes: usize) -> &str {
    if max_bytes >= text.len() {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// Returns the longest suffix of `text` fitting `max_bytes` on a char boundary.
pub(super) fn utf8_suffix(text: &str, max_bytes: usize) -> &str {
    if max_bytes >= text.len() {
        return text;
    }
    let mut start = text.len().saturating_sub(max_bytes);
    while start < text.len() && !text.is_char_boundary(start) {
        start += 1;
    }
    &text[start..]
}

/// Head-truncates `text` to `max_bytes` (including the marker) on a UTF-8 boundary.
pub(super) fn truncate_head(text: &str, max_bytes: usize, marker: &str) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    let keep = max_bytes.saturating_sub(marker.len());
    let mut out = utf8_prefix(text, keep).to_owned();
    out.push_str(marker);
    out
}

/// Tail-truncates `text` to the last `max_lines` lines and `max_bytes` bytes.
pub(super) fn truncate_tail(
    text: &str,
    max_lines: usize,
    max_bytes: usize,
    marker: &str,
) -> String {
    let line_count = text.split('\n').count();
    if text.len() <= max_bytes && line_count <= max_lines {
        return text.to_owned();
    }
    let mut tail = if line_count > max_lines {
        let start = line_count - max_lines;
        let lines: Vec<&str> = text.split('\n').collect();
        lines[start..].join("\n")
    } else {
        text.to_owned()
    };
    if max_bytes <= marker.len() {
        return utf8_prefix(marker, max_bytes).to_owned();
    }
    let keep = max_bytes - marker.len();
    if tail.len() > keep {
        tail = utf8_suffix(&tail, keep).to_owned();
    }
    format!("{marker}{tail}")
}

/// Returns the explicit `view_range` continuation hint for a bounded `read`.
pub(super) fn read_range_hint(shown_start: usize, shown_end: usize, total_lines: usize) -> String {
    format!(
        "\n[Showing lines {shown_start}-{shown_end} of {total_lines}. Use view_range=[{}, {}] to continue]",
        shown_end + 1,
        total_lines
    )
}

/// Clips one grep line to `max_chars` (including its truncation marker).
pub(super) fn clip_grep_line(line: &str, max_chars: usize) -> String {
    const MARKER: &str = " [line truncated]";
    if line.chars().count() <= max_chars {
        return line.to_owned();
    }
    let keep = max_chars.saturating_sub(MARKER.len()).max(1);
    let mut clipped: String = line.chars().take(keep).collect();
    clipped.push_str(MARKER);
    clipped
}

/// Joins grep match lines within `max_bytes`, appending explicit truncation markers.
pub(super) fn assemble_grep_output(
    matches: Vec<String>,
    max_bytes: usize,
    results_truncated: bool,
) -> String {
    let mut output = String::new();
    let mut size_truncated = false;
    for entry in &matches {
        if output.is_empty() && entry.len() > max_bytes {
            output = truncate_head(entry, max_bytes, " [line truncated]");
            continue;
        }
        let separator = usize::from(!output.is_empty());
        if !output.is_empty() && output.len() + separator + entry.len() > max_bytes {
            size_truncated = true;
            break;
        }
        if separator == 1 {
            output.push('\n');
        }
        output.push_str(entry);
    }
    if output.is_empty() && matches.is_empty() {
        output.push_str("No matches found.");
    }
    let suffix = if results_truncated || size_truncated {
        "\n[results truncated]"
    } else {
        ""
    };
    if !suffix.is_empty() && output.len() + suffix.len() > max_bytes {
        output = truncate_head(
            &output,
            max_bytes.saturating_sub(suffix.len()),
            " [line truncated]",
        );
    }
    output.push_str(suffix);
    output
}

/// Truncates bash output to its tail and spills the captured raw stdout/stderr bytes to `.tmp`.
/// The display text is the lossy UTF-8 merge; the spill file preserves the exact captured bytes
/// and separates the two streams with an explicit ASCII boundary line.
pub(super) async fn bash_output(
    workdir: &Path,
    max_output_bytes: usize,
    text: String,
    stdout: &[u8],
    stderr: &[u8],
    total_bytes: u64,
    capture_truncated: bool,
) -> String {
    let limit = max_output_bytes.min(MAX_BASH_BYTES);
    let line_count = text.split('\n').count();
    if !capture_truncated && text.len() <= limit && line_count <= MAX_TAIL_LINES {
        return text;
    }
    let spill_truncated = raw_spill_len(stdout, stderr) > MAX_BASH_SPILL_FILE_BYTES;
    let marker = match write_spill(workdir, stdout, stderr).await {
        Ok((relative, saved)) if capture_truncated && spill_truncated => format!(
            "[output truncated: output exceeded the {MAX_BASH_STREAM_CAPTURE_BYTES} bytes/stream capture limit ({total_bytes} bytes produced); showing last {MAX_TAIL_LINES} lines / {limit} bytes of the captured prefix; first {saved} bytes of the captured prefix saved to {relative}; trailing output was not captured]\n"
        ),
        Ok((relative, _)) if capture_truncated => format!(
            "[output truncated: output exceeded the {MAX_BASH_STREAM_CAPTURE_BYTES} bytes/stream capture limit ({total_bytes} bytes produced); showing last {MAX_TAIL_LINES} lines / {limit} bytes of the captured prefix; captured prefix saved to {relative}; trailing output was not captured]\n"
        ),
        Err(error) if capture_truncated => format!(
            "[output truncated: output exceeded the {MAX_BASH_STREAM_CAPTURE_BYTES} bytes/stream capture limit ({total_bytes} bytes produced); showing last {MAX_TAIL_LINES} lines / {limit} bytes of the captured prefix; spill failed: {error}; trailing output was not captured]\n"
        ),
        Ok((relative, saved)) if spill_truncated => format!(
            "[output truncated: showing last {MAX_TAIL_LINES} lines / {limit} bytes of {total_bytes} bytes; first {saved} bytes saved to {relative}]\n"
        ),
        Ok((relative, _)) => format!(
            "[output truncated: showing last {MAX_TAIL_LINES} lines / {limit} bytes of {total_bytes} bytes; full output saved to {relative}]\n"
        ),
        Err(error) => format!(
            "[output truncated: showing last {MAX_TAIL_LINES} lines / {limit} bytes of {total_bytes} bytes; spill failed: {error}]\n"
        ),
    };
    truncate_tail(&text, MAX_TAIL_LINES, limit, &marker)
}

fn spill_parts<'a>(stdout: &'a [u8], stderr: &'a [u8]) -> [&'a [u8]; 3] {
    let boundary = if stdout.is_empty() || stderr.is_empty() {
        &[][..]
    } else {
        BASH_SPILL_STDERR_BOUNDARY
    };
    [stdout, boundary, stderr]
}

fn raw_spill_len(stdout: &[u8], stderr: &[u8]) -> usize {
    spill_parts(stdout, stderr)
        .iter()
        .map(|part| part.len())
        .sum()
}

async fn write_spill(
    workdir: &Path,
    stdout: &[u8],
    stderr: &[u8],
) -> Result<(String, usize), String> {
    let tmp = workdir.join(".tmp");
    tokio::fs::create_dir_all(&tmp)
        .await
        .map_err(|error| error.to_string())?;
    cleanup_spills(&tmp).await;
    let name = format!("{BASH_SPILL_PREFIX}{}.log", uuid::Uuid::now_v7().simple());
    let mut file = tokio::fs::File::create(tmp.join(&name))
        .await
        .map_err(|error| error.to_string())?;
    let mut saved = 0usize;
    for part in spill_parts(stdout, stderr) {
        let remaining = MAX_BASH_SPILL_FILE_BYTES.saturating_sub(saved);
        if remaining == 0 {
            break;
        }
        let chunk = &part[..part.len().min(remaining)];
        if chunk.is_empty() {
            continue;
        }
        file.write_all(chunk)
            .await
            .map_err(|error| error.to_string())?;
        saved += chunk.len();
    }
    file.flush().await.map_err(|error| error.to_string())?;
    Ok((format!(".tmp/{name}"), saved))
}

async fn cleanup_spills(tmp: &Path) {
    let Ok(mut entries) = tokio::fs::read_dir(tmp).await else {
        return;
    };
    let mut spills: Vec<(String, u64)> = Vec::new();
    while let Ok(Some(entry)) = entries.next_entry().await {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if !name.starts_with(BASH_SPILL_PREFIX) {
            continue;
        }
        let size = entry.metadata().await.map(|meta| meta.len()).unwrap_or(0);
        spills.push((name, size));
    }
    spills.sort_by(|left, right| left.0.cmp(&right.0));
    let mut total: u64 = spills.iter().map(|(_, size)| *size).sum();
    while spills.len() >= MAX_BASH_SPILL_FILES
        || total.saturating_add(MAX_BASH_SPILL_FILE_BYTES as u64) > MAX_BASH_SPILL_TOTAL_BYTES
    {
        let Some((name, size)) = spills.first().cloned() else {
            break;
        };
        let _ = tokio::fs::remove_file(tmp.join(&name)).await;
        total = total.saturating_sub(size);
        spills.remove(0);
    }
}
