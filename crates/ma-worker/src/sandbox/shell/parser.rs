// SPDX-License-Identifier: Apache-2.0

//! Per-stream sentinel parser and captured command snapshot.

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

pub(super) struct CommandStream {
    sentinel: Vec<u8>,
    captured: Vec<u8>,
    total: u64,
    status: Option<i32>,
    pending: Vec<u8>,
    limit: usize,
}

struct StreamResult {
    bytes: Vec<u8>,
    total: u64,
    status: Option<i32>,
}

impl CommandStream {
    fn new(sentinel: &str, limit: usize) -> Self {
        Self {
            sentinel: sentinel.as_bytes().to_vec(),
            captured: Vec::new(),
            total: 0,
            status: None,
            pending: Vec::new(),
            limit,
        }
    }

    pub(super) fn push(&mut self, bytes: &[u8]) {
        if self.status.is_some() {
            return;
        }
        self.pending.extend_from_slice(bytes);
        self.scan();
    }

    fn accept(&mut self, bytes: &[u8]) {
        self.total = self.total.saturating_add(bytes.len() as u64);
        if self.captured.len() < self.limit {
            let remaining = self.limit - self.captured.len();
            self.captured
                .extend_from_slice(&bytes[..bytes.len().min(remaining)]);
        }
    }

    fn flush_prefix(&mut self, length: usize) {
        if length == 0 {
            return;
        }
        let bytes: Vec<u8> = self.pending.drain(..length).collect();
        self.accept(&bytes);
    }

    fn scan(&mut self) {
        loop {
            let Some(position) = find_subslice(&self.pending, &self.sentinel) else {
                let keep = self.sentinel.len() + 32;
                if self.pending.len() > keep {
                    self.flush_prefix(self.pending.len() - keep);
                }
                return;
            };
            let after = position + self.sentinel.len();
            let remaining = self.pending.len().saturating_sub(after);
            let Some(newline) = self.pending[after..].iter().position(|byte| *byte == b'\n') else {
                if remaining > 32 {
                    self.flush_prefix(after);
                    continue;
                }
                let keep_from = if position > 0 && self.pending[position - 1] == b'\n' {
                    position - 1
                } else {
                    position
                };
                self.flush_prefix(keep_from);
                return;
            };
            let parsed = {
                let digits = &self.pending[after..after + newline];
                if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
                    None
                } else {
                    Some(
                        std::str::from_utf8(digits)
                            .ok()
                            .and_then(|text| text.parse::<i32>().ok())
                            .unwrap_or(-1),
                    )
                }
            };
            let Some(status) = parsed else {
                self.flush_prefix(after);
                continue;
            };
            let end = if position > 0 && self.pending[position - 1] == b'\n' {
                position - 1
            } else {
                position
            };
            self.flush_prefix(end);
            self.status = Some(status);
            self.pending.clear();
            return;
        }
    }

    fn finish(mut self) -> StreamResult {
        if self.status.is_none() && !self.pending.is_empty() {
            let pending = std::mem::take(&mut self.pending);
            self.accept(&pending);
        }
        StreamResult {
            bytes: self.captured,
            total: self.total,
            status: self.status,
        }
    }
}

pub(super) struct CommandCapture {
    pub(super) stdout: CommandStream,
    pub(super) stderr: CommandStream,
}

impl CommandCapture {
    pub(super) fn new(nonce: &str, limit: usize) -> Self {
        Self {
            stdout: CommandStream::new(nonce, limit),
            stderr: CommandStream::new(nonce, limit),
        }
    }

    /// Both stream sentinels must arrive before the command is complete, matching the pinned SDK.
    /// A pathological stream that loses one frame resolves through timeout/cancel/exit or
    /// transport loss rather than inferring a status from the other stream.
    pub(super) fn complete(&self) -> bool {
        self.stdout.status.is_some() && self.stderr.status.is_some()
    }

    pub(super) fn into_snapshot(self) -> CommandSnapshot {
        let stdout = self.stdout.finish();
        let stderr = self.stderr.finish();
        let exit_code = stderr.status.or(stdout.status);
        CommandSnapshot {
            stdout: stdout.bytes,
            stderr: stderr.bytes,
            stdout_total: stdout.total,
            stderr_total: stderr.total,
            exit_code,
            transport_error: None,
        }
    }
}

pub(super) struct CommandSnapshot {
    pub(super) stdout: Vec<u8>,
    pub(super) stderr: Vec<u8>,
    pub(super) stdout_total: u64,
    pub(super) stderr_total: u64,
    pub(super) exit_code: Option<i32>,
    pub(super) transport_error: Option<String>,
}

impl CommandSnapshot {
    pub(super) fn empty() -> Self {
        Self {
            stdout: Vec::new(),
            stderr: Vec::new(),
            stdout_total: 0,
            stderr_total: 0,
            exit_code: None,
            transport_error: None,
        }
    }
}
