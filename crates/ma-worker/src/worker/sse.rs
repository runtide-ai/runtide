// SPDX-License-Identifier: Apache-2.0

//! SSE frame decoding and buffer bounds.

pub(crate) const MAX_SSE_BUFFER_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug)]
pub(crate) struct SseFrame {
    pub(crate) event: Option<String>,
    pub(crate) id: Option<String>,
    pub(crate) data: Option<String>,
}

/// Decoder failure carrying any complete frames drained before the bad frame and, when
/// available, the bad frame's sequence id so the stream pump can skip a durable oversized frame.
#[derive(Debug)]
pub(crate) struct SseDecodeError {
    pub(crate) message: String,
    pub(crate) frame_id: Option<i64>,
    pub(crate) frames: Vec<SseFrame>,
}

impl SseDecodeError {
    fn new(message: impl Into<String>, frame_id: Option<i64>, frames: Vec<SseFrame>) -> Self {
        Self {
            message: message.into(),
            frame_id,
            frames,
        }
    }
}

impl std::fmt::Display for SseDecodeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

pub(crate) struct SseDecoder {
    pub(crate) buffer: Vec<u8>,
    scan_from: usize,
}

impl SseDecoder {
    pub(crate) fn new() -> Self {
        Self {
            buffer: Vec::new(),
            scan_from: 0,
        }
    }

    pub(crate) fn feed(&mut self, mut chunk: &[u8]) -> Result<Vec<SseFrame>, SseDecodeError> {
        let mut frames = Vec::new();
        while !chunk.is_empty() {
            let space = MAX_SSE_BUFFER_BYTES.saturating_sub(self.buffer.len());
            if space == 0 {
                let frame_id = frame_id_from_bytes(&self.buffer);
                self.buffer.clear();
                return Err(SseDecodeError::new(
                    "SSE frame exceeds buffer limit",
                    frame_id,
                    frames,
                ));
            }
            let take = space.min(chunk.len());
            self.buffer.extend_from_slice(&chunk[..take]);
            chunk = &chunk[take..];
            let scan_from = self.scan_from.min(self.buffer.len());
            if find_sse_delimiter_from(&self.buffer, scan_from).is_some() {
                match drain_sse_frames(&mut self.buffer) {
                    Ok(drained) => frames.extend(drained),
                    Err(mut error) => {
                        self.scan_from = 0;
                        let mut combined = frames;
                        combined.append(&mut error.frames);
                        error.frames = combined;
                        return Err(error);
                    }
                }
            }
            self.scan_from = self.buffer.len().saturating_sub(3);
            if self.buffer.len() == MAX_SSE_BUFFER_BYTES {
                let frame_id = frame_id_from_bytes(&self.buffer);
                self.buffer.clear();
                return Err(SseDecodeError::new(
                    "SSE frame exceeds buffer limit",
                    frame_id,
                    frames,
                ));
            }
        }
        Ok(frames)
    }
}

pub(crate) fn find_sse_delimiter(buffer: &[u8]) -> Option<(usize, usize)> {
    find_sse_delimiter_from(buffer, 0)
}

fn find_sse_delimiter_from(buffer: &[u8], from: usize) -> Option<(usize, usize)> {
    let lf = find_subslice_from(buffer, b"\n\n", from).map(|index| (index, 2usize));
    let crlf = find_subslice_from(buffer, b"\r\n\r\n", from).map(|index| (index, 4usize));
    match (lf, crlf) {
        (None, None) => None,
        (Some(left), None) => Some(left),
        (None, Some(right)) => Some(right),
        (Some(left), Some(right)) => Some(if left.0 <= right.0 { left } else { right }),
    }
}

pub(crate) fn drain_sse_frames(buffer: &mut Vec<u8>) -> Result<Vec<SseFrame>, SseDecodeError> {
    let mut frames = Vec::new();
    while let Some((index, delimiter_len)) = find_sse_delimiter(buffer) {
        let raw = buffer[..index].to_vec();
        buffer.drain(..index + delimiter_len);
        let raw_text = match std::str::from_utf8(&raw) {
            Ok(raw_text) => raw_text,
            Err(error) => {
                return Err(SseDecodeError::new(
                    format!("SSE frame is not valid UTF-8: {error}"),
                    frame_id_from_bytes(&raw),
                    frames,
                ));
            }
        };
        let mut event = None;
        let mut id = None;
        let mut data_lines: Vec<String> = Vec::new();
        for line in raw_text.split('\n') {
            let line = line.trim_end_matches('\r');
            if line.is_empty() || line.starts_with(':') {
                continue;
            }
            if let Some(value) = line.strip_prefix("event:") {
                event = Some(value.trim().to_owned());
            } else if let Some(value) = line.strip_prefix("id:") {
                id = Some(value.trim().to_owned());
            } else if let Some(value) = line.strip_prefix("data:") {
                data_lines.push(value.strip_prefix(' ').unwrap_or(value).to_owned());
            }
        }
        if event.is_some() || !data_lines.is_empty() {
            frames.push(SseFrame {
                event,
                id,
                data: (!data_lines.is_empty()).then(|| data_lines.join("\n")),
            });
        }
    }
    Ok(frames)
}

fn frame_id_from_bytes(buffer: &[u8]) -> Option<i64> {
    let complete_len = buffer
        .iter()
        .rposition(|&byte| byte == b'\n')
        .map_or(0, |index| index + 1);
    for line in buffer[..complete_len].split(|&byte| byte == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        let Ok(line) = std::str::from_utf8(line) else {
            continue;
        };
        if let Some(value) = line.strip_prefix("id:")
            && let Ok(id) = value.trim().parse::<i64>()
        {
            return Some(id);
        }
    }
    None
}

fn find_subslice_from(haystack: &[u8], needle: &[u8], from: usize) -> Option<usize> {
    let tail = haystack.get(from..)?;
    if needle.is_empty() || tail.len() < needle.len() {
        return None;
    }
    tail.windows(needle.len())
        .position(|window| window == needle)
        .map(|index| index + from)
}
