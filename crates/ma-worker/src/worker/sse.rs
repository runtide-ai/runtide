// SPDX-License-Identifier: Apache-2.0

//! SSE frame decoding and buffer bounds.

pub(crate) const MAX_SSE_BUFFER_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug)]
pub(crate) struct SseFrame {
    pub(crate) event: Option<String>,
    pub(crate) id: Option<String>,
    pub(crate) data: Option<String>,
}

pub(crate) struct SseDecoder {
    pub(crate) buffer: Vec<u8>,
}

impl SseDecoder {
    pub(crate) fn new() -> Self {
        Self { buffer: Vec::new() }
    }

    pub(crate) fn feed(&mut self, mut chunk: &[u8]) -> Result<Vec<SseFrame>, String> {
        let mut frames = Vec::new();
        while !chunk.is_empty() {
            let space = MAX_SSE_BUFFER_BYTES.saturating_sub(self.buffer.len());
            if space == 0 {
                self.buffer.clear();
                return Err("SSE frame exceeds buffer limit".to_owned());
            }
            let take = space.min(chunk.len());
            self.buffer.extend_from_slice(&chunk[..take]);
            chunk = &chunk[take..];
            frames.extend(drain_sse_frames(&mut self.buffer)?);
            if self.buffer.len() == MAX_SSE_BUFFER_BYTES {
                self.buffer.clear();
                return Err("SSE frame exceeds buffer limit".to_owned());
            }
        }
        Ok(frames)
    }
}

pub(crate) fn find_sse_delimiter(buffer: &[u8]) -> Option<(usize, usize)> {
    let lf = find_subslice(buffer, b"\n\n").map(|index| (index, 2usize));
    let crlf = find_subslice(buffer, b"\r\n\r\n").map(|index| (index, 4usize));
    match (lf, crlf) {
        (None, None) => None,
        (Some(left), None) => Some(left),
        (None, Some(right)) => Some(right),
        (Some(left), Some(right)) => Some(if left.0 <= right.0 { left } else { right }),
    }
}

pub(crate) fn drain_sse_frames(buffer: &mut Vec<u8>) -> Result<Vec<SseFrame>, String> {
    let mut frames = Vec::new();
    while let Some((index, delimiter_len)) = find_sse_delimiter(buffer) {
        let raw = buffer[..index].to_vec();
        buffer.drain(..index + delimiter_len);
        let raw = std::str::from_utf8(&raw)
            .map_err(|error| format!("SSE frame is not valid UTF-8: {error}"))?;
        let mut event = None;
        let mut id = None;
        let mut data_lines: Vec<String> = Vec::new();
        for line in raw.split('\n') {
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

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}
