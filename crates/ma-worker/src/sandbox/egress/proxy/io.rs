// SPDX-License-Identifier: Apache-2.0

//! Bounded HTTP stream helpers and a replayable prefix stream for proxy connections.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};

/// Errors while reading a bounded HTTP header block.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum HeadError {
    /// The peer closed before sending a complete header block.
    Closed,
    /// The header block exceeded the configured byte limit.
    TooLarge,
    /// A line was not CRLF terminated or the stream was malformed.
    Malformed,
    /// Underlying I/O failed.
    Io,
}

/// Errors while reading a bounded request body.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum BodyError {
    /// The body exceeded the configured size limit.
    TooLarge,
    /// The chunked or length framing was malformed.
    Malformed,
    /// Underlying I/O failed or ended early.
    Io,
}

/// Wraps a stream with unread bytes captured before handing it to a TLS handshake.
pub(super) struct PrefixedStream<S> {
    prefix: Vec<u8>,
    offset: usize,
    inner: S,
}

impl<S> PrefixedStream<S> {
    pub(super) fn new(prefix: Vec<u8>, inner: S) -> Self {
        Self {
            prefix,
            offset: 0,
            inner,
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for PrefixedStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.offset < self.prefix.len() {
            let remaining = &self.prefix[self.offset..];
            let take = remaining.len().min(buf.remaining());
            buf.put_slice(&remaining[..take]);
            self.offset += take;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for PrefixedStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Reads one CRLF-terminated line bounded by `remaining` bytes.
async fn read_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    remaining: &mut usize,
) -> Result<Option<Vec<u8>>, HeadError> {
    let mut line = Vec::new();
    loop {
        let available = reader.fill_buf().await.map_err(|_| HeadError::Io)?;
        if available.is_empty() {
            return if line.is_empty() {
                Ok(None)
            } else {
                Err(HeadError::Malformed)
            };
        }
        match available.iter().position(|byte| *byte == b'\n') {
            Some(index) => {
                let take = index + 1;
                if take > *remaining {
                    return Err(HeadError::TooLarge);
                }
                line.extend_from_slice(&available[..take]);
                reader.consume(take);
                *remaining -= take;
                return Ok(Some(line));
            }
            None => {
                let take = available.len();
                if take > *remaining {
                    return Err(HeadError::TooLarge);
                }
                line.extend_from_slice(available);
                reader.consume(take);
                *remaining -= take;
            }
        }
    }
}

/// Reads the request/header lines until a blank CRLF line, enforcing `limit` bytes.
pub(super) async fn read_head_lines<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    limit: usize,
) -> Result<Option<Vec<Vec<u8>>>, HeadError> {
    let mut remaining = limit;
    let mut lines = Vec::new();
    loop {
        let Some(mut line) = read_line(reader, &mut remaining).await? else {
            return if lines.is_empty() {
                Ok(None)
            } else {
                Err(HeadError::Closed)
            };
        };
        if line.len() < 2 || line[line.len() - 2] != b'\r' {
            return Err(HeadError::Malformed);
        }
        line.truncate(line.len() - 2);
        if line.is_empty() {
            if lines.is_empty() {
                return Err(HeadError::Malformed);
            }
            return Ok(Some(lines));
        }
        if line.len() > limit {
            return Err(HeadError::TooLarge);
        }
        lines.push(line);
    }
}

/// Reads a bounded header block from an owned stream and returns any already-buffered bytes in a
/// replayable prefix stream.
pub(super) async fn read_head_prefixed<S: AsyncRead + Unpin>(
    stream: S,
    limit: usize,
) -> Result<(Option<Vec<Vec<u8>>>, PrefixedStream<S>), HeadError> {
    let mut reader = tokio::io::BufReader::with_capacity(8192, stream);
    let result = read_head_lines(&mut reader, limit).await;
    let leftover = reader.buffer().to_vec();
    let inner = reader.into_inner();
    match result {
        Ok(Some(lines)) => Ok((Some(lines), PrefixedStream::new(leftover, inner))),
        Ok(None) if leftover.is_empty() => Ok((None, PrefixedStream::new(Vec::new(), inner))),
        Ok(None) => Err(HeadError::Closed),
        Err(error) => Err(error),
    }
}

/// Reads an exact byte count with a hard upper bound.
pub(super) async fn read_exact_bounded<R: AsyncRead + Unpin>(
    reader: &mut R,
    len: usize,
    max: usize,
) -> Result<Vec<u8>, BodyError> {
    if len > max {
        return Err(BodyError::TooLarge);
    }
    let mut body = vec![0u8; len];
    reader
        .read_exact(&mut body)
        .await
        .map_err(|_| BodyError::Io)?;
    Ok(body)
}

/// Reads a chunked request body bounded by `max` bytes.
pub(super) async fn read_chunked_bounded<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max: usize,
    max_line_bytes: usize,
) -> Result<Vec<u8>, BodyError> {
    let mut body = Vec::new();
    loop {
        let line = read_crlf_line(reader, max_line_bytes).await?;
        let size_text = line.split(|byte| *byte == b';').next().unwrap_or_default();
        let size_text = std::str::from_utf8(size_text).map_err(|_| BodyError::Malformed)?;
        let trimmed = size_text.trim();
        if trimmed.is_empty() || trimmed.len() > 16 {
            return Err(BodyError::Malformed);
        }
        let size = usize::from_str_radix(trimmed, 16).map_err(|_| BodyError::Malformed)?;
        if size == 0 {
            let trailer = read_crlf_line(reader, max_line_bytes).await?;
            if !trailer.is_empty() {
                return Err(BodyError::Malformed);
            }
            return Ok(body);
        }
        if body.len().saturating_add(size) > max {
            return Err(BodyError::TooLarge);
        }
        let mut chunk = vec![0u8; size];
        reader
            .read_exact(&mut chunk)
            .await
            .map_err(|_| BodyError::Io)?;
        let mut crlf = [0u8; 2];
        reader
            .read_exact(&mut crlf)
            .await
            .map_err(|_| BodyError::Io)?;
        if crlf != *b"\r\n" {
            return Err(BodyError::Malformed);
        }
        body.extend_from_slice(&chunk);
    }
}

async fn read_crlf_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    limit: usize,
) -> Result<Vec<u8>, BodyError> {
    let mut line = Vec::new();
    loop {
        let available = reader.fill_buf().await.map_err(|_| BodyError::Io)?;
        if available.is_empty() {
            return Err(BodyError::Io);
        }
        let (newline, consume) = match available.iter().position(|byte| *byte == b'\n') {
            Some(index) => (Some(index), index + 1),
            None => (None, available.len()),
        };
        if line.len().saturating_add(consume) > limit.saturating_add(2) {
            return Err(BodyError::Malformed);
        }
        let ends_with_cr = newline.is_some_and(|index| index > 0 && available[index - 1] == b'\r');
        line.extend_from_slice(&available[..consume]);
        reader.consume(consume);
        if newline.is_some() {
            if !ends_with_cr {
                return Err(BodyError::Malformed);
            }
            let content_len = line.len() - 2;
            line.truncate(content_len);
            return Ok(line);
        }
    }
}

/// Reads a request body according to its bounded content-length or chunked framing.
pub(super) async fn read_body<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    content_length: Option<u64>,
    chunked: bool,
    max: usize,
    max_line_bytes: usize,
) -> Result<Vec<u8>, BodyError> {
    if chunked {
        return read_chunked_bounded(reader, max, max_line_bytes).await;
    }
    match content_length {
        None | Some(0) => Ok(Vec::new()),
        Some(length) => {
            let length = usize::try_from(length).map_err(|_| BodyError::TooLarge)?;
            read_exact_bounded(reader, length, max).await
        }
    }
}

pub(super) fn status_reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        301 => "Moved Permanently",
        302 => "Found",
        303 => "See Other",
        304 => "Not Modified",
        307 => "Temporary Redirect",
        308 => "Permanent Redirect",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        413 => "Payload Too Large",
        422 => "Unprocessable Entity",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "Status",
    }
}
