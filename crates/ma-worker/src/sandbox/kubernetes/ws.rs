// SPDX-License-Identifier: Apache-2.0

//! Minimal RFC 6455 client framing for the Kubernetes `pods/exec` WebSocket subprotocol.
//!
//! Only what the exec subresource needs is implemented: masked client control/data frames,
//! unmasked binary server frames, and the `v4.channel.k8s.io` accept-key verification. No
//! extension negotiation or fragmentation support is included.

use std::io;

use base64::Engine;
use ring::rand::{SecureRandom, SystemRandom};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf, split};

use super::runtime::PodRuntimeError;

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Boxed bidirectional stream used by the exec WebSocket.
pub(in crate::sandbox) trait AsyncIo:
    AsyncRead + AsyncWrite + Unpin + Send
{
}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncIo for T {}

/// One received WebSocket frame.
pub(in crate::sandbox) enum WsFrame {
    /// Binary payload (Kubernetes channel byte prefix + data).
    Binary(Vec<u8>),
    /// Ping control frame; caller responds with a pong.
    Ping(Vec<u8>),
    /// Pong control frame.
    Pong,
    /// Close control frame.
    Close,
    /// Text or other frame that exec never uses.
    Other,
}

/// Read half of a WebSocket connection with buffered leftover bytes from the HTTP upgrade.
pub(in crate::sandbox) struct WsReader {
    read: ReadHalf<Box<dyn AsyncIo>>,
    buffer: Vec<u8>,
}

impl WsReader {
    async fn read_exact(&mut self, mut buf: &mut [u8]) -> io::Result<()> {
        while !buf.is_empty() {
            if !self.buffer.is_empty() {
                let take = self.buffer.len().min(buf.len());
                buf[..take].copy_from_slice(&self.buffer[..take]);
                self.buffer.drain(..take);
                buf = &mut buf[take..];
                continue;
            }
            let read = self.read.read(buf).await?;
            if read == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "websocket connection closed",
                ));
            }
            buf = &mut buf[read..];
        }
        Ok(())
    }

    async fn read_u8(&mut self) -> Result<u8, PodRuntimeError> {
        let mut byte = [0u8; 1];
        self.read_exact(&mut byte).await.map_err(|error| {
            PodRuntimeError::Message(format!("kubernetes exec read failed: {error}"))
        })?;
        Ok(byte[0])
    }

    /// Reads one WebSocket frame.
    pub(in crate::sandbox) async fn read_frame(&mut self) -> Result<WsFrame, PodRuntimeError> {
        let first = self.read_u8().await?;
        let second = self.read_u8().await?;
        let fin = first & 0x80 != 0;
        let opcode = first & 0x0f;
        let masked = second & 0x80 != 0;
        let mut length = u64::from(second & 0x7f);
        if length == 126 {
            let mut bytes = [0u8; 2];
            self.read_exact(&mut bytes).await.map_err(|error| {
                PodRuntimeError::Message(format!("kubernetes exec read failed: {error}"))
            })?;
            length = u64::from(u16::from_be_bytes(bytes));
        } else if length == 127 {
            let mut bytes = [0u8; 8];
            self.read_exact(&mut bytes).await.map_err(|error| {
                PodRuntimeError::Message(format!("kubernetes exec read failed: {error}"))
            })?;
            length = u64::from_be_bytes(bytes);
        }
        if length > MAX_FRAME_BYTES as u64 {
            return Err(PodRuntimeError::Message(
                "kubernetes exec frame exceeds the size limit".to_owned(),
            ));
        }
        if masked {
            return Err(PodRuntimeError::Message(
                "kubernetes exec server sent a masked frame".to_owned(),
            ));
        }
        let mut payload = vec![0u8; length as usize];
        self.read_exact(&mut payload).await.map_err(|error| {
            PodRuntimeError::Message(format!("kubernetes exec read failed: {error}"))
        })?;
        let control = matches!(opcode, 0x8..=0xa);
        if !fin && !control {
            return Err(PodRuntimeError::Message(
                "fragmented kubernetes exec frames are not supported".to_owned(),
            ));
        }
        match opcode {
            0x2 => Ok(WsFrame::Binary(payload)),
            0x9 => Ok(WsFrame::Ping(payload)),
            0xa => Ok(WsFrame::Pong),
            0x8 => Ok(WsFrame::Close),
            0x1 => Ok(WsFrame::Other),
            _ => Err(PodRuntimeError::Message(
                "unsupported websocket opcode from kubernetes exec".to_owned(),
            )),
        }
    }
}

/// Write half of a WebSocket connection.
pub(in crate::sandbox) struct WsWriter {
    write: WriteHalf<Box<dyn AsyncIo>>,
}

impl WsWriter {
    async fn write_masked(&mut self, opcode: u8, payload: &[u8]) -> Result<(), PodRuntimeError> {
        let mask = random_bytes::<4>()?;
        let length = payload.len();
        let mut frame = Vec::with_capacity(length + 14);
        frame.push(0x80 | (opcode & 0x0f));
        if length < 126 {
            frame.push(0x80 | length as u8);
        } else if length <= usize::from(u16::MAX) {
            frame.push(0x80 | 126);
            frame.extend_from_slice(&(length as u16).to_be_bytes());
        } else {
            frame.push(0x80 | 127);
            frame.extend_from_slice(&(length as u64).to_be_bytes());
        }
        frame.extend_from_slice(&mask);
        for (index, byte) in payload.iter().enumerate() {
            frame.push(byte ^ mask[index % 4]);
        }
        self.write.write_all(&frame).await.map_err(|error| {
            PodRuntimeError::Message(format!("kubernetes exec write failed: {error}"))
        })?;
        self.write.flush().await.map_err(|error| {
            PodRuntimeError::Message(format!("kubernetes exec write failed: {error}"))
        })
    }

    /// Sends one masked binary frame with a Kubernetes channel prefix byte.
    pub(in crate::sandbox) async fn write_channel(
        &mut self,
        channel: u8,
        data: &[u8],
    ) -> Result<(), PodRuntimeError> {
        let mut payload = Vec::with_capacity(data.len() + 1);
        payload.push(channel);
        payload.extend_from_slice(data);
        self.write_masked(0x2, &payload).await
    }

    /// Sends a masked pong control frame.
    pub(in crate::sandbox) async fn pong(&mut self, payload: &[u8]) -> Result<(), PodRuntimeError> {
        self.write_masked(0xa, payload).await
    }

    /// Sends a masked close control frame.
    pub(in crate::sandbox) async fn close(&mut self) -> Result<(), PodRuntimeError> {
        self.write_masked(0x8, &[]).await
    }
}

/// WebSocket connection with buffered leftover bytes from the HTTP upgrade.
pub(in crate::sandbox) struct WsConn {
    reader: WsReader,
    writer: WsWriter,
}

impl std::fmt::Debug for WsConn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WsConn").finish_non_exhaustive()
    }
}

impl WsConn {
    /// Wraps an upgraded stream plus any bytes read past the HTTP headers.
    pub(in crate::sandbox) fn new(io: Box<dyn AsyncIo>, leftover: Vec<u8>) -> Self {
        let (read, write) = split(io);
        Self {
            reader: WsReader {
                read,
                buffer: leftover,
            },
            writer: WsWriter { write },
        }
    }

    /// Splits this connection into independent read and write halves.
    pub(in crate::sandbox) fn split(self) -> (WsReader, WsWriter) {
        (self.reader, self.writer)
    }
}

fn random_bytes<const N: usize>() -> Result<[u8; N], PodRuntimeError> {
    let mut bytes = [0u8; N];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| PodRuntimeError::Message("websocket random generation failed".to_owned()))?;
    Ok(bytes)
}

/// Generates a random base64 `Sec-WebSocket-Key`.
pub(in crate::sandbox) fn new_client_key() -> Result<String, PodRuntimeError> {
    let bytes = random_bytes::<16>()?;
    Ok(base64::engine::general_purpose::STANDARD.encode(bytes))
}

/// Computes the expected `Sec-WebSocket-Accept` value for a client key.
pub(in crate::sandbox) fn accept_key(key: &str) -> String {
    let digest = ring::digest::digest(
        &ring::digest::SHA1_FOR_LEGACY_USE_ONLY,
        format!("{key}{WS_GUID}").as_bytes(),
    );
    base64::engine::general_purpose::STANDARD.encode(digest.as_ref())
}
