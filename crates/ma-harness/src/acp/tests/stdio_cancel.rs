// SPDX-License-Identifier: Apache-2.0

use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll as TaskPoll};

use tokio::io::{AsyncRead, BufReader, ReadBuf};

use crate::acp::protocol::{JsonRpcFrame, MAX_STEP_FRAME_BYTES, encode_line};
use crate::acp::transport::io::{MAX_STDIO_FRAME_BYTES, decode_line, read_bounded_line_into};

struct GatedReader {
    chunks: Vec<Vec<u8>>,
    chunk_index: usize,
    chunk_offset: usize,
    gate: Arc<AtomicBool>,
}

impl AsyncRead for GatedReader {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> TaskPoll<std::io::Result<()>> {
        let this = self.get_mut();
        if this.chunk_index >= this.chunks.len() {
            return TaskPoll::Ready(Ok(()));
        }
        if this.chunk_index > 0 && !this.gate.load(Ordering::SeqCst) {
            return TaskPoll::Pending;
        }
        let chunk = &this.chunks[this.chunk_index];
        let remaining = &chunk[this.chunk_offset..];
        let take = remaining.len().min(buf.remaining());
        buf.put_slice(&remaining[..take]);
        this.chunk_offset += take;
        if this.chunk_offset == chunk.len() {
            this.chunk_index += 1;
            this.chunk_offset = 0;
        }
        TaskPoll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn partial_line_survives_cancelled_read_and_decodes_after_repoll() {
    let frame = JsonRpcFrame::Notification {
        method: "session/update".to_owned(),
        params: Some(serde_json::json!({
            "padding": "x".repeat(12 * 1024),
        })),
    };
    let encoded = encode_line(&frame, MAX_STEP_FRAME_BYTES).expect("encode padded frame");
    let split = 8 * 1024;
    assert!(
        encoded.len() > split,
        "frame must exceed one BufReader chunk"
    );
    assert!(!encoded[..split].contains(&b'\n'));

    let gate = Arc::new(AtomicBool::new(false));
    let mut reader = BufReader::new(GatedReader {
        chunks: vec![encoded[..split].to_vec(), encoded[split..].to_vec()],
        chunk_index: 0,
        chunk_offset: 0,
        gate: Arc::clone(&gate),
    });
    let mut partial = Vec::new();

    let mut first = Box::pin(read_bounded_line_into(
        &mut reader,
        &mut partial,
        MAX_STDIO_FRAME_BYTES,
    ));
    poll_fn(|cx| {
        assert!(
            first.as_mut().poll(cx).is_pending(),
            "reader blocks after the first chunk"
        );
        std::task::Poll::Ready(())
    })
    .await;
    drop(first);
    assert_eq!(partial, encoded[..split]);

    gate.store(true, Ordering::SeqCst);
    let completed = read_bounded_line_into(&mut reader, &mut partial, MAX_STDIO_FRAME_BYTES)
        .await
        .expect("resumed read completes");
    assert_eq!(completed, Some(()));
    assert_eq!(partial, encoded);
    assert_eq!(
        decode_line(&partial).expect("decode reassembled frame"),
        frame
    );
}
