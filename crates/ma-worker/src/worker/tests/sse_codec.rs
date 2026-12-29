// SPDX-License-Identifier: Apache-2.0

//! SSE frame decoding: delimiter handling, keepalives, and buffer bounds.

use super::super::sse::{MAX_SSE_BUFFER_BYTES, SseDecoder, drain_sse_frames};

#[test]
fn sse_parser_handles_frames_keepalive_and_reconnect_ids() {
    let mut buffer = b": keepalive\n\nevent: agent.tool_use\nid: 12\ndata: {\"type\":\"agent.tool_use\",\"id\":\"sevt_1\"}\n\n".to_vec();
    let frames = drain_sse_frames(&mut buffer).expect("frames");
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].event.as_deref(), Some("agent.tool_use"));
    assert_eq!(frames[0].id.as_deref(), Some("12"));
    assert!(buffer.is_empty());
}

#[test]
fn sse_parser_handles_crlf_and_multibyte_data() {
    let mut buffer = b"event: user.tool_result\r\nid: 7\r\ndata: {\"text\":\"\xe4\xbd\xa0\xe5\xa5\xbd\"}\r\n\r\n".to_vec();
    let frames = drain_sse_frames(&mut buffer).expect("frames");
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].event.as_deref(), Some("user.tool_result"));
    assert_eq!(frames[0].data.as_deref(), Some("{\"text\":\"你好\"}"));
}

fn oversized_frame(id: &str) -> Vec<u8> {
    let mut frame = format!("event: user.tool_result\nid: {id}\ndata: ").into_bytes();
    frame.resize(MAX_SSE_BUFFER_BYTES + 128, b'x');
    frame.extend_from_slice(b"\n\n");
    frame
}

#[test]
fn sse_decoder_rejects_oversized_frames_instead_of_skipping() {
    let frame = oversized_frame("41");
    let mut decoder = SseDecoder::new();
    let error = decoder
        .feed(&frame)
        .expect_err("oversized frame is a protocol error");
    assert!(error.to_string().contains("buffer limit"), "{error}");
    assert_eq!(error.frame_id, Some(41));
    assert!(decoder.buffer.is_empty());
}

#[test]
fn sse_decoder_rejects_oversized_split_frame_and_keeps_buffer_bounded() {
    let frame = oversized_frame("9");
    let split_at = MAX_SSE_BUFFER_BYTES;
    let mut decoder = SseDecoder::new();
    let error = decoder
        .feed(&frame[..split_at])
        .expect_err("incomplete frame at buffer limit is rejected");
    assert!(error.to_string().contains("buffer limit"), "{error}");
    assert_eq!(error.frame_id, Some(9));
    assert!(decoder.buffer.len() < MAX_SSE_BUFFER_BYTES + 1);
}

#[test]
fn sse_decoder_parses_multiple_frames_and_rejects_truncated_large_data() {
    let mut decoder = SseDecoder::new();
    let frames = decoder
        .feed(
            b"event: agent.tool_use\nid: 1\ndata: {\"type\":\"agent.tool_use\"}\n\nevent: user.tool_result\nid: 2\ndata: {\"type\":\"user.tool_result\"}\n\n",
        )
        .expect("healthy frames");
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].id.as_deref(), Some("1"));
    assert_eq!(frames[1].id.as_deref(), Some("2"));
    let mut truncated = vec![b'a'; MAX_SSE_BUFFER_BYTES];
    let error = decoder
        .feed(&truncated)
        .expect_err("frame without delimiter over limit is rejected");
    assert!(error.to_string().contains("buffer limit"), "{error}");
    assert_eq!(error.frame_id, None);
    truncated.clear();
}

#[test]
fn sse_decoder_preserves_frames_drained_before_an_oversized_frame() {
    let mut combined = b"event: session.status_running\nid: 1\ndata: {}\n\n".to_vec();
    combined.extend_from_slice(&oversized_frame("2"));
    let mut decoder = SseDecoder::new();
    let error = decoder
        .feed(&combined)
        .expect_err("oversized frame is a protocol error");
    assert_eq!(error.frame_id, Some(2));
    assert_eq!(error.frames.len(), 1);
    assert_eq!(error.frames[0].id.as_deref(), Some("1"));
}
