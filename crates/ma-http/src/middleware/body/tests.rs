// SPDX-License-Identifier: Apache-2.0

#![cfg(test)]

use std::time::Duration;

use axum::body::{Body, Bytes};
use ma_api::ErrorKind;
use tokio_stream::wrappers::ReceiverStream;

use super::read_body_error_with_limits;

#[tokio::test]
async fn wall_clock_deadline_rejects_dribbling_body() {
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(8);
    let stream = ReceiverStream::new(rx);
    let body = Body::from_stream(stream);
    let drip = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(20));
        for _ in 0..5 {
            ticker.tick().await;
            if tx.send(Ok(Bytes::from_static(b"x"))).await.is_err() {
                break;
            }
        }
    });
    let error = tokio::time::timeout(
        Duration::from_secs(2),
        read_body_error_with_limits(body, 1024, Duration::from_millis(50)),
    )
    .await
    .expect("deadline guard")
    .expect_err("deadline must expire");
    assert_eq!(error.status_code(), 408);
    drip.await.expect("drip task");
}

#[tokio::test]
async fn size_cap_still_rejects_oversized_body() {
    let body = Body::from(vec![b'x'; 32]);
    let error = read_body_error_with_limits(body, 16, Duration::from_secs(5))
        .await
        .expect_err("size cap must hold");
    assert_eq!(error.status_code(), 413);
    assert_eq!(error.kind(), ErrorKind::RequestTooLarge);
    assert_ne!(error.kind(), ErrorKind::InvalidRequest);
    let response = crate::error::error_response(&error);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("error body");
    let envelope: ma_api::ErrorEnvelope = serde_json::from_slice(&body).expect("error envelope");
    assert_eq!(envelope.error.kind, ErrorKind::RequestTooLarge);
}

#[tokio::test]
async fn body_within_deadline_succeeds() {
    let body = Body::from(vec![b'x'; 8]);
    let bytes = read_body_error_with_limits(body, 16, Duration::from_secs(5))
        .await
        .expect("body");
    assert_eq!(bytes.len(), 8);
}
