// SPDX-License-Identifier: Apache-2.0

//! S3 endpoint scheme policy and bounded retry behavior checks.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use ma_store::blob::{BlobError, BlobStore, S3BlobStore, S3Config};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn config(endpoint: &str) -> S3Config {
    S3Config {
        endpoint: endpoint.to_owned(),
        bucket: "bucket".to_owned(),
        region: "us-east-1".to_owned(),
        access_key_id: "access".to_owned(),
        secret_access_key: "secret".into(),
    }
}

#[test]
fn s3_plaintext_http_is_allowed_only_for_loopback_development() {
    let error = S3BlobStore::new(config("http://s3.internal:9000"))
        .expect_err("non-loopback plaintext http must be refused");
    assert!(
        matches!(&error, BlobError::Http(message) if message.contains("loopback")),
        "{error:?}"
    );

    S3BlobStore::new(config("http://127.0.0.1:9000")).expect("loopback development endpoint");
    S3BlobStore::new(config("https://s3.internal")).expect("https endpoint");
}

#[test]
fn s3_endpoint_rejects_non_http_schemes() {
    for endpoint in ["ftp://s3.internal", "not a url"] {
        let error = S3BlobStore::new(config(endpoint)).expect_err("invalid endpoint");
        assert!(matches!(error, BlobError::Http(_)), "{endpoint}: {error:?}");
    }
}

const STATUS_500: &str =
    "HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
const STATUS_204: &str = "HTTP/1.1 204 No Content\r\nconnection: close\r\n\r\n";

async fn spawn_status_server(
    responses: Vec<&'static str>,
) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock S3");
    let endpoint = format!("http://{}", listener.local_addr().expect("addr"));
    let calls = Arc::new(AtomicUsize::new(0));
    let recorded = calls.clone();
    let server = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut buffer = [0u8; 2048];
            let _ = socket.read(&mut buffer).await;
            let index = recorded.fetch_add(1, Ordering::SeqCst);
            let response = responses
                .get(index)
                .copied()
                .unwrap_or_else(|| responses.last().copied().unwrap_or(STATUS_500));
            let _ = socket.write_all(response.as_bytes()).await;
        }
    });
    (endpoint, calls, server)
}

#[tokio::test]
async fn s3_blob_operations_retry_transient_failures_within_the_bounded_budget() {
    // Transient 5xx errors recover on the third retry.
    let (endpoint, calls, server) =
        spawn_status_server(vec![STATUS_500, STATUS_500, STATUS_500, STATUS_204]).await;
    let store = S3BlobStore::new(config(&endpoint)).expect("loopback s3 store");
    store.delete("ws/obj").await.expect("retry succeeds");
    server.abort();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        4,
        "initial attempt plus three retries"
    );

    // Permanent 5xx failures exhaust exactly three retries and stay fail-closed.
    let (endpoint, calls, server) = spawn_status_server(vec![STATUS_500]).await;
    let store = S3BlobStore::new(config(&endpoint)).expect("loopback s3 store");
    let error = store
        .delete("ws/obj")
        .await
        .expect_err("permanent failure must surface");
    server.abort();
    assert!(matches!(error, BlobError::Http(_)), "{error:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 4, "bounded to three retries");
}
