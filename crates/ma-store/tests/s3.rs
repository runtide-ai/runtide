// SPDX-License-Identifier: Apache-2.0

//! S3-compatible blob-store checks against real MinIO/S3. Opt-in: ignored by
//! default so `cargo test --workspace` works without object storage.
//!
//! Run with `docker compose up -d minio minio-init` and:
//! `MA_S3_ENDPOINT=http://127.0.0.1:9000 MA_S3_BUCKET=runtide MA_S3_REGION=us-east-1 \
//!  MA_S3_ACCESS_KEY_ID=minioadmin MA_S3_SECRET_ACCESS_KEY=minioadmin \
//!  cargo test -p ma-store --test s3 -- --ignored --nocapture`

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use bytes::Bytes;
use ma_store::blob::{BlobError, BlobStore, S3BlobStore, S3Config};

fn required_env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| {
        panic!(
            "{name} must be set for the MinIO/S3 integration test; see crates/ma-store/tests/s3.rs"
        )
    })
}

fn store() -> S3BlobStore {
    let config = S3Config {
        endpoint: required_env("MA_S3_ENDPOINT"),
        bucket: required_env("MA_S3_BUCKET"),
        region: required_env("MA_S3_REGION"),
        access_key_id: required_env("MA_S3_ACCESS_KEY_ID"),
        secret_access_key: required_env("MA_S3_SECRET_ACCESS_KEY").into(),
    };
    S3BlobStore::new(config).expect("build s3 store")
}

#[tokio::test]
#[ignore = "requires MinIO/S3 (set MA_S3_* and run with --ignored)"]
async fn s3_round_trips_binary_and_special_keys_and_reports_404() {
    let store = store();
    let prefix = format!("integration-{}", uuid::Uuid::now_v7().simple());
    let plain = format!("{prefix}/plain.bin");
    let nested = format!("{prefix}/nested path/über/object #1+&=?.bin");
    let missing = format!("{prefix}/does-not-exist.bin");

    // Missing objects report NotFound / false before any writes.
    assert!(
        !store.exists(&missing).await.expect("exists missing"),
        "missing object should not exist"
    );
    match store.get(&missing).await {
        Err(BlobError::NotFound(key)) => assert_eq!(key, missing),
        other => panic!("expected NotFound for missing object, got {other:?}"),
    }

    // Binary content including every byte value and NULs.
    let binary: Vec<u8> = (0..=255u8).cycle().take(1024).collect();
    store
        .put(&plain, Bytes::from(binary.clone()))
        .await
        .expect("put binary");
    assert!(store.exists(&plain).await.expect("exists"));
    assert_eq!(store.get(&plain).await.expect("get binary"), binary);

    // Overwrite replaces content.
    store
        .put(&plain, Bytes::from_static(b"overwritten"))
        .await
        .expect("overwrite");
    assert_eq!(
        store.get(&plain).await.expect("get overwritten"),
        Bytes::from_static(b"overwritten")
    );

    // Nested path and special characters must survive SigV4 signing.
    let special: &[u8] = b"special-key payload";
    store
        .put(&nested, Bytes::from_static(special))
        .await
        .expect("put special key");
    assert!(store.exists(&nested).await.expect("exists special"));
    assert_eq!(store.get(&nested).await.expect("get special"), special);

    // Delete removes objects; deleting a missing object succeeds.
    store.delete(&plain).await.expect("delete plain");
    assert!(!store.exists(&plain).await.expect("exists after delete"));
    match store.get(&plain).await {
        Err(BlobError::NotFound(_)) => {}
        other => panic!("expected NotFound after delete, got {other:?}"),
    }
    store.delete(&nested).await.expect("delete nested");
    store.delete(&nested).await.expect("delete missing is ok");
    store
        .delete(&missing)
        .await
        .expect("delete never existed is ok");

    // Best-effort cleanup if a failure above left anything behind.
    let _ = store.delete(&plain).await;
    let _ = store.delete(&nested).await;
}
