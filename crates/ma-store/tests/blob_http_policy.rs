// SPDX-License-Identifier: Apache-2.0

//! S3 endpoint scheme policy checks (no network access).

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use ma_store::blob::{BlobError, S3BlobStore, S3Config};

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
