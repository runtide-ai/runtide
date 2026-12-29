// SPDX-License-Identifier: Apache-2.0

//! Content-addressed blob storage: local directory for development and S3-compatible for production.

use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use ma_tls::ensure_crypto_provider;
use object_store::aws::{AmazonS3, AmazonS3Builder};
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectPath;
use object_store::{ClientOptions, ObjectStoreExt, RetryConfig};
use secrecy::{ExposeSecret, SecretString};
use thiserror::Error;

/// Errors returned by blob stores.
#[derive(Debug, Error)]
pub enum BlobError {
    /// The object key is malformed.
    #[error("invalid blob key: {0}")]
    InvalidKey(String),
    /// The requested object does not exist.
    #[error("blob not found: {0}")]
    NotFound(String),
    /// Local filesystem failure, when the underlying `object_store` error
    /// carries a [`std::io::Error`] in its source chain.
    #[error("blob io error: {0}")]
    Io(#[from] std::io::Error),
    /// S3/transport or generic backend failure.
    #[error("blob http error: {0}")]
    Http(String),
}

/// Object storage abstraction.
#[async_trait]
pub trait BlobStore: Send + Sync + fmt::Debug {
    /// Stores `bytes` under `key`, overwriting any existing object.
    async fn put(&self, key: &str, bytes: Bytes) -> Result<(), BlobError>;
    /// Reads an object, sharing the stored bytes instead of copying them.
    async fn get(&self, key: &str) -> Result<Bytes, BlobError>;
    /// Deletes an object; missing objects succeed.
    async fn delete(&self, key: &str) -> Result<(), BlobError>;
    /// Returns whether the object exists.
    async fn exists(&self, key: &str) -> Result<bool, BlobError>;
}

fn validate_key(key: &str) -> Result<(), BlobError> {
    let valid = !key.is_empty()
        && !key.starts_with('/')
        && !key.contains("..")
        && !key.contains('\\')
        && !key.chars().any(char::is_control);
    if valid {
        Ok(())
    } else {
        Err(BlobError::InvalidKey(key.to_owned()))
    }
}

/// Turns a validated blob key into an `object_store` path (empty segments collapse).
fn object_path(key: &str) -> Result<ObjectPath, BlobError> {
    validate_key(key)?;
    Ok(ObjectPath::from(key))
}

/// Maps backend failures onto [`BlobError`] without surfacing request headers or credentials.
fn map_store_error(key: &str, error: object_store::Error) -> BlobError {
    match error {
        object_store::Error::NotFound { .. } => BlobError::NotFound(key.to_owned()),
        error => classify_backend_error(error),
    }
}

/// Classifies a non-not-found backend failure. Local filesystem failures (the
/// `object_store` local driver tags them with store `"LocalFileSystem"`) whose
/// source chain carries a [`std::io::Error`] surface as [`BlobError::Io`];
/// S3/transport and generic backend failures remain [`BlobError::Http`]. The
/// store tag guard keeps an S3 transport error whose chain happens to contain
/// an `io::Error` from being misclassified as local I/O.
fn classify_backend_error(error: object_store::Error) -> BlobError {
    let local = matches!(
        &error,
        object_store::Error::Generic { store, .. } if *store == "LocalFileSystem"
    );
    if local && let Some(kind) = source_io_error_kind(&error) {
        return BlobError::Io(std::io::Error::new(kind, error.to_string()));
    }
    BlobError::Http(error.to_string())
}

/// Finds the kind of the first [`std::io::Error`] in an error's source chain.
fn source_io_error_kind(error: &object_store::Error) -> Option<std::io::ErrorKind> {
    let mut source = std::error::Error::source(error);
    while let Some(current) = source {
        if let Some(io_error) = current.downcast_ref::<std::io::Error>() {
            return Some(io_error.kind());
        }
        source = current.source();
    }
    None
}

/// Local-directory blob store for development and tests.
#[derive(Debug, Clone)]
pub struct LocalBlobStore {
    root: PathBuf,
}

impl LocalBlobStore {
    /// Creates a store rooted at `root`.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// `LocalFileSystem` canonicalises its root up front, which requires the
    /// directory to exist; a not-yet-created root reports `None` and behaves
    /// like an empty store.
    fn filesystem(&self) -> Result<Option<LocalFileSystem>, BlobError> {
        match LocalFileSystem::new_with_prefix(&self.root) {
            Ok(filesystem) => Ok(Some(filesystem)),
            Err(error) if self.root.try_exists()? => Err(classify_backend_error(error)),
            Err(_) => Ok(None),
        }
    }
}

#[async_trait]
impl BlobStore for LocalBlobStore {
    async fn put(&self, key: &str, bytes: Bytes) -> Result<(), BlobError> {
        let path = object_path(key)?;
        tokio::fs::create_dir_all(&self.root).await?;
        let filesystem =
            LocalFileSystem::new_with_prefix(&self.root).map_err(classify_backend_error)?;
        filesystem
            .put(&path, bytes.into())
            .await
            .map_err(|error| map_store_error(key, error))?;
        Ok(())
    }

    async fn get(&self, key: &str) -> Result<Bytes, BlobError> {
        let path = object_path(key)?;
        match self.filesystem()? {
            None => Err(BlobError::NotFound(key.to_owned())),
            Some(filesystem) => {
                let result = filesystem
                    .get(&path)
                    .await
                    .map_err(|error| map_store_error(key, error))?;
                result
                    .bytes()
                    .await
                    .map_err(|error| map_store_error(key, error))
            }
        }
    }

    async fn delete(&self, key: &str) -> Result<(), BlobError> {
        let path = object_path(key)?;
        match self.filesystem()? {
            None => Ok(()),
            Some(filesystem) => match filesystem.delete(&path).await {
                Ok(()) => Ok(()),
                Err(object_store::Error::NotFound { .. }) => Ok(()),
                Err(error) => Err(map_store_error(key, error)),
            },
        }
    }

    async fn exists(&self, key: &str) -> Result<bool, BlobError> {
        let path = object_path(key)?;
        match self.filesystem()? {
            None => Ok(false),
            Some(filesystem) => match filesystem.head(&path).await {
                Ok(_) => Ok(true),
                Err(object_store::Error::NotFound { .. }) => Ok(false),
                Err(error) => Err(map_store_error(key, error)),
            },
        }
    }
}

/// S3-compatible store settings (path-style addressing).
#[derive(Clone)]
pub struct S3Config {
    /// Endpoint origin, e.g. `https://s3.example.internal`. A base path (reverse-proxy
    /// prefix) is preserved and the bucket is appended below it.
    pub endpoint: String,
    /// Bucket name.
    pub bucket: String,
    /// Signing region.
    pub region: String,
    /// Access key id.
    pub access_key_id: String,
    /// Secret access key.
    pub secret_access_key: SecretString,
}

impl fmt::Debug for S3Config {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3Config")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("access_key_id", &"<redacted>")
            .field("secret_access_key", &"<redacted>")
            .finish()
    }
}

/// S3-compatible blob store backed by the `object_store` AmazonS3 driver.
#[derive(Clone)]
pub struct S3BlobStore {
    config: S3Config,
    store: AmazonS3,
}

impl fmt::Debug for S3BlobStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3BlobStore")
            .field("config", &self.config)
            .field("store", &"<object_store::AmazonS3>")
            .finish()
    }
}

impl S3BlobStore {
    /// Builds an S3-compatible store.
    pub fn new(config: S3Config) -> Result<Self, BlobError> {
        ensure_crypto_provider();
        let endpoint = url::Url::parse(&config.endpoint)
            .map_err(|error| BlobError::Http(format!("invalid S3 endpoint URL: {error}")))?;
        if !matches!(endpoint.scheme(), "http" | "https") || endpoint.host().is_none() {
            return Err(BlobError::Http(
                "S3 endpoint must be an http or https URL".to_owned(),
            ));
        }
        let loopback = match endpoint.host() {
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            Some(url::Host::Domain(host)) => host.eq_ignore_ascii_case("localhost"),
            None => false,
        };
        let allow_http = endpoint.scheme() == "http" && loopback;
        if endpoint.scheme() == "http" && !loopback {
            return Err(BlobError::Http(
                "plaintext http S3 endpoint is only allowed for loopback development endpoints"
                    .to_owned(),
            ));
        }
        let mut builder = AmazonS3Builder::new()
            .with_endpoint(config.endpoint.as_str())
            .with_bucket_name(config.bucket.as_str())
            .with_region(config.region.as_str())
            .with_access_key_id(config.access_key_id.as_str())
            .with_secret_access_key(config.secret_access_key.expose_secret())
            .with_client_options(
                ClientOptions::new()
                    .with_connect_timeout(Duration::from_secs(5))
                    .with_timeout(Duration::from_secs(30)),
            );
        // `with_client_options` replaces the options wholesale, so the
        // allow-HTTP flag must be applied after it.
        if allow_http {
            builder = builder.with_allow_http(true);
        }
        let store = builder
            .with_virtual_hosted_style_request(false)
            .with_disable_bulk_delete(true)
            // Idempotent blob operations retry transient S3 failures within a bounded budget.
            .with_retry(RetryConfig {
                max_retries: 3,
                retry_timeout: Duration::from_secs(45),
                ..RetryConfig::default()
            })
            .build()
            .map_err(|error| BlobError::Http(error.to_string()))?;
        Ok(Self { config, store })
    }
}

#[async_trait]
impl BlobStore for S3BlobStore {
    async fn put(&self, key: &str, bytes: Bytes) -> Result<(), BlobError> {
        let path = object_path(key)?;
        self.store
            .put(&path, bytes.into())
            .await
            .map_err(|error| map_store_error(key, error))?;
        Ok(())
    }

    async fn get(&self, key: &str) -> Result<Bytes, BlobError> {
        let path = object_path(key)?;
        let result = self
            .store
            .get(&path)
            .await
            .map_err(|error| map_store_error(key, error))?;
        result
            .bytes()
            .await
            .map_err(|error| map_store_error(key, error))
    }

    async fn delete(&self, key: &str) -> Result<(), BlobError> {
        let path = object_path(key)?;
        match self.store.delete(&path).await {
            Ok(()) => Ok(()),
            // S3-compatible servers may report a missing object; deletes are idempotent.
            Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(error) => Err(map_store_error(key, error)),
        }
    }

    async fn exists(&self, key: &str) -> Result<bool, BlobError> {
        let path = object_path(key)?;
        match self.store.head(&path).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(error) => Err(map_store_error(key, error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn temp_root(name: &str) -> PathBuf {
        let suffix = uuid::Uuid::now_v7().simple().to_string();
        std::env::temp_dir().join(format!("runtide-blob-{name}-{suffix}"))
    }

    #[tokio::test]
    async fn local_store_round_trips_and_deletes() {
        let root = temp_root("roundtrip");
        let store = LocalBlobStore::new(&root);
        assert!(!store.exists("ws/a").await.expect("exists"));
        store
            .put("ws/a", Bytes::from_static(b"hello"))
            .await
            .expect("put");
        assert!(store.exists("ws/a").await.expect("exists"));
        assert_eq!(&store.get("ws/a").await.expect("get")[..], b"hello");
        store
            .put("ws/a", Bytes::from_static(b"world"))
            .await
            .expect("overwrite");
        assert_eq!(&store.get("ws/a").await.expect("get")[..], b"world");
        store.delete("ws/a").await.expect("delete");
        store.delete("ws/a").await.expect("delete missing");
        assert!(!store.exists("ws/a").await.expect("exists"));
        let _ = tokio::fs::remove_dir_all(root).await;
    }

    #[tokio::test]
    async fn local_store_rejects_traversal_keys() {
        let store = LocalBlobStore::new(temp_root("validate"));
        for key in ["", "/abs", "../escape", "a/../../b", "a\\b"] {
            assert!(store.get(key).await.is_err(), "{key}");
        }
    }

    #[tokio::test]
    async fn local_store_treats_missing_root_as_empty() {
        let root = temp_root("missing-root");
        let store = LocalBlobStore::new(&root);
        assert!(!store.exists("ws/a").await.expect("exists"));
        assert!(
            matches!(store.get("ws/a").await, Err(BlobError::NotFound(key)) if key == "ws/a"),
            "missing root must read as NotFound"
        );
        store.delete("ws/a").await.expect("delete in missing root");
        store
            .put("ws/a", Bytes::from_static(b"hi"))
            .await
            .expect("put materialises root");
        assert!(store.exists("ws/a").await.expect("exists after put"));
        assert_eq!(&store.get("ws/a").await.expect("get after put")[..], b"hi");
        let _ = tokio::fs::remove_dir_all(root).await;
    }

    #[tokio::test]
    async fn local_store_concurrent_puts_leave_whole_objects() {
        let root = temp_root("concurrent");
        let store = LocalBlobStore::new(&root);
        let payloads: Vec<Bytes> = (0..8u8)
            .map(|index| Bytes::from(vec![index; 512]))
            .collect();
        let mut tasks = Vec::new();
        for payload in payloads.clone() {
            let store = store.clone();
            tasks.push(tokio::spawn(async move {
                store.put("ws/race", payload).await.expect("put");
            }));
        }
        for task in tasks {
            task.await.expect("put task join");
        }
        let read = store.get("ws/race").await.expect("get");
        assert!(
            payloads.contains(&read),
            "reads must observe one complete concurrent write"
        );
        let _ = tokio::fs::remove_dir_all(root).await;
    }

    fn s3_config(endpoint: String) -> S3Config {
        S3Config {
            endpoint,
            bucket: "bucket".to_owned(),
            region: "us-east-1".to_owned(),
            access_key_id: "access".to_owned(),
            secret_access_key: "super-secret-access-key".into(),
        }
    }

    type Recorded = Arc<Mutex<Vec<(String, String, bool)>>>;
    const SECRET: &str = "super-secret-access-key";

    /// Minimal HTTP stand-in for an S3-compatible server. Answers path-style
    /// requests under any endpoint prefix, records `(method, path, sigv4-signed)`
    /// per request, and fails the task if a request ever carries the secret.
    async fn spawn_mock_s3(expected: usize) -> (String, Recorded, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock s3");
        let endpoint = format!("http://{}", listener.local_addr().expect("addr"));
        let requests: Recorded = Arc::new(Mutex::new(Vec::new()));
        let recorded = requests.clone();
        let server = tokio::spawn(async move {
            for _ in 0..expected {
                let (mut socket, _) = listener.accept().await.expect("accept");
                let mut buffer = Vec::new();
                let mut chunk = [0u8; 4096];
                let header_end = loop {
                    let read = socket.read(&mut chunk).await.expect("read");
                    if read == 0 {
                        return;
                    }
                    buffer.extend_from_slice(&chunk[..read]);
                    if let Some(position) =
                        buffer.windows(4).position(|window| window == b"\r\n\r\n")
                    {
                        break position + 4;
                    }
                };
                let header_text = String::from_utf8_lossy(&buffer[..header_end]).to_string();
                let mut lines = header_text.lines();
                let request_line = lines.next().unwrap_or_default().to_owned();
                let mut parts = request_line.split_whitespace();
                let method = parts.next().unwrap_or_default().to_owned();
                let path = parts.next().unwrap_or_default().to_owned();
                let content_length = lines
                    .filter_map(|line| line.split_once(':'))
                    .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    .filter_map(|(_, value)| value.trim().parse::<usize>().ok())
                    .next()
                    .unwrap_or(0);
                while buffer.len() < header_end + content_length {
                    let read = socket.read(&mut chunk).await.expect("read body");
                    if read == 0 {
                        break;
                    }
                    buffer.extend_from_slice(&chunk[..read]);
                }
                let lower = header_text.to_ascii_lowercase();
                assert!(
                    !header_text.contains(SECRET),
                    "secret access key leaked into request headers"
                );
                let signed = lower.contains("authorization: aws4-hmac-sha256")
                    && lower.contains("x-amz-date:")
                    && lower.contains("x-amz-content-sha256:");
                recorded
                    .lock()
                    .expect("requests")
                    .push((method.clone(), path.clone(), signed));
                let meta_headers =
                    "etag: \"mock\"\r\nlast-modified: Wed, 01 Jan 2025 00:00:00 GMT\r\n";
                let response = match (method.as_str(), path.as_str()) {
                    ("GET", path) if path.contains("/ws/obj") => format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: 5\r\n{meta_headers}connection: close\r\n\r\nhello"
                    ),
                    ("HEAD", path) if path.contains("/ws/obj") => format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: 5\r\n{meta_headers}connection: close\r\n\r\n"
                    ),
                    ("PUT", path) if path.contains("/ws/obj") => {
                        "HTTP/1.1 200 OK\r\netag: \"mock\"\r\nconnection: close\r\ncontent-length: 0\r\n\r\n".to_owned()
                    }
                    ("DELETE", _) => {
                        "HTTP/1.1 204 No Content\r\nconnection: close\r\n\r\n".to_owned()
                    }
                    ("GET" | "HEAD", _) => {
                        "HTTP/1.1 404 Not Found\r\nconnection: close\r\ncontent-length: 0\r\n\r\n"
                            .to_owned()
                    }
                    _ => "HTTP/1.1 500 Internal Server Error\r\nconnection: close\r\ncontent-length: 0\r\n\r\n"
                        .to_owned(),
                };
                socket.write_all(response.as_bytes()).await.expect("write");
            }
        });
        (endpoint, requests, server)
    }

    #[tokio::test]
    async fn s3_store_round_trips_and_maps_statuses_against_mock_server() {
        let (endpoint, requests, server) = spawn_mock_s3(7).await;
        let store = S3BlobStore::new(s3_config(endpoint)).expect("store");
        store
            .put("ws/obj", Bytes::from_static(b"hello"))
            .await
            .expect("put");
        assert!(store.exists("ws/obj").await.expect("exists"));
        assert_eq!(&store.get("ws/obj").await.expect("get")[..], b"hello");
        assert!(!store.exists("missing").await.expect("exists missing"));
        assert!(
            matches!(store.get("missing").await, Err(BlobError::NotFound(key)) if key == "missing"),
            "404 responses must map to BlobError::NotFound"
        );
        store.delete("ws/obj").await.expect("delete");
        store.delete("missing").await.expect("delete missing is ok");
        server.await.expect("server join");
        let requests = requests.lock().expect("requests");
        let methods: Vec<&str> = requests
            .iter()
            .map(|(method, _, _)| method.as_str())
            .collect();
        assert_eq!(
            methods,
            ["PUT", "HEAD", "GET", "HEAD", "GET", "DELETE", "DELETE"]
        );
        assert!(
            requests.iter().all(|(_, _, signed)| *signed),
            "every request must carry SigV4 signing headers"
        );
        assert!(
            requests
                .iter()
                .all(|(_, path, _)| path.starts_with("/bucket/")),
            "path-style addressing expected: {requests:?}"
        );
        assert_eq!(requests[0].1, "/bucket/ws/obj");
    }

    #[tokio::test]
    async fn s3_store_keeps_endpoint_base_path_and_escapes_keys() {
        let (endpoint, requests, server) = spawn_mock_s3(2).await;
        let store = S3BlobStore::new(s3_config(format!("{endpoint}/gateway/s3"))).expect("store");
        store
            .put("ws/obj", Bytes::from_static(b"x"))
            .await
            .expect("put under base path");
        assert!(
            matches!(store.get("ws/a b").await, Err(BlobError::NotFound(_))),
            "missing escaped key must read as NotFound"
        );
        server.await.expect("server join");
        let requests = requests.lock().expect("requests");
        assert_eq!(requests[0].1, "/gateway/s3/bucket/ws/obj");
        assert_eq!(requests[1].1, "/gateway/s3/bucket/ws/a%20b");
    }

    #[test]
    fn map_store_error_distinguishes_local_io_from_backend_http() {
        let local_io = object_store::Error::Generic {
            store: "LocalFileSystem",
            source: Box::new(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "denied",
            )),
        };
        match map_store_error("ws/a", local_io) {
            BlobError::Io(error) => {
                assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
            }
            other => panic!("expected BlobError::Io, got {other}"),
        }

        // Local generic errors without an io::Error source remain HTTP errors.
        let local_non_io = object_store::Error::Generic {
            store: "LocalFileSystem",
            source: Box::new(fmt::Error),
        };
        assert!(matches!(
            map_store_error("ws/a", local_non_io),
            BlobError::Http(_)
        ));

        // S3 transport errors stay HTTP even when an io::Error appears in the chain.
        let s3 = object_store::Error::Generic {
            store: "Amazon S3",
            source: Box::new(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "reset",
            )),
        };
        assert!(matches!(map_store_error("ws/a", s3), BlobError::Http(_)));

        // NotFound keeps its key-scoped mapping.
        let not_found = object_store::Error::NotFound {
            path: "ws/a".to_owned(),
            source: Box::new(std::io::Error::new(std::io::ErrorKind::NotFound, "missing")),
        };
        assert!(
            matches!(map_store_error("ws/a", not_found), BlobError::NotFound(key) if key == "ws/a")
        );
    }

    #[tokio::test]
    async fn local_store_surfaces_io_error_when_path_is_blocked() {
        let root = temp_root("io");
        tokio::fs::create_dir_all(&root).await.expect("root");
        tokio::fs::write(root.join("ws"), b"not a directory")
            .await
            .expect("blocking file");
        let store = LocalBlobStore::new(&root);
        let error = store
            .put("ws/a", Bytes::from_static(b"x"))
            .await
            .expect_err("blocked path must fail");
        assert!(matches!(error, BlobError::Io(_)), "{error}");
        let _ = tokio::fs::remove_dir_all(root).await;
    }

    #[test]
    fn debug_redacts_s3_credentials() {
        let config = S3Config {
            endpoint: "http://localhost:9000".to_owned(),
            bucket: "bucket".to_owned(),
            region: "us-east-1".to_owned(),
            access_key_id: "AKIAEXAMPLEKEY".to_owned(),
            secret_access_key: "super-secret-access-key".into(),
        };
        let debug = format!("{config:?}");
        assert!(!debug.contains("AKIAEXAMPLEKEY"), "{debug}");
        assert!(!debug.contains("super-secret-access-key"), "{debug}");
        assert!(debug.contains("<redacted>"), "{debug}");
        let store = S3BlobStore::new(config).expect("store");
        let debug = format!("{store:?}");
        assert!(!debug.contains("AKIAEXAMPLEKEY"), "{debug}");
        assert!(!debug.contains("super-secret-access-key"), "{debug}");
        assert!(debug.contains("<redacted>"), "{debug}");
    }
}
