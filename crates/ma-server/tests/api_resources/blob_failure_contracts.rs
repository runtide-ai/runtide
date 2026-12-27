// SPDX-License-Identifier: Apache-2.0

//! Blob backend failure classes for file and skill uploads: a storage error must
//! surface as a typed 5xx, must not leave a database record behind, and must not
//! leak the storage layout. A stored object that no longer matches its recorded
//! size or digest must never be served.

use async_trait::async_trait;
use bytes::Bytes;
use ma_store::Store;
use ma_store::blob::{BlobError, BlobStore, LocalBlobStore};
use std::sync::atomic::{AtomicBool, Ordering};

use super::*;

/// Local blob backend with switchable put and read-corruption faults.
#[derive(Debug)]
pub(crate) struct FaultBlob {
    inner: LocalBlobStore,
    pub(crate) fail_put: AtomicBool,
    pub(crate) corrupt_read: AtomicBool,
}

impl FaultBlob {
    pub(crate) fn new(root: std::path::PathBuf) -> Self {
        Self {
            inner: LocalBlobStore::new(root),
            fail_put: AtomicBool::new(false),
            corrupt_read: AtomicBool::new(false),
        }
    }

    pub(crate) fn set_fail_put(&self, value: bool) {
        self.fail_put.store(value, Ordering::SeqCst);
    }

    pub(crate) fn set_corrupt_read(&self, value: bool) {
        self.corrupt_read.store(value, Ordering::SeqCst);
    }
}

#[async_trait]
impl BlobStore for FaultBlob {
    async fn put(&self, key: &str, bytes: Bytes) -> Result<(), BlobError> {
        if self.fail_put.load(Ordering::SeqCst) {
            return Err(BlobError::Http(
                "injected object storage failure".to_owned(),
            ));
        }
        self.inner.put(key, bytes).await
    }

    async fn get(&self, key: &str) -> Result<Bytes, BlobError> {
        let bytes = self.inner.get(key).await?;
        if self.corrupt_read.load(Ordering::SeqCst) {
            let mut corrupted = bytes.to_vec();
            if let Some(first) = corrupted.first_mut() {
                *first = first.wrapping_add(1);
            }
            return Ok(Bytes::from(corrupted));
        }
        Ok(bytes)
    }

    async fn delete(&self, key: &str) -> Result<(), BlobError> {
        self.inner.delete(key).await
    }

    async fn exists(&self, key: &str) -> Result<bool, BlobError> {
        self.inner.exists(key).await
    }
}

/// A router whose object storage is the injectable [`FaultBlob`].
pub(crate) struct FaultStorage {
    pub(crate) router: Router,
    pub(crate) store: Store,
    pub(crate) workspace_id: String,
    pub(crate) key: String,
    pub(crate) blob: std::sync::Arc<FaultBlob>,
}

pub(crate) async fn setup_fault_storage(label: &str) -> FaultStorage {
    let context = common::TestContext::connect(SetupOptions::new(true, 1024 * 1024)).await;
    let blob_dir = std::env::temp_dir().join(format!(
        "runtide-fault-blob-{label}-{}",
        context.workspace_id
    ));
    let blob = std::sync::Arc::new(FaultBlob::new(blob_dir));
    let mut state = context.state();
    state.blob = blob.clone();
    let router = ma_server::build_router(state);
    FaultStorage {
        router,
        store: context.store,
        workspace_id: context.workspace_id.clone(),
        key: context.admin_key.clone(),
        blob,
    }
}

async fn count(store: &Store, table: &str, workspace_id: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT count(*)::bigint FROM {table} WHERE workspace_id = $1"
    ))
    .bind(workspace_id)
    .fetch_one(store.pool())
    .await
    .unwrap_or_else(|error| panic!("count {table}: {error}"))
}

async fn upload_file(storage: &FaultStorage, name: &str, body: &[u8]) -> (StatusCode, Value) {
    let response = storage
        .router
        .clone()
        .oneshot(multipart_request(
            "/v1/files",
            &storage.key,
            "faultblobboundary",
            &[("file", Some(name), "text/plain", body)],
        ))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    (status, serde_json::from_slice(&bytes).expect("json"))
}

async fn upload_skill(storage: &FaultStorage, directory: &str) -> (StatusCode, Value) {
    let response = storage
        .router
        .clone()
        .oneshot(multipart_request(
            "/v1/skills",
            &storage.key,
            "faultblobskill",
            &[(
                "files",
                Some(&format!("{directory}/SKILL.md")),
                "text/markdown",
                b"# Fault\n",
            )],
        ))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    (status, serde_json::from_slice(&bytes).expect("json"))
}

#[tokio::test]
async fn file_upload_storage_failure_leaves_no_record_and_no_layout_detail() {
    let storage = setup_fault_storage("upload-failure").await;
    storage.blob.set_fail_put(true);

    let (status, body) = upload_file(&storage, "unwritten.txt", b"payload").await;
    common::assert_error(
        status,
        StatusCode::INTERNAL_SERVER_ERROR,
        &body,
        "api_error",
        "storage unavailable",
    );
    assert_eq!(
        count(&storage.store, "files", &storage.workspace_id).await,
        0
    );

    // Recovery: the same upload succeeds once the backend is healthy again.
    storage.blob.set_fail_put(false);
    let (status, created) = upload_file(&storage, "written.txt", b"payload").await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["filename"], "written.txt", "{created}");
    assert_eq!(created["size_bytes"], 7, "{created}");
    assert_eq!(
        count(&storage.store, "files", &storage.workspace_id).await,
        1
    );
}

#[tokio::test]
async fn file_download_rejects_a_blob_that_fails_integrity_verification() {
    let storage = setup_fault_storage("integrity").await;
    let (status, created) = upload_file(&storage, "digest.txt", b"digest me").await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let file_id = created["id"].as_str().expect("file id").to_owned();
    let recorded_sha = sqlx::query_scalar::<_, String>("SELECT sha256 FROM files WHERE id = $1")
        .bind(&file_id)
        .fetch_one(storage.store.pool())
        .await
        .expect("recorded digest");
    assert_eq!(recorded_sha.len(), 64, "recorded digest shape changed");

    let (status, content) = download(&storage, &file_id).await;
    assert_eq!(status, StatusCode::OK, "{content}");

    storage.blob.set_corrupt_read(true);
    let (status, body) = download(&storage, &file_id).await;
    common::assert_error(
        status,
        StatusCode::INTERNAL_SERVER_ERROR,
        &body,
        "api_error",
        "stored blob integrity check failed",
    );
    common::assert_no_secret_leak(&body, &[&recorded_sha, &file_id]);

    // The record stays addressable; only the corrupted read path is refused.
    let (status, fetched) = key_send(
        &storage.router,
        "GET",
        &format!("/v1/files/{file_id}"),
        &storage.key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched["id"], file_id, "{fetched}");
    assert_eq!(fetched["size_bytes"], 9, "{fetched}");
}

async fn download(storage: &FaultStorage, file_id: &str) -> (StatusCode, Value) {
    let response = storage
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/v1/files/{file_id}/content"))
                .header("x-api-key", &storage.key)
                .header("anthropic-beta", MANAGED_AGENTS_BETA)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).to_string()})),
    )
}

#[tokio::test]
async fn file_download_missing_object_reports_not_found_without_leaking_the_key() {
    let storage = setup_fault_storage("missing-object").await;
    let (status, created) = upload_file(&storage, "orphan.txt", b"orphan me").await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let file_id = created["id"].as_str().expect("file id").to_owned();

    // Simulate an object lost to the backend while the record survives.
    let blob_key = sqlx::query_scalar::<_, String>("SELECT blob_key FROM files WHERE id = $1")
        .bind(&file_id)
        .fetch_one(storage.store.pool())
        .await
        .expect("blob key");
    storage.blob.delete(&blob_key).await.expect("delete object");

    let (status, body) = download(&storage, &file_id).await;
    common::assert_error(
        status,
        StatusCode::NOT_FOUND,
        &body,
        "not_found_error",
        "blob not found",
    );
    common::assert_no_secret_leak(&body, &[&blob_key, &storage.workspace_id]);
}

#[tokio::test]
async fn skill_bundle_storage_failure_leaves_no_skill_or_version() {
    let storage = setup_fault_storage("skill-failure").await;
    storage.blob.set_fail_put(true);

    let (status, body) = upload_skill(&storage, "fault-skill").await;
    common::assert_error(
        status,
        StatusCode::INTERNAL_SERVER_ERROR,
        &body,
        "api_error",
        "storage unavailable",
    );
    assert_eq!(
        count(&storage.store, "skills", &storage.workspace_id).await,
        0
    );
    assert_eq!(
        count(&storage.store, "skill_versions", &storage.workspace_id).await,
        0
    );

    storage.blob.set_fail_put(false);
    let (status, created) = upload_skill(&storage, "healthy-skill").await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(
        count(&storage.store, "skills", &storage.workspace_id).await,
        1
    );
    let skill_id = created["id"].as_str().expect("skill id").to_owned();

    // Deleting a skill drops every version row so no stale bundle can resolve.
    let (status, other) = upload_skill(&storage, "other-skill").await;
    assert_eq!(status, StatusCode::OK, "{other}");
    let other_id = other["id"].as_str().expect("skill id").to_owned();
    assert_ne!(other_id, skill_id, "each upload creates its own skill");
    let (status, deleted) = key_send(
        &storage.router,
        "DELETE",
        &format!("/v1/skills/{skill_id}"),
        &storage.key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(
        count(&storage.store, "skills", &storage.workspace_id).await,
        1
    );
    assert_eq!(
        count(&storage.store, "skill_versions", &storage.workspace_id).await,
        1
    );
    let (status, survivor) = key_send(
        &storage.router,
        "GET",
        &format!("/v1/skills/{other_id}"),
        &storage.key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{survivor}");
    for uri in [
        format!("/v1/skills/{skill_id}"),
        format!("/v1/skills/{skill_id}/versions"),
        format!("/v1/skills/{skill_id}/versions/1/content"),
    ] {
        let (status, body) = key_send(&storage.router, "GET", &uri, &storage.key, None).await;
        common::assert_error(
            status,
            StatusCode::NOT_FOUND,
            &body,
            "not_found_error",
            "resource not found",
        );
    }
}
