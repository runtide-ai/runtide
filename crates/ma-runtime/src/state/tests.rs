// SPDX-License-Identifier: Apache-2.0

use super::*;
use ma_store::Store;
use ma_store::blob::{S3BlobStore, S3Config};
use ma_store::kms::LocalKms;

#[tokio::test]
async fn debug_redacts_secret_bearing_dependencies() {
    let store = Store::connect_lazy("postgres://user:db-password-secret@localhost/runtide")
        .expect("lazy store");
    let blob = S3BlobStore::new(S3Config {
        endpoint: "http://localhost:9000".to_owned(),
        bucket: "bucket".to_owned(),
        region: "us-east-1".to_owned(),
        access_key_id: "AKIAEXAMPLEKEY".to_owned(),
        secret_access_key: "s3-secret-access-key".into(),
    })
    .expect("s3 store");
    let fanout = Arc::new(SessionEventFanout::new(store.clone()));
    let state = AppState {
        store,
        blob: Arc::new(blob),
        kms: Arc::new(LocalKms::new("kms-master-secret")),
        max_body_bytes: 1024,
        request_body_timeout: Duration::from_secs(60),
        enrollment_base_url: "http://127.0.0.1:8080".to_owned(),
        session_fanout: fanout,
        models: crate::default_models_client(),
        auth_limiter: Arc::new(PreAuthLimiter::default()),
        oidc_issuer: None,
        oauth_runtime: OAuthRuntimeConfig::default(),
        harnesses: Arc::new(HarnessRegistry::new()),
        runtime_settings_defaults: RuntimeSettings::default(),
        isolation_guard: Arc::new(IsolationGuard::default()),
        worker_launch: WorkerLaunchConfig::default(),
        extensions: ExtensionsConfig::default(),
    };
    let debug = format!("{state:?}");
    for secret in [
        "db-password-secret",
        "AKIAEXAMPLEKEY",
        "s3-secret-access-key",
        "kms-master-secret",
    ] {
        assert!(!debug.contains(secret), "{secret} leaked in {debug}");
    }
    assert!(debug.contains("<redacted>"), "{debug}");
}
