// SPDX-License-Identifier: Apache-2.0

//! Shared application state for HTTP handlers.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use ma_harness::registry::HarnessRegistry;
use ma_store::Store;
use ma_store::blob::BlobStore;
use ma_store::kms::Kms;
use tokio::sync::watch;

use crate::config::{ExtensionsConfig, WorkerLaunchConfig};
use crate::isolation::IsolationGuard;
use crate::mcp_oauth::OAuthRuntimeConfig;
use crate::rate_limit::PreAuthLimiter;
use crate::runtime_settings::RuntimeSettings;
use crate::session_fanout::SessionEventFanout;

/// Process shutdown signal shared with long-lived HTTP streams.
#[derive(Clone)]
pub struct ShutdownSignal {
    receiver: Option<watch::Receiver<bool>>,
}

impl ShutdownSignal {
    /// Creates a signal that never fires (used by standalone routers and tests).
    #[must_use]
    pub fn disabled() -> Self {
        Self { receiver: None }
    }

    /// Creates a signal backed by a shutdown watch channel.
    #[must_use]
    pub fn new(receiver: watch::Receiver<bool>) -> Self {
        Self {
            receiver: Some(receiver),
        }
    }

    /// Returns whether this signal is wired to a shutdown channel.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.receiver.is_some()
    }

    /// Returns whether shutdown has already been signaled.
    #[must_use]
    pub fn is_triggered(&self) -> bool {
        self.receiver
            .as_ref()
            .is_some_and(|receiver| *receiver.borrow())
    }

    /// Resolves once shutdown is signaled or the sender is dropped.
    pub async fn wait(&mut self) {
        let Some(receiver) = self.receiver.as_mut() else {
            std::future::pending::<()>().await;
            return;
        };
        if *receiver.borrow() {
            return;
        }
        while receiver.changed().await.is_ok() {
            if *receiver.borrow() {
                return;
            }
        }
    }
}

impl fmt::Debug for ShutdownSignal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ShutdownSignal")
            .field("enabled", &self.receiver.is_some())
            .field("triggered", &self.is_triggered())
            .finish()
    }
}

/// Shared state handed to every route handler and middleware.
#[derive(Clone)]
pub struct AppState {
    /// Persistence handle.
    pub store: Store,
    /// Blob storage backend.
    pub blob: Arc<dyn BlobStore>,
    /// Key-encryption service.
    pub kms: Arc<dyn Kms>,
    /// Maximum request body size in bytes.
    pub max_body_bytes: usize,
    /// Wall-clock deadline for reading a request body.
    pub request_body_timeout: Duration,
    /// Effective public base URL used to build user-profile enrollment links.
    pub enrollment_base_url: String,
    /// Shared per-session canonical SSE fan-out.
    pub session_fanout: Arc<SessionEventFanout>,
    /// Configured provider Models API client.
    pub models: Arc<ma_provider::ModelsClient>,
    /// Bounded pre-authentication request limiter.
    pub auth_limiter: Arc<PreAuthLimiter>,
    /// Configured OIDC issuer, when OIDC authentication is enabled.
    pub oidc_issuer: Option<String>,
    /// Deployment profile and egress settings for OAuth validation probes.
    pub oauth_runtime: OAuthRuntimeConfig,
    /// Registered executable harness drivers available to this server.
    pub harnesses: Arc<HarnessRegistry>,
    /// Deployment defaults for workspace-overridable runtime settings.
    pub runtime_settings_defaults: RuntimeSettings,
    /// Process-level isolation profile marker guard.
    pub isolation_guard: Arc<IsolationGuard>,
    /// Environment worker auto-launch settings.
    pub worker_launch: WorkerLaunchConfig,
    /// Opt-in Runtide extension feature switches.
    pub extensions: ExtensionsConfig,
}

impl AppState {
    /// Builds a development/test `AppState` with local blob/KMS defaults and the default
    /// `native@1` harness registry so tests can override only the fields they exercise.
    #[must_use]
    pub fn for_tests(store: Store) -> Self {
        let session_fanout = Arc::new(SessionEventFanout::new(store.clone()));
        Self {
            store,
            blob: Arc::new(ma_store::blob::LocalBlobStore::new(
                std::env::temp_dir()
                    .join("runtide-test-blobs")
                    .join(uuid::Uuid::now_v7().simple().to_string()),
            )),
            kms: Arc::new(ma_store::kms::LocalKms::new("test-master-key")),
            max_body_bytes: 1024 * 1024,
            request_body_timeout: Duration::from_secs(
                crate::config::DEFAULT_HTTP_REQUEST_BODY_TIMEOUT_SECONDS,
            ),
            enrollment_base_url: "http://127.0.0.1:8080".to_owned(),
            session_fanout,
            models: crate::default_models_client(),
            auth_limiter: Arc::new(PreAuthLimiter::default()),
            oidc_issuer: None,
            oauth_runtime: OAuthRuntimeConfig::default(),
            harnesses: Arc::new(HarnessRegistry::new()),
            runtime_settings_defaults: RuntimeSettings::default(),
            isolation_guard: Arc::new(IsolationGuard::default()),
            worker_launch: WorkerLaunchConfig::default(),
            extensions: ExtensionsConfig::default(),
        }
    }
}

impl fmt::Debug for AppState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AppState")
            .field("store", &self.store)
            .field("blob", &self.blob)
            .field("kms", &self.kms)
            .field("max_body_bytes", &self.max_body_bytes)
            .field("request_body_timeout", &self.request_body_timeout)
            .field("enrollment_base_url", &self.enrollment_base_url)
            .field("session_fanout", &self.session_fanout)
            .field("models", &self.models)
            .field("auth_limiter", &self.auth_limiter)
            .field("oidc_issuer", &self.oidc_issuer)
            .field("oauth_runtime", &self.oauth_runtime)
            .field("harnesses", &self.harnesses)
            .field("runtime_settings_defaults", &self.runtime_settings_defaults)
            .field("isolation_guard", &self.isolation_guard)
            .field("worker_launch", &self.worker_launch)
            .field("extensions", &self.extensions)
            .finish()
    }
}

#[cfg(test)]
mod tests;
