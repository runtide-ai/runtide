// SPDX-License-Identifier: Apache-2.0

//! Kubernetes Pod sandbox factory and worker-level session Pod lifecycle hooks.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use super::super::contract::{Sandbox, SandboxError, SandboxFactory};
use super::super::session::{SessionClaim, SessionContainerLabels, SessionLifecyclePolicy};
use super::api::KubernetesApiRuntime;
use super::runtime::PodRuntime;
use super::session::PodSessionManager;
use super::{KubernetesPodSandbox, KubernetesPodSandboxOptions};

/// Factory for Kubernetes Pod sandboxes sharing one worker-level session Pod manager.
#[derive(Debug, Clone)]
pub struct KubernetesPodSandboxFactory {
    options: KubernetesPodSandboxOptions,
    manager: Arc<PodSessionManager>,
}

impl KubernetesPodSandboxFactory {
    /// Creates a factory with the default lifecycle policy.
    pub fn new(options: KubernetesPodSandboxOptions) -> Result<Self, String> {
        Self::with_lifecycle(options, SessionLifecyclePolicy::default())
    }

    /// Creates a factory with a validated lifecycle policy.
    pub fn with_lifecycle(
        options: KubernetesPodSandboxOptions,
        lifecycle: SessionLifecyclePolicy,
    ) -> Result<Self, String> {
        options.validate()?;
        lifecycle.validate()?;
        let runtime: Arc<dyn PodRuntime> = match options.runtime.clone() {
            Some(runtime) => runtime,
            None => Arc::new(KubernetesApiRuntime::new(&options)),
        };
        let manager = Arc::new(PodSessionManager::new(runtime, lifecycle));
        Ok(Self { options, manager })
    }

    /// Returns the options applied to created sandboxes.
    #[must_use]
    pub fn options(&self) -> &KubernetesPodSandboxOptions {
        &self.options
    }

    /// Returns the lifecycle policy shared by this factory's sandbox Pods.
    #[must_use]
    pub fn lifecycle(&self) -> &SessionLifecyclePolicy {
        self.manager.lifecycle()
    }

    async fn create_with_labels(
        &self,
        root: PathBuf,
        labels: SessionContainerLabels,
        session_id: &str,
    ) -> Result<Arc<dyn Sandbox>, SandboxError> {
        let sandbox = KubernetesPodSandbox::create_with_manager(
            root,
            self.options.clone(),
            labels,
            session_id,
            Arc::clone(&self.manager),
        )
        .await?;
        Ok(Arc::new(sandbox))
    }
}

fn reap_interval(idle_timeout: Duration) -> Duration {
    let half = idle_timeout / 2;
    half.clamp(Duration::from_millis(10), Duration::from_secs(60))
}

#[async_trait]
impl SandboxFactory for KubernetesPodSandboxFactory {
    async fn create(&self, root: PathBuf) -> Result<Arc<dyn Sandbox>, SandboxError> {
        let labels = SessionContainerLabels::new(
            "standalone",
            format!("work-{}", uuid::Uuid::now_v7().simple()),
            1,
        )
        .map_err(|error| SandboxError::Rejected(error.to_string()))?;
        self.create_with_labels(root, labels, "standalone").await
    }

    async fn create_for_claim(
        &self,
        root: PathBuf,
        claim: &SessionClaim,
    ) -> Result<Arc<dyn Sandbox>, SandboxError> {
        let labels =
            SessionContainerLabels::new(&claim.worker_id, &claim.work_id, claim.claim_generation)
                .map_err(|error| {
                SandboxError::Rejected(format!("invalid sandbox pod claim labels: {error}"))
            })?;
        self.create_with_labels(root, labels, &claim.session_id)
            .await
    }

    async fn reconcile_startup(&self, worker_id: &str) -> Result<(), SandboxError> {
        self.manager.reconcile_startup(worker_id).await
    }

    async fn reap_idle(&self) -> Result<Vec<super::super::contract::ReapedSandbox>, SandboxError> {
        self.manager.reap_idle(tokio::time::Instant::now()).await
    }

    async fn shutdown(&self) -> Result<(), SandboxError> {
        self.manager.shutdown().await
    }

    fn idle_reap_interval(&self) -> Option<Duration> {
        Some(reap_interval(self.manager.lifecycle().idle_timeout))
    }
}
