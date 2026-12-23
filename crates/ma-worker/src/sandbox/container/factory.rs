// SPDX-License-Identifier: Apache-2.0

//! Container sandbox factory and worker-level session container lifecycle hooks.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use super::super::contract::{Sandbox, SandboxError, SandboxFactory};
use super::super::session::{SessionClaim, SessionContainerLabels, SessionLifecyclePolicy};
use super::session::SessionContainerManager;
use super::{ContainerSandbox, ContainerSandboxOptions, runtime};

/// Factory for container sandboxes sharing one worker-level session container manager.
#[derive(Debug, Clone)]
pub struct ContainerSandboxFactory {
    options: ContainerSandboxOptions,
    manager: Arc<SessionContainerManager>,
}

impl ContainerSandboxFactory {
    /// Creates a factory that applies `options` to every sandbox it creates.
    #[must_use]
    pub fn new(options: ContainerSandboxOptions) -> Self {
        Self::from_parts(options, SessionLifecyclePolicy::default())
    }

    /// Creates a factory with a validated lifecycle policy.
    pub fn with_lifecycle(
        options: ContainerSandboxOptions,
        lifecycle: SessionLifecyclePolicy,
    ) -> Result<Self, String> {
        lifecycle.validate()?;
        Ok(Self::from_parts(options, lifecycle))
    }

    fn from_parts(options: ContainerSandboxOptions, lifecycle: SessionLifecyclePolicy) -> Self {
        let manager = Arc::new(SessionContainerManager::new(
            runtime::build_runtime(options.clone()),
            lifecycle,
            options.egress.is_proxied(),
        ));
        Self { options, manager }
    }

    /// Returns the options applied to created sandboxes.
    #[must_use]
    pub fn options(&self) -> &ContainerSandboxOptions {
        &self.options
    }

    /// Returns the lifecycle policy shared by this factory's session containers.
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
        let sandbox = ContainerSandbox::create_inner(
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
impl SandboxFactory for ContainerSandboxFactory {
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
                SandboxError::Rejected(format!("invalid session container claim labels: {error}"))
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
