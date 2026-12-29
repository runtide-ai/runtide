// SPDX-License-Identifier: Apache-2.0

//! Runtime selector: Docker API when the daemon answers, CLI fallback otherwise.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::Arc;

use tokio::sync::OnceCell;

use super::ContainerSandboxOptions;
use super::api::DockerApiBackend;
use super::backend::{
    ContainerInspect, ContainerRuntime, ContainerSpec, ExecProcess, ExecSpec, RuntimeError,
};
use super::cli::CliBackend;
use crate::sandbox::runtime::{
    ContainerRuntimeAvailability, DOCKER_PROBE_TIMEOUT, connect_local_docker,
};
use crate::sandbox::session::{ObservedContainer, ObservedNetwork};

/// Default runtime: `docker` prefers the Docker API and falls back to the CLI; other runtimes
/// always use their CLI.
#[derive(Debug)]
pub(super) struct DefaultContainerRuntime {
    options: ContainerSandboxOptions,
    api: OnceCell<Option<DockerApiBackend>>,
    cli: CliBackend,
}

impl DefaultContainerRuntime {
    pub(super) fn new(options: ContainerSandboxOptions) -> Self {
        let cli = CliBackend::new(options.clone());
        Self {
            options,
            api: OnceCell::new(),
            cli,
        }
    }

    async fn api_backend(&self) -> Option<DockerApiBackend> {
        if self.options.runtime != super::DEFAULT_CONTAINER_RUNTIME {
            return None;
        }
        self.api
            .get_or_init(|| async {
                match connect_local_docker(DOCKER_PROBE_TIMEOUT).await {
                    Ok(docker) => Some(DockerApiBackend::new(docker)),
                    Err(reason) => {
                        tracing::debug!(
                            ?reason,
                            "docker daemon unavailable; using container runtime CLI fallback"
                        );
                        None
                    }
                }
            })
            .await
            .clone()
    }
}

#[async_trait::async_trait]
impl ContainerRuntime for DefaultContainerRuntime {
    async fn probe(&self) -> ContainerRuntimeAvailability {
        if self.options.runtime == super::DEFAULT_CONTAINER_RUNTIME {
            if self.api_backend().await.is_some() {
                return ContainerRuntimeAvailability::Available;
            }
            return self.cli.probe().await;
        }
        self.cli.probe().await
    }

    async fn ensure_image(&self, image: &str) -> Result<(), RuntimeError> {
        if let Some(api) = self.api_backend().await {
            return api.ensure_image(image).await;
        }
        self.cli.ensure_image(image).await
    }

    async fn create_and_start(&self, spec: &ContainerSpec) -> Result<(), RuntimeError> {
        if let Some(api) = self.api_backend().await {
            return api.create_and_start(spec).await;
        }
        self.cli.create_and_start(spec).await
    }

    async fn inspect(&self, name: &str) -> Result<Option<ContainerInspect>, RuntimeError> {
        if let Some(api) = self.api_backend().await {
            return api.inspect(name).await;
        }
        self.cli.inspect(name).await
    }

    async fn list_managed(&self) -> Result<Vec<ObservedContainer>, RuntimeError> {
        if let Some(api) = self.api_backend().await {
            return api.list_managed().await;
        }
        self.cli.list_managed().await
    }

    async fn start_exec(&self, spec: &ExecSpec) -> Result<ExecProcess, RuntimeError> {
        if let Some(api) = self.api_backend().await {
            return api.start_exec(spec).await;
        }
        self.cli.start_exec(spec).await
    }

    async fn remove_force(&self, name: &str) -> Result<(), RuntimeError> {
        if let Some(api) = self.api_backend().await {
            return api.remove_force(name).await;
        }
        self.cli.remove_force(name).await
    }

    async fn ensure_internal_network(
        &self,
        name: &str,
        labels: &BTreeMap<String, String>,
    ) -> Result<IpAddr, RuntimeError> {
        if let Some(api) = self.api_backend().await {
            return api.ensure_internal_network(name, labels).await;
        }
        self.cli.ensure_internal_network(name, labels).await
    }

    async fn remove_network(&self, name: &str) -> Result<(), RuntimeError> {
        if let Some(api) = self.api_backend().await {
            return api.remove_network(name).await;
        }
        self.cli.remove_network(name).await
    }

    async fn list_managed_networks(&self) -> Result<Vec<ObservedNetwork>, RuntimeError> {
        if let Some(api) = self.api_backend().await {
            return api.list_managed_networks().await;
        }
        self.cli.list_managed_networks().await
    }
}

/// Builds the default container runtime for `options`.
pub(super) fn build_runtime(options: ContainerSandboxOptions) -> Arc<dyn ContainerRuntime> {
    Arc::new(DefaultContainerRuntime::new(options))
}
