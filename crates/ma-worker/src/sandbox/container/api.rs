// SPDX-License-Identifier: Apache-2.0

//! Docker HTTP API backend for persistent session containers (`bollard`).

use std::collections::{BTreeMap, HashMap};
use std::net::IpAddr;
use std::time::Duration;

use bollard::Docker;
use bollard::container::LogOutput;
use bollard::errors::Error as DockerError;
use bollard::exec::{CreateExecOptions, StartExecOptions, StartExecResults};
use bollard::models::NetworkCreateRequest;
use bollard::query_parameters::{
    CreateContainerOptionsBuilder, CreateImageOptionsBuilder, ListContainersOptionsBuilder,
    ListNetworksOptionsBuilder, RemoveContainerOptionsBuilder,
};
use futures_util::StreamExt;

const IMAGE_PULL_IDLE_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const REMOVE_CONFIRM_TIMEOUT: Duration = Duration::from_secs(10);
const REMOVE_POLL_INTERVAL: Duration = Duration::from_millis(25);

use super::backend::{
    ContainerInspect, ContainerRuntime, ContainerSpec, ExecChunk, ExecProcess, ExecSpec,
    ExitFuture, OutputStream, RuntimeError,
};
use super::spec::{render_create_config, split_image_reference};
use crate::sandbox::runtime::ContainerRuntimeAvailability;
use crate::sandbox::session::{ObservedContainer, ObservedNetwork};

/// Docker API backend bound to one daemon client.
#[derive(Debug, Clone)]
pub(super) struct DockerApiBackend {
    docker: Docker,
}

impl DockerApiBackend {
    /// Creates a backend using `docker`.
    pub(super) fn new(docker: Docker) -> Self {
        Self { docker }
    }

    async fn pull_image(&self, image: &str) -> Result<(), RuntimeError> {
        let (repository, tag) = split_image_reference(image);
        let mut builder = CreateImageOptionsBuilder::new().from_image(repository);
        if let Some(tag) = tag {
            builder = builder.tag(tag);
        }
        let stream = self.docker.create_image(Some(builder.build()), None, None);
        consume_image_pull(image, stream, IMAGE_PULL_IDLE_TIMEOUT).await
    }

    async fn ensure_image(&self, image: &str) -> Result<(), RuntimeError> {
        match self
            .docker
            .inspect_image(
                image,
                None::<bollard::query_parameters::InspectImageOptions>,
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(DockerError::DockerResponseServerError {
                status_code: 404, ..
            }) => self.pull_image(image).await,
            Err(error) => Err(RuntimeError::Message(format!(
                "container image {image} inspect failed: {error}"
            ))),
        }
    }

    async fn create_and_start(&self, spec: &ContainerSpec) -> Result<(), RuntimeError> {
        let config = render_create_config(spec);
        let options = CreateContainerOptionsBuilder::new()
            .name(&spec.name)
            .build();
        let mut created = self
            .docker
            .create_container(Some(options.clone()), config.clone())
            .await;
        if matches!(
            created,
            Err(DockerError::DockerResponseServerError {
                status_code: 404,
                ..
            })
        ) {
            self.pull_image(&spec.image).await?;
            created = self.docker.create_container(Some(options), config).await;
        }
        if let Err(error) = created {
            return Err(RuntimeError::Message(format!(
                "container create failed: {error}"
            )));
        }
        if let Err(error) = self.docker.start_container(&spec.name, None).await {
            return Err(RuntimeError::Message(format!(
                "container start failed: {error}"
            )));
        }
        Ok(())
    }

    async fn inspect(&self, name: &str) -> Result<Option<ContainerInspect>, RuntimeError> {
        match self.docker.inspect_container(name, None).await {
            Ok(inspected) => {
                let running = inspected
                    .state
                    .and_then(|state| state.running)
                    .unwrap_or(false);
                let labels = inspected
                    .config
                    .and_then(|config| config.labels)
                    .unwrap_or_default()
                    .into_iter()
                    .collect();
                Ok(Some(ContainerInspect {
                    running,
                    id: inspected.id.unwrap_or_default(),
                    labels,
                }))
            }
            Err(DockerError::DockerResponseServerError {
                status_code: 404, ..
            }) => Ok(None),
            Err(error) => Err(RuntimeError::Message(format!(
                "container inspect failed: {error}"
            ))),
        }
    }

    async fn list_managed(&self) -> Result<Vec<ObservedContainer>, RuntimeError> {
        let mut filters: HashMap<String, Vec<String>> = HashMap::new();
        filters.insert("label".to_owned(), vec!["runtide.managed=true".to_owned()]);
        let options = ListContainersOptionsBuilder::new()
            .all(true)
            .filters(&filters)
            .build();
        let containers = self
            .docker
            .list_containers(Some(options))
            .await
            .map_err(|error| RuntimeError::Message(format!("container list failed: {error}")))?;
        let mut observed: Vec<ObservedContainer> = containers
            .into_iter()
            .filter_map(|container| {
                let name = container
                    .names
                    .as_deref()
                    .and_then(|names| names.first())
                    .map(|name| name.trim_start_matches('/').to_owned())
                    .or(container.id)?;
                let labels: BTreeMap<String, String> =
                    container.labels.unwrap_or_default().into_iter().collect();
                Some(ObservedContainer { name, labels })
            })
            .collect();
        observed.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(observed)
    }

    #[allow(clippy::cognitive_complexity)]
    async fn start_exec(&self, spec: &ExecSpec) -> Result<ExecProcess, RuntimeError> {
        let exec_config = CreateExecOptions {
            attach_stdin: Some(spec.attach_stdin),
            attach_stdout: Some(true),
            attach_stderr: Some(true),
            tty: Some(false),
            cmd: Some(spec.command.clone()),
            env: spec.env.clone(),
            user: spec.user.clone(),
            working_dir: spec.working_dir.clone(),
            ..CreateExecOptions::<String>::default()
        };
        let created = self
            .docker
            .create_exec(&spec.container, exec_config)
            .await
            .map_err(|error| {
                RuntimeError::Message(format!("container exec create failed: {error}"))
            })?;
        let started = self
            .docker
            .start_exec(
                &created.id,
                Some(StartExecOptions {
                    detach: false,
                    tty: false,
                    output_capacity: None,
                }),
            )
            .await
            .map_err(|error| {
                RuntimeError::Message(format!("container exec start failed: {error}"))
            })?;
        let StartExecResults::Attached { output, input } = started else {
            return Err(RuntimeError::Message(
                "container exec did not attach an output stream".to_owned(),
            ));
        };
        let stdin = if spec.attach_stdin { Some(input) } else { None };
        let stream = output.filter_map(|item| async move {
            match item {
                Ok(LogOutput::StdOut { message }) => Some(Ok(ExecChunk::Stdout(message.to_vec()))),
                Ok(LogOutput::StdErr { message }) => Some(Ok(ExecChunk::Stderr(message.to_vec()))),
                Ok(_) => None,
                Err(error) => Some(Err(RuntimeError::Message(format!(
                    "container exec stream failed: {error}"
                )))),
            }
        });
        let output: OutputStream = Box::pin(stream);
        let docker = self.docker.clone();
        let exec_id = created.id;
        let exit: ExitFuture = Box::pin(async move {
            loop {
                match docker.inspect_exec(&exec_id).await {
                    Ok(inspected) => {
                        if !inspected.running.unwrap_or(false) {
                            return Ok(inspected.exit_code.unwrap_or(-1));
                        }
                    }
                    Err(DockerError::DockerResponseServerError {
                        status_code: 404, ..
                    }) => {
                        return Err(RuntimeError::Message(
                            "container exec disappeared before reporting an exit code".to_owned(),
                        ));
                    }
                    Err(error) => {
                        return Err(RuntimeError::Message(format!(
                            "container exec inspect failed: {error}"
                        )));
                    }
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        });
        Ok(ExecProcess {
            output,
            exit,
            stdin,
        })
    }

    async fn inspect_network_gateway(&self, name: &str) -> Result<Option<IpAddr>, RuntimeError> {
        match self.docker.inspect_network(name, None).await {
            Ok(info) => {
                let gateway = info
                    .ipam
                    .and_then(|ipam| ipam.config)
                    .and_then(|configs| configs.into_iter().find_map(|config| config.gateway))
                    .and_then(|raw| raw.parse::<IpAddr>().ok())
                    .ok_or_else(|| {
                        RuntimeError::Message(
                            "internal network did not report a gateway address".to_owned(),
                        )
                    })?;
                Ok(Some(gateway))
            }
            Err(DockerError::DockerResponseServerError {
                status_code: 404, ..
            }) => Ok(None),
            Err(error) => Err(RuntimeError::Message(format!(
                "network inspect failed: {error}"
            ))),
        }
    }

    async fn ensure_internal_network_impl(
        &self,
        name: &str,
        labels: &BTreeMap<String, String>,
    ) -> Result<IpAddr, RuntimeError> {
        super::spec::validate_container_name(name)
            .map_err(|error| RuntimeError::Message(format!("invalid network name: {error}")))?;
        if name.starts_with('-') {
            return Err(RuntimeError::Message(
                "network name must not start with '-'".to_owned(),
            ));
        }
        if let Some(gateway) = self.inspect_network_gateway(name).await? {
            return Ok(gateway);
        }
        let config = NetworkCreateRequest {
            name: name.to_owned(),
            driver: Some("bridge".to_owned()),
            internal: Some(true),
            labels: Some(
                labels
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            ),
            ..NetworkCreateRequest::default()
        };
        self.docker
            .create_network(config)
            .await
            .map_err(|error| RuntimeError::Message(format!("network create failed: {error}")))?;
        self.inspect_network_gateway(name).await?.ok_or_else(|| {
            RuntimeError::Message("internal network disappeared after create".to_owned())
        })
    }

    async fn remove_network_impl(&self, name: &str) -> Result<(), RuntimeError> {
        super::spec::validate_container_name(name)
            .map_err(|error| RuntimeError::Message(format!("invalid network name: {error}")))?;
        match self.docker.remove_network(name).await {
            Ok(()) => Ok(()),
            Err(DockerError::DockerResponseServerError {
                status_code: 404, ..
            }) => Ok(()),
            Err(error) => Err(RuntimeError::Message(format!(
                "network removal failed: {error}"
            ))),
        }
    }

    async fn list_managed_networks_impl(&self) -> Result<Vec<ObservedNetwork>, RuntimeError> {
        let mut filters: HashMap<String, Vec<String>> = HashMap::new();
        filters.insert("label".to_owned(), vec!["runtide.managed=true".to_owned()]);
        let options = ListNetworksOptionsBuilder::new().filters(&filters).build();
        let networks = self
            .docker
            .list_networks(Some(options))
            .await
            .map_err(|error| RuntimeError::Message(format!("network list failed: {error}")))?;
        let mut observed: Vec<ObservedNetwork> = networks
            .into_iter()
            .filter_map(|network| {
                let name = network.name?;
                let labels: BTreeMap<String, String> =
                    network.labels.unwrap_or_default().into_iter().collect();
                Some(ObservedNetwork { name, labels })
            })
            .collect();
        observed.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(observed)
    }

    async fn remove_force(&self, name: &str) -> Result<(), RuntimeError> {
        let options = RemoveContainerOptionsBuilder::new().force(true).build();
        match self.docker.remove_container(name, Some(options)).await {
            Ok(()) => Ok(()),
            Err(DockerError::DockerResponseServerError {
                status_code: 404, ..
            }) => Ok(()),
            Err(DockerError::DockerResponseServerError {
                status_code: 409, ..
            }) => {
                // Auto-removal or another cleanup already started removing the container;
                // wait until Docker reports it gone before returning. Only a 404 proves the
                // container is gone; transient inspect failures are retried until the bound.
                let deadline = tokio::time::Instant::now() + REMOVE_CONFIRM_TIMEOUT;
                loop {
                    match self.docker.inspect_container(name, None).await {
                        Ok(_) => {}
                        Err(DockerError::DockerResponseServerError {
                            status_code: 404, ..
                        }) => return Ok(()),
                        Err(error) => {
                            if tokio::time::Instant::now() >= deadline {
                                return Err(RuntimeError::TimedOut(format!(
                                    "container removal for {name} could not be confirmed: {error}"
                                )));
                            }
                        }
                    }
                    if tokio::time::Instant::now() >= deadline {
                        return Err(RuntimeError::TimedOut(format!(
                            "container removal for {name} timed out waiting for the container to disappear"
                        )));
                    }
                    tokio::time::sleep(REMOVE_POLL_INTERVAL).await;
                }
            }
            Err(error) => Err(RuntimeError::Message(format!(
                "container force removal failed: {error}"
            ))),
        }
    }
}

/// Drains an image pull stream, renewing the deadline on every progress event.
pub(super) async fn consume_image_pull<S>(
    image: &str,
    stream: S,
    idle_timeout: Duration,
) -> Result<(), RuntimeError>
where
    S: futures_util::Stream<Item = Result<bollard::models::CreateImageInfo, DockerError>>,
{
    let mut stream = Box::pin(stream);
    loop {
        match tokio::time::timeout(idle_timeout, stream.next()).await {
            Ok(None) => return Ok(()),
            Ok(Some(Ok(_event))) => {}
            Ok(Some(Err(error))) => {
                return Err(RuntimeError::Message(format!(
                    "container image {image} unavailable: {error}"
                )));
            }
            Err(_) => {
                return Err(RuntimeError::TimedOut(format!(
                    "container image {image} pull stalled without progress"
                )));
            }
        }
    }
}

#[async_trait::async_trait]
impl ContainerRuntime for DockerApiBackend {
    async fn probe(&self) -> ContainerRuntimeAvailability {
        match tokio::time::timeout(
            super::super::runtime::DOCKER_PROBE_TIMEOUT,
            self.docker.ping(),
        )
        .await
        {
            Ok(Ok(_)) => ContainerRuntimeAvailability::Available,
            Ok(Err(_)) => ContainerRuntimeAvailability::Unavailable(
                crate::sandbox::runtime::ContainerRuntimeUnavailableReason::ConnectionFailed,
            ),
            Err(_) => ContainerRuntimeAvailability::Unavailable(
                crate::sandbox::runtime::ContainerRuntimeUnavailableReason::TimedOut,
            ),
        }
    }

    async fn ensure_image(&self, image: &str) -> Result<(), RuntimeError> {
        DockerApiBackend::ensure_image(self, image).await
    }

    async fn create_and_start(&self, spec: &ContainerSpec) -> Result<(), RuntimeError> {
        DockerApiBackend::create_and_start(self, spec).await
    }

    async fn inspect(&self, name: &str) -> Result<Option<ContainerInspect>, RuntimeError> {
        DockerApiBackend::inspect(self, name).await
    }

    async fn list_managed(&self) -> Result<Vec<ObservedContainer>, RuntimeError> {
        DockerApiBackend::list_managed(self).await
    }

    async fn start_exec(&self, spec: &ExecSpec) -> Result<ExecProcess, RuntimeError> {
        DockerApiBackend::start_exec(self, spec).await
    }

    async fn remove_force(&self, name: &str) -> Result<(), RuntimeError> {
        DockerApiBackend::remove_force(self, name).await
    }

    async fn ensure_internal_network(
        &self,
        name: &str,
        labels: &BTreeMap<String, String>,
    ) -> Result<IpAddr, RuntimeError> {
        DockerApiBackend::ensure_internal_network_impl(self, name, labels).await
    }

    async fn remove_network(&self, name: &str) -> Result<(), RuntimeError> {
        DockerApiBackend::remove_network_impl(self, name).await
    }

    async fn list_managed_networks(&self) -> Result<Vec<ObservedNetwork>, RuntimeError> {
        DockerApiBackend::list_managed_networks_impl(self).await
    }
}
