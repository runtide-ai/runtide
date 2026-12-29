// SPDX-License-Identifier: Apache-2.0

//! Reference environment worker lifecycle.

mod cleanup;
mod execution;
mod lifecycle;
mod metrics;
mod results;
mod scheduler;
mod skills;
mod sse;
#[cfg(test)]
mod tests;
mod tools;
mod work_sweep;

mod attachment;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, SystemTime};

use tokio::sync::watch;
use tracing::{debug, warn};

use crate::client::WorkerError;
use crate::config::{ConfigError, DeploymentProfile, SandboxProvider, WorkerConfig};
use crate::sandbox::{
    ContainerSandboxFactory, ContainerSandboxOptions, KubernetesPodSandboxFactory,
    LocalSandboxFactory, LocalSandboxOptions, Sandbox, SandboxError, SandboxFactory,
};

pub use metrics::WorkerRuntimeMetrics;

use attachment::AttachmentManager;
use lifecycle::SHUTDOWN_ATTACHMENT_DRAIN_TIMEOUT;

/// Reference worker.
#[derive(Clone)]
pub struct Worker {
    pub(super) config: WorkerConfig,
    pub(super) sandbox_factory: Arc<dyn SandboxFactory>,
    pub(super) claim_generations: Arc<AtomicU64>,
    pub(super) max_attachments: usize,
    pub(super) metrics: Arc<WorkerRuntimeMetrics>,
}

impl std::fmt::Debug for Worker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Worker")
            .field("config", &self.config)
            .field("sandbox_factory", &"<dyn SandboxFactory>")
            .field("max_attachments", &self.max_attachments)
            .finish()
    }
}

impl Worker {
    /// Creates a worker from validated configuration using the configured sandbox factory.
    pub fn new(config: WorkerConfig) -> Result<Self, ConfigError> {
        config.validate()?;
        let max_attachments = config.effective_max_attachments()?;
        let local_options = LocalSandboxOptions {
            bash_timeout_ms: config.bash_timeout_ms,
            max_output_bytes: config.max_output_bytes,
            max_search_results: config.max_search_results,
        };
        let sandbox_factory: Arc<dyn SandboxFactory> = match config.sandbox_provider {
            SandboxProvider::Local => Arc::new(LocalSandboxFactory::new(local_options)),
            SandboxProvider::Container => {
                let image = config.sandbox_container_image.clone().unwrap_or_default();
                let mut options = ContainerSandboxOptions::new(image, local_options);
                options.runtime = config.sandbox_container_runtime.clone();
                options.docker_host = config.sandbox_container_docker_host.clone();
                options.container_host = config.sandbox_container_container_host.clone();
                options.cpus = config.sandbox_container_cpus;
                options.memory_mb = config.sandbox_container_memory_mb;
                options.pids_limit = config.sandbox_container_pids_limit;
                options.disk_mb = config.sandbox_container_disk_mb;
                options.egress = config.sandbox_container_egress;
                options.egress_config = config.sandbox_container_egress_config.clone();
                let lifecycle = config.session_lifecycle_policy();
                Arc::new(
                    ContainerSandboxFactory::with_lifecycle(options, lifecycle)
                        .map_err(ConfigError::Invalid)?,
                )
            }
            SandboxProvider::Kubernetes => {
                let options = config.kubernetes_sandbox_options(local_options)?;
                let lifecycle = config.session_lifecycle_policy();
                Arc::new(
                    KubernetesPodSandboxFactory::with_lifecycle(options, lifecycle)
                        .map_err(ConfigError::Invalid)?,
                )
            }
        };
        Ok(Self {
            config,
            sandbox_factory,
            claim_generations: Arc::new(AtomicU64::new(0)),
            max_attachments,
            metrics: Arc::new(WorkerRuntimeMetrics::default()),
        })
    }

    /// Creates a worker with an injected sandbox factory.
    ///
    /// An injected factory is admitted at claim time from the created sandbox's declared
    /// capabilities: the production deployment profile rejects any non-production-ready provider.
    pub fn with_sandbox_factory(
        config: WorkerConfig,
        sandbox_factory: Arc<dyn SandboxFactory>,
    ) -> Result<Self, ConfigError> {
        config.validate_for_injected_sandbox()?;
        let max_attachments = config.effective_max_attachments()?;
        Ok(Self {
            config,
            sandbox_factory,
            claim_generations: Arc::new(AtomicU64::new(0)),
            max_attachments,
            metrics: Arc::new(WorkerRuntimeMetrics::default()),
        })
    }

    /// Returns the shared runtime metrics rendered by the worker probe listener.
    #[must_use]
    pub fn metrics(&self) -> Arc<WorkerRuntimeMetrics> {
        Arc::clone(&self.metrics)
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) async fn create_sandbox(
        &self,
        root: PathBuf,
    ) -> Result<Arc<dyn Sandbox>, WorkerError> {
        let sandbox = self.sandbox_factory.create(root).await?;
        self.admit_sandbox(sandbox).await
    }

    async fn admit_sandbox(
        &self,
        sandbox: Arc<dyn Sandbox>,
    ) -> Result<Arc<dyn Sandbox>, WorkerError> {
        if self.config.deployment_profile == DeploymentProfile::Production
            && !sandbox.capabilities().is_production_ready()
        {
            let capabilities = sandbox.capabilities();
            let _ = sandbox.cleanup().await;
            return Err(WorkerError::Sandbox(SandboxError::Rejected(format!(
                "production deployment profile requires a production-ready sandbox provider: declared {capabilities:?}"
            ))));
        }
        Ok(sandbox)
    }

    /// Runs the worker until `shutdown` becomes true or a fatal configuration/auth error occurs.
    ///
    /// Startup orphan reconciliation runs before any claim is polled. One shared attachment
    /// manager, one global FIFO execution scheduler, and one poll/claim loop run per process;
    /// claim/ack/heartbeat use the process `worker_id`. A fatal poll error cancels all
    /// attachments, drains their cleanup within a bounded window, and returns.
    pub async fn run(&self, shutdown: watch::Receiver<bool>) -> Result<(), WorkerError> {
        if *shutdown.borrow() {
            return Ok(());
        }
        let process_start = SystemTime::now();
        if let Err(error) =
            work_sweep::sweep_orphaned_workdirs(&self.config, process_start, &[], true).await
        {
            warn!(error = %error, work_root = %self.config.work_root.display(), "startup orphan workdir sweep failed");
        }
        if let Err(error) = self
            .sandbox_factory
            .reconcile_startup(&self.config.worker_id)
            .await
        {
            let _ = self.sandbox_factory.shutdown().await;
            return Err(error.into());
        }
        let client = crate::client::WorkerClient::new(&self.config.base_url)?;
        let manager = AttachmentManager::new(
            self.config.clone(),
            client.clone(),
            Arc::clone(&self.sandbox_factory),
            Arc::clone(&self.claim_generations),
            Arc::clone(&self.metrics),
            self.max_attachments,
        );
        let reaper = spawn_idle_reaper(
            Arc::clone(&self.sandbox_factory),
            shutdown.clone(),
            manager.clone(),
            self.config.clone(),
            process_start,
        );
        let result = self.run_poll_loop(&client, manager.clone(), shutdown).await;
        manager.shutdown(SHUTDOWN_ATTACHMENT_DRAIN_TIMEOUT).await;
        if let Some(reaper) = reaper {
            reaper.abort();
            let _ = reaper.await;
        }
        if let Err(error) = self.sandbox_factory.shutdown().await {
            warn!(error = %error, "worker sandbox shutdown cleanup failed");
            if result.is_ok() {
                return Err(WorkerError::Sandbox(error));
            }
        }
        result
    }
}

pub(super) async fn wait_for_true(receiver: &mut watch::Receiver<bool>) {
    loop {
        if *receiver.borrow() {
            return;
        }
        match receiver.changed().await {
            Ok(()) => {
                if *receiver.borrow() {
                    return;
                }
            }
            Err(_) => std::future::pending::<()>().await,
        }
    }
}

/// Sleeps for `duration`, returning early once `stop` holds `true`.
///
/// The returned flag reports whether the sleep was cut short by the stop signal.
pub(super) async fn sleep_or_cancel(stop: &watch::Receiver<bool>, duration: Duration) -> bool {
    if *stop.borrow() {
        return true;
    }
    let mut stop_wait = stop.clone();
    tokio::select! {
        biased;
        () = wait_for_true(&mut stop_wait) => true,
        () = tokio::time::sleep(duration) => false,
    }
}

pub(super) async fn sleep_or_stop(shutdown: &watch::Receiver<bool>, duration: Duration) {
    let _ = sleep_or_cancel(shutdown, duration).await;
}

fn spawn_idle_reaper(
    factory: Arc<dyn SandboxFactory>,
    shutdown: watch::Receiver<bool>,
    manager: AttachmentManager,
    config: WorkerConfig,
    process_start: SystemTime,
) -> Option<tokio::task::JoinHandle<()>> {
    let provider_interval = factory.idle_reap_interval();
    let sweep_enabled = !config.keep_workdirs;
    let interval = match (provider_interval, sweep_enabled) {
        (Some(interval), _) => interval,
        (None, true) => work_sweep::sweep_interval(&config),
        (None, false) => return None,
    };
    let provider_reaps = provider_interval.is_some();
    Some(tokio::spawn(async move {
        let mut stop_wait = shutdown.clone();
        loop {
            tokio::select! {
                biased;
                () = wait_for_true(&mut stop_wait) => break,
                () = tokio::time::sleep(interval) => {}
            }
            if *shutdown.borrow() {
                break;
            }
            if provider_reaps {
                match factory.reap_idle().await {
                    Ok(reports) => {
                        if !reports.is_empty() {
                            manager.handle_reaper_reports(reports).await;
                        }
                    }
                    Err(error) => warn!(error = %error, "idle sandbox reclamation failed"),
                }
            }
            if sweep_enabled {
                let live_prefixes: Vec<String> = manager
                    .snapshot()
                    .entries
                    .iter()
                    .map(|entry| work_sweep::work_dir_prefix(&entry.work_id))
                    .collect();
                match work_sweep::sweep_orphaned_workdirs(
                    &config,
                    process_start,
                    &live_prefixes,
                    false,
                )
                .await
                {
                    Ok(removed) if removed > 0 => {
                        debug!(removed, "reclaimed orphaned work directories");
                    }
                    Ok(_) => {}
                    Err(error) => warn!(error = %error, "periodic orphan workdir sweep failed"),
                }
            }
        }
    }))
}
