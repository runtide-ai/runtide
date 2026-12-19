// SPDX-License-Identifier: Apache-2.0

//! Reference environment worker lifecycle.

mod cleanup;
mod lifecycle;
mod skills;
mod sse;
#[cfg(test)]
mod tests;
mod tools;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::watch;
use tracing::warn;

use crate::client::{WorkerClient, WorkerError};
use crate::config::{ConfigError, DeploymentProfile, SandboxProvider, WorkerConfig};
use crate::sandbox::{
    ContainerSandboxFactory, ContainerSandboxOptions, KubernetesPodSandboxFactory,
    LocalSandboxFactory, LocalSandboxOptions, Sandbox, SandboxError, SandboxFactory, SessionClaim,
};

/// Reference worker.
#[derive(Clone)]
pub struct Worker {
    config: WorkerConfig,
    sandbox_factory: Arc<dyn SandboxFactory>,
    claim_generations: Arc<AtomicU64>,
}

impl std::fmt::Debug for Worker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Worker")
            .field("config", &self.config)
            .field("sandbox_factory", &"<dyn SandboxFactory>")
            .finish()
    }
}

impl Worker {
    /// Creates a worker from validated configuration using the configured sandbox factory.
    pub fn new(config: WorkerConfig) -> Result<Self, ConfigError> {
        config.validate()?;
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
        Ok(Self {
            config,
            sandbox_factory,
            claim_generations: Arc::new(AtomicU64::new(0)),
        })
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) async fn create_sandbox(
        &self,
        root: PathBuf,
    ) -> Result<Arc<dyn Sandbox>, WorkerError> {
        let sandbox = self.sandbox_factory.create(root).await?;
        self.admit_sandbox(sandbox).await
    }

    pub(super) async fn create_claimed_sandbox(
        &self,
        root: PathBuf,
        work_id: &str,
        session_id: &str,
        claim_generation: u64,
    ) -> Result<Arc<dyn Sandbox>, WorkerError> {
        let claim = SessionClaim {
            worker_id: self.config.worker_id.clone(),
            session_id: session_id.to_owned(),
            work_id: work_id.to_owned(),
            claim_generation,
        };
        let sandbox = self.sandbox_factory.create_for_claim(root, &claim).await?;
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

    pub(super) fn next_claim_generation(&self) -> u64 {
        self.claim_generations.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Runs the worker until `shutdown` becomes true or a fatal configuration/auth error occurs.
    ///
    /// Startup orphan reconciliation runs before any claim is polled. Hosts `config.concurrency`
    /// independent claim/run slots; each slot claims one work item at a time, creates its own
    /// claim-labeled sandbox, and keeps its own heartbeat. A non-fatal error restarts only that
    /// slot's polling loop; a fatal poll error (401/403/404) cancels all slots and returns.
    pub async fn run(&self, shutdown: watch::Receiver<bool>) -> Result<(), WorkerError> {
        if *shutdown.borrow() {
            return Ok(());
        }
        if let Err(error) = self
            .sandbox_factory
            .reconcile_startup(&self.config.worker_id)
            .await
        {
            let _ = self.sandbox_factory.shutdown().await;
            return Err(error.into());
        }
        let reaper = spawn_idle_reaper(Arc::clone(&self.sandbox_factory), shutdown.clone());
        let result = self.run_slots(shutdown).await;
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

    async fn run_slots(&self, shutdown: watch::Receiver<bool>) -> Result<(), WorkerError> {
        let client = WorkerClient::new(&self.config.base_url)?;
        let concurrency = self.config.concurrency.max(1);
        if concurrency == 1 {
            return self
                .run_loop(&client, &self.config.worker_id, shutdown)
                .await;
        }
        let (cancel_tx, cancel_rx) = watch::channel(*shutdown.borrow());
        let bridge = spawn_shutdown_bridge(shutdown, cancel_tx.clone());
        let mut tasks = tokio::task::JoinSet::new();
        for slot in 0..concurrency {
            let worker = self.clone();
            let client = client.clone();
            let worker_id = self.slot_worker_id(slot, concurrency);
            let slot_shutdown = cancel_rx.clone();
            tasks.spawn(async move { worker.run_loop(&client, &worker_id, slot_shutdown).await });
        }
        let mut fatal_error = None;
        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    warn!(error = %error, "worker slot failed; cancelling remaining slots");
                    if fatal_error.is_none() {
                        fatal_error = Some(error);
                    }
                    let _ = cancel_tx.send(true);
                }
                Err(error) => {
                    warn!(error = %error, "worker slot task failed");
                    let _ = cancel_tx.send(true);
                }
            }
        }
        bridge.abort();
        let _ = bridge.await;
        match fatal_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn slot_worker_id(&self, slot: usize, concurrency: usize) -> String {
        if concurrency == 1 {
            self.config.worker_id.clone()
        } else {
            format!("{}-{slot}", self.config.worker_id)
        }
    }
}

async fn await_or_stop<T, F>(stop_rx: &mut watch::Receiver<bool>, future: F) -> Option<T>
where
    F: Future<Output = T>,
{
    if *stop_rx.borrow() {
        return None;
    }
    let mut stop_wait = stop_rx.clone();
    tokio::select! {
        biased;
        () = wait_for_true(&mut stop_wait) => None,
        output = future => Some(output),
    }
}

async fn sleep_or_stop(shutdown: &watch::Receiver<bool>, duration: Duration) {
    let mut stop_wait = shutdown.clone();
    tokio::select! {
        () = wait_for_true(&mut stop_wait) => {}
        () = tokio::time::sleep(duration) => {}
    }
}

async fn wait_for_true(receiver: &mut watch::Receiver<bool>) {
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

fn spawn_idle_reaper(
    factory: Arc<dyn SandboxFactory>,
    shutdown: watch::Receiver<bool>,
) -> Option<tokio::task::JoinHandle<()>> {
    let interval = factory.idle_reap_interval()?;
    Some(tokio::spawn(async move {
        let mut stop_wait = shutdown.clone();
        loop {
            tokio::select! {
                () = wait_for_true(&mut stop_wait) => break,
                () = tokio::time::sleep(interval) => {}
            }
            if *shutdown.borrow() {
                break;
            }
            if let Err(error) = factory.reap_idle().await {
                warn!(error = %error, "idle session container reclamation failed");
            }
        }
    }))
}

fn spawn_shutdown_bridge(
    mut shutdown: watch::Receiver<bool>,
    stop_tx: watch::Sender<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        if *shutdown.borrow() {
            let _ = stop_tx.send(true);
            return;
        }
        let _ = shutdown.changed().await;
        if *shutdown.borrow() {
            let _ = stop_tx.send(true);
        }
    })
}
