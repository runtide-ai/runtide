// SPDX-License-Identifier: Apache-2.0

//! Long-running server assembly, background workers, and shutdown handling.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use ma_harness::registry::HarnessRegistry;
use ma_provider::{ProviderConfig, ProviderRouter};
use ma_server::config::Config;
use ma_server::harness::HarnessRuntime;
use ma_server::harness::mcp_runtime::McpRuntime;
use ma_server::harness::registry_loader;
use ma_server::observability::{ObservabilitySettings, init as init_observability};
use ma_server::session_fanout::SessionEventFanout;
use ma_server::state::AppState;
use ma_server::{OidcVerifier, build_router_with_shutdown_and_oidc, observability};
use ma_store::Store;
use ma_store::StoreConfig;
use ma_store::blob::{BlobStore, LocalBlobStore, S3BlobStore, S3Config};
use ma_store::idempotency::DEFAULT_IDEMPOTENCY_CLEANUP_BATCH;
use ma_store::kms::{Kms, LocalKms, VaultTransitConfig, VaultTransitKms};
use ma_store::outbox::{DEFAULT_OUTBOX_BATCH, DEFAULT_OUTBOX_RETENTION_HOURS};
use ma_store::retention::{DEFAULT_RETENTION_BATCH, DEFAULT_TOMBSTONE_MAX_ATTEMPTS};
use secrecy::ExposeSecret;
use tokio::net::TcpListener;

const IDEMPOTENCY_CLEANUP_INTERVAL: Duration = Duration::from_secs(300);
const IDEMPOTENCY_CLEANUP_MAX_BATCHES: usize = 20;
const HARNESS_REAPER_INTERVAL: Duration = Duration::from_secs(5);
const OUTBOX_PROCESS_INTERVAL: Duration = Duration::from_secs(2);
const OUTBOX_CLEANUP_INTERVAL: Duration = Duration::from_secs(300);
const OUTBOX_MAX_BATCHES: usize = 20;
const RETENTION_MAX_BATCHES: usize = 10;
const DEPLOYMENT_SCHEDULER_INTERVAL: Duration = Duration::from_secs(15);

pub(crate) fn store_config(config: &Config) -> StoreConfig {
    let mut store_config = StoreConfig::new(config.database_url.expose_secret().to_owned());
    store_config.listen_database_url = config
        .database_listen_url
        .as_ref()
        .map(|url| url.expose_secret().to_owned());
    store_config.pool_mode = config.database_pool_mode;
    store_config.rls_pool_hooks = true;
    store_config.max_connections = config.max_connections;
    store_config.lock_connections = config.lock_connections;
    store_config.acquire_timeout = Duration::from_millis(config.database_acquire_timeout_ms);
    store_config.dek_cache_ttl = Duration::from_secs(config.dek_cache_ttl_seconds);
    store_config
}

pub(crate) fn migration_store_config(config: &Config) -> StoreConfig {
    let mut store_config =
        StoreConfig::new(config.migration_database_url().expose_secret().to_owned());
    store_config.pool_mode = ma_store::DatabasePoolMode::Direct;
    store_config.rls_pool_hooks = false;
    store_config.max_connections = 2;
    store_config.lock_connections = 1;
    store_config.acquire_timeout = Duration::from_millis(config.database_acquire_timeout_ms);
    store_config.dek_cache_ttl = Duration::ZERO;
    store_config
}

pub(crate) fn background_store_config(config: &Config) -> StoreConfig {
    let mut store_config =
        StoreConfig::new(config.background_database_url().expose_secret().to_owned());
    store_config.listen_database_url = config
        .database_listen_url
        .as_ref()
        .map(|url| url.expose_secret().to_owned());
    store_config.pool_mode = config.database_pool_mode;
    store_config.rls_pool_hooks = config.database_background_url.is_none();
    store_config.max_connections = config.max_connections;
    store_config.lock_connections = 1;
    store_config.acquire_timeout = Duration::from_millis(config.database_acquire_timeout_ms);
    store_config.dek_cache_ttl = Duration::from_secs(config.dek_cache_ttl_seconds);
    store_config
}

#[allow(clippy::too_many_lines, clippy::cognitive_complexity)]
pub(crate) async fn serve(config_path: Option<String>) -> anyhow::Result<()> {
    let config = Config::load(config_path.as_deref()).await?;
    config
        .validate_runtime()
        .context("invalid configuration for deployment profile")?;
    init_observability(&ObservabilitySettings {
        metrics_token: config.metrics_token.clone(),
        otel_endpoint: config.otel_exporter_otlp_endpoint.clone(),
        service_name: config.otel_service_name.clone(),
        sample_rate: config.otel_sample_rate,
    })
    .map_err(|message| anyhow::anyhow!("{message}"))
    .context("configure observability")?;
    let store = Store::connect_with_config(store_config(&config))
        .await
        .context("connect to Postgres")?;
    if config.auto_migrate {
        store.migrate().await.context("run database migrations")?;
    }
    let background_store = Store::connect_with_config(background_store_config(&config))
        .await
        .context("connect background Postgres role")?;
    let registry = registry_loader::load(&config).map_err(anyhow::Error::msg)?;
    let resolver = Arc::new(ProviderRouter::new(ProviderConfig::new(
        Some(config.model_provider.clone()),
        config
            .anthropic_api_key
            .as_ref()
            .map(|key| key.expose_secret().to_owned()),
        Some(config.anthropic_base_url.clone()),
    )));
    let mut state = build_state(&config, store.clone())?;
    state.harnesses = Arc::clone(&registry);
    let oidc = build_oidc_verifier(&config)?;
    let runtime = HarnessRuntime::new(
        background_store.clone(),
        resolver,
        format!("ma-server-{}", uuid::Uuid::now_v7().simple()),
        config.harness_lease_ttl_seconds,
        config.harness_max_model_attempts,
        config.harness_model_timeout_seconds,
    )
    .with_registry(Arc::clone(&registry))
    .with_preview_store(store.clone())
    .with_mcp(Arc::new(McpRuntime::new(
        background_store.clone(),
        state.kms.clone(),
        config.deployment_profile == "production",
        config.mcp_allowed_hosts.clone(),
        Duration::from_secs(config.harness_model_timeout_seconds.max(1)),
    )));
    let maintenance_store = background_store.clone();
    let listener = TcpListener::bind(config.bind_addr)
        .await
        .with_context(|| format!("bind HTTP listener on {}", config.bind_addr))?;
    tracing::info!(addr = %config.bind_addr, "ma-server listening");
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    tracing::info!(
        harness_concurrency = config.harness_concurrency,
        max_connections = config.max_connections,
        background_pool_max_connections = config.max_connections,
        lease_ttl_seconds = config.harness_lease_ttl_seconds,
        "harness concurrency configuration"
    );
    if config.harness_concurrency > config.max_connections {
        tracing::warn!(
            harness_concurrency = config.harness_concurrency,
            max_connections = config.max_connections,
            "harness concurrency exceeds the background Postgres pool size; raise MA_DATABASE_MAX_CONNECTIONS (both pools use it) and check ulimit -n"
        );
    }
    runtime
        .start_interrupt_notifications(shutdown_rx.clone())
        .await;
    let mut maintenance_shutdown = shutdown_rx.clone();
    let maintenance = tokio::spawn(async move {
        let mut interval = tokio::time::interval(IDEMPOTENCY_CLEANUP_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                changed = maintenance_shutdown.changed() => {
                    if changed.is_err() || *maintenance_shutdown.borrow() {
                        break;
                    }
                }
                _ = interval.tick() => {}
            }
            for _ in 0..IDEMPOTENCY_CLEANUP_MAX_BATCHES {
                match maintenance_store
                    .delete_expired_idempotency(DEFAULT_IDEMPOTENCY_CLEANUP_BATCH)
                    .await
                {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(error = %error, "idempotency cleanup failed");
                        break;
                    }
                }
            }
        }
    });
    let outbox_worker_id = format!("outbox-{}", uuid::Uuid::now_v7().simple());
    let outbox_store = background_store.clone();
    let outbox_shutdown = shutdown_rx.clone();
    let outbox_worker = tokio::spawn(async move {
        run_outbox_worker(outbox_store, outbox_worker_id, outbox_shutdown).await;
    });
    let retention_store = background_store.clone();
    let retention_shutdown = shutdown_rx.clone();
    let retention_interval = Duration::from_secs(config.retention_interval_seconds.max(1));
    let retention_worker = tokio::spawn(async move {
        run_retention_worker(retention_store, retention_interval, retention_shutdown).await;
    });
    let scheduler_store = background_store.clone();
    let scheduler_kms = state.kms.clone();
    let scheduler_shutdown = shutdown_rx.clone();
    let deployment_scheduler_worker = tokio::spawn(async move {
        run_deployment_scheduler_worker(scheduler_store, scheduler_kms, scheduler_shutdown).await;
    });
    let (workspace_tx, workspace_rx) = tokio::sync::mpsc::channel::<Option<String>>(256);
    let notifications_active = if let Ok(mut events) = runtime.store_subscribe().await {
        let mut notification_shutdown = shutdown_rx.clone();
        let notification_tx = workspace_tx.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    changed = notification_shutdown.changed() => {
                        if changed.is_err() || *notification_shutdown.borrow() {
                            break;
                        }
                    }
                    event = events.recv() => match event {
                        Ok(notice) => {
                            let _ = notification_tx.try_send(notice.workspace_id);
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            let _ = notification_tx.try_send(None);
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        });
        true
    } else {
        tracing::warn!("failed to subscribe to session notifications; using polling only");
        false
    };
    let reaper_runtime = runtime.clone();
    let reaper_tx = workspace_tx.clone();
    let work_reaper_store = background_store.clone();
    let mut reaper_shutdown = shutdown_rx.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(HARNESS_REAPER_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                changed = reaper_shutdown.changed() => {
                    if changed.is_err() || *reaper_shutdown.borrow() {
                        break;
                    }
                }
                _ = interval.tick() => {}
            }
            match reaper_runtime.reap_expired_worker_runs(None).await {
                Ok(0) => {}
                Ok(_) => drop(reaper_tx.try_send(None)),
                Err(error) => tracing::warn!(error = %error, "harness recovery reaper failed"),
            }
            let batch = ma_store::work::DEFAULT_EXPIRED_STOPPING_BATCH;
            match work_reaper_store.reap_expired_stopping_work(batch).await {
                Ok(0) => {}
                Ok(_) => drop(reaper_tx.try_send(None)),
                Err(error) => tracing::warn!(error = %error, "expired stopping work reaper failed"),
            }
        }
    });
    let mut dispatcher = ma_server::harness::dispatcher::spawn_dispatcher(
        runtime,
        usize::try_from(config.harness_concurrency).unwrap_or(usize::MAX),
        notifications_active,
        workspace_rx,
        shutdown_rx.clone(),
    );
    let mut server_shutdown = shutdown_rx.clone();
    let router = build_router_with_shutdown_and_oidc(state, shutdown_rx, oidc);
    let mut server = tokio::spawn(async move {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .with_graceful_shutdown(async move {
            while server_shutdown.changed().await.is_ok() {
                if *server_shutdown.borrow() {
                    return;
                }
            }
        })
        .await
    });
    let result = tokio::select! {
        result = &mut server => join_server(result),
        () = shutdown_signal() => {
            let _ = shutdown_tx.send(true);
            match tokio::time::timeout(Duration::from_secs(10), &mut server).await {
                Ok(result) => join_server(result),
                Err(_) => {
                    tracing::warn!("graceful shutdown timed out after 10s; aborting open connections");
                    server.abort();
                    let _ = server.await;
                    Ok(())
                }
            }
        }
    };
    let _ = shutdown_tx.send(true);
    maintenance.abort();
    outbox_worker.abort();
    retention_worker.abort();
    deployment_scheduler_worker.abort();
    registry_loader::shutdown_harness(&mut dispatcher, &registry).await;
    let _ = maintenance.await;
    let _ = outbox_worker.await;
    let _ = retention_worker.await;
    let _ = deployment_scheduler_worker.await;
    observability::shutdown(Duration::from_secs(5)).await;
    result
}

async fn run_outbox_worker(
    store: Store,
    worker_id: String,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut process_interval = tokio::time::interval(OUTBOX_PROCESS_INTERVAL);
    process_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut cleanup_interval = tokio::time::interval(OUTBOX_CLEANUP_INTERVAL);
    cleanup_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            _ = process_interval.tick() => {
                for _ in 0..OUTBOX_MAX_BATCHES {
                    match store
                        .process_event_outbox_batch(&worker_id, DEFAULT_OUTBOX_BATCH)
                        .await
                    {
                        Ok(batch) => {
                            let batch_size =
                                u64::try_from(DEFAULT_OUTBOX_BATCH).unwrap_or(u64::MAX);
                            if batch.claimed == 0 || batch.claimed < batch_size {
                                break;
                            }
                        }
                        Err(error) => {
                            tracing::warn!(error = %error, "event outbox processing failed");
                            break;
                        }
                    }
                }
            }
            _ = cleanup_interval.tick() => {
                for _ in 0..OUTBOX_MAX_BATCHES {
                    match store
                        .cleanup_processed_event_outbox(
                            DEFAULT_OUTBOX_RETENTION_HOURS,
                            DEFAULT_OUTBOX_BATCH,
                        )
                        .await
                    {
                        Ok(0) => break,
                        Ok(_) => {}
                        Err(error) => {
                            tracing::warn!(error = %error, "event outbox cleanup failed");
                            break;
                        }
                    }
                }
            }
        }
    }
}

async fn run_retention_worker(
    store: Store,
    interval: Duration,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            _ = ticker.tick() => {
                for _ in 0..RETENTION_MAX_BATCHES {
                    let sweep = match store.sweep_retention(DEFAULT_RETENTION_BATCH).await {
                        Ok(result) => result,
                        Err(error) => {
                            tracing::warn!(error = %error, "retention sweep failed");
                            break;
                        }
                    };
                    let tombstones = match store
                        .process_deletion_tombstones(
                            DEFAULT_RETENTION_BATCH,
                            DEFAULT_TOMBSTONE_MAX_ATTEMPTS,
                        )
                        .await
                    {
                        Ok(result) => result,
                        Err(error) => {
                            tracing::warn!(error = %error, "deletion tombstone processing failed");
                            break;
                        }
                    };
                    if sweep.is_empty() && tombstones.claimed == 0 {
                        break;
                    }
                }
            }
        }
    }
}

async fn run_deployment_scheduler_worker(
    store: Store,
    kms: Arc<dyn Kms>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut interval = tokio::time::interval(DEPLOYMENT_SCHEDULER_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            _ = interval.tick() => {
                match ma_server::deployment_scheduler::run_deployment_scheduler_tick(
                    &store,
                    kms.as_ref(),
                    time::OffsetDateTime::now_utc(),
                )
                .await
                {
                    Ok(summary) if summary.fired > 0 || summary.failed > 0 || summary.swept > 0 => {
                        tracing::info!(
                            scanned = summary.scanned,
                            fired = summary.fired,
                            failed = summary.failed,
                            auto_paused = summary.auto_paused,
                            swept = summary.swept,
                            "deployment scheduler tick completed"
                        );
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(error = %error, "deployment scheduler tick failed");
                    }
                }
            }
        }
    }
}

fn join_server(
    result: Result<Result<(), std::io::Error>, tokio::task::JoinError>,
) -> anyhow::Result<()> {
    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(anyhow::Error::new(error).context("serve HTTP")),
        Err(error) => Err(anyhow::anyhow!("server task failed: {error}")),
    }
}

fn build_oidc_verifier(config: &Config) -> anyhow::Result<Option<Arc<OidcVerifier>>> {
    match &config.oidc {
        Some(oidc) => Ok(Some(Arc::new(
            OidcVerifier::new(oidc.clone()).context("configure OIDC bearer verifier")?,
        ))),
        None => Ok(None),
    }
}

pub(crate) fn build_state(config: &Config, store: Store) -> anyhow::Result<AppState> {
    config
        .validate_runtime()
        .context("invalid configuration for deployment profile")?;
    let kms: Arc<dyn Kms> = match config.kms_provider.as_str() {
        "local" => {
            let kms_master_key = config
                .kms_master_key
                .as_ref()
                .context("MA_KMS_MASTER_KEY is required for the local KMS provider")?;
            Arc::new(LocalKms::new(kms_master_key.expose_secret()))
        }
        "vault" => {
            let address = config
                .vault_addr
                .clone()
                .context("MA_VAULT_ADDR is required for the vault KMS provider")?;
            let token = config
                .vault_token
                .clone()
                .context("MA_VAULT_TOKEN is required for the vault KMS provider")?;
            let transit_key = config
                .vault_transit_key
                .clone()
                .context("MA_VAULT_TRANSIT_KEY is required for the vault KMS provider")?;
            Arc::new(
                VaultTransitKms::new(VaultTransitConfig {
                    address,
                    token,
                    transit_key,
                    namespace: config.vault_namespace.clone(),
                })
                .context("configure vault transit KMS")?,
            )
        }
        other => bail!("unsupported KMS provider {other:?}"),
    };
    let blob: Arc<dyn BlobStore> = match config.blob_backend.as_str() {
        "local" => Arc::new(LocalBlobStore::new(config.blob_dir.clone())),
        "s3" => {
            let endpoint = config
                .s3_endpoint
                .clone()
                .context("MA_S3_ENDPOINT is required for the s3 blob backend")?;
            let bucket = config
                .s3_bucket
                .clone()
                .context("MA_S3_BUCKET is required for the s3 blob backend")?;
            let access_key_id = config
                .s3_access_key_id
                .clone()
                .context("MA_S3_ACCESS_KEY_ID is required for the s3 blob backend")?;
            let secret_access_key = config
                .s3_secret_access_key
                .clone()
                .context("MA_S3_SECRET_ACCESS_KEY is required for the s3 blob backend")?;
            Arc::new(
                S3BlobStore::new(S3Config {
                    endpoint,
                    bucket,
                    region: config.s3_region.clone(),
                    access_key_id,
                    secret_access_key,
                })
                .context("configure s3 blob store")?,
            )
        }
        other => bail!("unsupported blob backend {other:?}"),
    };
    let session_fanout = Arc::new(SessionEventFanout::new(store.clone()));
    let models = Arc::new(ma_provider::ModelsClient::new(ProviderConfig::new(
        Some(config.model_provider.clone()),
        config
            .anthropic_api_key
            .as_ref()
            .map(|key| key.expose_secret().to_owned()),
        Some(config.anthropic_base_url.clone()),
    )));
    Ok(AppState {
        store,
        blob,
        kms,
        max_body_bytes: config.max_body_bytes,
        server_base_url: config.server_base_url.clone(),
        session_fanout,
        models,
        auth_limiter: Arc::new(ma_server::PreAuthLimiter::new(
            config.auth_rate_limit_per_minute,
            config.auth_max_concurrent,
        )),
        oidc_issuer: config.oidc.as_ref().map(|oidc| oidc.issuer.clone()),
        oauth_runtime: ma_server::mcp_oauth::OAuthRuntimeConfig::new(
            config.deployment_profile == "production",
            config.mcp_allowed_hosts.clone(),
            Duration::from_secs(config.harness_model_timeout_seconds.max(1)),
        ),
        harnesses: Arc::new(HarnessRegistry::new()),
    })
}

async fn shutdown_signal() {
    let ctrl_c = async {
        match tokio::signal::ctrl_c().await {
            Ok(()) => {}
            Err(error) => {
                tracing::warn!(%error, "failed to register ctrl-c shutdown handler");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                if signal.recv().await.is_none() {
                    tracing::warn!("SIGTERM stream closed unexpectedly");
                    std::future::pending::<()>().await;
                }
            }
            Err(error) => {
                tracing::warn!(%error, "failed to register SIGTERM shutdown handler");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}
