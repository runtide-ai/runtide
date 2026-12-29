// SPDX-License-Identifier: Apache-2.0

//! Proxied-egress container provisioning: per-session internal network, proxy listener, public CA
//! trust file, and bounded cleanup of every provisioned resource.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use secrecy::SecretString;
use tracing::{debug, warn};

use super::super::EGRESS_CA_DIR_PREFIX;
use super::super::contract::{Sandbox, SandboxError};
use super::super::egress::{
    CredentialBinding, EgressAllowEntry, EgressConfig, EgressCredentialProvider,
    EgressCredentialScope, EgressCredentialStore, EgressProxyIdentity, EgressProxySession,
};
use super::super::proxy_process::{ProxyProcess, SessionProxyHandle};
use super::super::session::SessionContainerLabels;
use super::ContainerSandbox;
use super::ContainerSandboxOptions;
use super::SandboxEgressMode;
use super::backend::{ContainerRuntime, ContainerSpec};
use super::spec::{
    CONTAINER_EGRESS_CA_FILE, CONTAINER_EGRESS_NETWORK_PREFIX, EgressContainerBinding,
    build_session_spec_with_egress,
};

/// Resources owned by one provisioned proxied session container.
#[derive(Debug, Clone, Default)]
pub(super) struct ProvisionCleanup {
    pub(super) network: Option<String>,
    pub(super) proxy: Option<Arc<dyn SessionProxyHandle>>,
    pub(super) ca_dir: Option<PathBuf>,
}

/// Container specification plus the resources to release with it.
#[derive(Debug)]
pub(super) struct ContainerProvision {
    pub(super) spec: ContainerSpec,
    pub(super) cleanup: ProvisionCleanup,
}

impl ContainerProvision {
    pub(super) fn plain(spec: ContainerSpec) -> Self {
        Self {
            spec,
            cleanup: ProvisionCleanup::default(),
        }
    }
}

/// Supplies a dynamic container specification when a session container is actually created.
#[async_trait]
pub(super) trait ContainerProvisioner: Send + Sync {
    async fn provision(
        &self,
        container_name: &str,
        labels: &SessionContainerLabels,
        runtime: &dyn ContainerRuntime,
    ) -> Result<ContainerProvision, SandboxError>;
}

/// Releases proxy listener, CA trust directory, and internal network for one container.
///
/// Network removal retries every second while the network stays attached (a running container
/// still attached to the network keeps it busy) until `cleanup_timeout` elapses.
pub(super) async fn cleanup_provision(
    runtime: &dyn ContainerRuntime,
    cleanup: ProvisionCleanup,
    cleanup_timeout: Duration,
) {
    shutdown_cleanup_proxy(cleanup.proxy).await;
    remove_cleanup_dir(cleanup.ca_dir).await;
    if let Some(network) = cleanup.network {
        remove_network_until_deadline(runtime, &network, cleanup_timeout).await;
    }
}

async fn shutdown_cleanup_proxy(proxy: Option<Arc<dyn SessionProxyHandle>>) {
    if let Some(proxy) = proxy
        && let Err(error) = proxy.shutdown().await
    {
        warn!(error = %error, "egress proxy shutdown failed during container cleanup");
    }
}

async fn remove_cleanup_dir(dir: Option<PathBuf>) {
    let Some(dir) = dir else {
        return;
    };
    match tokio::fs::remove_dir_all(&dir).await {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            warn!(ca_dir = %dir.display(), error = %error, "failed to remove egress CA directory");
        }
    }
}

async fn remove_network_until_deadline(
    runtime: &dyn ContainerRuntime,
    network: &str,
    cleanup_timeout: Duration,
) {
    let deadline = tokio::time::Instant::now() + cleanup_timeout;
    loop {
        match runtime.remove_network(network).await {
            Ok(()) => return,
            Err(error) => {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    warn!(network = %network, error = %error, "failed to remove session egress network");
                    return;
                }
                debug!(network = %network, error = %error, "session egress network removal failed; retrying");
                tokio::time::sleep(Duration::from_secs(1).min(remaining)).await;
            }
        }
    }
}

/// Claim-scoped host-side credential material for rebuildable proxied egress.
pub(super) struct ClaimEgress {
    pub(super) identity: EgressProxyIdentity,
    pub(super) credentials: Arc<EgressCredentialStore>,
}

/// Builds claim-scoped proxy identity and credential storage without starting a listener.
pub(super) fn build_claim_egress(
    options: &ContainerSandboxOptions,
    labels: &SessionContainerLabels,
    session_id: &str,
) -> Option<ClaimEgress> {
    if options.egress != SandboxEgressMode::Proxied {
        return None;
    }
    let identity = EgressProxyIdentity {
        worker_id: labels.worker_id().to_owned(),
        session_id: session_id.to_owned(),
        work_id: labels.work_id().to_owned(),
        claim_generation: labels.claim_generation(),
    };
    let scope = EgressCredentialScope {
        session_id: identity.session_id.clone(),
        work_id: identity.work_id.clone(),
        claim_generation: identity.claim_generation,
    };
    Some(ClaimEgress {
        identity,
        credentials: Arc::new(EgressCredentialStore::new(scope)),
    })
}

impl ContainerSandbox {
    pub(super) async fn register_proxied_credential(
        &self,
        host: &str,
        port: u16,
        credential_id: &str,
        secret: SecretString,
    ) -> Result<(), SandboxError> {
        let Some(store) = self.egress_credentials.as_ref() else {
            return Err(SandboxError::Rejected(
                "proxied egress proxy is not initialized".to_owned(),
            ));
        };
        let entry = EgressAllowEntry::new(host, port).map_err(|error| {
            SandboxError::Rejected(format!("invalid egress destination: {error}"))
        })?;
        let binding = CredentialBinding::authorization(credential_id).map_err(|error| {
            SandboxError::Rejected(format!("invalid egress credential binding: {error}"))
        })?;
        store.insert(&binding, secret.clone()).map_err(|error| {
            SandboxError::Rejected(format!("egress credential rejected: {error}"))
        })?;
        {
            let mut bindings = self.egress_bindings.lock().map_err(|_| {
                SandboxError::Rejected("egress credential binding registry unavailable".to_owned())
            })?;
            if !bindings
                .iter()
                .any(|(existing_host, existing_port, existing)| {
                    existing_host == entry.host()
                        && *existing_port == entry.port()
                        && existing.credential_id() == binding.credential_id()
                })
            {
                bindings.push((entry.host().to_owned(), entry.port(), binding.clone()));
            }
        }
        let active = self
            .active_proxy
            .lock()
            .ok()
            .and_then(|proxy| proxy.clone());
        if let Some(proxy) = active
            && proxy.is_running()
        {
            proxy
                .register_credential(entry.host(), entry.port(), binding, secret)
                .await
                .map_err(|error| {
                    SandboxError::Rejected(format!("egress credential rejected: {error}"))
                })?;
        }
        Ok(())
    }

    pub(super) async fn shutdown_egress_proxy(&self) {
        let active = self
            .active_proxy
            .lock()
            .ok()
            .and_then(|mut proxy| proxy.take());
        if let Some(proxy) = active
            && let Err(error) = proxy.shutdown().await
        {
            warn!(error = %error, "egress proxy shutdown failed");
        }
        if let Some(store) = self.egress_credentials.as_ref() {
            store.clear();
        }
        if let Ok(mut bindings) = self.egress_bindings.lock() {
            bindings.clear();
        }
    }

    async fn create_session_proxy(
        &self,
        identity: EgressProxyIdentity,
    ) -> Result<Arc<dyn SessionProxyHandle>, SandboxError> {
        let config = self.options.egress_config.clone();
        if let Some(resolver) = self.options.egress_resolver.clone() {
            let proxy = EgressProxySession::new_with_resolver(identity, config, resolver).map_err(
                |error| {
                    SandboxError::Rejected(format!(
                        "failed to initialize session egress proxy: {error}"
                    ))
                },
            )?;
            return Ok(Arc::new(proxy));
        }
        let executable = self
            .options
            .egress_proxy_executable
            .clone()
            .or_else(|| std::env::current_exe().ok())
            .ok_or_else(|| {
                SandboxError::Rejected(
                    "cannot resolve worker executable for isolated egress proxy process".to_owned(),
                )
            })?;
        let proxy = ProxyProcess::spawn(&executable, identity, config)
            .await
            .map_err(|error| {
                SandboxError::Rejected(format!("egress proxy process failed: {error}"))
            })?;
        Ok(Arc::new(proxy))
    }

    async fn replay_claim_credentials(
        &self,
        proxy: &dyn SessionProxyHandle,
    ) -> Result<(), SandboxError> {
        let Some(store) = self.egress_credentials.as_ref() else {
            return Ok(());
        };
        let bindings = self
            .egress_bindings
            .lock()
            .map(|bindings| bindings.clone())
            .unwrap_or_default();
        for (host, port, binding) in bindings {
            let secret = EgressCredentialProvider::resolve(store.as_ref(), &binding)
                .map_err(|_| SandboxError::Rejected("egress credential unavailable".to_owned()))?;
            proxy
                .register_credential(&host, port, binding, secret)
                .await
                .map_err(|error| {
                    SandboxError::Rejected(format!("egress credential replay failed: {error}"))
                })?;
        }
        Ok(())
    }
}

#[async_trait]
impl ContainerProvisioner for ContainerSandbox {
    async fn provision(
        &self,
        container_name: &str,
        labels: &SessionContainerLabels,
        runtime: &dyn ContainerRuntime,
    ) -> Result<ContainerProvision, SandboxError> {
        let identity = self.egress_identity.clone().ok_or_else(|| {
            SandboxError::Rejected("proxied egress proxy is not initialized".to_owned())
        })?;
        let network_name = format!(
            "{CONTAINER_EGRESS_NETWORK_PREFIX}{}",
            uuid::Uuid::now_v7().simple()
        );
        let gateway = runtime
            .ensure_internal_network(&network_name, &labels.to_labels())
            .await
            .map_err(|error| {
                SandboxError::Rejected(format!("failed to create session egress network: {error}"))
            })?;
        let mut cleanup = ProvisionCleanup {
            network: Some(network_name.clone()),
            proxy: None,
            ca_dir: None,
        };
        let proxy = match self.create_session_proxy(identity).await {
            Ok(proxy) => proxy,
            Err(error) => {
                cleanup_provision(runtime, cleanup, self.manager.cleanup_timeout()).await;
                return Err(error);
            }
        };
        cleanup.proxy = Some(Arc::clone(&proxy));
        if let Err(error) = self.replay_claim_credentials(proxy.as_ref()).await {
            cleanup_provision(runtime, cleanup, self.manager.cleanup_timeout()).await;
            return Err(error);
        }
        let addr = match proxy
            .start_on(SocketAddr::new(
                gateway,
                self.options.egress_config.proxy_port,
            ))
            .await
        {
            Ok(addr) => addr,
            Err(error) => {
                cleanup_provision(runtime, cleanup, self.manager.cleanup_timeout()).await;
                return Err(SandboxError::Rejected(format!(
                    "failed to start session egress proxy: {error}"
                )));
            }
        };
        let ca_dir = match prepare_ca_dir(self.local.workdir(), proxy.as_ref()).await {
            Ok(dir) => dir,
            Err(error) => {
                cleanup_provision(runtime, cleanup, self.manager.cleanup_timeout()).await;
                return Err(error);
            }
        };
        cleanup.ca_dir = Some(ca_dir.clone());
        let mounts = match self.container_read_only_mounts() {
            Ok(mounts) => mounts,
            Err(message) => {
                cleanup_provision(runtime, cleanup, self.manager.cleanup_timeout()).await;
                return Err(SandboxError::Rejected(message));
            }
        };
        let binding = EgressContainerBinding {
            network: network_name,
            env: egress_container_env(addr, &self.options.egress_config),
            ca_host_dir: ca_dir,
        };
        let spec = match build_session_spec_with_egress(
            &self.options,
            container_name,
            self.local.workdir(),
            &self.runtime_user,
            &mounts,
            labels,
            Some(&binding),
        ) {
            Ok(spec) => spec,
            Err(message) => {
                cleanup_provision(runtime, cleanup, self.manager.cleanup_timeout()).await;
                return Err(SandboxError::Rejected(message));
            }
        };
        if let Ok(mut active) = self.active_proxy.lock() {
            *active = Some(proxy);
        }
        Ok(ContainerProvision { spec, cleanup })
    }
}

/// Standard client CA trust environment variables pointing at the read-only public CA file.
///
/// Covers OpenSSL/Python `ssl` (`SSL_CERT_FILE`), Git (`GIT_SSL_CAINFO`), Node/npm
/// (`NODE_EXTRA_CA_CERTS`), Python requests/pip (`REQUESTS_CA_BUNDLE`), curl/libcurl
/// (`CURL_CA_BUNDLE`), and pip (`PIP_CERT`). These are injected only into proxied-egress
/// containers; the system trust store is never modified.
const EGRESS_CA_TRUST_ENV_VARS: [&str; 6] = [
    "SSL_CERT_FILE",
    "GIT_SSL_CAINFO",
    "NODE_EXTRA_CA_CERTS",
    "REQUESTS_CA_BUNDLE",
    "CURL_CA_BUNDLE",
    "PIP_CERT",
];

pub(super) fn egress_container_env(addr: SocketAddr, config: &EgressConfig) -> Vec<String> {
    let proxy_url = format!("http://{addr}");
    let mut env = vec![
        format!("HTTPS_PROXY={proxy_url}"),
        format!("https_proxy={proxy_url}"),
    ];
    env.extend(
        EGRESS_CA_TRUST_ENV_VARS
            .iter()
            .map(|name| format!("{name}={CONTAINER_EGRESS_CA_FILE}")),
    );
    if config.allow_plaintext_http {
        env.push(format!("HTTP_PROXY={proxy_url}"));
        env.push(format!("http_proxy={proxy_url}"));
    }
    env
}

async fn prepare_ca_dir(
    workdir: &Path,
    proxy: &dyn SessionProxyHandle,
) -> Result<PathBuf, SandboxError> {
    let pem = proxy
        .ca_pem()
        .map_err(|error| SandboxError::Rejected(format!("egress CA unavailable: {error}")))?;
    let parent = workdir
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(std::env::temp_dir);
    tokio::fs::create_dir_all(&parent).await.map_err(|error| {
        SandboxError::Rejected(format!("failed to prepare egress CA parent: {error}"))
    })?;
    let dir = parent.join(format!(
        "{EGRESS_CA_DIR_PREFIX}{}",
        uuid::Uuid::now_v7().simple()
    ));
    tokio::fs::create_dir(&dir).await.map_err(|error| {
        SandboxError::Rejected(format!("failed to create egress CA directory: {error}"))
    })?;
    let path = dir.join("ca.pem");
    if let Err(error) = write_ca_file(&dir, &path, pem.as_bytes()).await {
        let _ = tokio::fs::remove_dir_all(&dir).await;
        return Err(error);
    }
    Ok(dir)
}

async fn write_ca_file(dir: &Path, path: &Path, pem: &[u8]) -> Result<(), SandboxError> {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    #[cfg(unix)]
    {
        tokio::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .await
            .map_err(|error| {
                SandboxError::Rejected(format!("failed to secure egress CA directory: {error}"))
            })?;
    }
    tokio::fs::write(path, pem).await.map_err(|error| {
        SandboxError::Rejected(format!("failed to write egress CA trust file: {error}"))
    })?;
    #[cfg(unix)]
    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .await
        .map_err(|error| {
            SandboxError::Rejected(format!("failed to secure egress CA trust file: {error}"))
        })?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}
