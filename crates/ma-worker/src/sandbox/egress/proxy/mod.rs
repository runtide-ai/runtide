// SPDX-License-Identifier: Apache-2.0

//! Per-session host-side HTTP(S) egress proxy session.
//!
//! Each session owns one dedicated listener, one ephemeral CA, one deny-by-default policy, and an
//! in-memory credential store scoped to the claim generation. Session identity comes exclusively
//! from the listener binding; client-supplied identity headers are never consulted.

mod connection;
mod exchange;
mod http;
mod io;
mod path;
pub(crate) mod tls;

use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use secrecy::SecretString;
use thiserror::Error;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use super::ca::{EgressTlsError, EphemeralEgressCa};
use super::config::{EgressConfig, EgressConfigError};
use super::credentials::{EgressCredentialScope, EgressCredentialStore};
use super::resolver::{EgressResolver, SystemEgressResolver};
use super::upstream::{EgressUpstream, ReqwestUpstream};
use super::{CredentialBinding, EgressAllowEntry, EgressPolicy, EgressPolicyError};
use tls::CertificateCache;

pub(crate) use connection::ProxyLogEvent;

/// Identity bound to one per-session proxy listener.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EgressProxyIdentity {
    /// Owning worker id.
    pub worker_id: String,
    /// Bound session id.
    pub session_id: String,
    /// Claimed work id.
    pub work_id: String,
    /// Claim generation that owns the listener and credentials.
    pub claim_generation: u64,
}

/// Typed proxy lifecycle and configuration errors.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum EgressProxyError {
    /// The configured proxy settings are invalid.
    #[error(transparent)]
    Config(#[from] EgressConfigError),
    /// The configured policy rejected a binding or allowlist update.
    #[error(transparent)]
    Policy(#[from] EgressPolicyError),
    /// Certificate generation failed.
    #[error(transparent)]
    Tls(#[from] EgressTlsError),
    /// Credential registration failed.
    #[error("egress credential is unavailable")]
    CredentialUnavailable,
    /// The listener address could not be bound.
    #[error("egress proxy listener bind failed")]
    Bind,
    /// The proxy was already started.
    #[error("egress proxy is already started")]
    AlreadyStarted,
    /// The proxy child process or control channel failed.
    #[error("egress proxy process unavailable")]
    Process,
    /// The proxy was stopped or never started.
    #[error("egress proxy is stopped")]
    Stopped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProxyStatus {
    Created,
    Starting,
    Running,
    Stopped,
}

struct ProxyShared {
    identity: EgressProxyIdentity,
    config: EgressConfig,
    policy: Mutex<EgressPolicy>,
    credentials: Arc<EgressCredentialStore>,
    ca: Mutex<Option<Arc<EphemeralEgressCa>>>,
    cert_cache: Mutex<Option<Arc<CertificateCache>>>,
    resolver: Arc<dyn EgressResolver>,
    upstream: Arc<dyn EgressUpstream>,
    listener_alive: AtomicBool,
}

impl fmt::Debug for ProxyShared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyShared")
            .field("identity", &self.identity)
            .field("config", &self.config)
            .field("credentials", &self.credentials)
            .finish()
    }
}

struct ProxyControl {
    status: ProxyStatus,
    shutdown: Option<watch::Sender<bool>>,
    task: Option<JoinHandle<()>>,
    addr: Option<SocketAddr>,
}

/// One session-scoped egress proxy. Dropping the session clears secrets and stops its listener.
pub struct EgressProxySession {
    shared: Arc<ProxyShared>,
    control: Mutex<ProxyControl>,
}

impl fmt::Debug for EgressProxySession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EgressProxySession")
            .field("shared", &self.shared)
            .field(
                "addr",
                &self.control.lock().ok().and_then(|control| control.addr),
            )
            .finish()
    }
}

impl EgressProxySession {
    /// Creates a proxy session using the system DNS resolver and verified reqwest transport.
    pub fn new(
        identity: EgressProxyIdentity,
        config: EgressConfig,
    ) -> Result<Self, EgressProxyError> {
        Self::new_with_parts(
            identity,
            config,
            Arc::new(SystemEgressResolver),
            Arc::new(ReqwestUpstream),
        )
    }

    pub(crate) fn new_with_resolver(
        identity: EgressProxyIdentity,
        config: EgressConfig,
        resolver: Arc<dyn EgressResolver>,
    ) -> Result<Self, EgressProxyError> {
        Self::new_with_parts(identity, config, resolver, Arc::new(ReqwestUpstream))
    }

    /// Creates a proxy session with injected resolver and upstream transport seams.
    pub fn new_with_dependencies(
        identity: EgressProxyIdentity,
        config: EgressConfig,
        resolver: Arc<dyn EgressResolver>,
        upstream: Arc<dyn EgressUpstream>,
    ) -> Result<Self, EgressProxyError> {
        Self::new_with_parts(identity, config, resolver, upstream)
    }

    fn new_with_parts(
        identity: EgressProxyIdentity,
        config: EgressConfig,
        resolver: Arc<dyn EgressResolver>,
        upstream: Arc<dyn EgressUpstream>,
    ) -> Result<Self, EgressProxyError> {
        config.validate()?;
        ma_tls::ensure_crypto_provider();
        let now = EphemeralEgressCa::now_unix()?;
        let ca = Arc::new(EphemeralEgressCa::generate(config.ca_validity, now)?);
        let cert_cache = Arc::new(CertificateCache::new(Arc::clone(&ca)));
        let scope = EgressCredentialScope {
            session_id: identity.session_id.clone(),
            work_id: identity.work_id.clone(),
            claim_generation: identity.claim_generation,
        };
        let shared = Arc::new(ProxyShared {
            identity,
            policy: Mutex::new(config.policy()),
            config,
            credentials: Arc::new(EgressCredentialStore::new(scope)),
            ca: Mutex::new(Some(ca)),
            cert_cache: Mutex::new(Some(cert_cache)),
            resolver,
            upstream,
            listener_alive: AtomicBool::new(false),
        });
        Ok(Self {
            shared,
            control: Mutex::new(ProxyControl {
                status: ProxyStatus::Created,
                shutdown: None,
                task: None,
                addr: None,
            }),
        })
    }

    /// Identity bound to this listener.
    #[must_use]
    pub fn identity(&self) -> &EgressProxyIdentity {
        &self.shared.identity
    }

    /// Bound listener address while running.
    #[must_use]
    pub fn local_addr(&self) -> Option<SocketAddr> {
        if self.shared.listener_alive.load(Ordering::SeqCst) {
            self.lock_control().addr
        } else {
            None
        }
    }

    /// Proxy URL suitable for `HTTPS_PROXY`.
    #[must_use]
    pub fn proxy_url(&self) -> Option<String> {
        self.local_addr().map(|addr| format!("http://{addr}"))
    }

    /// Whether the listener is running and accepting traffic.
    #[must_use]
    pub fn is_running(&self) -> bool {
        self.lock_control().status == ProxyStatus::Running
            && self.shared.listener_alive.load(Ordering::SeqCst)
    }

    /// Number of credentials currently held in proxy memory.
    #[must_use]
    pub fn credential_count(&self) -> usize {
        self.shared.credentials.len()
    }

    /// Drops every credential held in proxy memory (for example on claim rotation or lease loss).
    pub fn clear_credentials(&self) {
        self.shared.credentials.clear();
    }

    /// Public CA certificate in PEM form. Never exposes private key material.
    pub fn ca_pem(&self) -> Result<String, EgressProxyError> {
        let ca = self.lock_ca();
        let Some(ca) = ca.as_ref() else {
            return Err(EgressProxyError::Stopped);
        };
        Ok(ca.cert_pem())
    }

    /// Public CA certificate DER.
    pub fn ca_der(&self) -> Result<Vec<u8>, EgressProxyError> {
        let ca = self.lock_ca();
        let Some(ca) = ca.as_ref() else {
            return Err(EgressProxyError::Stopped);
        };
        Ok(ca.cert_der().to_vec())
    }

    /// Adds an exact destination binding and stores its secret in proxy memory.
    pub fn register_credential(
        &self,
        host: &str,
        port: u16,
        binding: CredentialBinding,
        secret: SecretString,
    ) -> Result<(), EgressProxyError> {
        {
            let control = self.lock_control();
            if matches!(control.status, ProxyStatus::Stopped) {
                return Err(EgressProxyError::Stopped);
            }
        }
        let entry = EgressAllowEntry::new(host, port)?;
        {
            let mut policy = self.lock_policy();
            policy.allow_entry(entry.clone());
            policy.bind_credential(entry, binding.clone())?;
        }
        self.shared
            .credentials
            .insert(&binding, secret)
            .map_err(|_| EgressProxyError::CredentialUnavailable)
    }

    /// Starts the dedicated per-session listener on `bind_addr`.
    pub async fn start_on(&self, bind_addr: SocketAddr) -> Result<SocketAddr, EgressProxyError> {
        {
            let mut control = self.lock_control();
            match control.status {
                ProxyStatus::Created => control.status = ProxyStatus::Starting,
                ProxyStatus::Starting | ProxyStatus::Running => {
                    return Err(EgressProxyError::AlreadyStarted);
                }
                ProxyStatus::Stopped => return Err(EgressProxyError::Stopped),
            }
        }
        let listener = match tokio::net::TcpListener::bind(bind_addr).await {
            Ok(listener) => listener,
            Err(_) => {
                let mut control = self.lock_control();
                control.status = ProxyStatus::Created;
                return Err(EgressProxyError::Bind);
            }
        };
        let addr = match listener.local_addr() {
            Ok(addr) => addr,
            Err(_) => {
                let mut control = self.lock_control();
                control.status = ProxyStatus::Created;
                return Err(EgressProxyError::Bind);
            }
        };
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let shared = Arc::clone(&self.shared);
        shared.listener_alive.store(true, Ordering::SeqCst);
        let task = tokio::spawn(async move {
            run_listener(shared, listener, shutdown_rx).await;
        });
        let mut control = self.lock_control();
        if control.status != ProxyStatus::Starting {
            drop(control);
            let _ = shutdown_tx.send(true);
            task.abort();
            return Err(EgressProxyError::Stopped);
        }
        control.status = ProxyStatus::Running;
        control.shutdown = Some(shutdown_tx);
        control.task = Some(task);
        control.addr = Some(addr);
        Ok(addr)
    }

    /// Stops the listener and drops the CA, certificates, and all credential material.
    pub async fn shutdown(&self) -> Result<(), EgressProxyError> {
        let (sender, task) = {
            let mut control = self.lock_control();
            if control.status == ProxyStatus::Stopped {
                return Ok(());
            }
            control.status = ProxyStatus::Stopped;
            control.addr = None;
            self.shared.listener_alive.store(false, Ordering::SeqCst);
            (control.shutdown.take(), control.task.take())
        };
        if let Some(sender) = sender {
            let _ = sender.send(true);
        }
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        self.clear_secrets();
        Ok(())
    }

    fn clear_secrets(&self) {
        self.shared.credentials.clear();
        let mut cert_cache = lock_or_recover(&self.shared.cert_cache);
        if let Some(cache) = cert_cache.take() {
            cache.clear();
        }
        let mut ca = lock_or_recover(&self.shared.ca);
        *ca = None;
    }

    fn lock_control(&self) -> std::sync::MutexGuard<'_, ProxyControl> {
        self.control
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn lock_policy(&self) -> std::sync::MutexGuard<'_, EgressPolicy> {
        lock_or_recover(&self.shared.policy)
    }

    fn lock_ca(&self) -> std::sync::MutexGuard<'_, Option<Arc<EphemeralEgressCa>>> {
        lock_or_recover(&self.shared.ca)
    }
}

impl Drop for EgressProxySession {
    fn drop(&mut self) {
        let control = self
            .control
            .get_mut()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(sender) = control.shutdown.take() {
            let _ = sender.send(true);
        }
        if let Some(task) = control.task.take() {
            task.abort();
        }
        self.shared.listener_alive.store(false, Ordering::SeqCst);
        self.shared.credentials.clear();
        if let Ok(mut cert_cache) = self.shared.cert_cache.lock()
            && let Some(cache) = cert_cache.take()
        {
            cache.clear();
        }
        if let Ok(mut ca) = self.shared.ca.lock() {
            *ca = None;
        }
    }
}

fn lock_or_recover<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

async fn run_listener(
    shared: Arc<ProxyShared>,
    listener: tokio::net::TcpListener,
    mut shutdown: watch::Receiver<bool>,
) {
    let semaphore = Arc::new(tokio::sync::Semaphore::new(shared.config.max_connections));
    let mut tasks = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            () = wait_shutdown(&mut shutdown) => break,
            Some(joined) = tasks.join_next(), if !tasks.is_empty() => {
                if joined.is_err() {
                    warn!(work_id = %shared.identity.work_id, "egress proxy connection task failed");
                }
            }
            accepted = listener.accept() => {
                let Ok((stream, _peer)) = accepted else {
                    warn!(work_id = %shared.identity.work_id, "egress proxy listener accept failed");
                    break;
                };
                let Ok(permit) = Arc::clone(&semaphore).try_acquire_owned() else {
                    warn!(work_id = %shared.identity.work_id, denial_reason = "connection_limit", "egress request denied");
                    continue;
                };
                let shared = Arc::clone(&shared);
                let timeout = shared.config.request_timeout;
                tasks.spawn(async move {
                    let _permit = permit;
                    if tokio::time::timeout(timeout, connection::handle_connection(shared, stream))
                        .await
                        .is_err()
                    {
                        info!(denial_reason = "request_timeout", "egress request timed out");
                    }
                });
            }
        }
    }
    shared.listener_alive.store(false, Ordering::SeqCst);
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    drop(listener);
}

async fn wait_shutdown(shutdown: &mut watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        if shutdown.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}
