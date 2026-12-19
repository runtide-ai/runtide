// SPDX-License-Identifier: Apache-2.0

//! Test doubles for the worker suite.
//!
//! These fakes isolate the sandbox provider so worker protocol and lifecycle behavior can be
//! observed without executing anything. They are not evidence of sandbox isolation fidelity; the
//! public conformance suite under `crates/ma-worker/tests/sandbox_conformance.rs` covers that.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::Value;
use tokio::sync::watch;

use std::time::Duration;

use crate::sandbox::{
    Sandbox, SandboxCapabilities, SandboxError, SandboxFactory, SandboxIsolation, SessionClaim,
    ToolExecution,
};

/// Sandbox whose tool execution never returns, so cancellation can be observed.
pub(super) struct HangingSandbox {
    pub(super) started: Arc<tokio::sync::Notify>,
}

#[async_trait::async_trait]
impl Sandbox for HangingSandbox {
    async fn write_file(&self, _path: &str, _bytes: &[u8]) -> Result<(), SandboxError> {
        Ok(())
    }

    async fn execute(
        &self,
        _tool: &str,
        _input: &Value,
        _stop: &mut watch::Receiver<bool>,
    ) -> ToolExecution {
        self.started.notify_one();
        std::future::pending::<ToolExecution>().await
    }

    async fn cleanup(&self) -> Result<(), SandboxError> {
        Ok(())
    }

    fn workdir(&self) -> &std::path::Path {
        std::path::Path::new(".")
    }
}

/// Sandbox that answers tool calls with a canned result and records what it was asked to run.
pub(super) struct FakeSandbox {
    pub(super) root: PathBuf,
    pub(super) capabilities: SandboxCapabilities,
    pub(super) cleaned: Arc<AtomicBool>,
    pub(super) cleanup_calls: Arc<AtomicUsize>,
    pub(super) container_cleanup_calls: Arc<AtomicUsize>,
    pub(super) executed: Arc<Mutex<Vec<String>>>,
    pub(super) execution: ToolExecution,
}

impl FakeSandbox {
    pub(super) fn at(root: impl Into<PathBuf>) -> Self {
        Self::with_execution(root, ToolExecution::error("unsupported"))
    }

    pub(super) fn with_execution(root: impl Into<PathBuf>, execution: ToolExecution) -> Self {
        Self {
            root: root.into(),
            capabilities: SandboxCapabilities::local(),
            cleaned: Arc::new(AtomicBool::new(false)),
            cleanup_calls: Arc::new(AtomicUsize::new(0)),
            container_cleanup_calls: Arc::new(AtomicUsize::new(0)),
            executed: Arc::new(Mutex::new(Vec::new())),
            execution,
        }
    }

    /// Executed tool calls as `tool <command>` labels, in execution order.
    pub(super) fn executed(&self) -> Vec<String> {
        self.executed.lock().expect("executed lock").clone()
    }
}

#[async_trait::async_trait]
impl Sandbox for FakeSandbox {
    async fn write_file(&self, _path: &str, _bytes: &[u8]) -> Result<(), SandboxError> {
        Ok(())
    }

    async fn execute(
        &self,
        tool: &str,
        input: &Value,
        _stop: &mut watch::Receiver<bool>,
    ) -> ToolExecution {
        let detail = input
            .get("command")
            .and_then(Value::as_str)
            .unwrap_or_default();
        self.executed
            .lock()
            .expect("executed lock")
            .push(format!("{tool} {detail}"));
        self.execution.clone()
    }

    async fn cleanup(&self) -> Result<(), SandboxError> {
        self.cleaned.store(true, Ordering::SeqCst);
        self.cleanup_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn cleanup_containers(&self) -> Result<(), SandboxError> {
        self.container_cleanup_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn workdir(&self) -> &std::path::Path {
        &self.root
    }

    fn capabilities(&self) -> SandboxCapabilities {
        self.capabilities
    }
}

#[derive(Clone)]
pub(super) struct FakeSandboxFactory {
    pub(super) capabilities: SandboxCapabilities,
    pub(super) created: Arc<AtomicUsize>,
    pub(super) cleaned: Arc<AtomicBool>,
    pub(super) cleanup_calls: Arc<AtomicUsize>,
    pub(super) container_cleanup_calls: Arc<AtomicUsize>,
    pub(super) last_root: Arc<Mutex<Option<PathBuf>>>,
    pub(super) last_sandbox: Arc<Mutex<Option<Arc<FakeSandbox>>>>,
    pub(super) claims: Arc<Mutex<Vec<SessionClaim>>>,
    pub(super) reconciled: Arc<Mutex<Vec<String>>>,
    pub(super) reconcile_error: Arc<Mutex<Option<String>>>,
    pub(super) reaped: Arc<AtomicUsize>,
    pub(super) shutdowns: Arc<AtomicUsize>,
    pub(super) idle_interval: Option<Duration>,
}

#[async_trait::async_trait]
impl SandboxFactory for FakeSandboxFactory {
    async fn create(&self, root: PathBuf) -> Result<Arc<dyn Sandbox>, SandboxError> {
        self.created.fetch_add(1, Ordering::SeqCst);
        *self.last_root.lock().expect("last root lock") = Some(root.clone());
        let sandbox = Arc::new(FakeSandbox {
            root,
            capabilities: self.capabilities,
            cleaned: Arc::clone(&self.cleaned),
            cleanup_calls: Arc::clone(&self.cleanup_calls),
            container_cleanup_calls: Arc::clone(&self.container_cleanup_calls),
            executed: Arc::new(Mutex::new(Vec::new())),
            execution: ToolExecution::error("unsupported"),
        });
        *self.last_sandbox.lock().expect("last sandbox lock") = Some(Arc::clone(&sandbox));
        Ok(sandbox)
    }

    async fn create_for_claim(
        &self,
        root: PathBuf,
        claim: &SessionClaim,
    ) -> Result<Arc<dyn Sandbox>, SandboxError> {
        self.claims.lock().expect("claims lock").push(claim.clone());
        self.create(root).await
    }

    async fn reconcile_startup(&self, worker_id: &str) -> Result<(), SandboxError> {
        self.reconciled
            .lock()
            .expect("reconciled lock")
            .push(worker_id.to_owned());
        if let Some(message) = self
            .reconcile_error
            .lock()
            .expect("reconcile error lock")
            .clone()
        {
            return Err(SandboxError::Rejected(message));
        }
        Ok(())
    }

    async fn reap_idle(&self) -> Result<(), SandboxError> {
        self.reaped.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn shutdown(&self) -> Result<(), SandboxError> {
        self.shutdowns.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn idle_reap_interval(&self) -> Option<Duration> {
        self.idle_interval
    }
}

pub(super) fn production_capabilities() -> SandboxCapabilities {
    SandboxCapabilities {
        isolation: SandboxIsolation::Container,
        read_only_mounts: true,
        resource_limits: true,
        egress_control: true,
        process_tree_cleanup: true,
    }
}

pub(super) fn fake_factory(
    capabilities: SandboxCapabilities,
) -> (Arc<FakeSandboxFactory>, Arc<AtomicUsize>, Arc<AtomicBool>) {
    let created = Arc::new(AtomicUsize::new(0));
    let cleaned = Arc::new(AtomicBool::new(false));
    let factory = Arc::new(FakeSandboxFactory {
        capabilities,
        created: created.clone(),
        cleaned: cleaned.clone(),
        cleanup_calls: Arc::new(AtomicUsize::new(0)),
        container_cleanup_calls: Arc::new(AtomicUsize::new(0)),
        last_root: Arc::new(Mutex::new(None)),
        last_sandbox: Arc::new(Mutex::new(None)),
        claims: Arc::new(Mutex::new(Vec::new())),
        reconciled: Arc::new(Mutex::new(Vec::new())),
        reconcile_error: Arc::new(Mutex::new(None)),
        reaped: Arc::new(AtomicUsize::new(0)),
        shutdowns: Arc::new(AtomicUsize::new(0)),
        idle_interval: None,
    });
    (factory, created, cleaned)
}
