// SPDX-License-Identifier: Apache-2.0

//! Test doubles for the worker suite.
//!
//! These fakes isolate the sandbox provider so worker protocol and lifecycle behavior can be
//! observed without executing anything. They are not evidence of sandbox isolation fidelity; the
//! public conformance suite under `crates/ma-worker/tests/sandbox_conformance.rs` covers that.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use tokio::sync::watch;

use crate::sandbox::{
    HYDRATION_MARKER_PATH, ReapedSandbox, Sandbox, SandboxBindingState, SandboxCapabilities,
    SandboxError, SandboxFactory, SandboxIsolation, SessionClaim, ToolExecution,
    normalize_logical_path,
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

    fn workdir(&self) -> &Path {
        Path::new(".")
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
    pub(super) execution: Arc<Mutex<ToolExecution>>,
    pub(super) files: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    pub(super) read_only_roots: Arc<Mutex<Vec<String>>>,
    pub(super) verify_override: Arc<Mutex<Option<SandboxBindingState>>>,
    pub(super) cleanup_failures: Arc<AtomicUsize>,
    pub(super) panic_on_execute: Arc<AtomicBool>,
    pub(super) execute_gate: Arc<Mutex<Option<Arc<tokio::sync::Semaphore>>>>,
    pub(super) execute_started: Arc<tokio::sync::Notify>,
    pub(super) identity: String,
}

impl FakeSandbox {
    pub(super) fn with_execution(root: impl Into<PathBuf>, execution: ToolExecution) -> Self {
        Self {
            root: root.into(),
            capabilities: SandboxCapabilities::local(),
            cleaned: Arc::new(AtomicBool::new(false)),
            cleanup_calls: Arc::new(AtomicUsize::new(0)),
            container_cleanup_calls: Arc::new(AtomicUsize::new(0)),
            executed: Arc::new(Mutex::new(Vec::new())),
            execution: Arc::new(Mutex::new(execution)),
            files: Arc::new(Mutex::new(BTreeMap::new())),
            read_only_roots: Arc::new(Mutex::new(Vec::new())),
            verify_override: Arc::new(Mutex::new(None)),
            cleanup_failures: Arc::new(AtomicUsize::new(0)),
            panic_on_execute: Arc::new(AtomicBool::new(false)),
            execute_gate: Arc::new(Mutex::new(None)),
            execute_started: Arc::new(tokio::sync::Notify::new()),
            identity: "fake-instance".to_owned(),
        }
    }

    /// Executed tool calls as `tool <command>` labels, in execution order.
    pub(super) fn executed(&self) -> Vec<String> {
        self.executed.lock().expect("executed lock").clone()
    }

    pub(super) fn file(&self, path: &str) -> Option<Vec<u8>> {
        self.files
            .lock()
            .expect("files lock")
            .get(path.trim_start_matches('/'))
            .cloned()
    }

    pub(super) fn set_verify(&self, state: Option<SandboxBindingState>) {
        *self.verify_override.lock().expect("verify lock") = state;
    }

    fn relative(&self, path: &Path) -> Option<String> {
        path.strip_prefix(&self.root)
            .ok()
            .map(|relative| relative.to_string_lossy().replace('\\', "/"))
    }
}

#[async_trait::async_trait]
impl Sandbox for FakeSandbox {
    async fn write_file(&self, path: &str, bytes: &[u8]) -> Result<(), SandboxError> {
        let (_, display) = normalize_logical_path(path).map_err(SandboxError::InvalidPath)?;
        self.files
            .lock()
            .expect("files lock")
            .insert(display, bytes.to_vec());
        Ok(())
    }

    fn instance_identity(&self) -> Option<String> {
        Some(self.identity.clone())
    }

    async fn verify_binding(&self) -> Result<SandboxBindingState, SandboxError> {
        if let Some(state) = self.verify_override.lock().expect("verify lock").clone() {
            return Ok(state);
        }
        let hydrated = self
            .files
            .lock()
            .expect("files lock")
            .contains_key(HYDRATION_MARKER_PATH);
        if hydrated {
            Ok(SandboxBindingState::Ready {
                identity: self.identity.clone(),
            })
        } else {
            Ok(SandboxBindingState::Incomplete)
        }
    }

    async fn execute(
        &self,
        tool: &str,
        input: &Value,
        _stop: &mut watch::Receiver<bool>,
    ) -> ToolExecution {
        if self.panic_on_execute.swap(false, Ordering::SeqCst) {
            panic!("mock sandbox tool panic");
        }
        let detail = input
            .get("command")
            .and_then(Value::as_str)
            .unwrap_or_default();
        self.executed
            .lock()
            .expect("executed lock")
            .push(format!("{tool} {detail}"));
        self.execute_started.notify_one();
        let gate = self.execute_gate.lock().expect("execute gate lock").clone();
        if let Some(gate) = gate
            && let Ok(permit) = gate.acquire().await
        {
            permit.forget();
        }
        self.execution.lock().expect("execution lock").clone()
    }

    async fn cleanup(&self) -> Result<(), SandboxError> {
        let failed = self
            .cleanup_failures
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok();
        if failed {
            return Err(SandboxError::Rejected("mock cleanup failure".to_owned()));
        }
        self.cleaned.store(true, Ordering::SeqCst);
        self.cleanup_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn cleanup_containers(&self) -> Result<(), SandboxError> {
        self.container_cleanup_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn workdir(&self) -> &Path {
        &self.root
    }

    fn capabilities(&self) -> SandboxCapabilities {
        self.capabilities
    }

    async fn register_read_only_root(&self, raw: &str) -> Result<(), SandboxError> {
        let (_, display) = normalize_logical_path(raw).map_err(SandboxError::InvalidPath)?;
        self.read_only_roots
            .lock()
            .expect("read only lock")
            .push(display);
        Ok(())
    }

    fn resolve_logical_path(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        let (_, display) = normalize_logical_path(raw).map_err(SandboxError::InvalidPath)?;
        Ok((self.root.join(&display), display))
    }

    async fn resolve_mount_root(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        self.resolve_logical_path(raw)
    }

    async fn ensure_mount_root(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        self.resolve_logical_path(raw)
    }

    async fn prepare_mount_target(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        self.resolve_logical_path(raw)
    }

    async fn remove_mount_target(&self, target: &Path) -> Result<(), SandboxError> {
        let Some(relative) = self.relative(target) else {
            return Ok(());
        };
        self.files
            .lock()
            .expect("files lock")
            .retain(|path, _| path != &relative && !path.starts_with(&format!("{relative}/")));
        Ok(())
    }

    fn list_memory_files(&self, root: &Path) -> Result<Vec<(String, PathBuf)>, SandboxError> {
        let prefix = self
            .relative(root)
            .map(|relative| {
                if relative.is_empty() {
                    String::new()
                } else {
                    format!("{relative}/")
                }
            })
            .unwrap_or_default();
        let files = self.files.lock().expect("files lock");
        let mut listed = Vec::new();
        for path in files.keys() {
            let Some(relative) = path.strip_prefix(&prefix) else {
                continue;
            };
            if !relative.is_empty() {
                listed.push((relative.to_owned(), root.join(relative)));
            }
        }
        listed.sort();
        Ok(listed)
    }

    async fn read_file_no_follow(&self, path: &Path, max_bytes: usize) -> std::io::Result<Vec<u8>> {
        let Some(relative) = self.relative(path) else {
            return Err(std::io::ErrorKind::NotFound.into());
        };
        match self.files.lock().expect("files lock").get(&relative) {
            Some(bytes) if bytes.len() <= max_bytes => Ok(bytes.clone()),
            Some(_) => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "file exceeds read limit",
            )),
            None => Err(std::io::ErrorKind::NotFound.into()),
        }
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
    pub(super) sandboxes: Arc<Mutex<Vec<Arc<FakeSandbox>>>>,
    pub(super) claims: Arc<Mutex<Vec<SessionClaim>>>,
    pub(super) reconciled: Arc<Mutex<Vec<String>>>,
    pub(super) reconcile_error: Arc<Mutex<Option<String>>>,
    pub(super) reaped: Arc<AtomicUsize>,
    pub(super) reaper_reports: Arc<Mutex<Vec<ReapedSandbox>>>,
    pub(super) shutdowns: Arc<AtomicUsize>,
    pub(super) idle_interval: Option<Duration>,
    pub(super) execution: Arc<Mutex<ToolExecution>>,
    pub(super) verify_override: Arc<Mutex<Option<SandboxBindingState>>>,
    pub(super) cleanup_failures: Arc<AtomicUsize>,
    pub(super) panic_on_execute: Arc<AtomicBool>,
    pub(super) execute_gate: Arc<Mutex<Option<Arc<tokio::sync::Semaphore>>>>,
    pub(super) execute_started: Arc<tokio::sync::Notify>,
    pub(super) create_failures: Arc<AtomicUsize>,
    identity_seq: Arc<AtomicU64>,
}

impl FakeSandboxFactory {
    pub(super) fn set_execution(&self, execution: ToolExecution) {
        *self.execution.lock().expect("execution lock") = execution;
    }

    pub(super) fn queue_reaper_report(&self, report: ReapedSandbox) {
        self.reaper_reports
            .lock()
            .expect("reaper reports lock")
            .push(report);
    }

    pub(super) fn fail_cleanup_times(&self, failures: usize) {
        self.cleanup_failures.store(failures, Ordering::SeqCst);
    }

    pub(super) fn set_panic_on_execute(&self, panic: bool) {
        self.panic_on_execute.store(panic, Ordering::SeqCst);
    }

    pub(super) fn block_execution(&self, permit_count: usize) -> Arc<tokio::sync::Semaphore> {
        let gate = Arc::new(tokio::sync::Semaphore::new(permit_count));
        *self.execute_gate.lock().expect("execute gate lock") = Some(Arc::clone(&gate));
        gate
    }

    pub(super) fn fail_create_times(&self, failures: usize) {
        self.create_failures.store(failures, Ordering::SeqCst);
    }

    pub(super) fn sandboxes(&self) -> Vec<Arc<FakeSandbox>> {
        self.sandboxes.lock().expect("sandboxes lock").clone()
    }
}

#[async_trait::async_trait]
impl SandboxFactory for FakeSandboxFactory {
    async fn create(&self, root: PathBuf) -> Result<Arc<dyn Sandbox>, SandboxError> {
        let failed = self
            .create_failures
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok();
        if failed {
            return Err(SandboxError::Rejected("provider quota exceeded".to_owned()));
        }
        self.created.fetch_add(1, Ordering::SeqCst);
        *self.last_root.lock().expect("last root lock") = Some(root.clone());
        let sequence = self.identity_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let sandbox = Arc::new(FakeSandbox {
            root: root.clone(),
            capabilities: self.capabilities,
            cleaned: Arc::clone(&self.cleaned),
            cleanup_calls: Arc::clone(&self.cleanup_calls),
            container_cleanup_calls: Arc::clone(&self.container_cleanup_calls),
            executed: Arc::new(Mutex::new(Vec::new())),
            execution: Arc::clone(&self.execution),
            files: Arc::new(Mutex::new(BTreeMap::new())),
            read_only_roots: Arc::new(Mutex::new(Vec::new())),
            verify_override: Arc::clone(&self.verify_override),
            cleanup_failures: Arc::clone(&self.cleanup_failures),
            panic_on_execute: Arc::clone(&self.panic_on_execute),
            execute_gate: Arc::clone(&self.execute_gate),
            execute_started: Arc::clone(&self.execute_started),
            identity: format!("fake-instance-{sequence}"),
        });
        *self.last_sandbox.lock().expect("last sandbox lock") = Some(Arc::clone(&sandbox));
        self.sandboxes
            .lock()
            .expect("sandboxes lock")
            .push(Arc::clone(&sandbox));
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

    async fn reap_idle(&self) -> Result<Vec<ReapedSandbox>, SandboxError> {
        self.reaped.fetch_add(1, Ordering::SeqCst);
        let reports =
            std::mem::take(&mut *self.reaper_reports.lock().expect("reaper reports lock"));
        Ok(reports)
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
        sandboxes: Arc::new(Mutex::new(Vec::new())),
        claims: Arc::new(Mutex::new(Vec::new())),
        reconciled: Arc::new(Mutex::new(Vec::new())),
        reconcile_error: Arc::new(Mutex::new(None)),
        reaped: Arc::new(AtomicUsize::new(0)),
        reaper_reports: Arc::new(Mutex::new(Vec::new())),
        shutdowns: Arc::new(AtomicUsize::new(0)),
        idle_interval: None,
        execution: Arc::new(Mutex::new(ToolExecution::error("unsupported"))),
        verify_override: Arc::new(Mutex::new(None)),
        cleanup_failures: Arc::new(AtomicUsize::new(0)),
        panic_on_execute: Arc::new(AtomicBool::new(false)),
        execute_gate: Arc::new(Mutex::new(None)),
        execute_started: Arc::new(tokio::sync::Notify::new()),
        create_failures: Arc::new(AtomicUsize::new(0)),
        identity_seq: Arc::new(AtomicU64::new(0)),
    });
    (factory, created, cleaned)
}
