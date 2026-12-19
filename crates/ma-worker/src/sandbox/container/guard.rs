// SPDX-License-Identifier: Apache-2.0

//! Drop guards for in-flight container execs.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use super::super::session::{SessionContainerLabels, SessionContainerRejectReason};
use super::backend::ContainerRuntime;
use super::session::SessionContainerManager;

/// Kills an in-flight exec process tree if the executing future is dropped without cleanup.
pub(super) struct CancelOnDrop {
    pub(super) runtime: Arc<dyn ContainerRuntime>,
    pub(super) container: String,
    pub(super) pid_file: String,
    pub(super) cleanup_timeout: Duration,
    pub(super) armed: bool,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let runtime = Arc::clone(&self.runtime);
        let container = self.container.clone();
        let pid_file = self.pid_file.clone();
        let timeout = self.cleanup_timeout;
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = tokio::time::timeout(
                    timeout,
                    runtime.kill_exec(&container, &pid_file, timeout),
                )
                .await;
            });
        }
    }
}

/// Guard that keeps a container marked as executing for its lifetime.
pub(super) struct ExecActivityGuard {
    manager: Arc<SessionContainerManager>,
    name: String,
}

impl ExecActivityGuard {
    pub(super) fn new(manager: Arc<SessionContainerManager>, name: impl Into<String>) -> Self {
        let name = name.into();
        manager.begin_exec(&name);
        Self { manager, name }
    }
}

impl Drop for ExecActivityGuard {
    fn drop(&mut self) {
        self.manager.end_exec(&self.name);
    }
}

pub(super) fn labels_equal(
    labels: &BTreeMap<String, String>,
    expected: &SessionContainerLabels,
) -> bool {
    SessionContainerLabels::from_labels(labels).ok().as_ref() == Some(expected)
}

pub(super) fn reject_message(reason: SessionContainerRejectReason) -> String {
    match reason {
        SessionContainerRejectReason::RuntimeUnavailable => {
            "container runtime unavailable; session container admission rejected".to_owned()
        }
        SessionContainerRejectReason::EgressProxyUnavailable => {
            "egress proxy unavailable; session container admission rejected".to_owned()
        }
        SessionContainerRejectReason::ContainerQuotaExceeded => {
            "per-worker session container quota exceeded; admission rejected".to_owned()
        }
    }
}

pub(super) type ClaimKey = (String, String, u64);

pub(super) fn key_for(labels: &SessionContainerLabels) -> ClaimKey {
    (
        labels.worker_id().to_owned(),
        labels.work_id().to_owned(),
        labels.claim_generation(),
    )
}
