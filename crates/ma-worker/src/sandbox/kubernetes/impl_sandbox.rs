// SPDX-License-Identifier: Apache-2.0

//! `Sandbox` trait implementation for the Kubernetes Pod provider.

use std::path::{Path, PathBuf};

use async_trait::async_trait;
use serde_json::Value;
use tokio::sync::watch;

use super::super::contract::{
    Sandbox, SandboxBindingState, SandboxCapabilities, SandboxError, ToolExecution,
};
use super::super::local::LocalSandbox;
use super::super::mounts::remove_directory_if_exists;
use super::super::session::SessionContainerLabels;
use super::KubernetesPodSandbox;

#[async_trait]
impl Sandbox for KubernetesPodSandbox {
    async fn write_file(&self, path: &str, bytes: &[u8]) -> Result<(), SandboxError> {
        <LocalSandbox as Sandbox>::write_file(&self.local, path, bytes).await
    }

    async fn execute(
        &self,
        tool: &str,
        input: &Value,
        stop: &mut watch::Receiver<bool>,
    ) -> ToolExecution {
        if *stop.borrow() {
            return ToolExecution::error("tool execution cancelled");
        }
        if tool == "bash" {
            self.bash_tool(input, stop).await
        } else {
            self.local.execute_tool(tool, input, stop).await
        }
    }

    async fn cleanup_containers(&self) -> Result<(), SandboxError> {
        self.release_pod().await
    }

    async fn cleanup(&self) -> Result<(), SandboxError> {
        let pod_result = self.release_pod().await;
        let local_result = <LocalSandbox as Sandbox>::cleanup(&self.local).await;
        let mirror_result = remove_directory_if_exists(&self.mirror_root).await;
        pod_result?;
        local_result?;
        mirror_result
    }

    fn workdir(&self) -> &Path {
        self.local.workdir()
    }

    fn instance_identity(&self) -> Option<String> {
        self.pod_identity
            .lock()
            .ok()
            .and_then(|identity| identity.clone())
    }

    async fn verify_binding(&self) -> Result<SandboxBindingState, SandboxError> {
        let workspace = self.local.verify_binding().await?;
        if !matches!(workspace, SandboxBindingState::Ready { .. }) {
            return Ok(workspace);
        }
        let binding = {
            let name = self.pod_name();
            let identity = self
                .pod_identity
                .lock()
                .ok()
                .and_then(|identity| identity.clone());
            name.zip(identity)
        };
        let Some((name, expected)) = binding else {
            return Ok(SandboxBindingState::Ready {
                identity: self.local.instance_identity().unwrap_or_default(),
            });
        };
        match self.manager.inspect_binding(&name).await? {
            None => Ok(SandboxBindingState::Missing),
            Some(info)
                if info.running
                    && SessionContainerLabels::from_labels(&info.labels)
                        .ok()
                        .as_ref()
                        == Some(&self.labels) =>
            {
                let actual = format!("{}:{}", info.uid, info.generation);
                if actual == expected {
                    Ok(SandboxBindingState::Ready { identity: actual })
                } else {
                    Ok(SandboxBindingState::Replaced { expected, actual })
                }
            }
            Some(_) => Ok(SandboxBindingState::Missing),
        }
    }

    fn capabilities(&self) -> SandboxCapabilities {
        SandboxCapabilities::container()
    }

    async fn prepare_mount_target(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        LocalSandbox::prepare_mount_target(&self.local, raw).await
    }

    async fn register_read_only_root(&self, raw: &str) -> Result<(), SandboxError> {
        self.register_pod_read_only_root(raw).await
    }

    async fn resolve_mount_root(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        LocalSandbox::resolve_mount_root(&self.local, raw).await
    }

    async fn ensure_mount_root(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        LocalSandbox::ensure_mount_root(&self.local, raw).await
    }

    fn list_memory_files(&self, root: &Path) -> Result<Vec<(String, PathBuf)>, SandboxError> {
        <LocalSandbox as Sandbox>::list_memory_files(&self.local, root)
    }

    async fn read_file_no_follow(&self, path: &Path, max_bytes: usize) -> std::io::Result<Vec<u8>> {
        LocalSandbox::read_file_no_follow(path, max_bytes).await
    }

    async fn remove_mount_target(&self, target: &Path) -> Result<(), SandboxError> {
        LocalSandbox::remove_mount_target(&self.local, target).await
    }

    fn resolve_logical_path(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        LocalSandbox::resolve_logical_path(&self.local, raw)
    }
}
