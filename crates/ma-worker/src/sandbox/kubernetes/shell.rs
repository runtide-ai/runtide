// SPDX-License-Identifier: Apache-2.0

//! Kubernetes Pod persistent shell: long-lived `pods/exec` WebSocket with stdin channel.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::StreamExt;
use serde_json::Value;
use tokio::sync::watch;

use super::super::contract::ToolExecution;
use super::super::shell::{
    ShellChunk, ShellExitFuture, ShellKiller, ShellOutput, ShellProcess, ShellSpawned, ShellSpawner,
};
use super::KubernetesPodSandbox;
use super::POD_WORKDIR;
use super::render::sandbox_environment;
use super::runtime::{PodExecChunk, PodExecProcess, PodExecSpec, PodRuntime};

impl KubernetesPodSandbox {
    pub(super) async fn bash_tool(
        &self,
        input: &Value,
        stop: &mut watch::Receiver<bool>,
    ) -> ToolExecution {
        self.shell
            .bash(self, input, self.options.local.bash_timeout_ms, stop)
            .await
    }
}

struct PodShellKiller {
    runtime: Arc<dyn PodRuntime>,
    pod: String,
    pid_file: String,
    timeout: Duration,
}

#[async_trait]
impl ShellKiller for PodShellKiller {
    async fn kill(&self) {
        let _ = tokio::time::timeout(
            self.timeout,
            self.runtime
                .kill_exec(&self.pod, &self.pid_file, self.timeout),
        )
        .await;
    }

    fn kill_now(&self) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let runtime = Arc::clone(&self.runtime);
        let pod = self.pod.clone();
        let pid_file = self.pid_file.clone();
        let timeout = self.timeout;
        handle.spawn(async move {
            let _ =
                tokio::time::timeout(timeout, runtime.kill_exec(&pod, &pid_file, timeout)).await;
        });
    }
}

async fn kill_failed_pod_exec(
    runtime: &Arc<dyn PodRuntime>,
    pod: &str,
    pid_file: &str,
    timeout: Duration,
) {
    let _ = tokio::time::timeout(timeout, runtime.kill_exec(pod, pid_file, timeout)).await;
}

#[async_trait]
impl ShellSpawner for KubernetesPodSandbox {
    async fn spawn_shell(&self) -> Result<ShellSpawned, String> {
        let name = self
            .ensure_pod()
            .await
            .map_err(|error| format!("sandbox pod setup failed: {error}"))?;
        let pid_file = format!("/tmp/.runtide-shell-{}.pid", uuid::Uuid::now_v7().simple());
        let env: Vec<String> = sandbox_environment(POD_WORKDIR)
            .into_iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect();
        let exec_spec = PodExecSpec::shell(name.clone(), POD_WORKDIR, env, &pid_file);
        let runtime = self.manager.runtime_arc();
        let cleanup_timeout = self.manager.cleanup_timeout();
        let process = match runtime.start_exec(&exec_spec).await {
            Ok(process) => process,
            Err(error) => {
                kill_failed_pod_exec(&runtime, &name, &pid_file, cleanup_timeout).await;
                self.manager.mark_broken(&name).await;
                self.clear_pod_if(&name);
                return Err(format!("sandbox exec failed: {error}"));
            }
        };
        let PodExecProcess {
            output,
            exit,
            stdin,
        } = process;
        let Some(stdin) = stdin else {
            kill_failed_pod_exec(&runtime, &name, &pid_file, cleanup_timeout).await;
            self.manager.mark_broken(&name).await;
            self.clear_pod_if(&name);
            return Err("sandbox exec did not attach stdin".to_owned());
        };
        let output: ShellOutput = Box::pin(output.filter_map(|item| async move {
            match item {
                Ok(PodExecChunk::Stdout(bytes)) => Some(Ok(ShellChunk::Stdout(bytes))),
                Ok(PodExecChunk::Stderr(bytes)) => Some(Ok(ShellChunk::Stderr(bytes))),
                Err(error) => Some(Err(error.to_string())),
            }
        }));
        let exit: ShellExitFuture = Box::pin(async move {
            exit.await
                .map(|code| i32::try_from(code).unwrap_or(-1))
                .map_err(|error| error.to_string())
        });
        let killer = Arc::new(PodShellKiller {
            runtime,
            pod: name,
            pid_file,
            timeout: cleanup_timeout,
        });
        Ok(ShellSpawned {
            process: ShellProcess {
                stdin,
                output,
                exit,
            },
            killer,
        })
    }
}
