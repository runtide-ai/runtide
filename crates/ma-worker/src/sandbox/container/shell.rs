// SPDX-License-Identifier: Apache-2.0

//! Container persistent bash shell: long-lived `exec -i` with a pid-file kill handle.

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
use super::ContainerSandbox;
use super::backend::{ContainerRuntime, ExecChunk, ExecProcess, ExecSpec};
use super::spec;

impl ContainerSandbox {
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

struct ContainerShellKiller {
    runtime: Arc<dyn ContainerRuntime>,
    container: String,
    pid_file: String,
    timeout: Duration,
}

#[async_trait]
impl ShellKiller for ContainerShellKiller {
    async fn kill(&self) {
        let _ = tokio::time::timeout(
            self.timeout,
            self.runtime
                .kill_exec(&self.container, &self.pid_file, self.timeout),
        )
        .await;
    }

    fn kill_now(&self) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let runtime = Arc::clone(&self.runtime);
        let container = self.container.clone();
        let pid_file = self.pid_file.clone();
        let timeout = self.timeout;
        handle.spawn(async move {
            let _ =
                tokio::time::timeout(timeout, runtime.kill_exec(&container, &pid_file, timeout))
                    .await;
        });
    }
}

#[async_trait]
impl ShellSpawner for ContainerSandbox {
    async fn spawn_shell(&self) -> Result<ShellSpawned, String> {
        let name = self
            .ensure_session_container()
            .await
            .map_err(|error| format!("container setup failed: {error}"))?;
        let pid_file = format!("/tmp/.runtide-shell-{}.pid", uuid::Uuid::now_v7().simple());
        let exec_spec = ExecSpec::shell(
            name.clone(),
            self.runtime_user.clone(),
            spec::CONTAINER_WORKDIR,
            spec::container_environment(),
            &pid_file,
        );
        let runtime = self.manager.runtime_arc();
        let cleanup_timeout = self.manager.cleanup_timeout();
        let process = match runtime.start_exec(&exec_spec).await {
            Ok(process) => process,
            Err(error) => {
                let _ = tokio::time::timeout(
                    cleanup_timeout,
                    runtime.kill_exec(&name, &pid_file, cleanup_timeout),
                )
                .await;
                self.manager.mark_broken(&name).await;
                self.clear_container_if(&name);
                return Err(format!("container exec failed: {error}"));
            }
        };
        let ExecProcess {
            output,
            exit,
            stdin,
        } = process;
        let Some(stdin) = stdin else {
            let _ = tokio::time::timeout(
                cleanup_timeout,
                runtime.kill_exec(&name, &pid_file, cleanup_timeout),
            )
            .await;
            self.manager.mark_broken(&name).await;
            self.clear_container_if(&name);
            return Err("container exec did not attach stdin".to_owned());
        };
        let output: ShellOutput = Box::pin(output.filter_map(|item| async move {
            match item {
                Ok(ExecChunk::Stdout(bytes)) => Some(Ok(ShellChunk::Stdout(bytes))),
                Ok(ExecChunk::Stderr(bytes)) => Some(Ok(ShellChunk::Stderr(bytes))),
                Err(error) => Some(Err(error.to_string())),
            }
        }));
        let exit: ShellExitFuture = Box::pin(async move {
            exit.await
                .map(|code| i32::try_from(code).unwrap_or(-1))
                .map_err(|error| error.to_string())
        });
        let killer = Arc::new(ContainerShellKiller {
            runtime,
            container: name,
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
