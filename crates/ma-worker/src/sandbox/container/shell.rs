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
    RuntimeShellKiller, ShellChunk, ShellExitFuture, ShellKillRuntime, ShellOutput, ShellProcess,
    ShellSpawned, ShellSpawner, ShellUseGuard, kill_failed_shell_exec,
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

#[async_trait]
impl ShellKillRuntime for dyn ContainerRuntime {
    async fn kill_exec(&self, target: &str, pid_file: &str, timeout: Duration) {
        let _ = ContainerRuntime::kill_exec(self, target, pid_file, timeout).await;
    }
}

#[async_trait]
impl ShellSpawner for ContainerSandbox {
    fn begin_exec(&self) -> ShellUseGuard {
        Arc::clone(&self.manager).begin_exec(&self.labels)
    }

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
                kill_failed_shell_exec(&runtime, &name, &pid_file, cleanup_timeout).await;
                if self.manager.mark_broken_if_unhealthy(&name).await {
                    self.clear_container_if(&name);
                }
                return Err(format!("container exec failed: {error}"));
            }
        };
        let ExecProcess {
            output,
            exit,
            stdin,
        } = process;
        let Some(stdin) = stdin else {
            kill_failed_shell_exec(&runtime, &name, &pid_file, cleanup_timeout).await;
            if self.manager.mark_broken_if_unhealthy(&name).await {
                self.clear_container_if(&name);
            }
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
        let killer = Arc::new(RuntimeShellKiller::new(
            runtime,
            name,
            pid_file,
            cleanup_timeout,
        ));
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
