// SPDX-License-Identifier: Apache-2.0

//! Claimed-work cleanup: release execution containers and optionally remove workdirs.

use secrecy::ExposeSecret;

use crate::client::{WorkItem, WorkerClient, WorkerError};
use crate::sandbox::Sandbox;

use super::Worker;

impl Worker {
    pub(super) async fn cleanup(
        &self,
        client: &WorkerClient,
        work: &WorkItem,
        sandbox: &dyn Sandbox,
        force_stop: bool,
    ) -> Result<(), WorkerError> {
        let mut cleanup_result = Ok(());
        if let Err(error) = sandbox.cleanup_containers().await {
            cleanup_result = Err(error.into());
        }
        if !self.config.keep_workdirs
            && let Err(error) = sandbox.cleanup().await
            && cleanup_result.is_ok()
        {
            cleanup_result = Err(error.into());
        }
        if force_stop {
            let _ = client
                .stop_work(
                    &self.config.environment_id,
                    &work.id,
                    work.session_token.expose_secret(),
                    true,
                )
                .await;
        }
        cleanup_result
    }
}
