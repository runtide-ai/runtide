// SPDX-License-Identifier: Apache-2.0

//! One poll/claim loop per worker process and bounded process shutdown.

use std::time::Duration;

use secrecy::ExposeSecret;
use tokio::sync::watch;
use tracing::warn;

use crate::client::{WorkItem, WorkerClient, WorkerError};

use super::attachment::{AttachmentManager, PollReservation};
use super::{Worker, sleep_or_stop, wait_for_true};

pub(crate) const SHUTDOWN_ATTACHMENT_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
const POLL_EMPTY_BACKOFF: Duration = Duration::from_millis(50);
const POLL_ERROR_BACKOFF: Duration = Duration::from_millis(500);

impl Worker {
    pub(super) async fn run_poll_loop(
        &self,
        client: &WorkerClient,
        manager: AttachmentManager,
        shutdown: watch::Receiver<bool>,
    ) -> Result<(), WorkerError> {
        loop {
            if *shutdown.borrow() {
                break;
            }
            let Some(reservation) = wait_for_poll_slot(&manager, &shutdown).await else {
                break;
            };
            let poll = client.poll_work(
                &self.config.environment_id,
                self.config.environment_key.expose_secret(),
                &self.config.worker_id,
                self.config.poll_block_ms,
                self.config.reclaim_older_than_ms,
            );
            let mut shutdown_wait = shutdown.clone();
            let polled = tokio::select! {
                biased;
                () = wait_for_true(&mut shutdown_wait) => {
                    drop(reservation);
                    break;
                }
                result = poll => result,
            };
            if self
                .handle_poll_result(&manager, polled, reservation, &shutdown)
                .await?
                == PollAction::Stop
            {
                break;
            }
        }
        Ok(())
    }

    async fn handle_poll_result(
        &self,
        manager: &AttachmentManager,
        polled: Result<Option<WorkItem>, WorkerError>,
        reservation: PollReservation,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<PollAction, WorkerError> {
        match polled {
            Ok(Some(work)) => self.handle_claimed_work(manager, work, reservation, shutdown),
            Ok(None) => {
                drop(reservation);
                if self.config.poll_block_ms == 0 {
                    sleep_or_stop(shutdown, POLL_EMPTY_BACKOFF).await;
                }
                Ok(PollAction::Continue)
            }
            Err(error) => {
                drop(reservation);
                if is_fatal_poll_error(&error) {
                    return Err(error);
                }
                warn!(worker_id = %self.config.worker_id, error = %error, "work poll failed; retrying");
                sleep_or_stop(shutdown, POLL_ERROR_BACKOFF).await;
                Ok(PollAction::Continue)
            }
        }
    }

    fn handle_claimed_work(
        &self,
        manager: &AttachmentManager,
        work: WorkItem,
        reservation: PollReservation,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<PollAction, WorkerError> {
        if *shutdown.borrow() {
            drop(reservation);
            return Ok(PollAction::Stop);
        }
        let work_id = work.id.clone();
        if manager.accept_claim(reservation, work).is_none() {
            warn!(
                work_id = %work_id,
                "poll capacity reservation could not be bound; releasing claim for lease reclaim"
            );
        }
        Ok(PollAction::Continue)
    }
}

#[derive(PartialEq, Eq)]
enum PollAction {
    Continue,
    Stop,
}

fn is_fatal_poll_error(error: &WorkerError) -> bool {
    matches!(error, WorkerError::Api { status, .. } if matches!(status, 401 | 403 | 404))
}

async fn wait_for_poll_slot(
    manager: &AttachmentManager,
    shutdown: &watch::Receiver<bool>,
) -> Option<PollReservation> {
    loop {
        if *shutdown.borrow() {
            return None;
        }
        let mut signal = manager.state_signal();
        if let Some(reservation) = manager.try_begin_poll() {
            return Some(reservation);
        }
        let mut stop_wait = shutdown.clone();
        tokio::select! {
            biased;
            () = wait_for_true(&mut stop_wait) => return None,
            _ = signal.changed() => {}
        }
    }
}
