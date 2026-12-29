// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the single-task harness dispatcher: the concurrency bound,
//! batched claims, workspace scoping, and graceful shutdown.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use time::OffsetDateTime;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::task::yield_now;
use tokio::time::timeout;

use ma_store::StoreError;
use ma_store::harness::{ClaimedRun, HarnessLease, HarnessRunRow};
use sqlx::Error as SqlxError;

use super::super::HarnessError;
use super::super::dispatcher::{DispatcherBackend, run_dispatcher};

/// Longest a test waits for an observable dispatcher or run signal.
const OBSERVE: Duration = Duration::from_secs(5);
/// Fallback interval far beyond any test, so only wakes drive claims.
const NEVER: Duration = Duration::from_secs(3600);
/// Shutdown grace; releases are driven by the test, never by this deadline.
const GRACE: Duration = Duration::from_secs(30);

fn claimed_run(workspace_id: &str, index: usize) -> ClaimedRun {
    let run_id = format!("hrun_{index:03}");
    let session_id = format!("sesn_{index:03}");
    let thread_id = format!("thrd_{index:03}");
    ClaimedRun {
        run: HarnessRunRow {
            id: run_id.clone(),
            workspace_id: workspace_id.to_owned(),
            session_id: session_id.clone(),
            thread_id: thread_id.clone(),
            turn_start_seq: 0,
            state: "running".to_owned(),
            runnable: false,
            wake_reason: None,
            cursor_seq: 0,
            lease_owner: Some("test".to_owned()),
            lease_epoch: 1,
            lease_expires_at: Some(OffsetDateTime::UNIX_EPOCH),
            created_at: OffsetDateTime::UNIX_EPOCH,
            updated_at: OffsetDateTime::UNIX_EPOCH,
            completed_at: None,
        },
        lease: HarnessLease {
            workspace_id: workspace_id.to_owned(),
            session_id,
            thread_id,
            run_id,
            turn_start_seq: 0,
            owner_id: "test".to_owned(),
            epoch: 1,
        },
    }
}

fn queued_runs(workspace_id: &str, count: usize) -> Vec<ClaimedRun> {
    (0..count)
        .map(|index| claimed_run(workspace_id, index))
        .collect()
}

/// Each handed-out run parks in `run_claimed` until the test hands back the
/// matching oneshot sender.
#[derive(Default)]
struct Parking {
    senders: HashMap<String, oneshot::Sender<()>>,
    receivers: HashMap<String, oneshot::Receiver<()>>,
}

struct FakeState {
    /// Runs still waiting to be handed out by a claim.
    queued: Mutex<VecDeque<ClaimedRun>>,
    /// Every claim as `(workspace scope, requested limit)`, in order.
    claims: Mutex<Vec<(Option<String>, i64)>>,
    parking: Mutex<Parking>,
    /// Remaining `claim_batch` calls that fail as if the database blipped.
    failed_claims: AtomicUsize,
    started: mpsc::UnboundedSender<String>,
    finished: mpsc::UnboundedSender<String>,
    active: AtomicUsize,
    max_active: AtomicUsize,
}

impl FakeState {
    fn lock<'a, T>(cell: &'a Mutex<T>) -> MutexGuard<'a, T> {
        match cell.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// Records one claim attempt and hands out at most `limit` queued runs, or
    /// fails the attempt while the injected claim failures last.
    fn claim(&self, workspace_id: Option<&str>, limit: i64) -> Result<Vec<ClaimedRun>, StoreError> {
        Self::lock(&self.claims).push((workspace_id.map(str::to_owned), limit));
        if self.failed_claims.load(Ordering::Acquire) > 0 {
            self.failed_claims.fetch_sub(1, Ordering::AcqRel);
            return Err(StoreError::Database(SqlxError::RowNotFound));
        }
        Ok(self.take_batch(limit))
    }

    /// Hands out at most `limit` queued runs.
    fn take_batch(&self, limit: i64) -> Vec<ClaimedRun> {
        let wanted = usize::try_from(limit.max(0)).unwrap_or(usize::MAX);
        let taken = {
            let mut queued = Self::lock(&self.queued);
            let count = wanted.min(queued.len());
            queued.drain(..count).collect::<Vec<_>>()
        };
        let mut parking = Self::lock(&self.parking);
        for run in &taken {
            let (sender, receiver) = oneshot::channel();
            parking.senders.insert(run.run.id.clone(), sender);
            parking.receivers.insert(run.run.id.clone(), receiver);
        }
        taken
    }

    fn take_receiver(&self, run_id: &str) -> Option<oneshot::Receiver<()>> {
        Self::lock(&self.parking).receivers.remove(run_id)
    }

    fn release(&self, run_id: &str) {
        if let Some(sender) = Self::lock(&self.parking).senders.remove(run_id) {
            let _ = sender.send(());
        }
    }

    fn claims(&self) -> Vec<(Option<String>, i64)> {
        Self::lock(&self.claims).clone()
    }

    fn run_started(&self) {
        let active = self.active.fetch_add(1, Ordering::AcqRel) + 1;
        self.max_active.fetch_max(active, Ordering::AcqRel);
    }

    fn run_finished(&self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Clone)]
struct FakeBackend {
    state: Arc<FakeState>,
}

impl FakeBackend {
    fn new(runs: Vec<ClaimedRun>) -> (Self, RunSignals) {
        let (started, started_rx) = mpsc::unbounded_channel();
        let (finished, finished_rx) = mpsc::unbounded_channel();
        let backend = Self {
            state: Arc::new(FakeState {
                queued: Mutex::new(runs.into_iter().collect()),
                claims: Mutex::new(Vec::new()),
                parking: Mutex::new(Parking::default()),
                failed_claims: AtomicUsize::new(0),
                started,
                finished,
                active: AtomicUsize::new(0),
                max_active: AtomicUsize::new(0),
            }),
        };
        (
            backend,
            RunSignals {
                started: started_rx,
                finished: finished_rx,
            },
        )
    }

    fn release(&self, run_id: &str) {
        self.state.release(run_id);
    }

    /// Fails the next `count` claim attempts with a database error.
    fn fail_next_claims(&self, count: usize) {
        self.state.failed_claims.store(count, Ordering::SeqCst);
    }

    fn claims(&self) -> Vec<(Option<String>, i64)> {
        self.state.claims()
    }

    fn active_runs(&self) -> usize {
        self.state.active.load(Ordering::Acquire)
    }

    fn max_active_runs(&self) -> usize {
        self.state.max_active.load(Ordering::Acquire)
    }
}

#[allow(clippy::manual_async_fn)]
impl DispatcherBackend for FakeBackend {
    fn claim_batch(
        &self,
        workspace_id: Option<&str>,
        limit: i64,
    ) -> impl Future<Output = Result<Vec<ClaimedRun>, StoreError>> + Send {
        let state = Arc::clone(&self.state);
        let workspace = workspace_id.map(str::to_owned);
        async move { state.claim(workspace.as_deref(), limit) }
    }

    fn run_claimed(
        &self,
        claimed: ClaimedRun,
    ) -> impl Future<Output = Result<(), HarnessError>> + Send {
        let state = Arc::clone(&self.state);
        let run_id = claimed.run.id.clone();
        async move {
            let parked = state.take_receiver(&run_id);
            state.run_started();
            let _ = state.started.send(run_id.clone());
            if let Some(receiver) = parked {
                // Park until the test releases this run. A dropped sender (test
                // abandoned) counts as release so nothing outlives the runtime.
                let _ = receiver.await;
            }
            state.run_finished();
            let _ = state.finished.send(run_id);
            Ok(())
        }
    }
}

/// Lifecycle signals observed by the test side.
struct RunSignals {
    started: mpsc::UnboundedReceiver<String>,
    finished: mpsc::UnboundedReceiver<String>,
}

async fn next_signal(rx: &mut mpsc::UnboundedReceiver<String>) -> String {
    timeout(OBSERVE, rx.recv())
        .await
        .expect("timed out waiting for a harness run lifecycle signal")
        .expect("run signal channel closed")
}

/// Polls `condition`, yielding between probes, bounded by [`OBSERVE`].
async fn yield_until(mut condition: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + OBSERVE;
    timeout(OBSERVE, async {
        loop {
            if condition() {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            yield_now().await;
        }
    })
    .await
    .unwrap_or(false)
}

/// Drives [`run_dispatcher`] against a [`FakeBackend`].
///
/// Tests use the default single-threaded `#[tokio::test]` runtime, so the
/// dispatcher only advances when the test awaits, and a run's permit returns in
/// the same poll as the finished signal the test observes.
struct Driver {
    backend: FakeBackend,
    wakes: mpsc::Sender<Option<String>>,
    shutdown: watch::Sender<bool>,
    task: JoinHandle<()>,
    started: mpsc::UnboundedReceiver<String>,
    finished: mpsc::UnboundedReceiver<String>,
}

impl Driver {
    fn new(runs: Vec<ClaimedRun>, concurrency: usize) -> Self {
        Self::with_batch_size(runs, concurrency, 32, NEVER, GRACE)
    }

    /// Builds a driver with an explicit fallback poll interval and shutdown
    /// grace, for the paths that only notifications or an idle queue would
    /// otherwise ever exercise.
    fn with_intervals(
        runs: Vec<ClaimedRun>,
        concurrency: usize,
        fallback_interval: Duration,
        shutdown_grace: Duration,
    ) -> Self {
        Self::with_batch_size(runs, concurrency, 32, fallback_interval, shutdown_grace)
    }

    fn with_batch_size(
        runs: Vec<ClaimedRun>,
        concurrency: usize,
        claim_batch_size: usize,
        fallback_interval: Duration,
        shutdown_grace: Duration,
    ) -> Self {
        let (backend, signals) = FakeBackend::new(runs);
        let (wakes, wake_rx) = mpsc::channel(16);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(run_dispatcher(
            backend.clone(),
            concurrency,
            claim_batch_size,
            fallback_interval,
            wake_rx,
            shutdown_rx,
            shutdown_grace,
        ));
        Self {
            backend,
            wakes,
            shutdown,
            task,
            started: signals.started,
            finished: signals.finished,
        }
    }

    /// Sends one wake; `None` is the global (all workspaces) wake.
    async fn wake(&self, workspace: Option<&str>) {
        self.wakes
            .send(workspace.map(str::to_owned))
            .await
            .expect("dispatcher wake channel open");
    }

    fn release(&self, run_id: &str) {
        self.backend.release(run_id);
    }

    fn claims(&self) -> Vec<(Option<String>, i64)> {
        self.backend.claims()
    }

    fn max_active(&self) -> usize {
        self.backend.max_active_runs()
    }

    fn queued_starts(&self) -> usize {
        self.started.len()
    }

    /// Fails the next `count` claim attempts of the backing fake.
    fn fail_next_claims(&self, count: usize) {
        self.backend.fail_next_claims(count);
    }

    async fn started(&mut self) -> String {
        next_signal(&mut self.started).await
    }

    async fn finished(&mut self) -> String {
        next_signal(&mut self.finished).await
    }

    fn signal_shutdown(&self) {
        let _ = self.shutdown.send(true);
    }

    /// Waits for the dispatcher task to return and hands the backend back for
    /// final assertions.
    async fn join(self) -> FakeBackend {
        let Self {
            backend,
            wakes,
            shutdown,
            task,
            started,
            finished,
        } = self;
        timeout(OBSERVE, task)
            .await
            .expect("dispatcher task must return once shut down")
            .expect("dispatcher task must not panic");
        assert_eq!(backend.active_runs(), 0, "every run must finish");
        drop((wakes, shutdown, started, finished));
        backend
    }

    /// Like [`Driver::join`], for the shutdown path that aborts a wedged run:
    /// the aborted run legitimately stays active, and its completion signal is
    /// handed back so the test can prove it never arrives.
    async fn join_after_abort(self) -> (FakeBackend, mpsc::UnboundedReceiver<String>) {
        let Self {
            backend,
            wakes,
            shutdown,
            task,
            started,
            finished,
        } = self;
        timeout(OBSERVE, task)
            .await
            .expect("dispatcher task must return once the shutdown grace expires")
            .expect("dispatcher task must not panic");
        drop((wakes, shutdown, started));
        (backend, finished)
    }
}

#[tokio::test]
async fn dispatcher_caps_concurrency_at_the_configured_bound() {
    let mut driver = Driver::new(queued_runs("wrk_a", 5), 2);
    driver.wake(None).await;

    let first = driver.started().await;
    let second = driver.started().await;
    assert_eq!(
        driver.queued_starts(),
        0,
        "concurrency 2 must not start a third run"
    );
    assert_eq!(driver.max_active(), 2);
    assert_eq!(
        driver.claims(),
        vec![(None, 2)],
        "a claim may never request more than the free permits"
    );

    // Releasing one run at a time keeps the cap while the queue drains.
    driver.release(&first);
    let third = driver.started().await;
    assert_eq!(driver.queued_starts(), 0);
    driver.release(&second);
    let fourth = driver.started().await;
    driver.release(&third);
    let fifth = driver.started().await;
    assert_eq!(driver.queued_starts(), 0);
    driver.release(&fourth);
    driver.release(&fifth);

    let mut finished = Vec::new();
    for _ in 0..5 {
        finished.push(driver.finished().await);
    }
    let mut expected = vec![first, second, third, fourth, fifth];
    expected.sort();
    finished.sort();
    assert_eq!(
        finished, expected,
        "every claimed run finishes exactly once"
    );

    driver.signal_shutdown();
    let backend = driver.join().await;
    assert_eq!(
        backend.max_active_runs(),
        2,
        "never more than two in flight"
    );
    let claims = backend.claims();
    assert!(
        !claims.is_empty(),
        "the dispatcher must claim before running anything"
    );
    assert!(
        claims.iter().all(|(_, limit)| *limit <= 2),
        "claims must never exceed the free permits: {claims:?}"
    );
}

#[tokio::test]
async fn dispatcher_drains_several_batches_from_one_wake() {
    let mut driver = Driver::new(queued_runs("wrk_a", 40), 64);
    driver.wake(None).await;

    let mut started = Vec::new();
    for _ in 0..40 {
        started.push(driver.started().await);
    }
    // 40 runs claimed by two cap-sized batches without a second wake.
    assert_eq!(
        driver.claims(),
        vec![(None, 32), (None, 32)],
        "claims are capped at configured batch size and refilled inside one wake"
    );
    assert_eq!(driver.max_active(), 40);

    for run_id in &started {
        driver.release(run_id);
    }
    for _ in 0..40 {
        driver.finished().await;
    }
    assert_eq!(
        driver.claims().len(),
        2,
        "a drained queue must not trigger another claim before the next wake"
    );

    driver.signal_shutdown();
    driver.join().await;
}

#[tokio::test]
async fn dispatcher_honors_configured_claim_batch_size() {
    let mut driver = Driver::with_batch_size(queued_runs("wrk_a", 70), 128, 64, NEVER, GRACE);
    driver.wake(None).await;

    let mut started = Vec::new();
    for _ in 0..70 {
        started.push(driver.started().await);
    }
    assert_eq!(
        driver.claims(),
        vec![(None, 64), (None, 64)],
        "dispatcher should request up to the configured batch size per claim"
    );
    for run_id in &started {
        driver.release(run_id);
    }
    for _ in 0..70 {
        driver.finished().await;
    }
    driver.signal_shutdown();
    driver.join().await;
}

#[tokio::test]
async fn dispatcher_returns_unused_permits_after_a_short_batch() {
    let mut driver = Driver::new(queued_runs("wrk_a", 1), 8);
    driver.wake(None).await;

    let only = driver.started().await;
    assert_eq!(
        driver.claims(),
        vec![(None, 8)],
        "one claim requests the whole concurrency budget"
    );
    driver.release(&only);
    assert_eq!(driver.finished().await, only);
    assert_eq!(
        driver.claims().len(),
        1,
        "a short batch must not trigger a follow-up claim by itself"
    );

    // The next wake requests the whole budget again: the unused permits came back.
    driver.wake(None).await;
    assert!(yield_until(|| driver.claims().len() == 2).await);
    assert_eq!(driver.claims(), vec![(None, 8), (None, 8)]);

    driver.signal_shutdown();
    driver.join().await;
}

#[tokio::test]
async fn dispatcher_scopes_claims_to_the_woken_workspace() {
    // Nothing is claimable: only the recorded wake scopes matter here.
    let driver = Driver::new(Vec::new(), 4);
    driver.wake(Some("wrk_a")).await;
    assert!(yield_until(|| driver.claims().len() == 1).await);
    driver.wake(None).await;
    assert!(yield_until(|| driver.claims().len() == 2).await);
    driver.wake(Some("wrk_b")).await;
    assert!(yield_until(|| driver.claims().len() == 3).await);

    assert_eq!(
        driver.claims(),
        vec![
            (Some("wrk_a".to_owned()), 4),
            (None, 4),
            (Some("wrk_b".to_owned()), 4),
        ],
        "each wake scopes the next claim, and a global wake clears the filter"
    );

    driver.signal_shutdown();
    driver.join().await;
}

#[tokio::test]
async fn dispatcher_stops_claiming_and_finishes_in_flight_runs() {
    let mut driver = Driver::new(queued_runs("wrk_a", 2), 2);
    driver.wake(None).await;
    let first = driver.started().await;
    let second = driver.started().await;
    let claims_before = driver.claims();
    assert_eq!(claims_before, vec![(None, 2)]);

    // Shutdown is published before the late wake, and its select arm is biased
    // first, so no further claim is issued.
    driver.signal_shutdown();
    driver.wake(Some("wrk_never")).await;
    driver.release(&first);
    driver.release(&second);
    for _ in 0..2 {
        driver.finished().await;
    }

    let backend = driver.join().await;
    assert_eq!(
        backend.claims(),
        claims_before,
        "shutdown must not claim again, not even for the late workspace wake"
    );
    assert_eq!(backend.max_active_runs(), 2);
}

/// Without usable `LISTEN`/`NOTIFY` the dispatcher must still start queued runs
/// on its fallback poll, so a run is never stranded by a missing notification.
#[tokio::test]
async fn dispatcher_starts_queued_runs_on_the_fallback_poll_without_a_wake() {
    const FALLBACK: Duration = Duration::from_millis(5);
    let mut driver = Driver::with_intervals(queued_runs("wrk_a", 2), 2, FALLBACK, GRACE);

    let first = driver.started().await;
    let second = driver.started().await;
    assert_eq!(
        driver.claims(),
        vec![(None, 2)],
        "one fallback poll claims the whole free budget, scoped to every workspace"
    );

    driver.release(&first);
    driver.release(&second);
    driver.finished().await;
    driver.finished().await;

    // The empty queue keeps being probed at the fallback cadence: the poll is a
    // repeating safety net, not a one-shot after the first batch.
    assert!(
        yield_until(|| driver.claims().len() >= 3).await,
        "the fallback poll must keep running: {:?}",
        driver.claims()
    );

    driver.signal_shutdown();
    driver.join().await;
}

/// A failed batch claim is logged and retried; it must never stop the
/// dispatcher task or strand the runs that became claimable afterwards.
#[tokio::test]
async fn dispatcher_survives_a_failed_claim_and_claims_again_later() {
    let mut driver = Driver::new(queued_runs("wrk_a", 2), 2);
    driver.fail_next_claims(1);
    driver.wake(None).await;

    assert!(yield_until(|| driver.claims().len() == 1).await);
    assert_eq!(
        driver.queued_starts(),
        0,
        "a failed claim must not start any run"
    );

    // The task is still alive: the next wake claims normally and runs the work.
    driver.wake(None).await;
    let first = driver.started().await;
    let second = driver.started().await;
    assert_eq!(
        driver.claims(),
        vec![(None, 2), (None, 2)],
        "the failed attempt is recorded and the retry claims normally"
    );

    driver.release(&first);
    driver.release(&second);
    driver.finished().await;
    driver.finished().await;

    driver.signal_shutdown();
    let backend = driver.join().await;
    assert_eq!(
        backend.max_active_runs(),
        2,
        "both runs executed exactly once"
    );
}

/// Past the shutdown grace the dispatcher aborts what will not finish and
/// returns; it must never hold the process open on a wedged run.
#[tokio::test]
async fn dispatcher_aborts_in_flight_runs_once_the_shutdown_grace_expires() {
    const GRACE: Duration = Duration::from_millis(200);
    const ABSENCE_WINDOW: Duration = Duration::from_millis(400);
    let mut driver = Driver::with_intervals(queued_runs("wrk_a", 2), 2, NEVER, GRACE);
    driver.wake(None).await;
    let first = driver.started().await;
    let second = driver.started().await;
    assert_eq!(driver.max_active(), 2);

    // One run finishes inside the grace, the other is wedged and never released.
    driver.release(&first);
    assert_eq!(driver.finished().await, first);
    let claims_before_shutdown = driver.claims();
    driver.signal_shutdown();

    let (backend, mut finished) = driver.join_after_abort().await;
    assert_eq!(
        backend.claims(),
        claims_before_shutdown,
        "draining must not claim more work"
    );
    assert_eq!(
        backend.active_runs(),
        1,
        "the wedged run `{second}` is aborted, so it never reports completion"
    );
    assert!(
        timeout(ABSENCE_WINDOW, finished.recv()).await.is_err(),
        "an aborted run must not report completion"
    );
}
