// SPDX-License-Identifier: Apache-2.0

//! Startup marker refusal, heartbeat lifecycle, and server supervision tests for the binary.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use ma_domain::authorization::IsolationProfile;
use ma_harness::registry::HarnessRegistry;
use ma_runtime::isolation::{IsolationGuard, IsolationGuardState};
use ma_server::serve_runtime::isolation::{
    initialize_marker, reconcile_startup_with, run_heartbeat_loop,
};
use ma_server::serve_runtime::{BackgroundTasks, RunningServer};
use ma_store::StoreError;
use ma_store::isolation::{IsolationStartup, IsolationStartupAction};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::JoinHandle;

fn regression() -> StoreError {
    StoreError::IsolationProfileRegression {
        local: IsolationProfile::WorkspaceShared,
        marker: IsolationProfile::OwnerScopedStrict,
    }
}

#[tokio::test]
async fn initialize_marker_and_reconcile_refuse_stricter_marker_without_flag() {
    let initialized = initialize_marker(false, async { Err(regression()) }).await;
    let error = initialized.expect_err("stricter marker must refuse startup");
    let message = error.to_string();
    assert!(message.contains("refusing to start"), "{message}");
    assert!(
        message.contains("weaker than the database marker"),
        "{message}"
    );
    assert!(
        message.contains("--allow-isolation-profile-relaxation"),
        "{message}"
    );

    let reconciled = reconcile_startup_with(false, async { Err(regression()) }).await;
    assert!(
        reconciled.is_err(),
        "reconcile must propagate marker refusal"
    );

    let relaxed = reconcile_startup_with(true, async {
        Ok(IsolationStartup {
            profile: IsolationProfile::WorkspaceShared,
            local_profile: IsolationProfile::WorkspaceShared,
            previous_profile: Some(IsolationProfile::OwnerScopedStrict),
            action: IsolationStartupAction::Relaxed,
            relaxed: true,
        })
    })
    .await;
    assert!(relaxed.is_ok(), "explicit relaxation flag allows startup");
}

#[tokio::test]
async fn heartbeat_becomes_unavailable_and_exits_on_shutdown() {
    let guard = Arc::new(IsolationGuard::matched(
        IsolationProfile::WorkspaceShared,
        Instant::now(),
    ));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let reads = Arc::new(AtomicUsize::new(0));
    let read_counter = Arc::clone(&reads);
    let task = tokio::spawn(run_heartbeat_loop(
        Arc::clone(&guard),
        shutdown_rx,
        Duration::from_millis(1),
        Duration::from_millis(100),
        move || {
            let call = read_counter.fetch_add(1, Ordering::SeqCst);
            async move {
                if call == 0 {
                    Ok(IsolationProfile::WorkspaceShared)
                } else {
                    Err(StoreError::IsolationProfileMarkerMissing)
                }
            }
        },
    ));
    tokio::time::timeout(Duration::from_secs(2), async {
        while guard.state() != IsolationGuardState::Unavailable {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("heartbeat failures reach unavailable state");
    assert!(
        reads.load(Ordering::SeqCst) >= 3,
        "matched read followed by two failures"
    );

    shutdown_tx.send(true).expect("signal shutdown");
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("heartbeat exits on shutdown")
        .expect("heartbeat task completes cleanly");
}

#[tokio::test]
async fn background_tasks_supervisor_runs_periodic_ticks_and_shuts_down_every_handle() {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut tasks = BackgroundTasks::new(shutdown_rx);
    let ticks = Arc::new(AtomicUsize::new(0));
    let ticks_clone = Arc::clone(&ticks);
    tasks.spawn_periodic("test_periodic", Duration::from_millis(1), move || {
        let ticks = Arc::clone(&ticks_clone);
        async move {
            ticks.fetch_add(1, Ordering::SeqCst);
        }
    });
    let pending_dropped = Arc::new(AtomicUsize::new(0));
    struct DropGuard(Arc<AtomicUsize>);
    impl Drop for DropGuard {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let guard = DropGuard(Arc::clone(&pending_dropped));
    tasks.spawn("test_pending", async move {
        let _guard = guard;
        std::future::pending::<()>().await;
    });

    tokio::time::timeout(Duration::from_secs(2), async {
        while ticks.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("periodic task ran");

    shutdown_tx.send(true).expect("signal shutdown");
    tokio::time::timeout(Duration::from_secs(2), tasks.shutdown_all())
        .await
        .expect("supervisor shuts down all tracked tasks");
    assert_eq!(
        pending_dropped.load(Ordering::SeqCst),
        1,
        "pending task was aborted and dropped cleanly"
    );
}

#[tokio::test]
async fn background_tasks_report_premature_exit_while_running() {
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut tasks = BackgroundTasks::new(shutdown_rx);
    tasks.spawn("premature", async {});

    let exit = tokio::time::timeout(Duration::from_secs(2), tasks.next_exit())
        .await
        .expect("premature exit is observed while the server is running");
    assert_eq!(exit.name, "premature");
    assert!(exit.result.is_ok());
    assert!(
        exit.into_error()
            .to_string()
            .contains("background task premature")
    );
    tasks.shutdown_all().await;
}

const TEST_TIMEOUT: Duration = Duration::from_secs(2);

fn fake_http_server(
    mut shutdown: watch::Receiver<bool>,
    stopped: Arc<AtomicBool>,
) -> JoinHandle<std::io::Result<()>> {
    tokio::spawn(async move {
        loop {
            if *shutdown.borrow() {
                stopped.store(true, Ordering::SeqCst);
                return Ok(());
            }
            if shutdown.changed().await.is_err() {
                stopped.store(true, Ordering::SeqCst);
                return Ok(());
            }
        }
    })
}

fn shutdown_aware_dispatcher(mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            if *shutdown.borrow() {
                return;
            }
            if shutdown.changed().await.is_err() {
                return;
            }
        }
    })
}

fn empty_registry() -> Arc<HarnessRegistry> {
    Arc::new(HarnessRegistry::new())
}

#[tokio::test]
async fn background_task_panic_stops_server_with_task_name() {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let stopped = Arc::new(AtomicBool::new(false));
    let server = fake_http_server(shutdown_rx.clone(), Arc::clone(&stopped));
    let mut tasks = BackgroundTasks::new(shutdown_rx.clone());
    tasks.spawn("panicking_worker", async {
        panic!("worker boom");
    });
    let dispatcher = shutdown_aware_dispatcher(shutdown_rx);
    let running = RunningServer::new(server, tasks, shutdown_tx, dispatcher, empty_registry());

    let error = tokio::time::timeout(TEST_TIMEOUT, running.run_until(std::future::pending()))
        .await
        .expect("supervisor finishes promptly")
        .expect_err("background panic is fatal");
    let message = error.to_string();
    assert!(
        message.contains("background task panicking_worker panicked"),
        "{message}"
    );
    assert!(stopped.load(Ordering::SeqCst), "HTTP server was shut down");
}

#[tokio::test]
async fn background_task_early_exit_stops_server_with_task_name() {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let stopped = Arc::new(AtomicBool::new(false));
    let server = fake_http_server(shutdown_rx.clone(), Arc::clone(&stopped));
    let mut tasks = BackgroundTasks::new(shutdown_rx.clone());
    tasks.spawn("early_worker", async {});
    let dispatcher = shutdown_aware_dispatcher(shutdown_rx);
    let running = RunningServer::new(server, tasks, shutdown_tx, dispatcher, empty_registry());

    let error = tokio::time::timeout(TEST_TIMEOUT, running.run_until(std::future::pending()))
        .await
        .expect("supervisor finishes promptly")
        .expect_err("background early exit is fatal");
    let message = error.to_string();
    assert!(
        message.contains("background task early_worker exited unexpectedly"),
        "{message}"
    );
    assert!(stopped.load(Ordering::SeqCst), "HTTP server was shut down");
}

#[tokio::test]
async fn harness_dispatcher_early_exit_is_fatal() {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let stopped = Arc::new(AtomicBool::new(false));
    let server = fake_http_server(shutdown_rx.clone(), Arc::clone(&stopped));
    let tasks = BackgroundTasks::new(shutdown_rx.clone());
    let dispatcher = tokio::spawn(async {});
    let running = RunningServer::new(server, tasks, shutdown_tx, dispatcher, empty_registry());

    let error = tokio::time::timeout(TEST_TIMEOUT, running.run_until(std::future::pending()))
        .await
        .expect("supervisor finishes promptly")
        .expect_err("dispatcher early exit is fatal");
    let message = error.to_string();
    assert!(
        message.contains("background task harness_dispatcher exited unexpectedly"),
        "{message}"
    );
    assert!(stopped.load(Ordering::SeqCst), "HTTP server was shut down");
}

#[tokio::test]
async fn harness_dispatcher_panic_is_fatal() {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let stopped = Arc::new(AtomicBool::new(false));
    let server = fake_http_server(shutdown_rx.clone(), Arc::clone(&stopped));
    let tasks = BackgroundTasks::new(shutdown_rx.clone());
    let dispatcher = tokio::spawn(async {
        panic!("dispatcher boom");
    });
    let running = RunningServer::new(server, tasks, shutdown_tx, dispatcher, empty_registry());

    let error = tokio::time::timeout(TEST_TIMEOUT, running.run_until(std::future::pending()))
        .await
        .expect("supervisor finishes promptly")
        .expect_err("dispatcher panic is fatal");
    let message = error.to_string();
    assert!(
        message.contains("background task harness_dispatcher panicked"),
        "{message}"
    );
    assert!(stopped.load(Ordering::SeqCst), "HTTP server was shut down");
}

#[tokio::test]
async fn intentional_shutdown_joins_dispatcher_without_failure() {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let stopped = Arc::new(AtomicBool::new(false));
    let server = fake_http_server(shutdown_rx.clone(), Arc::clone(&stopped));
    let tasks = BackgroundTasks::new(shutdown_rx.clone());
    let dispatcher_done = Arc::new(AtomicBool::new(false));
    let dispatcher_done_clone = Arc::clone(&dispatcher_done);
    let mut dispatcher_shutdown = shutdown_rx.clone();
    let dispatcher = tokio::spawn(async move {
        loop {
            if *dispatcher_shutdown.borrow() {
                break;
            }
            if dispatcher_shutdown.changed().await.is_err() {
                return;
            }
        }
        dispatcher_done_clone.store(true, Ordering::SeqCst);
    });
    let running = RunningServer::new(server, tasks, shutdown_tx, dispatcher, empty_registry());
    let (signal_tx, signal_rx) = oneshot::channel();

    let run = tokio::spawn(async move {
        running
            .run_until(async move {
                let _ = signal_rx.await;
            })
            .await
    });
    signal_tx.send(()).expect("trigger shutdown");
    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("shutdown completes promptly")
        .expect("supervisor task completes")
        .expect("intentional shutdown is not a failure");
    assert!(stopped.load(Ordering::SeqCst), "HTTP server was shut down");
    assert!(
        dispatcher_done.load(Ordering::SeqCst),
        "dispatcher was joined gracefully"
    );
}

struct AbortReporter(mpsc::UnboundedSender<&'static str>);

impl Drop for AbortReporter {
    fn drop(&mut self) {
        let _ = self.0.send("background_aborted");
    }
}

#[tokio::test]
async fn teardown_drains_dispatcher_before_aborting_background_tasks() {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let stopped = Arc::new(AtomicBool::new(false));
    let server = fake_http_server(shutdown_rx.clone(), Arc::clone(&stopped));
    let (events_tx, mut events_rx) = mpsc::unbounded_channel::<&'static str>();

    let mut tasks = BackgroundTasks::new(shutdown_rx.clone());
    let background_events = events_tx.clone();
    tasks.spawn("background_worker", async move {
        let _reporter = AbortReporter(background_events.clone());
        let _ = background_events.send("background_started");
        std::future::pending::<()>().await;
    });
    tokio::time::timeout(TEST_TIMEOUT, async {
        while events_rx.recv().await != Some("background_started") {}
    })
    .await
    .expect("background task started");

    let gate = Arc::new(Notify::new());
    let dispatcher_events = events_tx.clone();
    let mut dispatcher_shutdown = shutdown_rx.clone();
    let dispatcher_gate = Arc::clone(&gate);
    let dispatcher = tokio::spawn(async move {
        loop {
            if *dispatcher_shutdown.borrow() {
                break;
            }
            if dispatcher_shutdown.changed().await.is_err() {
                return;
            }
        }
        let _ = dispatcher_events.send("dispatcher_shutdown_started");
        dispatcher_gate.notified().await;
        let _ = dispatcher_events.send("dispatcher_shutdown_finished");
    });
    let running = RunningServer::new(server, tasks, shutdown_tx, dispatcher, empty_registry());
    let (signal_tx, signal_rx) = oneshot::channel();
    let run = tokio::spawn(async move {
        running
            .run_until(async move {
                let _ = signal_rx.await;
            })
            .await
    });
    signal_tx.send(()).expect("trigger shutdown");

    let event = tokio::time::timeout(TEST_TIMEOUT, events_rx.recv())
        .await
        .expect("dispatcher shutdown begins")
        .expect("event stream stays open");
    assert_eq!(event, "dispatcher_shutdown_started");
    assert!(
        events_rx.try_recv().is_err(),
        "background tasks are not aborted while the dispatcher drains"
    );

    gate.notify_one();
    let event = tokio::time::timeout(TEST_TIMEOUT, events_rx.recv())
        .await
        .expect("dispatcher shutdown completes")
        .expect("event stream stays open");
    assert_eq!(event, "dispatcher_shutdown_finished");
    let event = tokio::time::timeout(TEST_TIMEOUT, events_rx.recv())
        .await
        .expect("background task is aborted after dispatcher shutdown")
        .expect("event stream stays open");
    assert_eq!(event, "background_aborted");

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("teardown completes promptly")
        .expect("supervisor task completes")
        .expect("intentional shutdown is not a failure");
    assert!(stopped.load(Ordering::SeqCst), "HTTP server was shut down");
}
