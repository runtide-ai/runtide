// SPDX-License-Identifier: Apache-2.0

//! Startup marker refusal and heartbeat lifecycle tests for the binary.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use ma_domain::authorization::IsolationProfile;
use ma_server::isolation::{IsolationGuard, IsolationGuardState};
use ma_store::StoreError;
use ma_store::isolation::{IsolationStartup, IsolationStartupAction};

use crate::serve::isolation::{initialize_marker, reconcile_startup_with, run_heartbeat_loop};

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
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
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
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let mut tasks = crate::serve::tasks::BackgroundTasks::new(shutdown_rx);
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
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let mut tasks = crate::serve::tasks::BackgroundTasks::new(shutdown_rx);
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
