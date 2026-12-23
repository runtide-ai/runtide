// SPDX-License-Identifier: Apache-2.0

//! FIFO execution scheduler, cancellation, panic permit release, and timing metrics.

use std::sync::Arc;

use tokio::sync::{oneshot, watch};

use super::super::WorkerRuntimeMetrics;
use super::super::scheduler::ExecutionScheduler;
use super::runtime::wait_until;

#[tokio::test]
async fn scheduler_is_fifo_and_records_wait_hold_metrics() {
    let metrics = Arc::new(WorkerRuntimeMetrics::default());
    let scheduler = Arc::new(ExecutionScheduler::new(1, Arc::clone(&metrics)));
    let (_tx, mut rx) = watch::channel(false);
    let first = scheduler.acquire(&mut rx).await.expect("first permit");
    assert_eq!(metrics.permits_in_use(), 1);
    let (tx_a, rx_a) = oneshot::channel();
    let (tx_b, mut rx_b) = oneshot::channel();
    let task_a = {
        let scheduler = Arc::clone(&scheduler);
        tokio::spawn(async move {
            let mut rx = watch::channel(false).1;
            let permit = scheduler.acquire(&mut rx).await;
            let _ = tx_a.send(permit.is_some());
            permit
        })
    };
    wait_until(|| metrics.queue_depth() == 1).await;
    let task_b = {
        let scheduler = Arc::clone(&scheduler);
        tokio::spawn(async move {
            let mut rx = watch::channel(false).1;
            let permit = scheduler.acquire(&mut rx).await;
            let _ = tx_b.send(permit.is_some());
            permit
        })
    };
    wait_until(|| metrics.queue_depth() == 2).await;
    drop(first);
    assert!(rx_a.await.expect("a acquired"));
    wait_until(|| metrics.queue_depth() == 1).await;
    assert!(matches!(
        rx_b.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    let permit_a = task_a.await.expect("join a").expect("permit a");
    drop(permit_a);
    assert!(rx_b.await.expect("b acquired"));
    let permit_b = task_b.await.expect("join b").expect("permit b");
    drop(permit_b);
    assert_eq!(metrics.permits_in_use(), 0);
    assert!(metrics.permit_wait_count() >= 3);
    assert!(metrics.permit_hold_count() >= 3);
    assert!(metrics.permit_wait_nanos() > 0);
    assert!(metrics.permit_hold_nanos() > 0);
}

#[tokio::test]
async fn scheduler_cancels_queued_acquisition_and_handles_panicking_holder() {
    let metrics = Arc::new(WorkerRuntimeMetrics::default());
    let scheduler = Arc::new(ExecutionScheduler::new(1, Arc::clone(&metrics)));
    let (_tx, mut rx) = watch::channel(false);
    let first = scheduler.acquire(&mut rx).await.expect("first");
    let (cancel_tx, mut cancel_rx) = watch::channel(false);
    let task = {
        let scheduler = Arc::clone(&scheduler);
        tokio::spawn(async move { scheduler.acquire(&mut cancel_rx).await.is_some() })
    };
    wait_until(|| metrics.queue_depth() == 1).await;
    cancel_tx.send(true).expect("cancel");
    assert!(!task.await.expect("task join"));
    assert_eq!(metrics.queue_depth(), 0);
    drop(first);
    let handle = {
        let scheduler = Arc::clone(&scheduler);
        tokio::spawn(async move {
            let mut rx = watch::channel(false).1;
            let _permit = scheduler.acquire(&mut rx).await.expect("panic permit");
            panic!("permit holder panicked");
        })
    };
    assert!(handle.await.is_err());
    wait_until(|| metrics.permits_in_use() == 0).await;
    let mut rx = watch::channel(false).1;
    let permit = scheduler.acquire(&mut rx).await.expect("permit after panic");
    drop(permit);
    assert_eq!(metrics.permits_in_use(), 0);
}

