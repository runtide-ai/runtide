// SPDX-License-Identifier: Apache-2.0

//! Test helpers and deterministic liveness tests for shared session-token
//! claim fence monitoring.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

impl FenceMonitor {
    pub(crate) fn take_monitor_handle_for_test(&self) -> Option<JoinHandle<()>> {
        self.monitor.lock().ok().and_then(|mut slot| slot.take())
    }

    pub(crate) fn force_dead_for_test(&self, fence: &SessionFence) {
        let key = FenceKey::from(fence);
        if let Ok(map) = self.fences.lock()
            && let Some(watch) = map.get(&key)
        {
            watch.alive.send_replace(false);
        }
    }
}

type ProbeSummary = Vec<(String, Vec<SessionFence>)>;
type ProbeReply = HashMap<String, Result<Vec<bool>, ()>>;
type ProbeFuture = Pin<Box<dyn Future<Output = Vec<FenceProbeOutcome>> + Send>>;

struct ChannelTicks {
    receiver: tokio::sync::mpsc::UnboundedReceiver<()>,
}

impl FenceTicks for ChannelTicks {
    async fn next_tick(&mut self) {
        if self.receiver.recv().await.is_none() {
            std::future::pending::<()>().await;
        }
    }
}

fn test_fence(workspace_id: &str, session_id: &str) -> SessionFence {
    SessionFence {
        workspace_id: workspace_id.to_owned(),
        session_id: session_id.to_owned(),
        work_id: format!("work_{session_id}"),
        token_id: format!("tok_{session_id}"),
        claim_generation: 1,
    }
}

fn register_watch(registry: &FenceRegistry, fence: &SessionFence) -> watch::Receiver<bool> {
    let key = FenceKey::from(fence);
    let mut map = registry.lock().expect("fence registry");
    if let Some(existing) = map.get(&key) {
        return existing.alive.subscribe();
    }
    let (alive, receiver) = watch::channel(true);
    map.insert(key, Arc::new(FenceWatch { alive }));
    receiver
}

fn alive_reply(summary: &ProbeSummary, alive: impl Fn(&SessionFence) -> bool) -> ProbeReply {
    summary
        .iter()
        .map(|(workspace_id, fences)| {
            let checked = fences.iter().map(&alive).collect();
            (workspace_id.clone(), Ok(checked))
        })
        .collect()
}

fn probe_channels() -> (
    impl FnMut(Vec<FenceProbeRequest>) -> ProbeFuture,
    tokio::sync::mpsc::UnboundedReceiver<ProbeSummary>,
    tokio::sync::mpsc::UnboundedSender<ProbeReply>,
) {
    let (summary_tx, summary_rx) = tokio::sync::mpsc::unbounded_channel::<ProbeSummary>();
    let (reply_tx, reply_rx) = tokio::sync::mpsc::unbounded_channel::<ProbeReply>();
    let reply_rx = Arc::new(tokio::sync::Mutex::new(reply_rx));
    let probe = move |requests: Vec<FenceProbeRequest>| -> ProbeFuture {
        let summary_tx = summary_tx.clone();
        let reply_rx = Arc::clone(&reply_rx);
        Box::pin(async move {
            let summary: ProbeSummary = requests
                .iter()
                .map(|request| (request.workspace_id.clone(), request.fences.clone()))
                .collect();
            summary_tx.send(summary).expect("send probe summary");
            let reply_map = reply_rx.lock().await.recv().await.expect("probe reply");
            requests
                .into_iter()
                .map(|request| match reply_map.get(&request.workspace_id) {
                    Some(Ok(alive)) => FenceProbeOutcome::Alive(alive.clone()),
                    Some(Err(())) => FenceProbeOutcome::Failed(Arc::new(StoreError::Invalid(
                        "injected fence probe failure".to_owned(),
                    ))),
                    None => FenceProbeOutcome::Alive(vec![true; request.fences.len()]),
                })
                .collect()
        })
    };
    (probe, summary_rx, reply_tx)
}

async fn stop_monitor(shutdown: watch::Sender<bool>, handle: JoinHandle<()>) {
    shutdown.send(true).expect("signal shutdown");
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("fence monitor exits on shutdown")
        .expect("fence monitor task completes cleanly");
}

#[tokio::test]
async fn multi_workspace_batch_dispatches_each_workspace() {
    let registry: FenceRegistry = Arc::new(Mutex::new(HashMap::new()));
    let fence_a1 = test_fence("ws_a", "sess_a1");
    let fence_a2 = test_fence("ws_a", "sess_a2");
    let fence_b1 = test_fence("ws_b", "sess_b1");
    let rx_a1 = register_watch(&registry, &fence_a1);
    let rx_a1_shared = register_watch(&registry, &fence_a1);
    let rx_a2 = register_watch(&registry, &fence_a2);
    let rx_b1 = register_watch(&registry, &fence_b1);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (tick_tx, tick_rx) = tokio::sync::mpsc::unbounded_channel();
    let (probe, mut probe_rx, reply_tx) = probe_channels();
    let handle = tokio::spawn(run_fence_monitor_with(
        Arc::clone(&registry),
        Some(shutdown_rx),
        ChannelTicks { receiver: tick_rx },
        probe,
    ));

    tick_tx.send(()).expect("send tick");
    let first = probe_rx.recv().await.expect("first probe request");
    let mut by_workspace: HashMap<String, Vec<SessionFence>> = first.iter().cloned().collect();
    assert_eq!(
        by_workspace.len(),
        2,
        "one probe call covers both workspaces"
    );
    let ws_a = by_workspace.remove("ws_a").expect("ws_a group");
    let ws_b = by_workspace.remove("ws_b").expect("ws_b group");
    assert_eq!(ws_a.len(), 2);
    let mut ws_a_sessions: Vec<&str> = ws_a.iter().map(|fence| fence.session_id.as_str()).collect();
    ws_a_sessions.sort_unstable();
    assert_eq!(ws_a_sessions, ["sess_a1", "sess_a2"]);
    assert_eq!(ws_b.len(), 1);
    assert_eq!(ws_b[0].session_id, "sess_b1");

    reply_tx
        .send(alive_reply(&first, |_| true))
        .expect("reply alive");
    tick_tx.send(()).expect("send barrier tick");
    let second = probe_rx.recv().await.expect("second probe request");
    assert!(*rx_a1.borrow(), "alive ws_a watch must stay alive");
    assert!(
        *rx_a1_shared.borrow(),
        "alive shared ws_a watch must stay alive"
    );
    assert!(*rx_a2.borrow(), "alive ws_a second watch must stay alive");
    assert!(*rx_b1.borrow(), "alive ws_b watch must stay alive");

    reply_tx
        .send(alive_reply(&second, |_| true))
        .expect("reply alive again");
    stop_monitor(shutdown_tx, handle).await;
}

#[tokio::test]
async fn state_change_flips_only_the_changed_workspace_watches() {
    let registry: FenceRegistry = Arc::new(Mutex::new(HashMap::new()));
    let fence_a1 = test_fence("ws_a", "sess_a1");
    let fence_a2 = test_fence("ws_a", "sess_a2");
    let fence_b1 = test_fence("ws_b", "sess_b1");
    let rx_a1 = register_watch(&registry, &fence_a1);
    let rx_a1_shared = register_watch(&registry, &fence_a1);
    let rx_a2 = register_watch(&registry, &fence_a2);
    let rx_b1 = register_watch(&registry, &fence_b1);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (tick_tx, tick_rx) = tokio::sync::mpsc::unbounded_channel();
    let (probe, mut probe_rx, reply_tx) = probe_channels();
    let handle = tokio::spawn(run_fence_monitor_with(
        Arc::clone(&registry),
        Some(shutdown_rx),
        ChannelTicks { receiver: tick_rx },
        probe,
    ));

    tick_tx.send(()).expect("send initial tick");
    let first = probe_rx.recv().await.expect("initial probe request");
    reply_tx
        .send(alive_reply(&first, |_| true))
        .expect("reply alive");
    tick_tx.send(()).expect("send barrier tick");
    let second = probe_rx.recv().await.expect("barrier probe request");
    assert!(*rx_a1.borrow() && *rx_a1_shared.borrow() && *rx_a2.borrow() && *rx_b1.borrow());

    reply_tx
        .send(alive_reply(&second, |fence| fence.session_id != "sess_a1"))
        .expect("reply with a1 dead");
    tick_tx.send(()).expect("send tick after change");
    let third = probe_rx.recv().await.expect("probe request after change");
    assert!(!*rx_a1.borrow(), "changed fence must flip");
    assert!(
        !*rx_a1_shared.borrow(),
        "shared watch of changed fence must flip"
    );
    assert!(
        *rx_a2.borrow(),
        "sibling fence in the same workspace must stay alive"
    );
    assert!(*rx_b1.borrow(), "other workspace watch must stay alive");

    let mut failed_reply = alive_reply(&third, |_| true);
    failed_reply.insert("ws_a".to_owned(), Err(()));
    reply_tx
        .send(failed_reply)
        .expect("reply with ws_a failure");
    tick_tx.send(()).expect("send tick after failure");
    let fourth = probe_rx.recv().await.expect("probe request after failure");
    assert!(
        !*rx_a2.borrow(),
        "failed workspace query must flip remaining watches"
    );
    assert!(
        *rx_b1.borrow(),
        "failed workspace must not affect other workspaces"
    );

    reply_tx
        .send(alive_reply(&fourth, |_| true))
        .expect("reply after failure");
    stop_monitor(shutdown_tx, handle).await;
    assert!(
        !*rx_a1.borrow() && !*rx_a2.borrow(),
        "dead watches never resurrect"
    );
}

#[tokio::test]
async fn empty_registry_tick_is_a_noop_and_monitor_exits() {
    let registry: FenceRegistry = Arc::new(Mutex::new(HashMap::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let probe_calls = Arc::clone(&calls);
    let mut probe = move |requests: Vec<FenceProbeRequest>| {
        probe_calls.fetch_add(1, Ordering::Relaxed);
        std::future::ready(
            requests
                .iter()
                .map(|request| FenceProbeOutcome::Alive(vec![true; request.fences.len()]))
                .collect::<Vec<_>>(),
        )
    };
    let mut shutdown = None;
    assert!(run_fence_tick(&registry, &mut shutdown, &mut probe).await);
    assert_eq!(
        calls.load(Ordering::Relaxed),
        0,
        "empty tick must not probe"
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (tick_tx, tick_rx) = tokio::sync::mpsc::unbounded_channel();
    let monitor_calls = Arc::new(AtomicUsize::new(0));
    let probe_counter = Arc::clone(&monitor_calls);
    let probe = move |requests: Vec<FenceProbeRequest>| {
        probe_counter.fetch_add(1, Ordering::Relaxed);
        std::future::ready(
            requests
                .iter()
                .map(|request| FenceProbeOutcome::Alive(vec![true; request.fences.len()]))
                .collect::<Vec<_>>(),
        )
    };
    let handle = tokio::spawn(run_fence_monitor_with(
        registry,
        Some(shutdown_rx),
        ChannelTicks { receiver: tick_rx },
        probe,
    ));
    tick_tx.send(()).expect("send empty tick");
    stop_monitor(shutdown_tx, handle).await;
    assert_eq!(
        monitor_calls.load(Ordering::Relaxed),
        0,
        "empty registry monitor must not probe"
    );
}
