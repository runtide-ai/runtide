// SPDX-License-Identifier: Apache-2.0

//! Unit tests for notification-driven interrupt invalidation and the bounded
//! database fallback window.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::MutexGuard;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use ma_store::SessionEventNotice;
use tokio::sync::{broadcast, watch};
use tokio::task::yield_now;
use tokio::time::timeout;

use super::super::interrupt_hub::{FALLBACK_DB_CHECK_INTERVAL, InterruptHub, run_listener};

/// Reads the hub's active-session registry directly: production keeps no
/// test-only accessors.
trait HubProbe {
    fn active_count(&self) -> usize;
    fn subscription_count(&self, session_id: &str) -> usize;
    fn is_dirty(&self, session_id: &str) -> bool;
}

impl HubProbe for InterruptHub {
    fn active_count(&self) -> usize {
        registry(self).len()
    }

    fn subscription_count(&self, session_id: &str) -> usize {
        registry(self)
            .get(session_id)
            .map_or(0, |subscribers| subscribers.len())
    }

    fn is_dirty(&self, session_id: &str) -> bool {
        registry(self).get(session_id).is_some_and(|subscribers| {
            subscribers
                .iter()
                .any(|dirty| dirty.load(Ordering::Acquire))
        })
    }
}

fn registry(hub: &InterruptHub) -> MutexGuard<'_, HashMap<String, Vec<Arc<AtomicBool>>>> {
    hub.active.lock().expect("active registry lock")
}

/// Longest a test waits for the listener task to publish a state change.
const OBSERVE: Duration = Duration::from_secs(5);

fn notice(session_id: &str) -> SessionEventNotice {
    SessionEventNotice {
        workspace_id: Some("wrk_test".to_owned()),
        session_id: session_id.to_owned(),
        max_seq: None,
    }
}

/// Polls `condition`, yielding to the runtime between probes, bounded by
/// [`OBSERVE`] so a listener that never publishes the state fails instead of
/// hanging.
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

struct Listener {
    task: tokio::task::JoinHandle<()>,
    notices: broadcast::Sender<SessionEventNotice>,
    readiness: watch::Sender<bool>,
    shutdown: watch::Sender<bool>,
}

/// Spawns [`run_listener`] over fresh channels; `#[tokio::test]` runs a
/// single-threaded runtime, so the task only advances when the test yields.
/// The notification channel holds one slot so a test that sends several
/// notices before yielding deterministically drives the lagged-receiver path.
fn spawn_listener(hub: &Arc<InterruptHub>, readiness: bool) -> Listener {
    let (notices, events) = broadcast::channel(1);
    let (readiness_tx, readiness_rx) = watch::channel(readiness);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let listener_hub = Arc::clone(hub);
    let task = tokio::spawn(async move {
        run_listener(listener_hub, events, readiness_rx, shutdown_rx).await;
    });
    Listener {
        task,
        notices,
        readiness: readiness_tx,
        shutdown: shutdown_tx,
    }
}

/// Signals shutdown and waits for the task to exit. Readiness is asserted by
/// each caller: shutdown leaves it unchanged, while a closed notification
/// stream clears it.
async fn stop_listener(listener: Listener) {
    let Listener {
        task,
        notices,
        readiness,
        shutdown,
    } = listener;
    let _ = shutdown.send(true);
    timeout(OBSERVE, task)
        .await
        .expect("listener task must exit on shutdown")
        .expect("listener task must not panic");
    drop((notices, readiness));
}

#[test]
fn notification_dirty_flag_and_fallback_window_gate_db_checks() {
    let hub = Arc::new(InterruptHub::new());
    let first = hub.subscribe("ses_a");
    let second = hub.subscribe("ses_b");
    hub.set_listener_ready(true);
    assert!(hub.is_dirty("ses_a") && hub.is_dirty("ses_b"));

    let base = Instant::now();
    // Reconnect invalidation costs one check per session, then the fast path
    // suppresses further queries.
    assert!(first.needs_db_check_at(base));
    assert!(!first.needs_db_check_at(base));
    assert!(second.needs_db_check_at(base));
    assert!(!second.needs_db_check_at(base));

    // A notification for one session wakes exactly that session.
    hub.mark_dirty("ses_a");
    assert!(first.needs_db_check_at(base));
    assert!(!first.needs_db_check_at(base + Duration::from_secs(1)));
    assert!(
        !second.needs_db_check_at(base + Duration::from_secs(2)),
        "another session's notification must not wake this subscription"
    );

    // Even a healthy listener re-checks once the fallback window elapses.
    assert!(first.needs_db_check_at(base + FALLBACK_DB_CHECK_INTERVAL));
    assert!(!first.needs_db_check_at(base + FALLBACK_DB_CHECK_INTERVAL));

    // Marking an inactive session is a no-op.
    hub.mark_dirty("ses_missing");
    assert!(!hub.is_dirty("ses_a"));
    assert!(
        !first.needs_db_check_at(base + FALLBACK_DB_CHECK_INTERVAL),
        "the fallback window restarts from the query it just forced"
    );
}

#[test]
fn unready_listener_forces_every_check_to_query_the_database() {
    let hub = Arc::new(InterruptHub::new());
    let sub = hub.subscribe("ses_a");
    let base = Instant::now();
    assert!(!hub.listener_ready());
    for attempt in 0..3 {
        assert!(
            sub.needs_db_check_at(base),
            "without a healthy listener attempt {attempt} must still query Postgres"
        );
        assert!(sub.needs_db_check());
    }
}

#[test]
fn reconnect_transitions_invalidate_all_active_sessions() {
    let hub = Arc::new(InterruptHub::new());
    let sub = hub.subscribe("ses_a");
    hub.set_listener_ready(true);
    let base = Instant::now();
    assert!(
        hub.is_dirty("ses_a"),
        "first connect marks active sessions dirty"
    );
    assert!(sub.needs_db_check_at(base));
    assert!(!sub.needs_db_check_at(base));

    // Losing the listener forces queries without touching the dirty flags.
    hub.set_listener_ready(false);
    assert!(!hub.is_dirty("ses_a"));
    assert!(sub.needs_db_check_at(base));

    // Reconnecting invalidates again at the very same instant.
    hub.set_listener_ready(true);
    assert!(hub.is_dirty("ses_a"));
    assert!(sub.needs_db_check_at(base));
    assert!(!sub.needs_db_check_at(base));

    // A redundant readiness signal does not invalidate anything.
    hub.set_listener_ready(true);
    assert!(!hub.is_dirty("ses_a"));
}

#[test]
fn subscription_guard_unregisters_session_on_drop() {
    let hub = Arc::new(InterruptHub::new());
    let _first = hub.subscribe("ses_a");
    let second = hub.subscribe("ses_b");
    assert_eq!(hub.active_count(), 2);

    drop(_first);
    assert_eq!(hub.active_count(), 1);
    hub.mark_dirty("ses_a");
    assert!(
        !hub.is_dirty("ses_a"),
        "unregistered sessions are not tracked"
    );
    assert_eq!(hub.active_count(), 1, "marking must not re-register");

    // Concurrent subscriptions for one session are tracked independently, so a
    // stale guard's drop must leave the live registration alone.
    let stale = hub.subscribe("ses_c");
    let replacement = hub.subscribe("ses_c");
    assert_eq!(hub.active_count(), 2);
    assert_eq!(hub.subscription_count("ses_c"), 2);
    drop(stale);
    assert_eq!(hub.active_count(), 2);
    assert_eq!(
        hub.subscription_count("ses_c"),
        1,
        "dropping one guard must not unregister its sibling subscription"
    );
    hub.mark_dirty("ses_c");
    assert!(
        hub.is_dirty("ses_c"),
        "the replacement still receives events"
    );
    assert!(replacement.needs_db_check());
    drop(replacement);
    assert_eq!(hub.active_count(), 1);
    assert!(!hub.is_dirty("ses_c"));

    drop(second);
    assert_eq!(hub.active_count(), 0);
}

#[test]
fn concurrent_subscriptions_for_one_session_fan_out_notifications() {
    let hub = Arc::new(InterruptHub::new());
    let parent = hub.subscribe("ses_shared");
    let child = hub.subscribe("ses_shared");
    assert_eq!(hub.active_count(), 1);
    assert_eq!(hub.subscription_count("ses_shared"), 2);

    // First connect invalidates every subscription for the session.
    hub.set_listener_ready(true);
    let base = Instant::now();
    assert!(parent.needs_db_check_at(base));
    assert!(!parent.needs_db_check_at(base));
    assert!(child.needs_db_check_at(base));
    assert!(!child.needs_db_check_at(base));

    // A notification must wake every subscriber, not only the last one.
    hub.mark_dirty("ses_shared");
    assert!(parent.needs_db_check_at(base + Duration::from_secs(1)));
    assert!(child.needs_db_check_at(base + Duration::from_secs(1)));

    // Reconnect invalidation fans out to every subscriber as well.
    hub.set_listener_ready(false);
    hub.set_listener_ready(true);
    assert!(parent.needs_db_check_at(base + Duration::from_secs(2)));
    assert!(child.needs_db_check_at(base + Duration::from_secs(2)));

    // Dropping the parent run leaves the child run registered and notified.
    drop(parent);
    assert_eq!(hub.active_count(), 1);
    assert_eq!(hub.subscription_count("ses_shared"), 1);
    hub.mark_dirty("ses_shared");
    assert!(hub.is_dirty("ses_shared"));
    assert!(child.needs_db_check_at(base + Duration::from_secs(3)));

    drop(child);
    assert_eq!(hub.active_count(), 0);
    assert!(!hub.is_dirty("ses_shared"));
}

#[tokio::test]
async fn broadcast_lag_marks_every_active_session_dirty() {
    let hub = Arc::new(InterruptHub::new());
    let first = hub.subscribe("ses_a");
    let second = hub.subscribe("ses_b");
    // Start unready so the only thing that can mark sessions dirty here is the
    // lag the overflowing channel produces.
    let listener = spawn_listener(&hub, false);

    // The listener task cannot run before the next await, so these three sends
    // overflow the one-slot channel and the receiver reports lag instead of
    // silently losing wake-ups.
    for session in ["ses_a", "ses_b", "ses_a"] {
        let _ = listener.notices.send(notice(session));
    }

    assert!(
        yield_until(|| hub.is_dirty("ses_a") && hub.is_dirty("ses_b")).await,
        "a lagged receiver must fall back to checking every active session"
    );
    // The lag flag costs exactly one database check per session; a following
    // check at the same instant rides the fast path again.
    hub.set_listener_ready(true);
    let base = Instant::now();
    assert!(first.needs_db_check_at(base));
    assert!(second.needs_db_check_at(base));
    assert!(!first.needs_db_check_at(base));
    assert!(!second.needs_db_check_at(base));
    stop_listener(listener).await;
    // The test itself raised readiness to true to measure the lag flag's
    // cost; shutdown must preserve that state, not clear it.
    assert!(
        hub.listener_ready(),
        "shutdown must leave the hub's current readiness unchanged"
    );
}

#[tokio::test]
async fn listener_task_propagates_readiness_and_single_session_notifications() {
    let hub = Arc::new(InterruptHub::new());
    let first = hub.subscribe("ses_a");
    let second = hub.subscribe("ses_b");
    let listener = spawn_listener(&hub, true);

    assert!(
        yield_until(|| hub.listener_ready()).await,
        "the listener must adopt the initial watch value"
    );
    // Consume the startup invalidation so only the notification below can mark
    // anything dirty.
    assert!(first.needs_db_check());
    assert!(second.needs_db_check());
    assert!(!hub.is_dirty("ses_b"));

    listener
        .notices
        .send(notice("ses_a"))
        .expect("notification channel open");
    assert!(yield_until(|| hub.is_dirty("ses_a")).await);
    assert!(
        !hub.is_dirty("ses_b"),
        "one notification must not invalidate other sessions"
    );
    assert!(first.needs_db_check());

    // Losing readiness forces database checks for every session.
    listener
        .readiness
        .send(false)
        .expect("readiness receiver alive");
    assert!(yield_until(|| !hub.listener_ready()).await);
    assert!(second.needs_db_check());

    // Reconnecting re-invalidates active sessions.
    listener
        .readiness
        .send(true)
        .expect("readiness receiver alive");
    assert!(yield_until(|| hub.listener_ready()).await);
    assert!(
        hub.is_dirty("ses_b"),
        "reconnect must invalidate sessions the listener never saw"
    );
    stop_listener(listener).await;
    assert!(
        hub.listener_ready(),
        "shutdown must preserve the readiness the last watch value published"
    );
}

#[tokio::test]
async fn shutdown_preserves_listener_readiness_during_drain() {
    let hub = Arc::new(InterruptHub::new());
    let sub = hub.subscribe("ses_a");
    let listener = spawn_listener(&hub, true);
    assert!(
        yield_until(|| hub.listener_ready()).await,
        "the listener must publish readiness before shutdown"
    );
    // Consume the startup invalidation so the subscription is on the fast path.
    let base = Instant::now();
    assert!(sub.needs_db_check_at(base));
    assert!(!sub.needs_db_check_at(base));

    stop_listener(listener).await;

    // Runs still draining after the shutdown signal must keep their bounded
    // fallback window instead of flipping into every-tick database polling.
    assert!(
        hub.listener_ready(),
        "shutdown must leave listener readiness unchanged"
    );
    assert!(
        !sub.needs_db_check_at(base + Duration::from_secs(1)),
        "shutdown must not force draining runs into a database check"
    );
    assert!(
        sub.needs_db_check_at(base + FALLBACK_DB_CHECK_INTERVAL),
        "the fallback window still costs one check once it elapses"
    );
}

#[tokio::test]
async fn closed_notifications_fall_back_to_database_checks() {
    let hub = Arc::new(InterruptHub::new());
    let sub = hub.subscribe("ses_a");
    let listener = spawn_listener(&hub, true);
    assert!(yield_until(|| hub.listener_ready()).await);
    let base = Instant::now();
    assert!(sub.needs_db_check_at(base));
    assert!(!sub.needs_db_check_at(base));

    // Dropping the store sender closes the notification stream: the listener
    // exits and readiness clears, so checks can no longer be suppressed.
    drop(listener.notices);
    timeout(OBSERVE, listener.task)
        .await
        .expect("listener task must exit once notifications close")
        .expect("listener task must not panic");
    assert!(!hub.listener_ready());
    for attempt in 0..3 {
        assert!(
            sub.needs_db_check_at(base),
            "attempt {attempt} must query Postgres without notifications"
        );
    }
    drop((listener.readiness, listener.shutdown));
}

#[tokio::test]
async fn listener_exits_when_shutdown_is_already_set() {
    let hub = Arc::new(InterruptHub::new());
    hub.set_listener_ready(true);
    let (notices, events) = broadcast::channel(4);
    let (_readiness_tx, readiness_rx) = watch::channel(true);
    let (shutdown_tx, shutdown_rx) = watch::channel(true);

    run_listener(Arc::clone(&hub), events, readiness_rx, shutdown_rx).await;

    assert!(
        hub.listener_ready(),
        "returning before the loop must leave the readiness the startup watch value published"
    );
    drop(notices);
    drop(shutdown_tx);

    // Symmetric case: a listener that never became ready must not have its
    // unready state altered by the shutdown signal either.
    let hub = Arc::new(InterruptHub::new());
    let (notices, events) = broadcast::channel(4);
    let (_readiness_tx, readiness_rx) = watch::channel(false);
    let (shutdown_tx, shutdown_rx) = watch::channel(true);

    run_listener(Arc::clone(&hub), events, readiness_rx, shutdown_rx).await;

    assert!(
        !hub.listener_ready(),
        "shutdown must not manufacture readiness the watch value never published"
    );
    drop(notices);
    drop(shutdown_tx);
}
