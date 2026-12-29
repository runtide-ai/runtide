// SPDX-License-Identifier: Apache-2.0

//! In-memory child registry and exit waiters for the `local-process` provider.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::{Mutex, watch};

#[derive(Debug, Clone, Copy)]
pub(super) enum LocalExit {
    Running,
    Exited(Option<i32>),
}

#[derive(Debug)]
pub(super) struct LocalChild {
    pub(super) pid: u32,
    pub(super) generation: u64,
    pub(super) exit: LocalExit,
}

#[derive(Debug)]
pub(super) struct LocalRegistry {
    pub(super) children: Mutex<BTreeMap<String, LocalChild>>,
    next_generation: AtomicU64,
    pub(super) changes: watch::Sender<u64>,
}

impl LocalRegistry {
    pub(super) fn new() -> Self {
        let (changes, _) = watch::channel(0_u64);
        Self {
            children: Mutex::new(BTreeMap::new()),
            next_generation: AtomicU64::new(1),
            changes,
        }
    }

    pub(super) fn next_generation(&self) -> u64 {
        self.next_generation.fetch_add(1, Ordering::Relaxed)
    }

    pub(super) fn notify(&self) {
        self.changes
            .send_modify(|value| *value = value.wrapping_add(1));
    }

    pub(super) async fn wait_for_exit(&self, launch_id: &str) -> Option<Option<i32>> {
        let mut receiver = self.changes.subscribe();
        loop {
            {
                let children = self.children.lock().await;
                let child = children.get(launch_id)?;
                if let LocalExit::Exited(code) = child.exit {
                    return Some(code);
                }
            }
            if receiver.changed().await.is_err() {
                return None;
            }
        }
    }

    pub(super) async fn wait_for_generation_exit(
        &self,
        launch_id: &str,
        generation: u64,
    ) -> Option<Option<i32>> {
        let mut receiver = self.changes.subscribe();
        loop {
            {
                let children = self.children.lock().await;
                match children.get(launch_id) {
                    Some(child) if child.generation == generation => {
                        if let LocalExit::Exited(code) = child.exit {
                            return Some(code);
                        }
                    }
                    _ => return None,
                }
            }
            if receiver.changed().await.is_err() {
                return None;
            }
        }
    }
}
