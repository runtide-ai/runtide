// SPDX-License-Identifier: Apache-2.0

//! Cheap, bounded pre-authentication rate and concurrency limiting.
//!
//! The limiter runs before credential extraction so invalid-key floods cannot
//! spend database connections or OIDC verification work without bound. It uses
//! a per-client token bucket (bounded number of tracked clients) plus a global
//! semaphore that caps concurrent authentication attempts.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const MAX_TRACKED_CLIENTS: usize = 4096;
const DEFAULT_REQUESTS_PER_MINUTE: u32 = 600;
const DEFAULT_MAX_CONCURRENT: u32 = 128;

struct Bucket {
    tokens: f64,
    updated: Instant,
}

/// Bounded per-client token bucket with a global concurrency budget.
pub struct PreAuthLimiter {
    capacity: f64,
    refill_per_second: f64,
    max_clients: usize,
    clients: Mutex<HashMap<String, Bucket>>,
    concurrent: Arc<Semaphore>,
}

impl fmt::Debug for PreAuthLimiter {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let tracked = match self.clients.lock() {
            Ok(guard) => guard.len(),
            Err(poisoned) => poisoned.into_inner().len(),
        };
        formatter
            .debug_struct("PreAuthLimiter")
            .field("capacity", &self.capacity)
            .field("refill_per_second", &self.refill_per_second)
            .field("max_clients", &self.max_clients)
            .field("tracked_clients", &tracked)
            .field("concurrent", &self.concurrent)
            .finish()
    }
}

impl Default for PreAuthLimiter {
    fn default() -> Self {
        Self::new(DEFAULT_REQUESTS_PER_MINUTE, DEFAULT_MAX_CONCURRENT)
    }
}

impl PreAuthLimiter {
    /// Creates a limiter allowing `requests_per_minute` requests per client
    /// burst and up to `max_concurrent` simultaneous authentication attempts.
    #[must_use]
    pub fn new(requests_per_minute: u32, max_concurrent: u32) -> Self {
        let requests_per_minute = requests_per_minute.max(1);
        let max_concurrent = max_concurrent.max(1);
        let capacity = f64::from(requests_per_minute);
        Self {
            capacity,
            refill_per_second: capacity / 60.0,
            max_clients: MAX_TRACKED_CLIENTS,
            clients: Mutex::new(HashMap::new()),
            concurrent: Arc::new(Semaphore::new(max_concurrent as usize)),
        }
    }

    /// Consumes one token for `client`, returning a retry delay in seconds when
    /// the client's budget is exhausted.
    pub(crate) fn check(&self, client: &str) -> Result<(), u32> {
        self.check_at(client, Instant::now())
    }

    fn refilled_tokens(&self, bucket: &Bucket, now: Instant) -> f64 {
        let elapsed = now.saturating_duration_since(bucket.updated);
        if elapsed.is_zero() {
            bucket.tokens
        } else {
            (bucket.tokens + elapsed.as_secs_f64() * self.refill_per_second).min(self.capacity)
        }
    }

    fn evict_for_insert(&self, clients: &mut HashMap<String, Bucket>, now: Instant) {
        // First drop completely idle buckets whose quota has refilled to full
        // capacity: removing them loses no throttling state.
        clients.retain(|_, bucket| self.refilled_tokens(bucket, now) < self.capacity);
        if clients.len() < self.max_clients {
            return;
        }
        // Still full under an active high-cardinality flood: evict one entry
        // rather than clearing the whole map, preferring the least-depleted
        // bucket (tie-broken by oldest update) so actively throttled clients
        // cannot reset their own counters by spoofing new peer addresses.
        let victim = clients
            .iter()
            .max_by(|(_, left), (_, right)| {
                let left_tokens = self.refilled_tokens(left, now);
                let right_tokens = self.refilled_tokens(right, now);
                left_tokens
                    .total_cmp(&right_tokens)
                    .then_with(|| right.updated.cmp(&left.updated))
            })
            .map(|(key, _)| key.clone());
        if let Some(victim) = victim {
            clients.remove(&victim);
        }
    }

    pub(crate) fn check_at(&self, client: &str, now: Instant) -> Result<(), u32> {
        let mut clients = match self.clients.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        if !clients.contains_key(client) && clients.len() >= self.max_clients {
            self.evict_for_insert(&mut clients, now);
        }
        let bucket = clients.entry(client.to_owned()).or_insert(Bucket {
            tokens: self.capacity,
            updated: now,
        });
        let elapsed = now.saturating_duration_since(bucket.updated);
        if !elapsed.is_zero() {
            bucket.tokens =
                (bucket.tokens + elapsed.as_secs_f64() * self.refill_per_second).min(self.capacity);
            bucket.updated = now;
        }
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            Ok(())
        } else {
            let deficit = 1.0 - bucket.tokens;
            let seconds = (deficit / self.refill_per_second)
                .ceil()
                .clamp(1.0, f64::from(u32::MAX));
            Err(seconds as u32)
        }
    }

    /// Tries to reserve one global concurrent authentication slot.
    pub(crate) fn try_accept(&self) -> Option<OwnedSemaphorePermit> {
        self.concurrent.clone().try_acquire_owned().ok()
    }
}
