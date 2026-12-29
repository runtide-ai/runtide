// SPDX-License-Identifier: Apache-2.0

//! Postgres pool acquire-wait histogram tracking.

use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use sqlx::pool::PoolConnection;
use sqlx::{PgPool, Postgres, Transaction};

use crate::{PoolStats, Store, StoreError};

/// Upper bounds of the pool acquire-wait histogram, in seconds.
pub const ACQUIRE_WAIT_BUCKETS_SECONDS: [f64; 12] = [
    0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
];

const ACQUIRE_WAIT_BUCKET_COUNT: usize = ACQUIRE_WAIT_BUCKETS_SECONDS.len();
const ACQUIRE_WAIT_BUCKET_MICROS: [u64; ACQUIRE_WAIT_BUCKET_COUNT] = [
    500, 1_000, 5_000, 10_000, 25_000, 50_000, 100_000, 250_000, 500_000, 1_000_000, 2_500_000,
    5_000_000,
];

/// Cumulative snapshot of pool acquire-wait observations.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PoolAcquireWaitStats {
    /// Per-bucket observation counts (`le` the matching
    /// [`ACQUIRE_WAIT_BUCKETS_SECONDS`] bound).
    pub buckets: [u64; ACQUIRE_WAIT_BUCKET_COUNT],
    /// Sum of all observed waits in microseconds.
    pub total_micros: u64,
    /// Total number of observed acquires.
    pub count: u64,
}

#[derive(Debug)]
pub(crate) struct PoolAcquireTracker {
    state: Mutex<PoolAcquireState>,
}

impl Default for PoolAcquireTracker {
    fn default() -> Self {
        Self {
            state: Mutex::new(PoolAcquireState::default()),
        }
    }
}

#[derive(Debug, Default)]
struct PoolAcquireState {
    buckets: [u64; ACQUIRE_WAIT_BUCKET_COUNT],
    total_micros: u64,
    count: u64,
}

impl PoolAcquireTracker {
    pub(crate) fn observe(&self, waited: Duration) {
        let micros = u64::try_from(waited.as_micros()).unwrap_or(u64::MAX);
        let mut state = lock(&self.state);
        state.count = state.count.saturating_add(1);
        state.total_micros = state.total_micros.saturating_add(micros);
        if let Some(index) = ACQUIRE_WAIT_BUCKET_MICROS
            .iter()
            .position(|bound| micros <= *bound)
        {
            state.buckets[index] = state.buckets[index].saturating_add(1);
        }
    }

    pub(crate) fn snapshot(&self) -> PoolAcquireWaitStats {
        let state = lock(&self.state);
        PoolAcquireWaitStats {
            buckets: state.buckets,
            total_micros: state.total_micros,
            count: state.count,
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

async fn acquire_timed(
    pool: &PgPool,
    tracker: &PoolAcquireTracker,
) -> Result<PoolConnection<Postgres>, StoreError> {
    let started = Instant::now();
    let connection = pool.acquire().await?;
    tracker.observe(started.elapsed());
    Ok(connection)
}

impl Store {
    pub(crate) async fn acquire_primary_conn(
        &self,
    ) -> Result<PoolConnection<Postgres>, StoreError> {
        acquire_timed(&self.pool, &self.pool_acquire).await
    }

    pub(crate) async fn begin_primary_tx(
        &self,
    ) -> Result<Transaction<'static, Postgres>, StoreError> {
        let connection = self.acquire_primary_conn().await?;
        Ok(Transaction::begin(connection, None).await?)
    }

    pub(crate) async fn begin_lock_tx(&self) -> Result<Transaction<'static, Postgres>, StoreError> {
        let connection = acquire_timed(&self.lock_pool, &self.lock_pool_acquire).await?;
        Ok(Transaction::begin(connection, None).await?)
    }

    /// Snapshot of the handler pool's connection utilization and acquire-wait histogram.
    #[must_use]
    pub fn pool_stats(&self) -> PoolStats {
        pool_stats(&self.pool, &self.pool_acquire)
    }

    /// Snapshot of the idempotency lock pool's connection utilization and acquire-wait histogram.
    #[must_use]
    pub fn lock_pool_stats(&self) -> PoolStats {
        pool_stats(&self.lock_pool, &self.lock_pool_acquire)
    }
}

fn pool_stats(pool: &PgPool, tracker: &PoolAcquireTracker) -> PoolStats {
    PoolStats {
        size: pool.size(),
        idle: u32::try_from(pool.num_idle()).unwrap_or(u32::MAX),
        max: pool.options().get_max_connections(),
        acquire_wait: tracker.snapshot(),
    }
}
