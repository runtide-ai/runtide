// SPDX-License-Identifier: Apache-2.0

//! Postgres pool gauge and acquire-wait histogram rendering.

use std::fmt::Write as _;

use ma_store::{ACQUIRE_WAIT_BUCKETS_SECONDS, PoolStats};

pub(super) fn write_pool_stats(output: &mut String, pool: &str, stats: &PoolStats) {
    let _ = writeln!(
        output,
        "runtide_db_pool_connections{{pool=\"{pool}\",state=\"size\"}} {}",
        stats.size
    );
    let _ = writeln!(
        output,
        "runtide_db_pool_connections{{pool=\"{pool}\",state=\"idle\"}} {}",
        stats.idle
    );
    let _ = writeln!(
        output,
        "runtide_db_pool_connections{{pool=\"{pool}\",state=\"max\"}} {}",
        stats.max
    );
    let acquire = &stats.acquire_wait;
    output.push_str(
        "# HELP runtide_db_pool_acquire_wait_seconds Time waiting to acquire a Postgres pool connection in seconds.\n\
         # TYPE runtide_db_pool_acquire_wait_seconds histogram\n",
    );
    let mut cumulative = 0_u64;
    for (index, bound) in ACQUIRE_WAIT_BUCKETS_SECONDS.iter().enumerate() {
        cumulative = cumulative.saturating_add(acquire.buckets[index]);
        let _ = writeln!(
            output,
            "runtide_db_pool_acquire_wait_seconds_bucket{{pool=\"{pool}\",le=\"{bound}\"}} {cumulative}"
        );
    }
    let count = acquire.count.max(cumulative);
    let _ = writeln!(
        output,
        "runtide_db_pool_acquire_wait_seconds_bucket{{pool=\"{pool}\",le=\"+Inf\"}} {count}"
    );
    let sum_seconds = acquire.total_micros as f64 / 1_000_000.0;
    let _ = writeln!(
        output,
        "runtide_db_pool_acquire_wait_seconds_sum{{pool=\"{pool}\"}} {sum_seconds:.6}"
    );
    let _ = writeln!(
        output,
        "runtide_db_pool_acquire_wait_seconds_count{{pool=\"{pool}\"}} {count}"
    );
}
