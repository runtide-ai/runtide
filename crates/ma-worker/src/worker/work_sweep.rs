// SPDX-License-Identifier: Apache-2.0

//! Reclaims host-side orphaned work directories under the worker `work_root`.
//!
//! Only `work-*` claim roots, `.ma-worker-ro-*` read-only mirrors, and orphaned
//! `.runtide-egress-ca-*` trust directories are eligible. Entries are
//! removed by name with `symlink_metadata` checks so symlinks are never followed or removed, and
//! an entry must be older than the lease TTL (and predate process start for the startup sweep)
//! so active claims are never reclaimed. Verification is asynchronous and non-blocking.

use std::path::Path;
use std::time::{Duration, SystemTime};

use ma_domain::sha256_hex;

use crate::config::WorkerConfig;
use crate::sandbox::EGRESS_CA_DIR_PREFIX;

const WORK_DIR_PREFIX: &str = "work-";
const MIRROR_DIR_PREFIX: &str = ".ma-worker-ro-";
/// Minimum age for runtime sweeps so an idle live claim is not mistaken for a leftover.
const RUNTIME_SWEEP_MIN_AGE: Duration = Duration::from_secs(60 * 60);
const MIN_SWEEP_INTERVAL: Duration = Duration::from_secs(30);

/// Name prefix of host work directories belonging to one claimed work item.
pub(super) fn work_dir_prefix(work_id: &str) -> String {
    format!("{WORK_DIR_PREFIX}{}-", sha256_hex(work_id))
}

/// Interval between periodic orphan work-directory sweeps.
pub(super) fn sweep_interval(config: &WorkerConfig) -> Duration {
    lease_ttl(config).max(MIN_SWEEP_INTERVAL)
}

fn lease_ttl(config: &WorkerConfig) -> Duration {
    let seconds = u64::try_from(config.heartbeat_ttl_seconds)
        .unwrap_or(1)
        .max(1);
    Duration::from_secs(seconds)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SweepKind {
    Work,
    Mirror,
}

fn classify(name: &str) -> Option<SweepKind> {
    if name.starts_with(WORK_DIR_PREFIX) {
        Some(SweepKind::Work)
    } else if name.starts_with(MIRROR_DIR_PREFIX) || name.starts_with(EGRESS_CA_DIR_PREFIX) {
        Some(SweepKind::Mirror)
    } else {
        None
    }
}

/// Eligibility bounds for one sweep pass.
#[derive(Debug, Clone)]
pub(super) struct SweepPolicy {
    /// Minimum time since the entry's last modification.
    pub min_age: Duration,
    /// Process start captured before any claim could create a directory.
    pub process_start: SystemTime,
    /// Startup sweeps only remove entries that predate process start.
    pub startup: bool,
    /// `work-<hash>-` prefixes for claims owned by this process.
    pub live_work_prefixes: Vec<String>,
}

/// Sweeps orphaned work directories for startup or periodic reclamation.
///
/// Returns the number of removed directories; `keep_workdirs` disables the sweep entirely.
pub(super) async fn sweep_orphaned_workdirs(
    config: &WorkerConfig,
    process_start: SystemTime,
    live_work_prefixes: &[String],
    startup: bool,
) -> std::io::Result<usize> {
    if config.keep_workdirs {
        return Ok(0);
    }
    let min_age = if startup {
        lease_ttl(config)
    } else {
        lease_ttl(config).max(RUNTIME_SWEEP_MIN_AGE)
    };
    let policy = SweepPolicy {
        min_age,
        process_start,
        startup,
        live_work_prefixes: live_work_prefixes.to_vec(),
    };
    sweep_work_root(&config.work_root, SystemTime::now(), &policy).await
}

/// Lists `work_root` and removes eligible directories, skipping symlinks and non-directories.
pub(super) async fn sweep_work_root(
    work_root: &Path,
    now: SystemTime,
    policy: &SweepPolicy,
) -> std::io::Result<usize> {
    let mut entries = match tokio::fs::read_dir(work_root).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error),
    };
    let mut removed = 0usize;
    let mut first_error: Option<std::io::Error> = None;
    loop {
        let entry = match entries.next_entry().await {
            Ok(Some(entry)) => entry,
            Ok(None) => break,
            Err(error) => {
                first_error.get_or_insert(error);
                break;
            }
        };
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(kind) = classify(name) else {
            continue;
        };
        if kind == SweepKind::Work
            && policy
                .live_work_prefixes
                .iter()
                .any(|prefix| name.starts_with(prefix))
        {
            continue;
        }
        let path = entry.path();
        let metadata = match tokio::fs::symlink_metadata(&path).await {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                first_error.get_or_insert(error);
                continue;
            }
        };
        let file_type = metadata.file_type();
        if file_type.is_symlink() || !file_type.is_dir() {
            continue;
        }
        let Ok(modified) = metadata.modified() else {
            continue;
        };
        let Ok(age) = now.duration_since(modified) else {
            continue;
        };
        if age < policy.min_age {
            continue;
        }
        // Startup never removes anything created after this process started, and mirror roots
        // are not attributable to a work id, so they are only reclaimed across process restarts.
        if modified >= policy.process_start && (policy.startup || kind == SweepKind::Mirror) {
            continue;
        }
        match tokio::fs::remove_dir_all(&path).await {
            Ok(()) => removed += 1,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(removed),
    }
}
