// SPDX-License-Identifier: Apache-2.0

//! Startup work-root recovery and unknown-directory retention cleanup.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use time::OffsetDateTime;
use tokio::fs::DirEntry;

use super::StartupSummary;
use super::reaper::resource_from_provider_file;
use super::types::{UNKNOWN_DIR_RETENTION_DAYS, is_live_row};
use crate::client::SnapshotRow;
use crate::provider::{Provider, ProviderStatus};
use crate::work_root::{
    ProviderFile, WorkRootError, read_provider_file, remove_launch_credential, remove_launch_dir,
    validate_launch_id,
};

#[derive(Debug, Default)]
struct RecoveryDelta {
    adopted: usize,
    stopped: usize,
    removed_unknown: usize,
}

impl RecoveryDelta {
    fn add_to(self, summary: &mut StartupSummary) {
        summary.adopted += self.adopted;
        summary.stopped += self.stopped;
        summary.removed_unknown += self.removed_unknown;
    }
}

pub(super) async fn recover_work_root(
    work_root: &Path,
    providers: &BTreeMap<String, Arc<dyn Provider>>,
    rows: &[SnapshotRow],
    protected: &BTreeSet<String>,
    now: OffsetDateTime,
) -> Result<StartupSummary, WorkRootError> {
    let live: BTreeSet<String> = rows
        .iter()
        .filter(|row| is_live_row(row))
        .map(|row| row.launch_request_id.clone())
        .collect();
    let mut summary = StartupSummary::default();
    let mut entries = match tokio::fs::read_dir(work_root).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(summary),
        Err(error) => return Err(io_error(work_root, error)),
    };
    while let Some(entry) = entries
        .next_entry()
        .await
        .map_err(|error| io_error(work_root, error))?
    {
        let delta = process_entry(work_root, providers, &live, protected, &entry, now)
            .await
            .map_err(|error| io_error(work_root, error))?;
        delta.add_to(&mut summary);
    }
    Ok(summary)
}

fn io_error(path: &Path, error: std::io::Error) -> WorkRootError {
    WorkRootError::Io {
        path: path.to_path_buf(),
        reason: error.to_string(),
    }
}

async fn process_entry(
    work_root: &Path,
    providers: &BTreeMap<String, Arc<dyn Provider>>,
    live: &BTreeSet<String>,
    protected: &BTreeSet<String>,
    entry: &DirEntry,
    now: OffsetDateTime,
) -> Result<RecoveryDelta, std::io::Error> {
    let file_type = match entry.file_type().await {
        Ok(file_type) => file_type,
        Err(error) => {
            tracing::warn!(%error, "startup recovery could not inspect work-root entry");
            return Ok(RecoveryDelta::default());
        }
    };
    if !file_type.is_dir() {
        return Ok(RecoveryDelta::default());
    }
    let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
        tracing::warn!("startup recovery encountered a non-UTF-8 work-root directory");
        return Ok(RecoveryDelta::default());
    };
    if validate_launch_id(&name).is_err() {
        let removed = remove_old_unknown_dir(&entry.path(), now).await;
        return Ok(RecoveryDelta {
            removed_unknown: usize::from(removed),
            ..RecoveryDelta::default()
        });
    }
    if protected.contains(&name) {
        return Ok(RecoveryDelta::default());
    }
    let is_live = live.contains(&name);
    let file = match read_provider_file(work_root, &name).await {
        Ok(file) => file,
        Err(error) => {
            tracing::warn!(%name, %error, "startup recovery skipped unreadable provider metadata");
            if !is_live {
                remove_launch_credential(work_root, &name).await;
                remove_launch_dir(work_root, &name).await;
            }
            return Ok(RecoveryDelta::default());
        }
    };
    Ok(recover_launch_dir(work_root, providers, &name, is_live, file.as_ref()).await)
}

async fn recover_launch_dir(
    work_root: &Path,
    providers: &BTreeMap<String, Arc<dyn Provider>>,
    launch_id: &str,
    is_live: bool,
    file: Option<&ProviderFile>,
) -> RecoveryDelta {
    let Some(file) = file else {
        if !is_live {
            cleanup_launch_dir(work_root, launch_id).await;
        }
        return RecoveryDelta::default();
    };
    let Some(provider) = providers.get(&file.profile) else {
        tracing::warn!(
            %launch_id,
            profile = %file.profile,
            is_live,
            "startup recovery found a launch whose profile is not configured"
        );
        if !is_live {
            remove_launch_credential(work_root, launch_id).await;
        }
        return RecoveryDelta::default();
    };
    let resource = resource_from_provider_file(launch_id, file, None);
    if is_live {
        recover_live_launch(work_root, provider.as_ref(), launch_id, &resource).await
    } else {
        recover_nonlive_launch(work_root, provider.as_ref(), launch_id, &resource).await
    }
}

async fn recover_live_launch(
    work_root: &Path,
    provider: &dyn Provider,
    launch_id: &str,
    resource: &crate::provider::ProviderResource,
) -> RecoveryDelta {
    match provider.probe(resource).await {
        ProviderStatus::Running => {
            tracing::info!(%launch_id, "startup recovery adopted live provider resource");
            RecoveryDelta {
                adopted: 1,
                ..RecoveryDelta::default()
            }
        }
        ProviderStatus::Exited { .. } | ProviderStatus::Missing => {
            match provider.stop(resource).await {
                Ok(()) => {
                    cleanup_launch_dir(work_root, launch_id).await;
                    RecoveryDelta {
                        stopped: 1,
                        ..RecoveryDelta::default()
                    }
                }
                Err(error) => {
                    tracing::warn!(%launch_id, %error, "startup recovery could not stop stale live resource");
                    RecoveryDelta::default()
                }
            }
        }
        ProviderStatus::Unreachable => {
            tracing::warn!(
                %launch_id,
                "startup recovery could not probe live provider resource; leaving it in place"
            );
            RecoveryDelta::default()
        }
    }
}

async fn recover_nonlive_launch(
    work_root: &Path,
    provider: &dyn Provider,
    launch_id: &str,
    resource: &crate::provider::ProviderResource,
) -> RecoveryDelta {
    let delta = match provider.stop(resource).await {
        Ok(()) => {
            tracing::info!(%launch_id, "startup recovery stopped non-live provider resource");
            RecoveryDelta {
                stopped: 1,
                ..RecoveryDelta::default()
            }
        }
        Err(error) => {
            tracing::warn!(%launch_id, %error, "startup recovery failed to stop non-live resource");
            RecoveryDelta::default()
        }
    };
    cleanup_launch_dir(work_root, launch_id).await;
    delta
}

async fn cleanup_launch_dir(work_root: &Path, launch_id: &str) {
    remove_launch_credential(work_root, launch_id).await;
    remove_launch_dir(work_root, launch_id).await;
}

async fn unknown_dir_age(path: &Path, now: OffsetDateTime) -> Option<time::Duration> {
    let metadata = match tokio::fs::symlink_metadata(path).await {
        Ok(metadata) => metadata,
        Err(error) => {
            tracing::warn!(%error, "startup recovery could not inspect unknown work-root entry");
            return None;
        }
    };
    let modified = match metadata.modified() {
        Ok(modified) => OffsetDateTime::from(modified),
        Err(error) => {
            tracing::warn!(%error, "startup recovery could not read unknown directory mtime");
            return None;
        }
    };
    Some(now - modified)
}

async fn remove_dir_tree(path: &Path) -> bool {
    match tokio::fs::remove_dir_all(path).await {
        Ok(()) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => {
            tracing::warn!(%error, "startup recovery could not remove unknown work-root directory");
            false
        }
    }
}

async fn remove_old_unknown_dir(path: &Path, now: OffsetDateTime) -> bool {
    let Some(age) = unknown_dir_age(path, now).await else {
        return false;
    };
    if age < time::Duration::days(UNKNOWN_DIR_RETENTION_DAYS) {
        return false;
    }
    tracing::warn!(
        path = %path.display(),
        "removing unknown work-root directory older than retention window"
    );
    remove_dir_tree(path).await
}
