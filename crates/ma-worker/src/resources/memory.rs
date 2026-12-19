// SPDX-License-Identifier: Apache-2.0

//! Memory store hydration and write-back synchronization.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use secrecy::ExposeSecret;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use ma_api::resources::MAX_MEMORY_CONTENT_BYTES;

use crate::client::{WorkItem, WorkerClient, WorkerError};
use crate::sandbox::Sandbox;

use super::{HydratedResources, wait_for_stop};

const MAX_MEMORY_FILE_BYTES: usize = MAX_MEMORY_CONTENT_BYTES;

#[derive(Debug)]
pub(super) struct MemoryMount {
    store_id: String,
    relative_root: String,
    baselines: BTreeMap<String, MemoryBaseline>,
    blocked: bool,
    suppressed_errors: BTreeMap<String, String>,
    pending: BTreeMap<String, PendingMemoryWrite>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PendingMemoryOp {
    Delete {
        memory_id: String,
        expected_sha256: String,
    },
    Update {
        memory_id: String,
        expected_sha256: String,
        new_sha256: String,
    },
    Create {
        path: String,
        content_sha256: String,
    },
}

#[derive(Debug, Clone)]
struct PendingMemoryWrite {
    idempotency_key: String,
    op: PendingMemoryOp,
}

#[derive(Debug, Clone)]
struct MemoryBaseline {
    memory_id: String,
    sha256: String,
}

#[derive(Debug)]
struct LocalMemoryFile {
    content: String,
    sha256: String,
}

#[derive(Debug)]
enum SyncAbort {
    Conflict(String),
    Fatal(String),
    Cancelled,
}

impl HydratedResources {
    /// Reconciles local `read_write` memory changes with the memory API.
    ///
    /// A conflict blocks further replication for that mount; the mounted files
    /// remain untouched and the conflict is returned to the caller.
    pub(crate) async fn sync_memory(
        &mut self,
        client: &WorkerClient,
        work: &WorkItem,
        sandbox: &dyn Sandbox,
        cancel: Option<&watch::Receiver<bool>>,
        final_sync: bool,
    ) -> Result<(), String> {
        let mut errors = Vec::new();
        for mount in &mut self.memory_mounts {
            if mount.blocked {
                continue;
            }
            if is_cancelled(cancel) {
                return Err("memory sync cancelled".to_owned());
            }
            match sync_memory_mount(
                mount,
                client,
                work,
                sandbox,
                cancel,
                final_sync,
                &mut errors,
            )
            .await
            {
                Ok(()) => {}
                Err(SyncAbort::Conflict(message)) => {
                    mount.blocked = true;
                    errors.push(message);
                }
                Err(SyncAbort::Fatal(message)) => return Err(message),
                Err(SyncAbort::Cancelled) => return Err("memory sync cancelled".to_owned()),
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }
}

#[allow(clippy::too_many_lines, clippy::cognitive_complexity)]
async fn sync_memory_mount(
    mount: &mut MemoryMount,
    client: &WorkerClient,
    work: &WorkItem,
    sandbox: &dyn Sandbox,
    cancel: Option<&watch::Receiver<bool>>,
    final_sync: bool,
    errors: &mut Vec<String>,
) -> Result<(), SyncAbort> {
    if is_cancelled(cancel) {
        return Err(SyncAbort::Cancelled);
    }
    let (root, _) = sandbox
        .resolve_mount_root(&mount.relative_root)
        .await
        .map_err(|error| {
            SyncAbort::Fatal(format!(
                "memory mount {} is invalid: {error}",
                mount.relative_root
            ))
        })?;
    let mut snapshot: BTreeMap<String, LocalMemoryFile> = BTreeMap::new();
    let mut failed_paths: BTreeSet<String> = BTreeSet::new();
    let listed = sandbox.list_memory_files(&root).map_err(|error| {
        SyncAbort::Fatal(format!(
            "memory mount {} cannot be listed: {error}",
            mount.relative_root
        ))
    })?;
    for (relative, absolute) in listed {
        if !is_safe_relative_memory_path(&relative) || !absolute.starts_with(&root) {
            continue;
        }
        match sandbox
            .read_file_no_follow(&absolute, MAX_MEMORY_FILE_BYTES)
            .await
        {
            Ok(bytes) => {
                if bytes.len() > MAX_MEMORY_FILE_BYTES {
                    failed_paths.insert(relative.clone());
                    record_mount_failure(
                        mount,
                        &relative,
                        "local:too-large".to_owned(),
                        format!("memory file {relative} is too large to sync"),
                        final_sync,
                        errors,
                    );
                    continue;
                }
                match String::from_utf8(bytes) {
                    Ok(content) => {
                        let sha256 = sha256_hex(&content);
                        snapshot.insert(relative, LocalMemoryFile { content, sha256 });
                    }
                    Err(_) => {
                        failed_paths.insert(relative.clone());
                        record_mount_failure(
                            mount,
                            &relative,
                            "local:invalid-utf8".to_owned(),
                            format!("memory file {relative} is not valid UTF-8"),
                            final_sync,
                            errors,
                        );
                    }
                }
            }
            Err(error) => {
                failed_paths.insert(relative.clone());
                record_mount_failure(
                    mount,
                    &relative,
                    format!("local:read:{error}"),
                    format!("cannot read {relative}: {error}"),
                    final_sync,
                    errors,
                );
            }
        }
    }

    let mut symlink_baselines = Vec::new();
    for path in mount.baselines.keys() {
        if snapshot.contains_key(path) || failed_paths.contains(path) {
            continue;
        }
        if path_has_symlink_component(&root, path).await {
            symlink_baselines.push(path.clone());
        }
    }
    for path in symlink_baselines {
        failed_paths.insert(path.clone());
        record_mount_failure(
            mount,
            &path,
            "local:symlink".to_owned(),
            format!("memory file {path} is a symlink"),
            final_sync,
            errors,
        );
    }

    let pending_paths: Vec<String> = mount.pending.keys().cloned().collect();
    for path in pending_paths {
        if !pending_matches_snapshot(mount, &path, &snapshot, &failed_paths) {
            reconcile_pending_write(mount, &path, client, work, cancel).await?;
        }
    }
    if is_cancelled(cancel) {
        return Err(SyncAbort::Cancelled);
    }

    // Delete stale baselines first so replacing `/a.md` with `/a.md/b.md` works.
    let stale: Vec<String> = mount
        .baselines
        .keys()
        .filter(|path| !snapshot.contains_key(*path) && !failed_paths.contains(*path))
        .cloned()
        .collect();
    for path in stale {
        if is_cancelled(cancel) {
            return Err(SyncAbort::Cancelled);
        }
        let Some(baseline) = mount.baselines.get(&path).cloned() else {
            continue;
        };
        let op = PendingMemoryOp::Delete {
            memory_id: baseline.memory_id.clone(),
            expected_sha256: baseline.sha256.clone(),
        };
        let idempotency_key = begin_pending_write(mount, &path, &op);
        let result = await_memory_op(
            client.delete_memory(
                &mount.store_id,
                &baseline.memory_id,
                work.session_token.expose_secret(),
                &baseline.sha256,
                &idempotency_key,
            ),
            cancel,
        )
        .await?;
        match result {
            Ok(()) => {
                mount.pending.remove(&path);
                mount.baselines.remove(&path);
                clear_mount_failure(mount, &path);
            }
            Err(WorkerError::Api { status: 404, .. }) => {
                mount.pending.remove(&path);
                mount.baselines.remove(&path);
                clear_mount_failure(mount, &path);
            }
            Err(error) if error_status(&error) == Some(409) => {
                mount.pending.remove(&path);
                match reconcile_delete_conflict(mount, client, work, &path, &baseline, cancel)
                    .await?
                {
                    ConflictResolution::Applied => {
                        mount.baselines.remove(&path);
                        clear_mount_failure(mount, &path);
                    }
                    ConflictResolution::Conflict => {
                        return Err(SyncAbort::Conflict(format!(
                            "memory conflict on {path}; server content was not overwritten"
                        )));
                    }
                }
            }
            Err(error) if is_permanent_memory_path_error(&error) => {
                mount.pending.remove(&path);
                record_mount_failure(
                    mount,
                    &path,
                    format!("delete:{error}:{}", baseline.sha256),
                    format!("memory sync failed for {path}: {error}"),
                    final_sync,
                    errors,
                );
            }
            Err(error) => {
                clear_pending_unless_ambiguous(mount, &path, &error);
                return Err(SyncAbort::Fatal(format!(
                    "memory sync failed for {path}: {error}"
                )));
            }
        }
    }

    for (relative, local) in &snapshot {
        if is_cancelled(cancel) {
            return Err(SyncAbort::Cancelled);
        }
        if let Some(baseline) = mount.baselines.get(relative).cloned() {
            if baseline.sha256 == local.sha256 {
                clear_mount_failure(mount, relative);
                continue;
            }
            let op = PendingMemoryOp::Update {
                memory_id: baseline.memory_id.clone(),
                expected_sha256: baseline.sha256.clone(),
                new_sha256: local.sha256.clone(),
            };
            let idempotency_key = begin_pending_write(mount, relative, &op);
            let result = await_memory_op(
                client.update_memory(
                    &mount.store_id,
                    &baseline.memory_id,
                    work.session_token.expose_secret(),
                    &local.content,
                    &baseline.sha256,
                    &idempotency_key,
                ),
                cancel,
            )
            .await?;
            match result {
                Ok(_) => {
                    mount.pending.remove(relative);
                    if let Some(baseline) = mount.baselines.get_mut(relative) {
                        baseline.sha256 = local.sha256.clone();
                    }
                    clear_mount_failure(mount, relative);
                    continue;
                }
                Err(WorkerError::Api { status: 404, .. }) => {
                    mount.pending.remove(relative);
                    mount.baselines.remove(relative);
                    clear_mount_failure(mount, relative);
                }
                Err(error) if error_status(&error) == Some(409) => {
                    mount.pending.remove(relative);
                    match reconcile_update_conflict(
                        mount, client, work, relative, &baseline, local, cancel,
                    )
                    .await?
                    {
                        ConflictResolution::Applied => {
                            clear_mount_failure(mount, relative);
                            continue;
                        }
                        ConflictResolution::Conflict => {
                            return Err(SyncAbort::Conflict(format!(
                                "memory conflict on {relative}; server content was not overwritten"
                            )));
                        }
                    }
                }
                Err(error) if is_permanent_memory_path_error(&error) => {
                    mount.pending.remove(relative);
                    record_mount_failure(
                        mount,
                        relative,
                        format!("update:{error}:{}", local.sha256),
                        format!("memory sync failed for {relative}: {error}"),
                        final_sync,
                        errors,
                    );
                    continue;
                }
                Err(error) => {
                    clear_pending_unless_ambiguous(mount, relative, &error);
                    return Err(SyncAbort::Fatal(format!(
                        "memory sync failed for {relative}: {error}"
                    )));
                }
            }
        }

        let op = PendingMemoryOp::Create {
            path: relative.clone(),
            content_sha256: local.sha256.clone(),
        };
        let idempotency_key = begin_pending_write(mount, relative, &op);
        let result = await_memory_op(
            client.create_memory(
                &mount.store_id,
                work.session_token.expose_secret(),
                &format!("/{relative}"),
                &local.content,
                &idempotency_key,
            ),
            cancel,
        )
        .await?;
        match result {
            Ok(created) => {
                mount.pending.remove(relative);
                let memory_id = created
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| {
                        SyncAbort::Fatal(format!("memory create for {relative} returned no id"))
                    })?
                    .to_owned();
                mount.baselines.insert(
                    relative.clone(),
                    MemoryBaseline {
                        memory_id,
                        sha256: local.sha256.clone(),
                    },
                );
                clear_mount_failure(mount, relative);
            }
            Err(error) if error_status(&error) == Some(409) => {
                mount.pending.remove(relative);
                match reconcile_create_conflict(mount, client, work, relative, local, cancel)
                    .await?
                {
                    ConflictResolution::Applied => {
                        clear_mount_failure(mount, relative);
                    }
                    ConflictResolution::Conflict => {
                        return Err(SyncAbort::Conflict(format!(
                            "memory conflict on {relative}; server content was not overwritten"
                        )));
                    }
                }
            }
            Err(error) if is_permanent_memory_path_error(&error) => {
                mount.pending.remove(relative);
                record_mount_failure(
                    mount,
                    relative,
                    format!("create:{error}:{}", local.sha256),
                    format!("memory sync failed for {relative}: {error}"),
                    final_sync,
                    errors,
                );
            }
            Err(error) => {
                clear_pending_unless_ambiguous(mount, relative, &error);
                return Err(SyncAbort::Fatal(format!(
                    "memory sync failed for {relative}: {error}"
                )));
            }
        }
    }
    Ok(())
}

enum ConflictResolution {
    Applied,
    Conflict,
}

fn new_idempotency_key() -> String {
    format!("mw-{}", uuid::Uuid::now_v7().simple())
}

fn begin_pending_write(mount: &mut MemoryMount, path: &str, op: &PendingMemoryOp) -> String {
    let idempotency_key = match mount.pending.get(path) {
        Some(pending) if pending.op == *op => pending.idempotency_key.clone(),
        _ => new_idempotency_key(),
    };
    mount.pending.insert(
        path.to_owned(),
        PendingMemoryWrite {
            idempotency_key: idempotency_key.clone(),
            op: op.clone(),
        },
    );
    idempotency_key
}

fn clear_pending_unless_ambiguous(mount: &mut MemoryMount, path: &str, error: &WorkerError) {
    let ambiguous = matches!(error, WorkerError::Transport(_))
        || matches!(error, WorkerError::Api { status, .. } if *status >= 500);
    if !ambiguous {
        mount.pending.remove(path);
    }
}

fn pending_matches_snapshot(
    mount: &MemoryMount,
    path: &str,
    snapshot: &BTreeMap<String, LocalMemoryFile>,
    failed_paths: &BTreeSet<String>,
) -> bool {
    let Some(pending) = mount.pending.get(path) else {
        return false;
    };
    match &pending.op {
        PendingMemoryOp::Delete {
            memory_id,
            expected_sha256,
        } => {
            !snapshot.contains_key(path)
                && !failed_paths.contains(path)
                && mount.baselines.get(path).is_some_and(|baseline| {
                    baseline.memory_id == *memory_id && baseline.sha256 == *expected_sha256
                })
        }
        PendingMemoryOp::Update {
            memory_id,
            expected_sha256,
            new_sha256,
        } => {
            mount.baselines.get(path).is_some_and(|baseline| {
                baseline.memory_id == *memory_id && baseline.sha256 == *expected_sha256
            }) && snapshot
                .get(path)
                .is_some_and(|local| local.sha256 == *new_sha256)
        }
        PendingMemoryOp::Create {
            path: pending_path,
            content_sha256,
        } => {
            pending_path == path
                && !mount.baselines.contains_key(path)
                && snapshot
                    .get(path)
                    .is_some_and(|local| local.sha256 == *content_sha256)
        }
    }
}

fn memory_content_sha256(memory: &Value) -> Result<String, SyncAbort> {
    let content = memory
        .get("content")
        .and_then(Value::as_str)
        .ok_or_else(|| SyncAbort::Fatal("server memory response is missing content".to_owned()))?;
    Ok(sha256_hex(content))
}

fn memory_id_of(memory: &Value) -> Result<String, SyncAbort> {
    memory
        .get("id")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| SyncAbort::Fatal("server memory response is missing id".to_owned()))
}

async fn find_memory_by_path(
    client: &WorkerClient,
    store_id: &str,
    token: &str,
    path: &str,
    cancel: Option<&watch::Receiver<bool>>,
) -> Result<Option<Value>, SyncAbort> {
    let mut page: Option<String> = None;
    let mut seen_pages = 0usize;
    loop {
        if is_cancelled(cancel) {
            return Err(SyncAbort::Cancelled);
        }
        let result = await_memory_op(
            client.list_memories(store_id, token, page.as_deref()),
            cancel,
        )
        .await?
        .map_err(|error| SyncAbort::Fatal(format!("memory reconciliation failed: {error}")))?;
        for memory in result.data {
            if memory.get("path").and_then(Value::as_str) == Some(path) {
                return Ok(Some(memory));
            }
        }
        match result.next_page {
            Some(next) if seen_pages < 1000 => {
                seen_pages += 1;
                page = Some(next);
            }
            Some(_) => {
                return Err(SyncAbort::Fatal(
                    "memory reconciliation pagination exceeded 1000 pages".to_owned(),
                ));
            }
            None => return Ok(None),
        }
    }
}

async fn reconcile_pending_write(
    mount: &mut MemoryMount,
    path: &str,
    client: &WorkerClient,
    work: &WorkItem,
    cancel: Option<&watch::Receiver<bool>>,
) -> Result<(), SyncAbort> {
    let Some(pending) = mount.pending.get(path).cloned() else {
        return Ok(());
    };
    match pending.op {
        PendingMemoryOp::Delete { memory_id, .. } => {
            let result = await_memory_op(
                client.get_memory(
                    &mount.store_id,
                    &memory_id,
                    work.session_token.expose_secret(),
                ),
                cancel,
            )
            .await?;
            match result {
                Ok(_memory) => {
                    // The old delete did not complete against the old baseline; drop the old key
                    // so the next operation starts a fresh idempotent request.
                    mount.pending.remove(path);
                }
                Err(WorkerError::Api { status: 404, .. }) => {
                    mount
                        .baselines
                        .retain(|_, baseline| baseline.memory_id != memory_id);
                    mount.pending.remove(path);
                }
                Err(error) => {
                    clear_pending_unless_ambiguous(mount, path, &error);
                    return Err(SyncAbort::Fatal(format!(
                        "memory reconciliation failed: {error}"
                    )));
                }
            }
        }
        PendingMemoryOp::Update {
            memory_id,
            new_sha256,
            ..
        } => {
            let result = await_memory_op(
                client.get_memory(
                    &mount.store_id,
                    &memory_id,
                    work.session_token.expose_secret(),
                ),
                cancel,
            )
            .await?;
            match result {
                Ok(memory) => {
                    let server_sha = memory_content_sha256(&memory)?;
                    if server_sha == new_sha256 {
                        for baseline in mount.baselines.values_mut() {
                            if baseline.memory_id == memory_id {
                                baseline.sha256 = new_sha256.clone();
                            }
                        }
                    }
                    // Either applied or superseded; drop the old operation key.
                    mount.pending.remove(path);
                }
                Err(WorkerError::Api { status: 404, .. }) => {
                    mount
                        .baselines
                        .retain(|_, baseline| baseline.memory_id != memory_id);
                    mount.pending.remove(path);
                }
                Err(error) => {
                    clear_pending_unless_ambiguous(mount, path, &error);
                    return Err(SyncAbort::Fatal(format!(
                        "memory reconciliation failed: {error}"
                    )));
                }
            }
        }
        PendingMemoryOp::Create {
            path: pending_path,
            content_sha256,
        } => {
            let server_memory = find_memory_by_path(
                client,
                &mount.store_id,
                work.session_token.expose_secret(),
                &format!("/{pending_path}"),
                cancel,
            )
            .await?;
            match server_memory {
                Some(memory) => {
                    let server_sha = memory_content_sha256(&memory)?;
                    if server_sha == content_sha256 {
                        let memory_id = memory_id_of(&memory)?;
                        mount.baselines.insert(
                            pending_path,
                            MemoryBaseline {
                                memory_id,
                                sha256: content_sha256,
                            },
                        );
                    }
                    mount.pending.remove(path);
                }
                None => {
                    // Reconciliation is only entered when the pending op no longer matches
                    // local state, so a missing server entry needs a fresh attempt.
                    mount.pending.remove(path);
                }
            }
        }
    }
    Ok(())
}

async fn reconcile_delete_conflict(
    mount: &mut MemoryMount,
    client: &WorkerClient,
    work: &WorkItem,
    _path: &str,
    baseline: &MemoryBaseline,
    cancel: Option<&watch::Receiver<bool>>,
) -> Result<ConflictResolution, SyncAbort> {
    let result = await_memory_op(
        client.get_memory(
            &mount.store_id,
            &baseline.memory_id,
            work.session_token.expose_secret(),
        ),
        cancel,
    )
    .await?;
    match result {
        Ok(_) => Ok(ConflictResolution::Conflict),
        Err(WorkerError::Api { status: 404, .. }) => Ok(ConflictResolution::Applied),
        Err(_) => Ok(ConflictResolution::Conflict),
    }
}

async fn reconcile_update_conflict(
    mount: &mut MemoryMount,
    client: &WorkerClient,
    work: &WorkItem,
    path: &str,
    baseline: &MemoryBaseline,
    local: &LocalMemoryFile,
    cancel: Option<&watch::Receiver<bool>>,
) -> Result<ConflictResolution, SyncAbort> {
    let result = await_memory_op(
        client.get_memory(
            &mount.store_id,
            &baseline.memory_id,
            work.session_token.expose_secret(),
        ),
        cancel,
    )
    .await?;
    match result {
        Ok(memory) => {
            if memory_content_sha256(&memory)? == local.sha256 {
                if let Some(entry) = mount.baselines.get_mut(path) {
                    entry.sha256 = local.sha256.clone();
                }
                Ok(ConflictResolution::Applied)
            } else {
                Ok(ConflictResolution::Conflict)
            }
        }
        Err(WorkerError::Api { status: 404, .. }) => Ok(ConflictResolution::Conflict),
        Err(_) => Ok(ConflictResolution::Conflict),
    }
}

async fn reconcile_create_conflict(
    mount: &mut MemoryMount,
    client: &WorkerClient,
    work: &WorkItem,
    path: &str,
    local: &LocalMemoryFile,
    cancel: Option<&watch::Receiver<bool>>,
) -> Result<ConflictResolution, SyncAbort> {
    let memory = match find_memory_by_path(
        client,
        &mount.store_id,
        work.session_token.expose_secret(),
        &format!("/{path}"),
        cancel,
    )
    .await
    {
        Ok(Some(memory)) => memory,
        Ok(None) => return Ok(ConflictResolution::Conflict),
        Err(SyncAbort::Cancelled) => return Err(SyncAbort::Cancelled),
        Err(_) => return Ok(ConflictResolution::Conflict),
    };
    if memory_content_sha256(&memory)? != local.sha256 {
        return Ok(ConflictResolution::Conflict);
    }
    let memory_id = memory_id_of(&memory)?;
    mount.baselines.insert(
        path.to_owned(),
        MemoryBaseline {
            memory_id,
            sha256: local.sha256.clone(),
        },
    );
    Ok(ConflictResolution::Applied)
}

fn record_mount_failure(
    mount: &mut MemoryMount,
    path: &str,
    signature: String,
    message: String,
    final_sync: bool,
    errors: &mut Vec<String>,
) {
    let repeated = !final_sync
        && mount
            .suppressed_errors
            .get(path)
            .is_some_and(|previous| *previous == signature);
    if !repeated {
        errors.push(message);
    }
    mount.suppressed_errors.insert(path.to_owned(), signature);
}

fn clear_mount_failure(mount: &mut MemoryMount, path: &str) {
    mount.suppressed_errors.remove(path);
}

fn is_cancelled(cancel: Option<&watch::Receiver<bool>>) -> bool {
    cancel.is_some_and(|receiver| *receiver.borrow())
}

async fn await_memory_op<T, F>(
    future: F,
    cancel: Option<&watch::Receiver<bool>>,
) -> Result<T, SyncAbort>
where
    F: Future<Output = T>,
{
    let Some(cancel) = cancel else {
        return Ok(future.await);
    };
    if *cancel.borrow() {
        return Err(SyncAbort::Cancelled);
    }
    let mut stop_wait = cancel.clone();
    tokio::select! {
        biased;
        () = wait_for_stop(&mut stop_wait) => Err(SyncAbort::Cancelled),
        output = future => Ok(output),
    }
}

fn error_status(error: &WorkerError) -> Option<u16> {
    match error {
        WorkerError::Api { status, .. } => Some(*status),
        _ => None,
    }
}

fn is_permanent_memory_path_error(error: &WorkerError) -> bool {
    matches!(error, WorkerError::Api { status: 400, .. })
}

fn sha256_hex(content: &str) -> String {
    hex::encode(Sha256::digest(content.as_bytes()))
}

fn is_safe_relative_memory_path(path: &str) -> bool {
    !path.is_empty()
        && !path.starts_with('/')
        && !path.contains('\0')
        && !path
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
}

async fn path_has_symlink_component(root: &Path, relative: &str) -> bool {
    let parts: Vec<&str> = relative.split('/').collect();
    let mut current = root.to_path_buf();
    for (index, part) in parts.iter().enumerate() {
        current.push(part);
        match tokio::fs::symlink_metadata(&current).await {
            Ok(metadata) if metadata.file_type().is_symlink() => return true,
            Ok(metadata) if index + 1 < parts.len() && !metadata.is_dir() => return true,
            Ok(_) => {}
            Err(_) => return false,
        }
    }
    false
}

pub(super) async fn hydrate_memory_store(
    client: &WorkerClient,
    resource: &Value,
    token: &str,
    sandbox: &dyn Sandbox,
    hydrated: &mut HydratedResources,
    stop_rx: &mut watch::Receiver<bool>,
) -> Result<(), WorkerError> {
    let store_id = resource
        .get("memory_store_id")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            WorkerError::InvalidResponse(
                "memory_store resource is missing memory_store_id; the attached store may have been deleted".to_owned(),
            )
        })?;
    let mount_path = resource
        .get("mount_path")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            WorkerError::InvalidResponse("memory_store resource missing mount_path".to_owned())
        })?;
    let read_only = resource
        .get("access")
        .and_then(Value::as_str)
        .is_some_and(|access| access == "read_only");
    let (_, relative_root) = sandbox
        .resolve_logical_path(mount_path)
        .map_err(WorkerError::Sandbox)?;
    sandbox.ensure_mount_root(&relative_root).await?;
    let mut baselines = BTreeMap::new();
    let mut local_paths: BTreeMap<String, String> = BTreeMap::new();
    let mut page: Option<String> = None;
    let mut seen_pages = 0usize;
    loop {
        if *stop_rx.borrow() {
            return Ok(());
        }
        let mut stop_wait = stop_rx.clone();
        let result = tokio::select! {
            () = wait_for_stop(&mut stop_wait) => return Ok(()),
            result = client.list_memories(store_id, token, page.as_deref()) => result?,
        };
        for memory in result.data {
            let path = memory.get("path").and_then(Value::as_str).ok_or_else(|| {
                WorkerError::InvalidResponse("memory entry missing path".to_owned())
            })?;
            let relative_path = path.trim_start_matches('/');
            if !is_safe_relative_memory_path(relative_path) {
                return Err(WorkerError::InvalidResponse(format!(
                    "memory entry path is invalid: {path}"
                )));
            }
            let content = memory
                .get("content")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    WorkerError::InvalidResponse(format!(
                        "memory entry {path} is missing string content"
                    ))
                })?;
            let case_key = relative_path.to_lowercase();
            if let Some(existing) = local_paths.get(&case_key).or_else(|| {
                local_paths.iter().find_map(|(key, existing)| {
                    (case_key.starts_with(&format!("{key}/"))
                        || key.starts_with(&format!("{case_key}/")))
                    .then_some(existing)
                })
            }) {
                return Err(WorkerError::InvalidResponse(format!(
                    "memory paths {existing:?} and {path:?} collide on case-insensitive filesystems"
                )));
            }
            local_paths.insert(case_key, relative_path.to_owned());
            let target = format!(
                "{}/{}",
                relative_root.trim_matches('/').trim_end_matches('/'),
                relative_path
            );
            sandbox.write_file(&target, content.as_bytes()).await?;
            if !read_only {
                let memory_id = memory
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| {
                        WorkerError::InvalidResponse(format!("memory entry {path} is missing id"))
                    })?;
                baselines.insert(
                    relative_path.to_owned(),
                    MemoryBaseline {
                        memory_id: memory_id.to_owned(),
                        sha256: sha256_hex(content),
                    },
                );
            }
        }
        match result.next_page {
            Some(next) if seen_pages < 1000 => {
                seen_pages += 1;
                page = Some(next);
            }
            Some(_) => {
                return Err(WorkerError::InvalidResponse(
                    "memory pagination exceeded 1000 pages".to_owned(),
                ));
            }
            None => break,
        }
    }
    if read_only {
        hydrated.read_only_paths.push(relative_root);
    } else {
        hydrated.memory_mounts.push(MemoryMount {
            store_id: store_id.to_owned(),
            relative_root,
            baselines,
            blocked: false,
            suppressed_errors: BTreeMap::new(),
            pending: BTreeMap::new(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests;
