// SPDX-License-Identifier: Apache-2.0

//! Session resource hydration and memory write-back.

mod git;
mod memory;

use std::collections::BTreeSet;

use secrecy::ExposeSecret;
use serde_json::Value;
use tokio::sync::watch;

use crate::client::{WorkerClient, WorkerError};
use crate::config::DeploymentProfile;
use crate::sandbox::{Sandbox, basic_authorization_secret, git_resource_credential_id};
use memory::MemoryMount;

#[derive(Debug, Default)]
pub(crate) struct HydratedResources {
    memory_mounts: Vec<MemoryMount>,
    read_only_paths: Vec<String>,
}

impl HydratedResources {
    /// Rejects write/edit calls targeting a read-only memory mount.
    pub(crate) fn check_tool(&self, tool: &str, input: &Value) -> Result<(), String> {
        if !matches!(tool, "write" | "edit") {
            return Ok(());
        }
        let Some(raw) = input.get("file_path").and_then(Value::as_str) else {
            return Ok(());
        };
        let path = normalize_tool_path(raw);
        for read_only in &self.read_only_paths {
            if path == *read_only || path.starts_with(&format!("{read_only}/")) {
                return Err(format!(
                    "write denied: {raw} is under a read_only memory store mount"
                ));
            }
        }
        Ok(())
    }
}

pub(super) async fn wait_for_stop(stop: &mut watch::Receiver<bool>) {
    loop {
        if *stop.borrow() {
            return;
        }
        match stop.changed().await {
            Ok(()) => {
                if *stop.borrow() {
                    return;
                }
            }
            Err(_) => std::future::pending::<()>().await,
        }
    }
}

pub(super) async fn run_unless_stopped<T, F>(
    stop: &mut watch::Receiver<bool>,
    future: F,
) -> Option<T>
where
    F: Future<Output = T>,
{
    if *stop.borrow() {
        return None;
    }
    let mut stop_wait = stop.clone();
    tokio::select! {
        biased;
        () = wait_for_stop(&mut stop_wait) => None,
        output = future => Some(output),
    }
}

fn normalize_tool_path(raw: &str) -> String {
    raw.trim_start_matches('/')
        .split('/')
        .filter(|part| !part.is_empty() && *part != ".")
        .collect::<Vec<_>>()
        .join("/")
}

fn normalize_mount_root(raw: &str) -> Result<String, WorkerError> {
    if raw.contains('\0') {
        return Err(WorkerError::InvalidResponse(
            "resource mount path contains NUL".to_owned(),
        ));
    }
    let mut parts = Vec::new();
    for segment in raw.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                return Err(WorkerError::InvalidResponse(
                    "resource mount path escapes sandbox root".to_owned(),
                ));
            }
            other => parts.push(other),
        }
    }
    Ok(parts.join("/"))
}

fn mount_roots_overlap(left: &str, right: &str) -> bool {
    if left.is_empty() || right.is_empty() {
        return true;
    }
    let left = left.to_lowercase();
    let right = right.to_lowercase();
    left == right
        || left
            .strip_prefix(&right)
            .is_some_and(|rest| rest.starts_with('/'))
        || right
            .strip_prefix(&left)
            .is_some_and(|rest| rest.starts_with('/'))
}

fn is_reserved_mount_root(normalized: &str) -> bool {
    normalized.split('/').next().is_some_and(|segment| {
        segment.eq_ignore_ascii_case("skills") || segment.eq_ignore_ascii_case(".tmp")
    })
}

fn validate_resource_mounts(resources: &[Value]) -> Result<(), WorkerError> {
    let mut mounts: Vec<String> = Vec::new();
    let mut memory_stores: BTreeSet<String> = BTreeSet::new();
    for resource in resources {
        if let Some(store_id) = resource.get("memory_store_id").and_then(Value::as_str)
            && !memory_stores.insert(store_id.to_owned())
        {
            return Err(WorkerError::InvalidResponse(format!(
                "duplicate memory_store_id in session resources: {store_id}"
            )));
        }
        let Some(raw_mount) = resource.get("mount_path").and_then(Value::as_str) else {
            continue;
        };
        let normalized = normalize_mount_root(raw_mount)?;
        if is_reserved_mount_root(&normalized) {
            return Err(WorkerError::InvalidResponse(format!(
                "resource mount path uses a reserved internal directory: {raw_mount}"
            )));
        }
        if mounts
            .iter()
            .any(|existing| mount_roots_overlap(existing, &normalized))
        {
            return Err(WorkerError::InvalidResponse(format!(
                "resource mount paths overlap: {raw_mount}"
            )));
        }
        mounts.push(normalized);
    }
    Ok(())
}

/// Hydrates all non-skill session resources in declaration order.
///
/// When `rehydrate` is true, existing resource mount targets and the skills tree are removed
/// first so a re-admission reconciles desired state from scratch without duplicating mounts.
pub(crate) async fn hydrate_resources(
    client: &WorkerClient,
    session: &Value,
    token: &str,
    sandbox: &dyn Sandbox,
    profile: DeploymentProfile,
    stop_rx: &mut watch::Receiver<bool>,
    rehydrate: bool,
) -> Result<HydratedResources, WorkerError> {
    let mut hydrated = HydratedResources::default();
    let Some(resources) = session.get("resources").and_then(Value::as_array) else {
        if rehydrate {
            clear_hydrated_path(sandbox, "skills").await?;
        }
        return Ok(hydrated);
    };
    validate_resource_mounts(resources)?;
    if rehydrate {
        clear_hydrated_path(sandbox, "skills").await?;
        for resource in resources {
            let Some(raw_mount) = resource.get("mount_path").and_then(Value::as_str) else {
                continue;
            };
            let normalized = normalize_mount_root(raw_mount)?;
            if !normalized.is_empty() {
                clear_hydrated_path(sandbox, &normalized).await?;
            }
        }
    }
    for resource in resources {
        if *stop_rx.borrow() {
            return Ok(hydrated);
        }
        let Some(kind) = resource.get("type").and_then(Value::as_str) else {
            continue;
        };
        match kind {
            "file" => hydrate_file(client, resource, token, sandbox, stop_rx).await?,
            "memory_store" => {
                memory::hydrate_memory_store(
                    client,
                    resource,
                    token,
                    sandbox,
                    &mut hydrated,
                    stop_rx,
                )
                .await?;
            }
            "github_repository" => {
                let material = git::hydrate_github_repository(
                    client, resource, token, sandbox, profile, stop_rx,
                )
                .await?;
                if let Some(material) = material
                    && sandbox.egress_proxy_enabled()
                {
                    let secret = basic_authorization_secret(
                        &material.username,
                        material.password.expose_secret(),
                    );
                    let credential_id = git_resource_credential_id(&material.resource_id);
                    sandbox
                        .register_egress_credential(
                            &material.host,
                            material.port,
                            &credential_id,
                            secret,
                        )
                        .await?;
                }
            }
            other => {
                tracing::debug!(resource_type = other, "skipping unknown session resource");
            }
        }
    }
    if *stop_rx.borrow() {
        return Ok(hydrated);
    }
    for read_only in &hydrated.read_only_paths {
        sandbox.register_read_only_root(read_only).await?;
    }
    Ok(hydrated)
}

async fn clear_hydrated_path(sandbox: &dyn Sandbox, path: &str) -> Result<(), WorkerError> {
    let target = sandbox
        .resolve_logical_path(path)
        .map_err(WorkerError::Sandbox)?
        .0;
    if target == sandbox.workdir() {
        return Ok(());
    }
    sandbox.remove_mount_target(&target).await?;
    Ok(())
}

async fn hydrate_file(
    client: &WorkerClient,
    resource: &Value,
    token: &str,
    sandbox: &dyn Sandbox,
    stop_rx: &mut watch::Receiver<bool>,
) -> Result<(), WorkerError> {
    let file_id = resource
        .get("file_id")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            WorkerError::InvalidResponse(
                "file resource is missing file_id; the attached file may have been deleted"
                    .to_owned(),
            )
        })?;
    let mount_path = resource
        .get("mount_path")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            WorkerError::InvalidResponse("file resource missing mount_path".to_owned())
        })?;
    let bytes = match run_unless_stopped(stop_rx, client.download_file(file_id, token)).await {
        Some(result) => result?,
        None => return Ok(()),
    };
    if *stop_rx.borrow() {
        return Ok(());
    }
    sandbox
        .write_file(mount_path.trim_start_matches('/'), &bytes)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn mount(path: &str) -> Value {
        json!({"type": "file", "mount_path": path})
    }

    #[test]
    fn resource_mounts_reject_reserved_internal_paths() {
        for path in [
            "skills",
            "skills/my-skill",
            "/SKILLS/demo",
            ".tmp",
            ".TMP/cache",
        ] {
            assert!(
                validate_resource_mounts(&[mount(path)]).is_err(),
                "{path} should be rejected"
            );
        }
        assert!(validate_resource_mounts(&[mount("/workspace/skills")]).is_ok());
        assert!(validate_resource_mounts(&[mount("/mnt/.tmp-data")]).is_ok());
    }

    #[tokio::test]
    async fn hydrate_file_cancels_inflight_download_on_stop() {
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let accepted = std::sync::Arc::new(tokio::sync::Notify::new());
        let accepted_clone = accepted.clone();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut buffer = [0u8; 1024];
            let _ = stream.read(&mut buffer).await;
            accepted_clone.notify_one();
            std::future::pending::<()>().await;
        });
        let root =
            std::env::temp_dir().join(format!("ma-worker-file-cancel-{}", uuid::Uuid::now_v7()));
        let sandbox = crate::sandbox::LocalSandbox::create(
            root,
            crate::sandbox::LocalSandboxOptions::default(),
        )
        .await
        .expect("sandbox");
        let client = WorkerClient::new(&format!("http://{addr}")).expect("client");
        let resource = json!({"type": "file", "file_id": "file_1", "mount_path": "/file.txt"});
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let stopper = tokio::spawn(async move {
            accepted.notified().await;
            stop_tx.send(true).expect("stop");
        });
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            hydrate_file(&client, &resource, "token", &sandbox, &mut stop_rx),
        )
        .await
        .expect("hydration should observe stop");
        assert!(result.is_ok(), "{result:?}");
        stopper.await.expect("stopper");
        assert!(
            tokio::fs::metadata(sandbox.workdir().join("file.txt"))
                .await
                .is_err()
        );
        server.abort();
        let _ = sandbox.cleanup().await;
    }

    #[test]
    fn resource_mounts_detect_case_insensitive_overlap() {
        assert!(
            validate_resource_mounts(&[mount("/Workspace"), mount("/workspace/file")]).is_err()
        );
        assert!(validate_resource_mounts(&[mount("/A/B"), mount("/a/b")]).is_err());
        assert!(validate_resource_mounts(&[mount("/A"), mount("/B")]).is_ok());
        assert!(validate_resource_mounts(&[mount("/workspace-one"), mount("/workspace")]).is_ok());
    }
}
