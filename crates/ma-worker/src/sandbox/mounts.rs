// SPDX-License-Identifier: Apache-2.0

//! Host-side helpers shared by the container and Kubernetes providers for sealing read-only
//! resource mounts into a private mirror directory before they are exposed to a sandbox.

use std::path::Path;

use super::contract::SandboxError;

pub(super) async fn prepare_private_dir(path: &Path) -> Result<(), SandboxError> {
    tokio::fs::create_dir(path)
        .await
        .map_err(SandboxError::Io)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Err(error) =
            tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).await
        {
            let _ = tokio::fs::remove_dir(path).await;
            return Err(SandboxError::Io(error));
        }
    }
    Ok(())
}

/// Copies a sealed read-only tree into a container-only mirror without following symlinks.
pub(super) async fn copy_read_only_tree(
    source: &Path,
    destination: &Path,
) -> Result<(), SandboxError> {
    prepare_private_dir(destination).await?;
    let result: Result<(), std::io::Error> = async {
        let mut stack = vec![(source.to_path_buf(), destination.to_path_buf())];
        while let Some((source_dir, destination_dir)) = stack.pop() {
            let mut entries = tokio::fs::read_dir(&source_dir).await?;
            while let Some(entry) = entries.next_entry().await? {
                let name = entry.file_name();
                let child_source = source_dir.join(&name);
                let child_destination = destination_dir.join(&name);
                let metadata = tokio::fs::symlink_metadata(&child_source).await?;
                if metadata.file_type().is_symlink() {
                    continue;
                }
                if metadata.is_dir() {
                    tokio::fs::create_dir(&child_destination).await?;
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        tokio::fs::set_permissions(
                            &child_destination,
                            std::fs::Permissions::from_mode(0o700),
                        )
                        .await?;
                    }
                    stack.push((child_source, child_destination));
                } else if metadata.is_file() {
                    tokio::fs::copy(&child_source, &child_destination).await?;
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        tokio::fs::set_permissions(
                            &child_destination,
                            std::fs::Permissions::from_mode(0o400),
                        )
                        .await?;
                    }
                }
            }
        }
        Ok(())
    }
    .await;
    if let Err(error) = result {
        let _ = remove_directory_if_exists(destination).await;
        return Err(SandboxError::Io(error));
    }
    Ok(())
}

pub(super) async fn remove_directory_if_exists(path: &Path) -> Result<(), SandboxError> {
    match tokio::fs::remove_dir_all(path).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(SandboxError::Io(error)),
    }
}
