// SPDX-License-Identifier: Apache-2.0
//! Work root layout, credential file mode, and recovery metadata tests.

use std::collections::BTreeMap;

use ma_worker_launcher::work_root::{
    self, ProviderFile, credential_path, ensure_launch_dir, ensure_work_root, provider_path,
    read_provider_file, remove_all_credentials, remove_launch_credential, remove_launch_dir,
    state_path, validate_launch_id, write_launch_credential, write_provider_file, write_state_file,
};
use secrecy::SecretString;

use super::support::{TempDir, utc};

#[cfg(unix)]
fn mode_of(path: &std::path::Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path)
        .expect("metadata")
        .permissions()
        .mode()
        & 0o777
}

#[tokio::test]
async fn work_root_and_launch_dirs_have_private_modes_and_reject_traversal() {
    let temp = TempDir::new("root-modes");
    let root = temp.path().join("work");
    ensure_work_root(&root).await.expect("ensure root");
    #[cfg(unix)]
    assert_eq!(mode_of(&root), 0o700);
    let dir = ensure_launch_dir(&root, "launch_abcdef123456")
        .await
        .expect("launch dir");
    #[cfg(unix)]
    assert_eq!(mode_of(&dir), 0o700);

    for invalid in [
        "../escape",
        "launch_../escape",
        ".",
        "..",
        "",
        "not-a-launch",
    ] {
        assert!(
            validate_launch_id(invalid).is_err(),
            "expected invalid launch id {invalid:?}"
        );
        assert!(ensure_launch_dir(&root, invalid).await.is_err());
        assert!(credential_path(&root, invalid).is_err());
    }
    assert!(validate_launch_id("launch_abcdef123456").is_ok());
    assert!(validate_launch_id("launch_").is_ok());

    #[cfg(unix)]
    {
        let link = temp.path().join("work-link");
        std::os::unix::fs::symlink(&root, &link).expect("symlink work root");
        assert!(ensure_work_root(&link).await.is_err());
        let launch_link = root.join("launch_link0001");
        std::os::unix::fs::symlink(&dir, &launch_link).expect("symlink launch dir");
        assert!(ensure_launch_dir(&root, "launch_link0001").await.is_err());
    }
}

#[tokio::test]
async fn launch_credential_is_0600_replaces_files_and_removes_cleanly() {
    let temp = TempDir::new("credential-file");
    let root = temp.path().join("work");
    let secret = SecretString::from("ma_env_launch_secret".to_owned());
    let path = write_launch_credential(&root, "launch_abcdef123456", &secret)
        .await
        .expect("write credential");
    assert_eq!(
        path,
        credential_path(&root, "launch_abcdef123456").expect("path")
    );
    assert_eq!(
        std::fs::read_to_string(&path).expect("read"),
        "ma_env_launch_secret"
    );
    #[cfg(unix)]
    assert_eq!(mode_of(&path), 0o600);

    // Overwriting works and keeps private permissions.
    write_launch_credential(
        &root,
        "launch_abcdef123456",
        &SecretString::from("ma_env_second".to_owned()),
    )
    .await
    .expect("overwrite credential");
    assert_eq!(
        std::fs::read_to_string(&path).expect("read"),
        "ma_env_second"
    );
    #[cfg(unix)]
    assert_eq!(mode_of(&path), 0o600);

    // A pre-existing symlink is removed rather than followed.
    #[cfg(unix)]
    {
        let target = temp.path().join("target.txt");
        std::fs::write(&target, "untouched").expect("target");
        std::fs::remove_file(&path).expect("remove credential");
        std::os::unix::fs::symlink(&target, &path).expect("symlink credential");
        write_launch_credential(
            &root,
            "launch_abcdef123456",
            &SecretString::from("ma_env_new".to_owned()),
        )
        .await
        .expect("replace symlink");
        assert_eq!(
            std::fs::read_to_string(&target).expect("target"),
            "untouched"
        );
        assert_eq!(std::fs::read_to_string(&path).expect("read"), "ma_env_new");
    }

    remove_launch_credential(&root, "launch_abcdef123456").await;
    assert!(!path.exists());
    remove_launch_credential(&root, "launch_abcdef123456").await;
}

#[tokio::test]
async fn provider_and_state_metadata_roundtrip() {
    let temp = TempDir::new("metadata");
    let root = temp.path().join("work");
    let file = ProviderFile {
        provider_ref: "container-abc".to_owned(),
        labels: BTreeMap::from([(
            "runtide-launch-request-id".to_owned(),
            "launch_abcdef123456".to_owned(),
        )]),
        profile: "default".to_owned(),
        worker_id: "ma-worker-launcher-abcdef123456".to_owned(),
    };
    write_provider_file(&root, "launch_abcdef123456", &file)
        .await
        .expect("write provider file");
    #[cfg(unix)]
    assert_eq!(
        mode_of(&provider_path(&root, "launch_abcdef123456").expect("path")),
        0o600
    );
    assert_eq!(
        read_provider_file(&root, "launch_abcdef123456")
            .await
            .expect("read provider file"),
        Some(file)
    );
    assert_eq!(
        read_provider_file(&root, "launch_missing0001")
            .await
            .expect("missing provider file"),
        None
    );

    let state = utc("2026-01-01T00:00:00Z");
    write_state_file(&root, "launch_abcdef123456", "provisioning", state)
        .await
        .expect("write state");
    let state_text =
        std::fs::read_to_string(state_path(&root, "launch_abcdef123456").expect("path"))
            .expect("read state");
    let parsed: serde_json::Value = serde_json::from_str(&state_text).expect("state json");
    assert_eq!(parsed["state"], "provisioning");
    assert!(
        parsed["updated_at"]
            .as_str()
            .is_some_and(|value| value.ends_with('Z'))
    );

    let corrupt_dir = root.join("launch_corrupt0001");
    std::fs::create_dir_all(&corrupt_dir).expect("corrupt dir");
    std::fs::write(corrupt_dir.join("provider.json"), "not json").expect("corrupt");
    assert!(
        read_provider_file(&root, "launch_corrupt0001")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn removes_all_credentials_and_launch_directories() {
    let temp = TempDir::new("cleanup");
    let root = temp.path().join("work");
    for launch in ["launch_one00001", "launch_two00002"] {
        write_launch_credential(
            &root,
            launch,
            &SecretString::from("ma_env_secret".to_owned()),
        )
        .await
        .expect("credential");
    }
    let stray = root.join("launch_three0003");
    std::fs::create_dir_all(&stray).expect("stray");
    std::fs::write(stray.join("state.json"), "{}").expect("state");
    let removed = remove_all_credentials(&root).await;
    assert_eq!(removed, 2);
    assert!(!root.join("launch_one00001/credential").exists());
    assert!(!root.join("launch_two00002/credential").exists());
    assert!(stray.join("state.json").exists());
    assert_eq!(remove_all_credentials(&root).await, 0);

    remove_launch_dir(&root, "launch_one00001").await;
    assert!(!root.join("launch_one00001").exists());
    remove_launch_dir(&root, "launch_one00001").await;
    assert!(work_root::launch_dir(&root, "bad/../id").is_err());
}
