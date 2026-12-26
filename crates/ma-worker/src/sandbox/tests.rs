// SPDX-License-Identifier: Apache-2.0

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::json;
use tokio::sync::watch;

use super::tools::MAX_FILE_READ_BYTES;
use super::*;
use crate::sandbox::{HYDRATION_MARKER_PATH, SandboxBindingState};

mod binding;
mod paths;
mod shell;
#[path = "../../../../tests/support/wait.rs"]
pub(super) mod wait;

async fn sandbox() -> (LocalSandbox, PathBuf) {
    let root = std::env::temp_dir().join(format!("ma-worker-test-{}", uuid::Uuid::now_v7()));
    let sandbox = LocalSandbox::create(root.clone(), LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    (sandbox, root)
}

fn set_mtime(path: &Path, timestamp: SystemTime) {
    std::fs::File::options()
        .write(true)
        .open(path)
        .expect("open for mtime")
        .set_modified(timestamp)
        .expect("set mtime");
}

fn mtime_seconds(seconds: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(seconds)
}

#[tokio::test]
async fn file_tools_round_trip_and_enforce_unique_edit() {
    let (sandbox, _root) = sandbox().await;
    let (_stop_tx, mut rx) = watch::channel(false);
    let result = sandbox
        .execute(
            "write",
            &json!({"file_path": "/workspace/src/a.txt", "content": "hello world\n"}),
            &mut rx,
        )
        .await;
    assert!(!result.is_error, "{}", result.content);
    let read = sandbox
        .execute("read", &json!({"file_path": "src/a.txt"}), &mut rx)
        .await;
    assert!(!read.is_error);
    assert_eq!(read.content, "hello world\n");
    let ranged = sandbox
        .execute(
            "read",
            &json!({"file_path": "/workspace/src/a.txt", "view_range": [1, 1]}),
            &mut rx,
        )
        .await;
    assert_eq!(ranged.content, "hello world");
    let ambiguous = sandbox
        .execute(
            "edit",
            &json!({"file_path": "src/a.txt", "old_string": "l", "new_string": "L"}),
            &mut rx,
        )
        .await;
    assert!(ambiguous.is_error);
    assert!(ambiguous.content.contains("matched"));
    let edited = sandbox
        .execute(
            "edit",
            &json!({"file_path": "src/a.txt", "old_string": "hello", "new_string": "hi"}),
            &mut rx,
        )
        .await;
    assert!(!edited.is_error, "{}", edited.content);
    let content = tokio::fs::read_to_string(sandbox.workdir().join("src/a.txt"))
        .await
        .expect("read");
    assert_eq!(content, "hi world\n");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let root_mode = std::fs::metadata(sandbox.workdir())
            .expect("root metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(root_mode, 0o700);
        let file_mode = std::fs::metadata(sandbox.workdir().join("src/a.txt"))
            .expect("file metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(file_mode, 0o600);
    }
}

#[tokio::test]
async fn path_traversal_and_symlink_escape_are_rejected() {
    let (sandbox, root) = sandbox().await;
    let (_stop_tx, mut rx) = watch::channel(false);
    let traversal = sandbox
        .execute("read", &json!({"file_path": "../outside.txt"}), &mut rx)
        .await;
    assert!(traversal.is_error);
    let write = sandbox.write_file("../outside.txt", b"nope").await;
    assert!(matches!(write, Err(SandboxError::InvalidPath(_))));
    #[cfg(unix)]
    {
        let outside =
            std::env::temp_dir().join(format!("ma-worker-outside-{}", uuid::Uuid::now_v7()));
        tokio::fs::write(&outside, b"secret")
            .await
            .expect("outside");
        std::os::unix::fs::symlink(&outside, root.join("escape.txt")).expect("symlink");
        let read = sandbox
            .execute("read", &json!({"file_path": "escape.txt"}), &mut rx)
            .await;
        assert!(read.is_error, "{}", read.content);
        let write = sandbox.write_file("escape.txt", b"overwrite").await;
        assert!(write.is_err());
        let _ = tokio::fs::remove_file(outside).await;
    }
}

#[tokio::test]
async fn glob_returns_newest_first_and_grep_stays_path_sorted() {
    let (sandbox, _root) = sandbox().await;
    sandbox
        .write_file("a.txt", b"alpha\nbeta\n")
        .await
        .expect("write");
    sandbox
        .write_file("nested/b.txt", b"beta\ngamma\n")
        .await
        .expect("write");
    sandbox
        .write_file("nested/c.rs", b"fn beta() {}\n")
        .await
        .expect("write");
    set_mtime(
        &sandbox.workdir().join("a.txt"),
        mtime_seconds(1_700_000_010),
    );
    set_mtime(
        &sandbox.workdir().join("nested/b.txt"),
        mtime_seconds(1_700_000_030),
    );
    set_mtime(
        &sandbox.workdir().join("nested/c.rs"),
        mtime_seconds(1_700_000_020),
    );
    let (_stop_tx, mut rx) = watch::channel(false);
    let glob = sandbox
        .execute("glob", &json!({"pattern": "**/*.txt"}), &mut rx)
        .await;
    assert!(!glob.is_error, "{}", glob.content);
    assert_eq!(glob.content, "nested/b.txt\na.txt");
    let grep = sandbox
        .execute("grep", &json!({"pattern": "^beta$"}), &mut rx)
        .await;
    assert!(!grep.is_error, "{}", grep.content);
    assert_eq!(grep.content, "a.txt:2:beta\nnested/b.txt:1:beta");
}

#[tokio::test]
async fn glob_sorts_by_mtime_then_path_and_ignores_directories() {
    let (sandbox, _root) = sandbox().await;
    for file in [
        "beta.txt",
        "alpha.txt",
        "nested/zeta.txt",
        "tie-b.txt",
        "tie-a.txt",
        "directory-only.txt/keep.md",
    ] {
        sandbox.write_file(file, b"x").await.expect("write");
    }
    std::fs::create_dir_all(sandbox.workdir().join("empty.txt")).expect("create directory");
    set_mtime(
        &sandbox.workdir().join("alpha.txt"),
        mtime_seconds(1_700_000_010),
    );
    set_mtime(
        &sandbox.workdir().join("beta.txt"),
        mtime_seconds(1_700_000_030),
    );
    set_mtime(
        &sandbox.workdir().join("nested/zeta.txt"),
        mtime_seconds(1_700_000_020),
    );
    set_mtime(
        &sandbox.workdir().join("tie-b.txt"),
        mtime_seconds(1_700_000_020),
    );
    set_mtime(
        &sandbox.workdir().join("tie-a.txt"),
        mtime_seconds(1_700_000_020),
    );
    set_mtime(
        &sandbox.workdir().join("directory-only.txt/keep.md"),
        mtime_seconds(1_700_000_040),
    );
    let (_stop_tx, mut rx) = watch::channel(false);
    let glob = sandbox
        .execute("glob", &json!({"pattern": "**/*"}), &mut rx)
        .await;
    assert!(!glob.is_error, "{}", glob.content);
    assert_eq!(
        glob.content,
        "directory-only.txt/keep.md\nbeta.txt\nnested/zeta.txt\ntie-a.txt\ntie-b.txt\nalpha.txt"
    );
    let txt = sandbox
        .execute("glob", &json!({"pattern": "**/*.txt"}), &mut rx)
        .await;
    assert!(!txt.is_error, "{}", txt.content);
    assert_eq!(
        txt.content,
        "beta.txt\nnested/zeta.txt\ntie-a.txt\ntie-b.txt\nalpha.txt"
    );
}

#[tokio::test]
async fn glob_truncates_after_newest_first_sort() {
    let root = std::env::temp_dir().join(format!("ma-worker-test-{}", uuid::Uuid::now_v7()));
    let options = LocalSandboxOptions {
        max_search_results: 2,
        ..Default::default()
    };
    let sandbox = LocalSandbox::create(root.clone(), options)
        .await
        .expect("sandbox");
    for (file, seconds) in [
        ("old.txt", 1_700_000_001),
        ("mid.txt", 1_700_000_002),
        ("new.txt", 1_700_000_003),
    ] {
        sandbox.write_file(file, b"x").await.expect("write");
        set_mtime(&sandbox.workdir().join(file), mtime_seconds(seconds));
    }
    let (_stop_tx, mut rx) = watch::channel(false);
    let result = sandbox
        .execute("glob", &json!({"pattern": "*.txt"}), &mut rx)
        .await;
    assert!(!result.is_error, "{}", result.content);
    assert_eq!(result.content, "new.txt\nmid.txt\n[results truncated]");
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn glob_handles_empty_results_and_invalid_requests() {
    let (sandbox, _root) = sandbox().await;
    let (_stop_tx, mut rx) = watch::channel(false);
    let empty = sandbox
        .execute("glob", &json!({"pattern": "**/*"}), &mut rx)
        .await;
    assert!(!empty.is_error, "{}", empty.content);
    assert_eq!(empty.content, "No files found.");
    sandbox
        .write_file("present.txt", b"x")
        .await
        .expect("write");
    let no_match = sandbox
        .execute("glob", &json!({"pattern": "**/*.rs"}), &mut rx)
        .await;
    assert!(!no_match.is_error, "{}", no_match.content);
    assert_eq!(no_match.content, "No files found.");
    let direct = sandbox
        .execute(
            "glob",
            &json!({"pattern": "*.txt", "path": "present.txt"}),
            &mut rx,
        )
        .await;
    assert!(!direct.is_error, "{}", direct.content);
    assert_eq!(direct.content, "present.txt");
    let missing_pattern = sandbox.execute("glob", &json!({}), &mut rx).await;
    assert!(missing_pattern.is_error);
    assert!(missing_pattern.content.contains("string pattern"));
    let non_string = sandbox
        .execute("glob", &json!({"pattern": 7}), &mut rx)
        .await;
    assert!(non_string.is_error);
    assert!(non_string.content.contains("string pattern"));
    let missing_dir = sandbox
        .execute(
            "glob",
            &json!({"pattern": "**/*", "path": "missing"}),
            &mut rx,
        )
        .await;
    assert!(missing_dir.is_error, "{}", missing_dir.content);
    let traversal = sandbox
        .execute("glob", &json!({"pattern": "**/*", "path": "../"}), &mut rx)
        .await;
    assert!(traversal.is_error);
    assert!(traversal.content.contains("escapes"));
}

#[tokio::test]
async fn read_view_range_end_zero_or_negative_reads_to_eof() {
    let (sandbox, _root) = sandbox().await;
    sandbox
        .write_file("lines.txt", b"a\nb\nc\n")
        .await
        .expect("write");
    let (_stop_tx, mut rx) = watch::channel(false);
    for end in [0, -1, -5] {
        let result = sandbox
            .execute(
                "read",
                &json!({"file_path": "lines.txt", "view_range": [2, end]}),
                &mut rx,
            )
            .await;
        assert!(!result.is_error, "{}", result.content);
        assert_eq!(result.content, "b\nc");
    }
    let beyond = sandbox
        .execute(
            "read",
            &json!({"file_path": "lines.txt", "view_range": [2, 99]}),
            &mut rx,
        )
        .await;
    assert_eq!(beyond.content, "b\nc");
    let reversed = sandbox
        .execute(
            "read",
            &json!({"file_path": "lines.txt", "view_range": [2, 1]}),
            &mut rx,
        )
        .await;
    assert!(reversed.is_error);
    let zero_start = sandbox
        .execute(
            "read",
            &json!({"file_path": "lines.txt", "view_range": [0, 2]}),
            &mut rx,
        )
        .await;
    assert!(zero_start.is_error);
    let non_integer = sandbox
        .execute(
            "read",
            &json!({"file_path": "lines.txt", "view_range": [1, "x"]}),
            &mut rx,
        )
        .await;
    assert!(non_integer.is_error);
}

#[tokio::test]
async fn read_and_edit_reject_invalid_utf8() {
    let (sandbox, _root) = sandbox().await;
    let original = b"hello \xff world".to_vec();
    sandbox
        .write_file("invalid.txt", &original)
        .await
        .expect("write");
    let (_stop_tx, mut rx) = watch::channel(false);
    let read = sandbox
        .execute("read", &json!({"file_path": "invalid.txt"}), &mut rx)
        .await;
    assert!(read.is_error);
    assert!(read.content.contains("UTF-8"));
    let edit = sandbox
        .execute(
            "edit",
            &json!({"file_path": "invalid.txt", "old_string": "hello", "new_string": "hi"}),
            &mut rx,
        )
        .await;
    assert!(edit.is_error);
    assert!(edit.content.contains("UTF-8"));
    let bytes = tokio::fs::read(sandbox.workdir().join("invalid.txt"))
        .await
        .expect("read");
    assert_eq!(bytes, original);
}

#[tokio::test]
async fn create_refuses_existing_directory_and_cleanup_removes_only_owned_root() {
    let parent = std::env::temp_dir().join(format!("ma-worker-roots-{}", uuid::Uuid::now_v7()));
    let first_root = parent.join("claim-a");
    let second_root = parent.join("claim-b");
    let first = LocalSandbox::create(first_root.clone(), LocalSandboxOptions::default())
        .await
        .expect("first sandbox");
    let second = LocalSandbox::create(second_root.clone(), LocalSandboxOptions::default())
        .await
        .expect("second sandbox");
    first
        .write_file("keep.txt", b"owned by first")
        .await
        .expect("write first");
    second
        .write_file("keep.txt", b"owned by second")
        .await
        .expect("write second");
    let overwrite = LocalSandbox::create(first_root.clone(), LocalSandboxOptions::default()).await;
    assert!(matches!(overwrite, Err(SandboxError::InvalidPath(_))));
    assert_eq!(
        tokio::fs::read_to_string(first_root.join("keep.txt"))
            .await
            .expect("first kept"),
        "owned by first"
    );
    assert_eq!(
        tokio::fs::read_to_string(second_root.join("keep.txt"))
            .await
            .expect("second kept"),
        "owned by second"
    );
    first.cleanup().await.expect("cleanup first");
    assert!(!first_root.exists());
    assert!(second_root.join("keep.txt").exists());
    second.cleanup().await.expect("cleanup second");
    assert!(!second_root.exists());
    let _ = tokio::fs::remove_dir_all(parent).await;
}

#[cfg(unix)]
#[tokio::test]
async fn read_and_edit_reject_fifo_without_blocking() {
    let (sandbox, _root) = sandbox().await;
    let fifo = sandbox.workdir().join("pipe");
    let status = std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .expect("mkfifo");
    assert!(status.success(), "mkfifo failed");
    let (_stop_tx, mut rx) = watch::channel(false);
    let read = tokio::time::timeout(
        Duration::from_secs(2),
        sandbox.execute("read", &json!({"file_path": "pipe"}), &mut rx),
    )
    .await
    .expect("read must not block on fifo");
    assert!(read.is_error, "{}", read.content);
    let edit = tokio::time::timeout(
        Duration::from_secs(2),
        sandbox.execute(
            "edit",
            &json!({"file_path": "pipe", "old_string": "a", "new_string": "b"}),
            &mut rx,
        ),
    )
    .await
    .expect("edit must not block on fifo");
    assert!(edit.is_error, "{}", edit.content);
}

#[tokio::test]
async fn read_and_edit_reject_files_over_the_size_limit() {
    let (sandbox, _root) = sandbox().await;
    let path = sandbox.workdir().join("huge.txt");
    let file = std::fs::File::create(&path).expect("create");
    file.set_len((MAX_FILE_READ_BYTES + 1) as u64)
        .expect("set_len");
    drop(file);
    let (_stop_tx, mut rx) = watch::channel(false);
    let read = sandbox
        .execute("read", &json!({"file_path": "huge.txt"}), &mut rx)
        .await;
    assert!(read.is_error, "{}", read.content);
    assert!(read.content.contains("too large"), "{}", read.content);
    let edit = sandbox
        .execute(
            "edit",
            &json!({"file_path": "huge.txt", "old_string": "a", "new_string": "b"}),
            &mut rx,
        )
        .await;
    assert!(edit.is_error, "{}", edit.content);
    assert!(edit.content.contains("too large"), "{}", edit.content);
}

#[tokio::test]
async fn read_only_mounts_block_file_tools_and_symlink_targets_but_allow_reads() {
    let (sandbox, _root) = sandbox().await;
    sandbox
        .write_file("mnt/memory/ro/notes.md", b"ro-content\n")
        .await
        .expect("write ro file");
    sandbox
        .register_read_only_root("mnt/memory/ro")
        .await
        .expect("register read-only");
    let (_stop_tx, mut rx) = watch::channel(false);
    let write = sandbox
        .execute(
            "write",
            &json!({"file_path": "/workspace/mnt/memory/ro/new.md", "content": "nope"}),
            &mut rx,
        )
        .await;
    assert!(write.is_error, "{}", write.content);
    let write_file = sandbox.write_file("mnt/memory/ro/new.md", b"nope").await;
    assert!(write_file.is_err());
    let edit = sandbox
        .execute(
            "edit",
            &json!({
                "file_path": "mnt/memory/ro/notes.md",
                "old_string": "ro",
                "new_string": "x"
            }),
            &mut rx,
        )
        .await;
    assert!(edit.is_error, "{}", edit.content);
    let read = sandbox
        .execute(
            "read",
            &json!({"file_path": "mnt/memory/ro/notes.md"}),
            &mut rx,
        )
        .await;
    assert!(!read.is_error, "{}", read.content);
    assert_eq!(read.content, "ro-content\n");
    #[cfg(unix)]
    {
        let target = sandbox.workdir().join("mnt/memory/ro/notes.md");
        let alias = sandbox.workdir().join("alias.md");
        std::os::unix::fs::symlink(&target, &alias).expect("symlink");
        let symlink_write = sandbox
            .execute(
                "write",
                &json!({"file_path": "alias.md", "content": "via-symlink"}),
                &mut rx,
            )
            .await;
        assert!(symlink_write.is_error, "{}", symlink_write.content);
        let symlink_edit = sandbox
            .execute(
                "edit",
                &json!({
                    "file_path": "alias.md",
                    "old_string": "ro",
                    "new_string": "x"
                }),
                &mut rx,
            )
            .await;
        assert!(symlink_edit.is_error, "{}", symlink_edit.content);
        let symlink_write_file = sandbox.write_file("alias.md", b"raw").await;
        assert!(symlink_write_file.is_err());
        let link_dir = sandbox.workdir().join("linked-ro");
        std::os::unix::fs::symlink(sandbox.workdir().join("mnt/memory/ro"), &link_dir)
            .expect("symlink dir");
        let via_dir = sandbox
            .execute(
                "write",
                &json!({"file_path": "linked-ro/via-dir.md", "content": "nope"}),
                &mut rx,
            )
            .await;
        assert!(via_dir.is_error, "{}", via_dir.content);
    }
    let bash = sandbox
        .execute(
            "bash",
            &json!({"command": "cat mnt/memory/ro/notes.md"}),
            &mut rx,
        )
        .await;
    assert!(!bash.is_error, "{}", bash.content);
    assert_eq!(bash.content, "ro-content\n");
    let bash_write = sandbox
        .execute(
            "bash",
            &json!({"command": "printf nope > mnt/memory/ro/hack.md"}),
            &mut rx,
        )
        .await;
    assert!(bash_write.is_error, "{}", bash_write.content);
    assert!(
        tokio::fs::metadata(sandbox.workdir().join("mnt/memory/ro/hack.md"))
            .await
            .is_err()
    );
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn memory_walk_preserves_backslashes_includes_git_and_rejects_symlink_roots() {
    let (sandbox, _root) = sandbox().await;
    sandbox
        .write_file(r"mnt/memory/m/dir/back\slash.md", b"backslash")
        .await
        .expect("write backslash file");
    sandbox
        .write_file("mnt/memory/m/.git/config", b"[core]\n")
        .await
        .expect("write git config");
    sandbox
        .write_file("mnt/memory/m/normal.md", b"normal")
        .await
        .expect("write normal");
    #[cfg(unix)]
    {
        let outside = std::env::temp_dir().join(format!("ma-worker-leak-{}", uuid::Uuid::now_v7()));
        tokio::fs::write(&outside, b"host-secret")
            .await
            .expect("outside");
        std::os::unix::fs::symlink(&outside, sandbox.workdir().join("mnt/memory/m/leak.txt"))
            .expect("symlink file");
        let (_, _) = sandbox
            .resolve_mount_root("mnt/memory/m")
            .await
            .expect("mount root");
        let root = sandbox.workdir().join("mnt/memory/m");
        let files: Vec<String> = sandbox
            .list_memory_files(&root)
            .expect("list memory files")
            .into_iter()
            .map(|(relative, _)| relative)
            .collect();
        assert!(
            files.iter().any(|path| path == r"dir/back\slash.md"),
            "{files:?}"
        );
        assert!(files.iter().any(|path| path == ".git/config"), "{files:?}");
        assert!(files.iter().any(|path| path == "normal.md"), "{files:?}");
        assert!(!files.iter().any(|path| path == "leak.txt"), "{files:?}");
        let link_root = sandbox.workdir().join("mnt/memory/link");
        std::os::unix::fs::symlink(root, &link_root).expect("symlink root");
        assert!(sandbox.resolve_mount_root("mnt/memory/link").await.is_err());
        assert!(sandbox.ensure_mount_root("mnt/memory/link").await.is_err());
        let _ = tokio::fs::remove_file(outside).await;
    }
    sandbox
        .write_file("mnt/memory/file-root", b"not-a-dir")
        .await
        .expect("file root");
    assert!(
        sandbox
            .resolve_mount_root("mnt/memory/file-root")
            .await
            .is_err()
    );
    sandbox.cleanup().await.expect("cleanup");
}

#[cfg(unix)]
pub(super) async fn assert_process_gone(pid: i32) {
    let gone = wait::wait_until(Duration::from_secs(5), || async {
        matches!(
            nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(pid),
                Option::<nix::sys::signal::Signal>::None,
            ),
            Err(nix::errno::Errno::ESRCH)
        )
    })
    .await;
    assert!(gone, "process {pid} is still alive");
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_parent_swap_is_rejected_for_all_file_tools() {
    let (sandbox, root) = sandbox().await;
    sandbox
        .write_file("workspace/keep.txt", b"keep")
        .await
        .expect("write workspace");
    let outside = std::env::temp_dir().join(format!("ma-worker-outside-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&outside).expect("outside dir");
    std::fs::write(outside.join("secret.txt"), b"host-secret").expect("outside secret");
    std::fs::rename(root.join("workspace"), root.join("workspace-original")).expect("rename");
    std::os::unix::fs::symlink(&outside, root.join("workspace")).expect("symlink workspace");

    let (_stop_tx, mut rx) = watch::channel(false);
    let read = sandbox
        .execute(
            "read",
            &json!({"file_path": "workspace/secret.txt"}),
            &mut rx,
        )
        .await;
    assert!(read.is_error, "{}", read.content);
    assert!(!read.content.contains("host-secret"));
    let read_original = sandbox
        .execute(
            "read",
            &json!({"file_path": "workspace-original/keep.txt"}),
            &mut rx,
        )
        .await;
    assert_eq!(read_original.content, "keep");

    let write = sandbox
        .execute(
            "write",
            &json!({"file_path": "workspace/created.txt", "content": "outside-write"}),
            &mut rx,
        )
        .await;
    assert!(write.is_error, "{}", write.content);
    assert!(!outside.join("created.txt").exists());
    assert!(
        sandbox
            .write_file("workspace/created.txt", b"raw")
            .await
            .is_err()
    );
    assert!(!outside.join("created.txt").exists());

    let edit = sandbox
        .execute(
            "edit",
            &json!({
                "file_path": "workspace/secret.txt",
                "old_string": "host",
                "new_string": "changed"
            }),
            &mut rx,
        )
        .await;
    assert!(edit.is_error, "{}", edit.content);
    assert_eq!(
        std::fs::read(outside.join("secret.txt")).expect("outside unchanged"),
        b"host-secret"
    );

    let glob = sandbox
        .execute(
            "glob",
            &json!({"pattern": "**/*", "path": "workspace"}),
            &mut rx,
        )
        .await;
    assert!(glob.is_error, "{}", glob.content);
    let grep = sandbox
        .execute(
            "grep",
            &json!({"pattern": "host", "path": "workspace"}),
            &mut rx,
        )
        .await;
    assert!(grep.is_error, "{}", grep.content);
    assert!(!grep.content.contains("host-secret"));

    let glob_root = sandbox
        .execute("glob", &json!({"pattern": "**/*"}), &mut rx)
        .await;
    assert!(!glob_root.is_error, "{}", glob_root.content);
    assert!(
        !glob_root.content.contains("workspace/secret.txt"),
        "{}",
        glob_root.content
    );
    let grep_root = sandbox
        .execute("grep", &json!({"pattern": "host-secret"}), &mut rx)
        .await;
    assert!(!grep_root.is_error, "{}", grep_root.content);
    assert!(!grep_root.content.contains("host-secret"));

    sandbox.cleanup().await.expect("cleanup");
    assert!(outside.join("secret.txt").exists());
    let _ = std::fs::remove_dir_all(outside);
}

#[cfg(unix)]
#[tokio::test]
async fn swapped_root_path_never_redirects_operations_or_cleanup() {
    let (sandbox, root) = sandbox().await;
    sandbox
        .write_file("owned.txt", b"owned")
        .await
        .expect("write owned");
    let outside = std::env::temp_dir().join(format!("ma-worker-swap-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&outside).expect("outside dir");
    std::fs::write(outside.join("owned.txt"), b"host-secret").expect("outside file");
    let moved = root.with_file_name(format!("moved-{}", uuid::Uuid::now_v7()));
    std::fs::rename(&root, &moved).expect("move root");
    std::os::unix::fs::symlink(&outside, &root).expect("symlink root");

    let (_stop_tx, mut rx) = watch::channel(false);
    let read = sandbox
        .execute("read", &json!({"file_path": "owned.txt"}), &mut rx)
        .await;
    assert!(!read.is_error, "{}", read.content);
    assert_eq!(read.content, "owned");
    let write = sandbox
        .execute(
            "write",
            &json!({"file_path": "created.txt", "content": "inside"}),
            &mut rx,
        )
        .await;
    assert!(!write.is_error, "{}", write.content);
    assert!(!outside.join("created.txt").exists());
    assert_eq!(
        std::fs::read_to_string(moved.join("created.txt")).expect("moved root file"),
        "inside"
    );

    // Cleanup clears the owned inode but refuses to remove the replaced path.
    let cleanup = sandbox.cleanup().await;
    assert!(cleanup.is_err());
    assert_eq!(
        std::fs::read(outside.join("owned.txt")).expect("outside intact"),
        b"host-secret"
    );
    assert!(
        root.symlink_metadata()
            .expect("symlink still present")
            .is_symlink()
    );
    let _ = std::fs::remove_file(&root);
    let _ = std::fs::remove_dir_all(&moved);
    let _ = std::fs::remove_dir_all(&outside);
}

#[cfg(unix)]
#[tokio::test]
async fn cleanup_unlinks_symlinks_without_following_them() {
    let (sandbox, root) = sandbox().await;
    let outside = std::env::temp_dir().join(format!("ma-worker-cleanup-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&outside).expect("outside dir");
    std::fs::write(outside.join("keep.txt"), b"keep").expect("outside file");
    std::os::unix::fs::symlink(&outside, root.join("link")).expect("symlink dir");
    std::os::unix::fs::symlink(outside.join("keep.txt"), root.join("file-link"))
        .expect("symlink file");
    sandbox.cleanup().await.expect("cleanup");
    assert!(!root.exists());
    assert_eq!(
        std::fs::read(outside.join("keep.txt")).expect("outside intact"),
        b"keep"
    );
    let _ = std::fs::remove_dir_all(outside);
}

#[cfg(unix)]
#[tokio::test]
async fn mount_target_cleanup_rejects_swaps_and_removes_owned_trees() {
    let (sandbox, root) = sandbox().await;
    let (target, relative) = sandbox
        .prepare_mount_target("workspace/repo")
        .await
        .expect("prepare target");
    assert_eq!(relative, "workspace/repo");
    std::fs::create_dir_all(target.join("nested")).expect("target dir");
    std::fs::write(target.join("nested/file.txt"), b"data").expect("target file");
    assert!(
        sandbox
            .prepare_mount_target("workspace/repo")
            .await
            .is_err()
    );
    sandbox
        .remove_mount_target(&target)
        .await
        .expect("remove target");
    assert!(!target.exists());

    let (second, _) = sandbox
        .prepare_mount_target("workspace/second")
        .await
        .expect("second target");
    std::fs::create_dir_all(second.join("nested")).expect("second dir");
    std::fs::write(second.join("nested/sentinel.txt"), b"sentinel").expect("second file");

    let outside = std::env::temp_dir().join(format!("ma-worker-mount-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(outside.join("second/nested")).expect("outside tree");
    std::fs::write(outside.join("second/nested/sentinel.txt"), b"host").expect("outside sentinel");
    std::fs::rename(root.join("workspace"), root.join("workspace-real")).expect("rename");
    std::os::unix::fs::symlink(&outside, root.join("workspace")).expect("symlink workspace");

    let result = sandbox.remove_mount_target(&second).await;
    assert!(result.is_err(), "symlinked parent must not be removed");
    assert_eq!(
        std::fs::read(outside.join("second/nested/sentinel.txt")).expect("outside intact"),
        b"host"
    );
    assert!(
        root.join("workspace-real/second/nested/sentinel.txt")
            .exists()
    );

    // Final component replaced by a symlink must be rejected without touching its target.
    let direct_outside =
        std::env::temp_dir().join(format!("ma-worker-direct-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&direct_outside).expect("direct outside");
    std::fs::write(direct_outside.join("keep.txt"), b"keep").expect("direct file");
    let swapped_target = root.join("workspace-real/swapped");
    std::os::unix::fs::symlink(&direct_outside, &swapped_target).expect("swapped symlink");
    assert!(sandbox.remove_mount_target(&swapped_target).await.is_err());
    assert!(direct_outside.join("keep.txt").exists());

    sandbox.cleanup().await.expect("cleanup");
    assert!(outside.join("second/nested/sentinel.txt").exists());
    let _ = std::fs::remove_dir_all(outside);
    let _ = std::fs::remove_dir_all(direct_outside);
}

#[tokio::test]
async fn local_capabilities_are_explicitly_development_only() {
    let (sandbox, _root) = sandbox().await;
    let caps = sandbox.capabilities();
    assert_eq!(caps, SandboxCapabilities::local());
    assert_eq!(caps.isolation, SandboxIsolation::LocalProcess);
    assert!(!caps.read_only_mounts);
    assert!(!caps.resource_limits);
    assert!(!caps.egress_control);
    assert!(!caps.is_production_ready());
}

struct MinimalSandbox {
    root: PathBuf,
}

#[async_trait::async_trait]
impl Sandbox for MinimalSandbox {
    async fn write_file(&self, _path: &str, _bytes: &[u8]) -> Result<(), SandboxError> {
        Ok(())
    }

    async fn execute(
        &self,
        _tool: &str,
        _input: &serde_json::Value,
        _stop: &mut watch::Receiver<bool>,
    ) -> ToolExecution {
        ToolExecution::ok("")
    }

    async fn cleanup(&self) -> Result<(), SandboxError> {
        Ok(())
    }

    fn workdir(&self) -> &Path {
        &self.root
    }
}

#[tokio::test]
async fn sandbox_trait_defaults_fail_closed_and_keep_placeholder_factory_options() {
    let sandbox = MinimalSandbox {
        root: PathBuf::from("/tmp/minimal-sandbox"),
    };
    assert_eq!(sandbox.capabilities(), SandboxCapabilities::default());
    assert!(!sandbox.capabilities().is_production_ready());
    assert!(matches!(
        sandbox.prepare_mount_target("mnt/repo").await,
        Err(SandboxError::Unsupported(message)) if message.contains("prepare_mount_target")
    ));
    assert!(matches!(
        sandbox.register_read_only_root("mnt/ro").await,
        Err(SandboxError::Unsupported(message)) if message.contains("register_read_only_root")
    ));
    assert!(matches!(
        sandbox.resolve_mount_root("mnt/root").await,
        Err(SandboxError::Unsupported(message)) if message.contains("resolve_mount_root")
    ));
    assert!(matches!(
        sandbox.ensure_mount_root("mnt/new").await,
        Err(SandboxError::Unsupported(message)) if message.contains("ensure_mount_root")
    ));
    assert!(matches!(
        sandbox.list_memory_files(Path::new("/tmp")),
        Err(SandboxError::Unsupported(message)) if message == "list_memory_files"
    ));
    let error = sandbox
        .read_file_no_follow(Path::new("/tmp/missing"), 16)
        .await
        .expect_err("default read is unsupported");
    assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
    assert!(matches!(
        sandbox.remove_mount_target(Path::new("/tmp/target")).await,
        Err(SandboxError::Unsupported(message)) if message == "remove_mount_target"
    ));
    assert!(matches!(
        sandbox.resolve_logical_path("mnt/file"),
        Err(SandboxError::Unsupported(message)) if message.contains("resolve_logical_path")
    ));

    let factory = LocalSandboxFactory::default();
    let options = factory.options().clone();
    assert_eq!(options.bash_timeout_ms, 120_000);
    assert_eq!(options.max_output_bytes, 64 * 1024);
    let custom = LocalSandboxOptions {
        bash_timeout_ms: 1_000,
        max_output_bytes: 2_048,
        max_search_results: 5,
    };
    let factory = LocalSandboxFactory::new(custom);
    assert_eq!(factory.options().max_search_results, 5);
}
