// SPDX-License-Identifier: Apache-2.0

use std::path::Path;

use serde_json::json;
use tokio::sync::watch;

use super::super::paths::rewrite_workspace_paths;
use super::super::{LocalSandbox, LocalSandboxOptions, Sandbox};
use super::sandbox;

#[test]
fn workspace_rewrite_respects_token_boundaries_and_preserves_suffixes() {
    let root = Path::new("/sandbox/root");
    for (input, expected) in [
        ("/workspace", "/sandbox/root"),
        (
            "cd /workspace && ls /workspace/repo",
            "cd /sandbox/root && ls /sandbox/root/repo",
        ),
        (
            "echo \"/workspace/a\" '/workspace/b'",
            "echo \"/sandbox/root/a\" '/sandbox/root/b'",
        ),
        (
            "--dir=/workspace/a PATH=/workspace/bin:/usr/bin",
            "--dir=/sandbox/root/a PATH=/sandbox/root/bin:/usr/bin",
        ),
        ("printf %s /workspace", "printf %s /sandbox/root"),
        ("echo `/workspace/bin`", "echo `/sandbox/root/bin`"),
        ("true&&(/workspace/tool)", "true&&(/sandbox/root/tool)"),
        ("echo hi>/workspace/out", "echo hi>/sandbox/root/out"),
    ] {
        assert_eq!(
            rewrite_workspace_paths(input, root)
                .expect("rewrite")
                .as_deref(),
            Some(expected),
            "{input}"
        );
    }
    for untouched in [
        "/workspaces/x",
        "/workspace2/x",
        "src/workspace/x",
        "//workspace/x",
        "http://x/workspace/x",
        "X/workspace",
    ] {
        assert_eq!(
            rewrite_workspace_paths(untouched, root).expect("no rewrite"),
            None,
            "{untouched}"
        );
    }
    let unsafe_root = Path::new("/sandbox/root with space");
    assert!(rewrite_workspace_paths("cat /workspace/a", unsafe_root).is_err());
    assert_eq!(
        rewrite_workspace_paths("printf ok", unsafe_root).expect("no rewrite"),
        None
    );
}

#[tokio::test]
async fn file_tools_accept_relative_and_workspace_paths_and_reject_external_absolute() {
    let (sandbox, _root) = sandbox().await;
    let root = sandbox.workdir().to_path_buf();
    let (_stop_tx, mut rx) = watch::channel(false);
    let write = sandbox
        .execute(
            "write",
            &json!({"file_path": "/workspace/src/a.txt", "content": "hello\n"}),
            &mut rx,
        )
        .await;
    assert!(!write.is_error, "{}", write.content);
    assert_eq!(
        tokio::fs::read_to_string(root.join("src/a.txt"))
            .await
            .expect("canonical write"),
        "hello\n"
    );
    let read = sandbox
        .execute("read", &json!({"file_path": "src/a.txt"}), &mut rx)
        .await;
    assert!(!read.is_error, "{}", read.content);
    assert_eq!(read.content, "hello\n");
    let write_relative = sandbox
        .execute(
            "write",
            &json!({"file_path": "b.txt", "content": "relative\n"}),
            &mut rx,
        )
        .await;
    assert!(!write_relative.is_error, "{}", write_relative.content);
    let read_absolute = sandbox
        .execute("read", &json!({"file_path": "/workspace/b.txt"}), &mut rx)
        .await;
    assert!(!read_absolute.is_error, "{}", read_absolute.content);
    assert_eq!(read_absolute.content, "relative\n");
    let edit = sandbox
        .execute(
            "edit",
            &json!({
                "file_path": "/workspace/b.txt",
                "old_string": "relative",
                "new_string": "edited"
            }),
            &mut rx,
        )
        .await;
    assert!(!edit.is_error, "{}", edit.content);
    assert_eq!(
        tokio::fs::read_to_string(root.join("b.txt"))
            .await
            .expect("edited"),
        "edited\n"
    );

    let outside_name = format!("runtide-rejected-{}.txt", uuid::Uuid::now_v7().simple());
    let outside = format!("/tmp/{outside_name}");
    for (tool, input) in [
        ("read", json!({"file_path": outside})),
        ("write", json!({"file_path": outside, "content": "nope"})),
        (
            "edit",
            json!({"file_path": outside, "old_string": "a", "new_string": "b"}),
        ),
    ] {
        let result = sandbox.execute(tool, &input, &mut rx).await;
        assert!(
            result.is_error,
            "{tool} must reject external absolute path: {}",
            result.content
        );
        assert!(
            result.content.contains("/workspace") && result.content.contains("relative"),
            "{}",
            result.content
        );
    }
    assert!(
        tokio::fs::metadata(&outside).await.is_err(),
        "external absolute file must not be created on the host"
    );
    assert!(
        tokio::fs::metadata(root.join("tmp")).await.is_err(),
        "external absolute file must not be mapped under the sandbox root"
    );

    for root_path in ["/workspace", "/workspace/", "."] {
        let result = sandbox
            .execute("read", &json!({"file_path": root_path}), &mut rx)
            .await;
        assert!(result.is_error, "{root_path:?} must resolve to root");
    }
    let nul = sandbox
        .execute("read", &json!({"file_path": "src/a\0.txt"}), &mut rx)
        .await;
    assert!(nul.is_error);
    assert!(nul.content.contains("NUL"), "{}", nul.content);
    let nul_absolute = sandbox
        .execute(
            "write",
            &json!({"file_path": "/workspace/\0bad", "content": "x"}),
            &mut rx,
        )
        .await;
    assert!(nul_absolute.is_error);

    let glob_absolute = sandbox
        .execute(
            "glob",
            &json!({"pattern": "**/*.txt", "path": "/workspace"}),
            &mut rx,
        )
        .await;
    let glob_relative = sandbox
        .execute(
            "glob",
            &json!({"pattern": "**/*.txt", "path": "."}),
            &mut rx,
        )
        .await;
    assert!(!glob_absolute.is_error, "{}", glob_absolute.content);
    assert_eq!(glob_absolute.content, glob_relative.content);
    assert!(glob_absolute.content.contains("src/a.txt"));
    let grep_absolute = sandbox
        .execute(
            "grep",
            &json!({"pattern": "hello", "path": "/workspace/src"}),
            &mut rx,
        )
        .await;
    let grep_relative = sandbox
        .execute("grep", &json!({"pattern": "hello", "path": "src"}), &mut rx)
        .await;
    assert!(!grep_absolute.is_error, "{}", grep_absolute.content);
    assert_eq!(grep_absolute.content, grep_relative.content);
    assert_eq!(grep_absolute.content, "src/a.txt:1:hello");
    for (tool, path) in [
        ("glob", "/tmp"),
        ("grep", "/etc"),
        ("glob", "/"),
        ("grep", "src\0bad"),
    ] {
        let result = sandbox
            .execute(tool, &json!({"pattern": "**/*", "path": path}), &mut rx)
            .await;
        assert!(result.is_error, "{tool} {path:?} must be rejected");
    }
    let _ = tokio::fs::remove_file(&outside).await;
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_bash_rewrites_workspace_tokens_and_round_trips_with_file_tools() {
    let (sandbox, _root) = sandbox().await;
    let root = sandbox.workdir().to_path_buf();
    let (_stop_tx, mut rx) = watch::channel(false);
    let write = sandbox
        .execute(
            "bash",
            &json!({"command": "echo hi > /workspace/a.txt"}),
            &mut rx,
        )
        .await;
    assert!(!write.is_error, "{}", write.content);
    assert_eq!(
        tokio::fs::read_to_string(root.join("a.txt"))
            .await
            .expect("bash write"),
        "hi\n"
    );
    for path in ["a.txt", "/workspace/a.txt"] {
        let read = sandbox
            .execute("read", &json!({"file_path": path}), &mut rx)
            .await;
        assert!(!read.is_error, "{}", read.content);
        assert_eq!(read.content, "hi\n");
    }
    let tool_write = sandbox
        .execute(
            "write",
            &json!({"file_path": "/workspace/b.txt", "content": "from tool\n"}),
            &mut rx,
        )
        .await;
    assert!(!tool_write.is_error, "{}", tool_write.content);
    let cat = sandbox
        .execute("bash", &json!({"command": "cat /workspace/b.txt"}), &mut rx)
        .await;
    assert!(!cat.is_error, "{}", cat.content);
    assert_eq!(cat.content, "from tool\n");

    let boundaries = sandbox
        .execute(
            "bash",
            &json!({
                "command": "printf '%s|%s|%s' /workspaces/x /workspace2/x /workspace/a.txt"
            }),
            &mut rx,
        )
        .await;
    assert!(!boundaries.is_error, "{}", boundaries.content);
    assert_eq!(
        boundaries.content,
        format!("/workspaces/x|/workspace2/x|{}/a.txt", root.display())
    );
    let separated = sandbox
        .execute(
            "bash",
            &json!({
                "command": "echo sep >/workspace/separator.txt && echo quoted > \"/workspace/quoted.txt\" && cp /workspace/a.txt '/workspace/copied.txt'"
            }),
            &mut rx,
        )
        .await;
    assert!(!separated.is_error, "{}", separated.content);
    for file in ["separator.txt", "quoted.txt", "copied.txt"] {
        assert!(
            tokio::fs::metadata(root.join(file)).await.is_ok(),
            "{file} should be written under the sandbox root"
        );
    }

    let nested = sandbox
        .execute(
            "bash",
            &json!({"command": "mkdir -p sub && cd sub && echo nested > /workspace/from-sub.txt"}),
            &mut rx,
        )
        .await;
    assert!(!nested.is_error, "{}", nested.content);
    assert!(tokio::fs::metadata(root.join("from-sub.txt")).await.is_ok());
    assert!(
        tokio::fs::metadata(root.join("sub/from-sub.txt"))
            .await
            .is_err()
    );
    let pwd = sandbox
        .execute("bash", &json!({"command": "printf '%s' \"$PWD\""}), &mut rx)
        .await;
    assert!(!pwd.is_error, "{}", pwd.content);
    assert_eq!(pwd.content, format!("{}/sub", root.display()));
    let from_cwd = sandbox
        .execute(
            "bash",
            &json!({"command": "echo cwd > /workspace/from-cwd.txt"}),
            &mut rx,
        )
        .await;
    assert!(!from_cwd.is_error, "{}", from_cwd.content);
    assert!(tokio::fs::metadata(root.join("from-cwd.txt")).await.is_ok());

    let restarted = sandbox
        .execute(
            "bash",
            &json!({
                "restart": true,
                "command": "echo fresh > /workspace/after-restart.txt"
            }),
            &mut rx,
        )
        .await;
    assert!(!restarted.is_error, "{}", restarted.content);
    let read_restarted = sandbox
        .execute("read", &json!({"file_path": "after-restart.txt"}), &mut rx)
        .await;
    assert!(!read_restarted.is_error, "{}", read_restarted.content);
    assert_eq!(read_restarted.content, "fresh\n");
    let cat_restarted = sandbox
        .execute(
            "bash",
            &json!({"command": "cat /workspace/after-restart.txt"}),
            &mut rx,
        )
        .await;
    assert_eq!(cat_restarted.content, "fresh\n");
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_bash_rejects_workspace_rewrite_when_root_is_not_shell_safe() {
    let root =
        std::env::temp_dir().join(format!("ma-worker path {}", uuid::Uuid::now_v7().simple()));
    let sandbox = LocalSandbox::create(root.clone(), LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    let (_stop_tx, mut rx) = watch::channel(false);
    let rejected = sandbox
        .execute("bash", &json!({"command": "cat /workspace/a.txt"}), &mut rx)
        .await;
    assert!(rejected.is_error);
    assert!(
        rejected.content.contains("/workspace"),
        "{}",
        rejected.content
    );
    assert!(
        !rejected.content.contains(&root.display().to_string()),
        "error must not leak the host root path: {}",
        rejected.content
    );
    let relative = sandbox
        .execute("bash", &json!({"command": "printf ok"}), &mut rx)
        .await;
    assert!(!relative.is_error, "{}", relative.content);
    assert_eq!(relative.content, "ok");
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn mount_paths_normalize_under_the_workspace_root_and_obey_read_only() {
    let (sandbox, _root) = sandbox().await;
    let root = sandbox.workdir().to_path_buf();
    let (target, display) = sandbox
        .prepare_mount_target("/workspace/repo")
        .await
        .expect("prepare /workspace/repo");
    assert_eq!(target, root.join("repo"));
    assert_eq!(display, "repo");
    tokio::fs::create_dir(&target)
        .await
        .expect("create mount target");
    let (resolved, resolved_display) = sandbox
        .resolve_mount_root("/workspace/repo")
        .await
        .expect("resolve /workspace/repo");
    assert_eq!(resolved, target);
    assert_eq!(resolved_display, "repo");
    let (ensured, ensured_display) = sandbox
        .ensure_mount_root("/workspace/newdir")
        .await
        .expect("ensure /workspace/newdir");
    assert_eq!(ensured, root.join("newdir"));
    assert_eq!(ensured_display, "newdir");
    for (raw, expected) in [
        ("/workspace/repo/file.txt", "repo/file.txt"),
        ("/repo/file.txt", "repo/file.txt"),
        ("repo/file.txt", "repo/file.txt"),
        ("/data/a.txt", "data/a.txt"),
        ("mnt/memory/ro", "mnt/memory/ro"),
        ("/workspace/mnt/memory/ro", "mnt/memory/ro"),
    ] {
        let (path, display) = sandbox.resolve_logical_path(raw).expect(raw);
        assert_eq!(display, expected);
        assert_eq!(path, root.join(expected));
    }
    for invalid in ["/workspace", "/", "/workspace/..", "/data/../secret"] {
        assert!(
            sandbox.resolve_logical_path(invalid).is_err(),
            "{invalid:?} should be rejected"
        );
    }

    sandbox
        .write_file("mnt/memory/ro/notes.md", b"sealed\n")
        .await
        .expect("write sealed file");
    sandbox
        .register_read_only_root("/workspace/mnt/memory/ro")
        .await
        .expect("register read-only");
    let (_stop_tx, mut rx) = watch::channel(false);
    for path in ["mnt/memory/ro/new.md", "/workspace/mnt/memory/ro/new.md"] {
        let write = sandbox
            .execute(
                "write",
                &json!({"file_path": path, "content": "nope"}),
                &mut rx,
            )
            .await;
        assert!(write.is_error, "{path}: {}", write.content);
        let write_file = sandbox.write_file(path, b"nope").await;
        assert!(write_file.is_err(), "{path}");
    }
    let read = sandbox
        .execute(
            "read",
            &json!({"file_path": "/workspace/mnt/memory/ro/notes.md"}),
            &mut rx,
        )
        .await;
    assert!(!read.is_error, "{}", read.content);
    assert_eq!(read.content, "sealed\n");
    sandbox.cleanup().await.expect("cleanup");
}
