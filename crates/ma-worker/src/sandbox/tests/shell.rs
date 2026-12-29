// SPDX-License-Identifier: Apache-2.0

//! Local persistent bash shell semantics: state reuse, restart, Gone handling, cleanup.

use std::time::Duration;

use serde_json::json;
use tokio::sync::watch;

use super::super::contract::LocalSandboxOptions;
use super::super::{LocalSandbox, Sandbox};
use super::{assert_process_gone, wait};

async fn sandbox() -> LocalSandbox {
    let root = std::env::temp_dir().join(format!("ma-worker-shell-{}", uuid::Uuid::now_v7()));
    LocalSandbox::create(root, LocalSandboxOptions::default())
        .await
        .expect("sandbox")
}

#[cfg(unix)]
async fn assert_process_alive(pid: i32) {
    let alive = nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(pid),
        Option::<nix::sys::signal::Signal>::None,
    )
    .is_ok();
    assert!(alive, "process {pid} should still be alive");
}

#[cfg(unix)]
async fn read_pid(sandbox: &LocalSandbox, name: &str) -> i32 {
    let text = tokio::fs::read_to_string(sandbox.workdir().join(name))
        .await
        .expect("pid file");
    text.trim().parse().expect("parse pid")
}

#[tokio::test]
async fn local_shell_persists_cwd_env_and_background_jobs_across_calls() {
    let sandbox = sandbox().await;
    let (_stop_tx, mut rx) = watch::channel(false);
    let root = sandbox.workdir().display().to_string();
    let first = sandbox
        .execute(
            "bash",
            &json!({"command": "mkdir -p nested && cd nested && export SHELL_TEST_VAR=persisted && printf '%s|%s' \"$PWD\" \"$SHELL_TEST_VAR\""}),
            &mut rx,
        )
        .await;
    assert!(!first.is_error, "{}", first.content);
    assert_eq!(first.content, format!("{root}/nested|persisted"));
    let second = sandbox
        .execute(
            "bash",
            &json!({"command": "printf '%s|%s' \"$PWD\" \"$SHELL_TEST_VAR\""}),
            &mut rx,
        )
        .await;
    assert!(!second.is_error, "{}", second.content);
    assert_eq!(second.content, format!("{root}/nested|persisted"));

    let started = tokio::time::Instant::now();
    let background = sandbox
        .execute(
            "bash",
            &json!({"command": "sleep 30 & echo $! > bg.pid; printf bg-started", "timeout_ms": 1000}),
            &mut rx,
        )
        .await;
    assert!(!background.is_error, "{}", background.content);
    assert_eq!(background.content, "bg-started");
    assert!(started.elapsed() < Duration::from_secs(2));
    #[cfg(unix)]
    {
        let pid = read_pid(&sandbox, "nested/bg.pid").await;
        assert_process_alive(pid).await;
        let restarted = sandbox
            .execute("bash", &json!({"restart": true}), &mut rx)
            .await;
        assert!(!restarted.is_error, "{}", restarted.content);
        assert_eq!(restarted.content, "bash session restarted");
        assert_process_gone(pid).await;
    }
    let fresh = sandbox
        .execute(
            "bash",
            &json!({"command": "printf '%s|%s' \"$PWD\" \"${SHELL_TEST_VAR:-unset}\""}),
            &mut rx,
        )
        .await;
    assert!(!fresh.is_error, "{}", fresh.content);
    assert_eq!(fresh.content, format!("{root}|unset"));
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_shell_restart_with_command_and_input_validation() {
    let sandbox = sandbox().await;
    let (_stop_tx, mut rx) = watch::channel(false);
    let empty = sandbox
        .execute("bash", &json!({"restart": true}), &mut rx)
        .await;
    assert!(!empty.is_error);
    assert_eq!(empty.content, "bash session restarted");
    let with_command = sandbox
        .execute(
            "bash",
            &json!({"restart": true, "command": "export FRESH=1; printf '%s' \"$FRESH\""}),
            &mut rx,
        )
        .await;
    assert!(!with_command.is_error, "{}", with_command.content);
    assert_eq!(with_command.content, "1");
    let after_empty_restart = sandbox
        .execute(
            "bash",
            &json!({"restart": true, "command": "printf '%s' \"${FRESH:-unset}\""}),
            &mut rx,
        )
        .await;
    assert!(
        !after_empty_restart.is_error,
        "{}",
        after_empty_restart.content
    );
    assert_eq!(after_empty_restart.content, "unset");

    let missing = sandbox.execute("bash", &json!({}), &mut rx).await;
    assert!(missing.is_error);
    assert!(
        missing.content.contains("string command"),
        "{}",
        missing.content
    );
    let empty_command = sandbox
        .execute("bash", &json!({"command": "   "}), &mut rx)
        .await;
    assert!(empty_command.is_error);
    assert!(
        empty_command.content.contains("must not be empty"),
        "{}",
        empty_command.content
    );
    let bad_restart = sandbox
        .execute(
            "bash",
            &json!({"restart": "yes", "command": "true"}),
            &mut rx,
        )
        .await;
    assert!(bad_restart.is_error);
    assert!(bad_restart.content.contains("restart must be a boolean"));
    let bad_timeout = sandbox
        .execute(
            "bash",
            &json!({"command": "true", "timeout_ms": "soon"}),
            &mut rx,
        )
        .await;
    assert!(bad_timeout.is_error);
    assert!(
        bad_timeout
            .content
            .contains("timeout_ms must be an integer")
    );
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_shell_gone_after_timeout_exit_and_cancel_until_restart() {
    let sandbox = sandbox().await;
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let timed_out = sandbox
        .execute(
            "bash",
            &json!({"command": "touch timed-out && sleep 5", "timeout_ms": 100}),
            &mut stop_rx,
        )
        .await;
    assert!(timed_out.is_error);
    assert!(
        timed_out.content.contains("timed out"),
        "{}",
        timed_out.content
    );
    let rejected = sandbox
        .execute(
            "bash",
            &json!({"command": "touch should-not-run"}),
            &mut stop_rx,
        )
        .await;
    assert!(rejected.is_error);
    assert!(
        rejected.content.contains("shell is gone"),
        "{}",
        rejected.content
    );
    assert!(!sandbox.workdir().join("should-not-run").exists());
    let restarted = sandbox
        .execute(
            "bash",
            &json!({"restart": true, "command": "printf restored"}),
            &mut stop_rx,
        )
        .await;
    assert!(!restarted.is_error, "{}", restarted.content);
    assert_eq!(restarted.content, "restored");

    let exited = sandbox
        .execute(
            "bash",
            &json!({"command": "printf bye; exit 7"}),
            &mut stop_rx,
        )
        .await;
    assert!(exited.is_error);
    assert!(exited.content.contains("bye"), "{}", exited.content);
    assert!(exited.content.contains("exit code 7"), "{}", exited.content);
    assert!(
        exited.content.contains("shell is gone"),
        "{}",
        exited.content
    );
    let rejected_after_exit = sandbox
        .execute("bash", &json!({"command": "printf nope"}), &mut stop_rx)
        .await;
    assert!(rejected_after_exit.is_error);
    assert!(rejected_after_exit.content.contains("shell is gone"));
    let restarted = sandbox
        .execute("bash", &json!({"restart": true}), &mut stop_rx)
        .await;
    assert!(!restarted.is_error, "{}", restarted.content);

    let marker = sandbox.workdir().join("cancel-started");
    let sandbox = std::sync::Arc::new(sandbox);
    let marker_path = marker.clone();
    let task = tokio::spawn({
        let sandbox = sandbox.clone();
        async move {
            sandbox
                .execute(
                    "bash",
                    &json!({"command": "touch cancel-started && sleep 30"}),
                    &mut stop_rx,
                )
                .await
        }
    });
    let started = wait::wait_until(Duration::from_secs(5), || async {
        tokio::fs::metadata(&marker_path).await.is_ok()
    })
    .await;
    assert!(started, "cancel command did not start");
    stop_tx.send(true).expect("stop");
    let cancelled = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("cancel timeout")
        .expect("join");
    assert!(cancelled.is_error);
    assert!(
        cancelled.content.contains("cancelled"),
        "{}",
        cancelled.content
    );
    let mut after_stop = watch::channel(false).1;
    let rejected_after_cancel = sandbox
        .execute("bash", &json!({"command": "printf nope"}), &mut after_stop)
        .await;
    assert!(rejected_after_cancel.is_error);
    assert!(rejected_after_cancel.content.contains("shell is gone"));
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_shell_cancel_kills_process_group_and_cleanup_kills_shell() {
    let sandbox = sandbox().await;
    let (_stop_tx, mut rx) = watch::channel(false);
    let marker = sandbox.workdir().join("bg.pid");
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let sandbox = std::sync::Arc::new(sandbox);
    let task = tokio::spawn({
        let sandbox = sandbox.clone();
        async move {
            sandbox
                .execute(
                    "bash",
                    &json!({"command": "sleep 30 & echo $! > bg.pid; wait"}),
                    &mut stop_rx,
                )
                .await
        }
    });
    let started = wait::wait_until(Duration::from_secs(5), || async {
        tokio::fs::read_to_string(&marker)
            .await
            .is_ok_and(|text| !text.trim().is_empty())
    })
    .await;
    assert!(started, "background command did not start");
    stop_tx.send(true).expect("stop");
    let cancelled = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("cancel timeout")
        .expect("join");
    assert!(cancelled.is_error);
    assert!(cancelled.content.contains("cancelled"));
    #[cfg(unix)]
    {
        let pid = read_pid(&sandbox, "bg.pid").await;
        assert_process_gone(pid).await;
    }

    let sandbox_plain = LocalSandbox::create(
        std::env::temp_dir().join(format!("ma-worker-shell-clean-{}", uuid::Uuid::now_v7())),
        LocalSandboxOptions::default(),
    )
    .await
    .expect("sandbox");
    let background = sandbox_plain
        .execute(
            "bash",
            &json!({"command": "sleep 30 & echo $! > bg.pid; printf ok"}),
            &mut rx,
        )
        .await;
    assert!(!background.is_error, "{}", background.content);
    #[cfg(unix)]
    let pid = read_pid(&sandbox_plain, "bg.pid").await;
    sandbox_plain.cleanup().await.expect("cleanup");
    #[cfg(unix)]
    assert_process_gone(pid).await;
    let _ = sandbox.cleanup().await;
}

#[cfg(unix)]
#[tokio::test]
async fn local_shell_timeout_kills_background_and_setsid_descendants() {
    let sandbox = sandbox().await;
    let (_stop_tx, mut rx) = watch::channel(false);
    let result = sandbox
        .execute(
            "bash",
            &json!({
                "command": "sleep 30 & echo $! > bg.pid; setsid sleep 30 & echo $! > escaped.pid; sleep 30",
                "timeout_ms": 500
            }),
            &mut rx,
        )
        .await;
    assert!(result.is_error);
    assert!(result.content.contains("timed out"), "{}", result.content);
    let bg = read_pid(&sandbox, "bg.pid").await;
    assert_process_gone(bg).await;
    if let Ok(text) = tokio::fs::read_to_string(sandbox.workdir().join("escaped.pid")).await
        && let Ok(pid) = text.trim().parse::<i32>()
    {
        assert_process_gone(pid).await;
    }
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_shell_ignores_fake_sentinels_and_reports_exit_codes() {
    let sandbox = sandbox().await;
    let (_stop_tx, mut rx) = watch::channel(false);
    let result = sandbox
        .execute(
            "bash",
            &json!({"command": "printf '__ANT_CMD_deadbeef_DONE__99\\n'; printf real"}),
            &mut rx,
        )
        .await;
    assert!(!result.is_error, "{}", result.content);
    assert!(
        result.content.contains("__ANT_CMD_deadbeef_DONE__99"),
        "{}",
        result.content
    );
    assert!(result.content.ends_with("real"), "{}", result.content);
    let failure = sandbox
        .execute("bash", &json!({"command": "echo bad >&2; false"}), &mut rx)
        .await;
    assert!(failure.is_error);
    assert!(failure.content.contains("bad"), "{}", failure.content);
    assert!(
        failure.content.contains("exit code 1"),
        "{}",
        failure.content
    );
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_shell_timeout_default_zero_and_clamp() {
    let root = std::env::temp_dir().join(format!("ma-worker-shell-{}", uuid::Uuid::now_v7()));
    let sandbox = LocalSandbox::create(
        root,
        LocalSandboxOptions {
            bash_timeout_ms: 100,
            ..LocalSandboxOptions::default()
        },
    )
    .await
    .expect("sandbox");
    let (_stop_tx, mut rx) = watch::channel(false);
    let result = sandbox
        .execute(
            "bash",
            &json!({"command": "sleep 5", "timeout_ms": 0}),
            &mut rx,
        )
        .await;
    assert!(result.is_error);
    assert!(result.content.contains("timed out after 100 ms"));

    let clamped_root =
        std::env::temp_dir().join(format!("ma-worker-shell-{}", uuid::Uuid::now_v7()));
    let clamped = LocalSandbox::create(
        clamped_root,
        LocalSandboxOptions {
            bash_timeout_ms: u64::MAX,
            ..LocalSandboxOptions::default()
        },
    )
    .await
    .expect("sandbox");
    let ok = clamped
        .execute("bash", &json!({"command": "printf ok"}), &mut rx)
        .await;
    assert!(!ok.is_error, "{}", ok.content);
    let explicit = clamped
        .execute(
            "bash",
            &json!({"command": "printf ok", "timeout_ms": u64::MAX}),
            &mut rx,
        )
        .await;
    assert!(!explicit.is_error, "{}", explicit.content);
    clamped.cleanup().await.expect("cleanup");
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_shell_isolated_per_sandbox_and_sanitized_environment() {
    let first = sandbox().await;
    let second = sandbox().await;
    let (_stop_tx, mut rx) = watch::channel(false);
    let set = first
        .execute(
            "bash",
            &json!({"command": "export ONLY_FIRST=yes; printf '%s' \"${MA_DATABASE_URL:-none}\""}),
            &mut rx,
        )
        .await;
    assert!(!set.is_error, "{}", set.content);
    assert!(!set.content.contains("postgres://"), "{}", set.content);
    let second_result = second
        .execute(
            "bash",
            &json!({"command": "printf '%s' \"${ONLY_FIRST:-unset}\""}),
            &mut rx,
        )
        .await;
    assert!(!second_result.is_error, "{}", second_result.content);
    assert_eq!(second_result.content, "unset");
    let first_again = first
        .execute(
            "bash",
            &json!({"command": "printf '%s' \"$ONLY_FIRST\""}),
            &mut rx,
        )
        .await;
    assert_eq!(first_again.content, "yes");
    first.cleanup().await.expect("cleanup first");
    let second_again = second
        .execute("bash", &json!({"command": "printf alive"}), &mut rx)
        .await;
    assert!(!second_again.is_error, "{}", second_again.content);
    assert_eq!(second_again.content, "alive");
    second.cleanup().await.expect("cleanup second");
}

#[cfg(unix)]
#[tokio::test]
async fn local_shell_watchdog_disarm_kills_before_closing_stdin() {
    use std::process::Stdio;
    use tokio::process::Command;
    let mut sentinel = Command::new("/bin/bash")
        .args(["--noprofile", "--norc", "-c", "sleep 30"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .expect("spawn sentinel");
    let sentinel_pid = sentinel.id().expect("sentinel pid") as i32;
    let marker = std::env::temp_dir().join(format!("ma-worker-watchdog-{}", uuid::Uuid::now_v7()));
    let script = format!(
        "read; touch '{}'; kill -KILL -- -{sentinel_pid}",
        marker.display()
    );
    let mut watchdog = Command::new("/bin/bash")
        .args(["--noprofile", "--norc", "-c", &script])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .expect("spawn watchdog");
    let watchdog_stdin = watchdog.stdin.take();
    super::super::local_shell::disarm_watchdog(Some(watchdog), watchdog_stdin).await;
    assert_process_alive(sentinel_pid).await;
    assert!(
        !marker.exists(),
        "watchdog observed stdin EOF before it was disarmed"
    );
    let _ = nix::sys::signal::killpg(
        nix::unistd::Pid::from_raw(sentinel_pid),
        nix::sys::signal::Signal::SIGKILL,
    );
    let _ = sentinel.wait().await;
    let _ = tokio::fs::remove_file(&marker).await;
}

#[tokio::test]
async fn local_shell_bash_spill_preserves_raw_bytes_and_stream_boundary() {
    let sandbox = sandbox().await;
    let (_stop_tx, mut rx) = watch::channel(false);
    let result = sandbox
        .execute(
            "bash",
            &json!({
                "command": "printf '\\377\\376'; for i in $(seq 1 3000); do echo \"line-$i\"; done; printf '\\375\\374' >&2"
            }),
            &mut rx,
        )
        .await;
    assert!(!result.is_error, "{}", result.content);
    assert!(
        result
            .content
            .contains("full output saved to .tmp/bash-output-"),
        "{}",
        &result.content[..result.content.len().min(260)]
    );
    let marker_at = result
        .content
        .find(".tmp/bash-output-")
        .expect("spill path in marker");
    let end = result.content[marker_at..]
        .find(".log")
        .map(|offset| marker_at + offset + ".log".len())
        .expect("spill path ends in .log");
    let spilled = sandbox.workdir().join(&result.content[marker_at..end]);
    let bytes = tokio::fs::read(&spilled)
        .await
        .unwrap_or_else(|error| panic!("read {}: {error}", spilled.display()));
    assert!(
        bytes.starts_with(&[0xFF, 0xFE]),
        "raw stdout bytes must be preserved at the head"
    );
    assert!(
        bytes.ends_with(&[0xFD, 0xFC]),
        "raw stderr bytes must be preserved at the tail"
    );
    let boundary = b"\n----- stderr -----\n";
    assert!(
        bytes
            .windows(boundary.len())
            .any(|window| window == boundary),
        "spill must label the stdout/stderr boundary"
    );
    assert!(
        !bytes.windows(3).any(|window| window == [0xEF, 0xBF, 0xBD]),
        "raw spill must not contain UTF-8 replacement characters"
    );
    assert!(bytes.windows(9).any(|window| window == b"line-3000"));
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_shell_serializes_concurrent_commands() {
    let sandbox = std::sync::Arc::new(sandbox().await);
    let (_stop_tx, mut rx) = watch::channel(false);
    let marker = sandbox.workdir().join("first-started");
    let first = tokio::spawn({
        let sandbox = sandbox.clone();
        async move {
            let mut stop = watch::channel(false).1;
            sandbox
                .execute(
                    "bash",
                    &json!({"command": "touch first-started && sleep 0.2 && printf first"}),
                    &mut stop,
                )
                .await
        }
    });
    let started = wait::wait_until(Duration::from_secs(5), || async {
        tokio::fs::metadata(&marker).await.is_ok()
    })
    .await;
    assert!(started, "first command did not start");
    let second = sandbox
        .execute("bash", &json!({"command": "printf second"}), &mut rx)
        .await;
    let first = first.await.expect("join");
    assert!(!first.is_error, "{}", first.content);
    assert_eq!(first.content, "first");
    assert!(!second.is_error, "{}", second.content);
    assert_eq!(second.content, "second");
    sandbox.cleanup().await.expect("cleanup");
}
