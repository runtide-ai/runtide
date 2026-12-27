// SPDX-License-Identifier: Apache-2.0

//! Shared runtime shell tests: container and Pod exec specs must build identical argv.

use super::*;
use crate::sandbox::kubernetes::runtime::PodExecSpec;
use crate::sandbox::runtime_shell::{KILL_TREE_SCRIPT, SHELL_LAUNCHER, kill_argv, shell_argv};

#[test]
fn container_and_pod_shell_argv_match_shared_command() {
    let pid_file = "/tmp/.runtide-shell-test.pid";
    let container = ExecSpec::shell(
        "ma-worker-shell",
        "1000:1000",
        "/workspace",
        vec!["PS1=".to_owned()],
        pid_file,
    );
    let pod = PodExecSpec::shell(
        "ma-worker-pod",
        "/workspace",
        vec!["PS1=".to_owned()],
        pid_file,
    );
    let expected = vec![
        "/bin/bash".to_owned(),
        "-c".to_owned(),
        SHELL_LAUNCHER.to_owned(),
        "runtide-shell".to_owned(),
        pid_file.to_owned(),
    ];
    assert_eq!(container.command, expected);
    assert_eq!(pod.command, expected);
    assert_eq!(container.command, shell_argv(pid_file));
    assert_eq!(pod.command, shell_argv(pid_file));
    assert_eq!(container.user.as_deref(), Some("1000:1000"));
    assert_eq!(container.working_dir.as_deref(), Some("/workspace"));
    assert_eq!(pod.working_dir.as_deref(), Some("/workspace"));
    assert_eq!(container.env, Some(vec!["PS1=".to_owned()]));
    assert_eq!(pod.env, container.env);
    assert!(container.attach_stdin);
    assert!(pod.stdin);
    assert_eq!(pod.pid_file, pid_file);
}

#[test]
fn container_and_pod_kill_argv_match_shared_script() {
    let pid_file = "/tmp/.runtide-exec-test.pid";
    let container = ExecSpec::kill("ma-worker-kill", pid_file);
    let pod = PodExecSpec::kill("ma-worker-pod", pid_file);
    let expected = vec![
        "/bin/bash".to_owned(),
        "-lc".to_owned(),
        KILL_TREE_SCRIPT.to_owned(),
        "runtide-kill".to_owned(),
        pid_file.to_owned(),
    ];
    assert_eq!(container.command, expected);
    assert_eq!(pod.command, expected);
    assert_eq!(container.command, kill_argv(pid_file));
    assert_eq!(pod.command, kill_argv(pid_file));
    assert!(container.user.is_none());
    assert!(container.working_dir.is_none());
    assert!(container.env.is_none());
    assert!(!container.attach_stdin);
    assert!(pod.working_dir.is_none());
    assert!(pod.env.is_none());
    assert_eq!(pod.pid_file, pid_file);
    assert!(!pod.stdin);
}

#[test]
fn kill_tree_script_parses_tab_delimited_linux_proc_status() {
    let base = fresh_root("proc-tab-kill");
    let fake_proc = base.join("proc");
    for (pid, ppid) in [(60, 1), (64, 60), (65, 64), (99, 1)] {
        let dir = fake_proc.join(pid.to_string());
        std::fs::create_dir_all(&dir).expect("proc dir");
        std::fs::write(
            dir.join("status"),
            format!("Name:\tsleep\nState:\tS (sleeping)\nPid:\t{pid}\nPPid:\t{ppid}\n"),
        )
        .expect("status");
    }
    let pidfile = base.join("exec.pid");
    std::fs::write(&pidfile, "60\n").expect("pidfile");
    let log = base.join("killed.log");

    let script = format!(
        "kill() {{ printf '%s %s\\n' \"$1\" \"$2\" >> \"{}\"; }}\n{}",
        log.display(),
        KILL_TREE_SCRIPT.replace("/proc", &fake_proc.display().to_string())
    );
    let output = std::process::Command::new("/bin/bash")
        .arg("-c")
        .arg(script)
        .arg("runtide-kill")
        .arg(&pidfile)
        .output()
        .expect("run kill script");
    assert!(
        output.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let recorded = std::fs::read_to_string(&log).expect("killed log");
    assert_eq!(
        recorded,
        "-TERM 65\n-TERM 64\n-TERM 60\n-KILL 65\n-KILL 64\n-KILL 60\n"
    );
    assert!(!pidfile.exists(), "pidfile must be removed");
    let _ = std::fs::remove_dir_all(&base);
}
