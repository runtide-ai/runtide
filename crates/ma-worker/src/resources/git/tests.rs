// SPDX-License-Identifier: Apache-2.0

use std::net::Ipv4Addr;
use std::path::Path;
use std::sync::{Arc, Mutex};

use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::sandbox::{LocalSandbox, LocalSandboxOptions, Sandbox};

use super::*;

fn run_git(dir: &Path, args: &[&str]) {
    let output = std::process::Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .expect("spawn git");
    assert!(
        output.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&output.stderr)
    );
}

async fn start_dumb_git_server(
    repo: std::path::PathBuf,
    expected_auth: String,
) -> (String, Arc<Mutex<Vec<String>>>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = seen.clone();
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let mut buffer = Vec::new();
            let mut header_end = None;
            let mut chunk = [0u8; 4096];
            while header_end.is_none() {
                let Ok(read) = stream.read(&mut chunk).await else {
                    break;
                };
                if read == 0 {
                    break;
                }
                buffer.extend_from_slice(&chunk[..read]);
                header_end = buffer.windows(4).position(|window| window == b"\r\n\r\n");
            }
            let Some(header_end) = header_end else {
                continue;
            };
            let head = String::from_utf8_lossy(&buffer[..header_end]).to_string();
            let mut lines = head.lines();
            let request_line = lines.next().unwrap_or_default();
            let path = request_line.split_whitespace().nth(1).unwrap_or("/");
            let auth = head.lines().find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("authorization")
                    .then(|| value.trim().to_owned())
            });
            if let Some(auth) = &auth {
                seen_clone.lock().expect("seen lock").push(auth.clone());
            }
            let (status, body) = if auth.as_deref() != Some(expected_auth.as_str()) {
                ("401 Unauthorized", Vec::new())
            } else {
                let path = path
                    .split('?')
                    .next()
                    .unwrap_or("/")
                    .trim_start_matches('/');
                let path = path.strip_prefix("repo.git/").unwrap_or(path);
                match tokio::fs::read(repo.join(path)).await {
                    Ok(bytes) => ("200 OK", bytes),
                    Err(_) => ("404 Not Found", Vec::new()),
                }
            };
            let response_head = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(response_head.as_bytes()).await;
            let _ = stream.write_all(&body).await;
            let _ = stream.shutdown().await;
        }
    });
    (format!("http://{addr}/repo.git"), seen, task)
}

#[tokio::test]
async fn clone_repository_uses_ephemeral_header_and_checks_out_branch() {
    let temp = std::env::temp_dir().join(format!(
        "ma-worker-repo-test-{}",
        uuid::Uuid::now_v7().simple()
    ));
    std::fs::create_dir_all(&temp).expect("temp");
    run_git(&temp, &["init", "--bare", "repo.git"]);
    run_git(&temp, &["init", "work"]);
    std::fs::write(temp.join("work/hello.txt"), "from fixture\n").expect("write");
    run_git(
        &temp.join("work"),
        &["config", "user.email", "agent@example.invalid"],
    );
    run_git(&temp.join("work"), &["config", "user.name", "Agent"]);
    run_git(&temp.join("work"), &["add", "hello.txt"]);
    run_git(&temp.join("work"), &["commit", "-m", "initial"]);
    run_git(&temp.join("work"), &["branch", "-M", "main"]);
    run_git(
        &temp.join("work"),
        &["push", &temp.join("repo.git").to_string_lossy(), "main"],
    );
    run_git(
        &temp,
        &[
            "--git-dir",
            &temp.join("repo.git").to_string_lossy(),
            "update-server-info",
        ],
    );
    let expected_auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("x-access-token:test-secret")
    );
    let (url, seen, server) =
        start_dumb_git_server(temp.join("repo.git"), expected_auth.clone()).await;
    let sandbox = LocalSandbox::create(temp.join("sandbox"), LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    let credential = GitCredential {
        username: "x-access-token".to_owned(),
        password: "test-secret".into(),
    };
    let (_stop_tx, mut stop_rx) = watch::channel(false);
    clone_repository(
        &sandbox,
        &url,
        "/workspace/repo",
        Some(&json!({"type": "branch", "name": "main"})),
        &credential,
        DeploymentProfile::Development,
        &mut stop_rx,
    )
    .await
    .expect("clone");
    let copied = tokio::fs::read_to_string(sandbox.workdir().join("workspace/repo/hello.txt"))
        .await
        .expect("read");
    assert_eq!(copied, "from fixture\n");
    let config = tokio::fs::read_to_string(sandbox.workdir().join("workspace/repo/.git/config"))
        .await
        .expect("config");
    assert!(!config.contains("test-secret"));
    assert_eq!(
        config
            .lines()
            .find(|line| line.trim_start().starts_with("url ="))
            .map(str::trim),
        Some(format!("url = {url}").as_str())
    );
    assert!(
        seen.lock()
            .expect("seen lock")
            .iter()
            .any(|auth| auth == &expected_auth)
    );
    let wrong = GitCredential {
        username: "x-access-token".to_owned(),
        password: "wrong-super-secret-token".into(),
    };
    let result = clone_repository(
        &sandbox,
        &url,
        "/workspace/wrong",
        None,
        &wrong,
        DeploymentProfile::Development,
        &mut stop_rx,
    )
    .await;
    let error = result.expect_err("wrong credential should fail");
    assert!(!error.to_string().contains("wrong-super-secret-token"));
    assert!(
        tokio::fs::metadata(sandbox.workdir().join("workspace/wrong"))
            .await
            .is_err()
    );
    let _ = sandbox.cleanup().await;
    server.abort();
    let _ = std::fs::remove_dir_all(&temp);
}

#[tokio::test]
async fn validate_git_url_enforces_scheme_and_global_addresses() {
    for blocked in [
        "https://10.0.0.1/repo.git",
        "https://169.254.169.254/latest",
        "https://[fc00::1]/repo.git",
        "http://93.184.216.34/repo.git",
        "ssh://git@github.com/example/repo.git",
        "git@github.com:example/repo.git",
        "https://user:pass@example.com/repo.git",
        "https://example.com/repo.git#main",
        "https:///example/repo.git",
    ] {
        assert!(
            validate_git_url(blocked, DeploymentProfile::Development)
                .await
                .is_err(),
            "{blocked} should be rejected in development"
        );
        assert!(
            validate_git_url(blocked, DeploymentProfile::Production)
                .await
                .is_err(),
            "{blocked} should be rejected in production"
        );
    }
    assert!(
        validate_git_url(
            "http://127.0.0.1:8080/repo.git",
            DeploymentProfile::Development
        )
        .await
        .is_ok()
    );
    assert!(
        validate_git_url("https://127.0.0.1/repo.git", DeploymentProfile::Development)
            .await
            .is_err()
    );
    assert!(
        validate_git_url(
            "https://93.184.216.34/repo.git",
            DeploymentProfile::Production
        )
        .await
        .is_ok()
    );
    assert!(
        validate_git_url("http://localhost/repo.git", DeploymentProfile::Development)
            .await
            .is_ok()
    );
    assert!(
        validate_git_url("https://localhost/repo.git", DeploymentProfile::Production)
            .await
            .is_err()
    );
    assert!(
        validate_git_url(
            "http://127.0.0.1:8080/repo.git",
            DeploymentProfile::Production
        )
        .await
        .is_err()
    );
    assert!(
        validate_git_url("https://127.0.0.1/repo.git", DeploymentProfile::Production)
            .await
            .is_err()
    );
    assert!(
        validate_git_url("https://[::1]/repo.git", DeploymentProfile::Production)
            .await
            .is_err()
    );
}

#[test]
fn curlopt_resolve_formats_ipv4_and_ipv6_addresses() {
    assert_eq!(
        git_curlopt_resolve(
            "Example.COM",
            443,
            &[
                IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34)),
                IpAddr::V6("2001:db8::1".parse().expect("ipv6")),
            ]
        ),
        "+example.com:443:93.184.216.34,[2001:db8::1]"
    );
}

#[test]
fn parse_checkout_requires_lowercase_commit_hex() {
    assert!(parse_checkout(Some(&json!({"type": "commit", "sha": "abcdef1"}))).is_ok());
    assert!(parse_checkout(Some(&json!({"type": "commit", "sha": "ABCDEF1"}))).is_err());
    assert!(parse_checkout(Some(&json!({"type": "commit", "sha": "xyz"}))).is_err());
}

#[test]
fn git_config_verification_rejects_tokens_headers_and_helpers() {
    let credential = GitCredential {
        username: "x-access-token".to_owned(),
        password: "super-secret-token".into(),
    };
    let good = "[remote \"origin\"]\n\turl = https://github.com/example/repo.git\n";
    assert!(
        verify_git_config_text(
            good,
            &credential,
            Some("https://github.com/example/repo.git")
        )
        .is_ok()
    );
    for bad in [
        "[http \"https://github.com\"]\n\textraheader = Authorization: Basic abc\n",
        "[credential]\n\thelper = store\n",
        "[credential \"https://github.com\"]\n\thelper = cache\n",
        "[remote \"origin\"]\n\turl = https://github.com/other/repo.git\n",
        "[user]\n\tname = super-secret-token\n",
    ] {
        assert!(
            verify_git_config_text(
                bad,
                &credential,
                Some("https://github.com/example/repo.git")
            )
            .is_err(),
            "config should be rejected: {bad}"
        );
    }
    let basic =
        base64::engine::general_purpose::STANDARD.encode("x-access-token:super-secret-token");
    let bad = format!("[some]\n\tvalue = Basic {basic}\n");
    assert!(
        verify_git_config_text(
            &bad,
            &credential,
            Some("https://github.com/example/repo.git")
        )
        .is_err()
    );
}

#[tokio::test]
async fn finish_checkout_rejects_tag_masquerade_and_commit_mismatch() {
    let root = std::env::temp_dir().join(format!(
        "ma-worker-checkout-test-{}",
        uuid::Uuid::now_v7().simple()
    ));
    let sandbox = LocalSandbox::create(root, LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    let target = sandbox.workdir().join("workspace/repo");
    std::fs::create_dir_all(&target).expect("repo dir");
    run_git(&target, &["init", "--quiet"]);
    run_git(&target, &["config", "user.email", "agent@example.invalid"]);
    run_git(&target, &["config", "user.name", "Agent"]);
    std::fs::write(target.join("file.txt"), "hello\n").expect("write");
    run_git(&target, &["add", "file.txt"]);
    run_git(&target, &["commit", "--quiet", "-m", "initial"]);
    run_git(&target, &["branch", "-M", "main"]);
    let head = std::process::Command::new("git")
        .args(["rev-parse", "HEAD"])
        .current_dir(&target)
        .output()
        .expect("rev-parse");
    let head = String::from_utf8_lossy(&head.stdout).trim().to_owned();
    let origin = "https://github.com/example/repo.git";
    run_git(&target, &["remote", "add", "origin", origin]);
    run_git(&target, &["update-ref", "refs/remotes/origin/main", &head]);
    run_git(&target, &["tag", "tagonly", &head]);
    run_git(&target, &["tag", "deadbeef", &head]);
    let credential = GitCredential {
        username: "x-access-token".to_owned(),
        password: "test-secret".into(),
    };
    let (_stop_tx, mut stop_rx) = watch::channel(false);
    let relative = "workspace/repo";
    let branch_ok = finish_checkout(
        &sandbox,
        relative,
        &target,
        origin,
        Some(&Checkout::Branch("main".to_owned())),
        &credential,
        &mut stop_rx,
    )
    .await;
    assert!(branch_ok.is_ok(), "{branch_ok:?}");
    let tag_mismatch = finish_checkout(
        &sandbox,
        relative,
        &target,
        origin,
        Some(&Checkout::Branch("tagonly".to_owned())),
        &credential,
        &mut stop_rx,
    )
    .await;
    assert!(tag_mismatch.is_err());
    let commit_mismatch = finish_checkout(
        &sandbox,
        relative,
        &target,
        origin,
        Some(&Checkout::Commit("deadbeef".to_owned())),
        &credential,
        &mut stop_rx,
    )
    .await;
    assert!(commit_mismatch.is_err());
    let commit_ok = finish_checkout(
        &sandbox,
        relative,
        &target,
        origin,
        Some(&Checkout::Commit(head[..10].to_owned())),
        &credential,
        &mut stop_rx,
    )
    .await;
    assert!(commit_ok.is_ok(), "{commit_ok:?}");
    let _ = sandbox.cleanup().await;
}

#[tokio::test]
async fn clone_repository_stop_cancels_and_cleans_up_target() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let accepted = Arc::new(tokio::sync::Notify::new());
    let accepted_clone = accepted.clone();
    let server = tokio::spawn(async move {
        if let Ok((_stream, _)) = listener.accept().await {
            accepted_clone.notify_one();
        }
        std::future::pending::<()>().await;
    });
    let url = format!("http://{addr}/repo.git");
    let root = std::env::temp_dir().join(format!(
        "ma-worker-clone-cancel-{}",
        uuid::Uuid::now_v7().simple()
    ));
    let sandbox: Arc<dyn Sandbox> = Arc::new(
        LocalSandbox::create(root, LocalSandboxOptions::default())
            .await
            .expect("sandbox"),
    );
    let credential = GitCredential {
        username: "x-access-token".to_owned(),
        password: "test-secret".into(),
    };
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let task = tokio::spawn({
        let sandbox = sandbox.clone();
        async move {
            clone_repository(
                sandbox.as_ref(),
                &url,
                "/workspace/cancelled",
                None,
                &credential,
                DeploymentProfile::Development,
                &mut stop_rx,
            )
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), accepted.notified())
        .await
        .expect("git did not connect");
    stop_tx.send(true).expect("stop");
    let result = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("cancel timeout")
        .expect("join");
    let error = result.expect_err("clone should be cancelled");
    assert!(error.to_string().contains("cancelled"), "{error}");
    assert!(
        tokio::fs::metadata(sandbox.workdir().join("workspace/cancelled"))
            .await
            .is_err()
    );
    server.abort();
    let _ = sandbox.cleanup().await;
}

#[tokio::test]
async fn validate_git_url_rejects_ipv6_transition_prefixes() {
    for blocked in [
        "https://[64:ff9b::7f00:1]/repo.git",
        "https://[64:ff9b::a9fe:a9fe]/repo.git",
        "https://[64:ff9b:1::1]/repo.git",
        "https://[2002:7f00:1::1]/repo.git",
        "https://[2001:0000:4136:e378:8000:63bf:3fff:fdd2]/repo.git",
        "https://[2001::1]/repo.git",
        "https://[2001:2::1]/repo.git",
        "https://[2001:10::1]/repo.git",
        "https://[2001:1f:ffff::1]/repo.git",
        "https://[2001:20::1]/repo.git",
        "https://[2001:2f:ffff::1]/repo.git",
        "https://[2001:db8::1]/repo.git",
        "https://[fc00::1]/repo.git",
        "https://[fe80::1]/repo.git",
        "https://[fec0::1]/repo.git",
        "https://[ff02::1]/repo.git",
    ] {
        assert!(
            validate_git_url(blocked, DeploymentProfile::Production)
                .await
                .is_err(),
            "{blocked} should be rejected"
        );
        assert!(
            validate_git_url(blocked, DeploymentProfile::Development)
                .await
                .is_err(),
            "{blocked} should be rejected in development"
        );
    }
    assert!(
        validate_git_url(
            "https://[2606:4700:4700::1111]/repo.git",
            DeploymentProfile::Production
        )
        .await
        .is_ok()
    );
    for blocked in [
        "64:ff9b::192.0.2.1",
        "64:ff9b:1::1",
        "2002:c000:204::1",
        "2001:0:cb00:2048::1",
        "2001:2::1",
        "2001:10::1",
        "2001:20::1",
        "2001:db8::1",
    ] {
        let ip: IpAddr = blocked.parse().expect("ipv6");
        assert!(!ip_is_global(ip), "{blocked} should be non-global");
    }
}

#[test]
fn git_curlopt_resolve_requires_supported_git_version() {
    assert!(git_version_supports_curlopt_resolve("git version 2.37.0\n"));
    assert!(git_version_supports_curlopt_resolve(
        "git version 2.54.0 (Apple Git-157)"
    ));
    assert!(git_version_supports_curlopt_resolve("git version 3.0.0"));
    assert!(!git_version_supports_curlopt_resolve("git version 2.36.9"));
    assert!(!git_version_supports_curlopt_resolve(
        "git version 2.36.1.windows.1"
    ));
    assert!(!git_version_supports_curlopt_resolve("unexpected output"));
    assert!(!git_version_supports_curlopt_resolve("git version unknown"));
}

#[cfg(unix)]
#[tokio::test]
async fn git_process_group_guard_kills_child_group_on_drop() {
    use std::process::Stdio;

    let mut command = Command::new("/bin/sh");
    command
        .args(["-c", "sleep 30"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .process_group(0);
    let mut child = command.spawn().expect("spawn child");
    let pid = child.id().map(|id| id as i32);
    let guard = GitProcessGroupGuard(pid);
    drop(guard);
    let status = tokio::time::timeout(Duration::from_secs(2), child.wait())
        .await
        .expect("guard should kill child group")
        .expect("wait");
    assert!(!status.success());
}

#[test]
fn parse_checkout_validates_branches_commits_and_unknown_types() {
    assert!(parse_checkout(None).expect("none").is_none());
    assert!(parse_checkout(Some(&json!(null))).expect("null").is_none());
    assert!(matches!(
        parse_checkout(Some(&json!({"type": "branch", "name": "feature/one"})))
            .expect("branch"),
        Some(Checkout::Branch(name)) if name == "feature/one"
    ));
    for bad in [
        json!({}),
        json!({"type": "branch"}),
        json!({"type": "branch", "name": ""}),
        json!({"type": "branch", "name": "-leading"}),
        json!({"type": "branch", "name": "trailing/"}),
        json!({"type": "branch", "name": "trailing."}),
        json!({"type": "branch", "name": "has space"}),
        json!({"type": "branch", "name": "a..b"}),
        json!({"type": "branch", "name": "x".repeat(256)}),
        json!({"type": "commit"}),
        json!({"type": "commit", "sha": "abc"}),
        json!({"type": "commit", "sha": "abcDEF1"}),
        json!({"type": "commit", "sha": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0"}),
        json!({"type": "tag", "name": "v1"}),
    ] {
        assert!(parse_checkout(Some(&bad)).is_err(), "{bad}");
    }
}

#[test]
fn ip_global_validation_rejects_special_ranges_and_accepts_public() {
    let public_v4 = "93.184.216.34".parse::<IpAddr>().expect("ip");
    let public_v6 = "2606:4700:4700::1111".parse::<IpAddr>().expect("ip");
    assert!(ip_is_global(public_v4));
    assert!(ip_is_global(public_v6));
    for blocked in [
        "0.1.2.3",
        "10.0.0.1",
        "127.0.0.1",
        "169.254.169.254",
        "224.0.0.1",
        "255.255.255.255",
        "192.0.2.10",
        "240.0.0.1",
        "100.64.0.1",
        "100.127.255.254",
        "192.0.0.1",
        "192.0.2.1",
        "198.18.0.1",
        "198.19.255.1",
        "198.51.100.1",
        "203.0.113.1",
        "::",
        "::1",
        "ff02::1",
        "::ffff:127.0.0.1",
        "::2",
        "64:ff9b::7f00:1",
        "2002:7f00:1::",
        "2001::1",
        "fe80::1",
        "fec0::1",
        "fc00::1",
        "2001:db8::1",
        "2001:2::1",
        "100::1",
    ] {
        let ip = blocked.parse::<IpAddr>().expect("ip");
        assert!(!ip_is_global(ip), "{blocked} should be non-global");
    }
    assert!(ip_is_global(
        "::ffff:93.184.216.34".parse::<IpAddr>().expect("ip")
    ));
}
