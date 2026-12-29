// SPDX-License-Identifier: Apache-2.0

//! Host-side orphan workdir sweep tests: age bounds, live-prefix protection, and symlink safety.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use tokio::sync::watch;

use crate::config::{DeploymentProfile, WorkerConfig};

use super::super::work_sweep::{self, SweepPolicy};
use super::Worker;
use super::fakes::{fake_factory, production_capabilities};
use super::harness::{
    ENVIRONMENT_KEY, MockServer, Reply, WAIT_TIMEOUT, dev_worker_at, route, temp_work_root,
};

fn config_with_root(root: &Path) -> WorkerConfig {
    let mut config = WorkerConfig::new("http://127.0.0.1:1", "env_1", ENVIRONMENT_KEY);
    config.deployment_profile = DeploymentProfile::Development;
    config.work_root = root.to_path_buf();
    config.heartbeat_ttl_seconds = 30;
    config.keep_workdirs = false;
    config
}

fn set_mtime(path: &Path, timestamp: SystemTime) {
    let file = std::fs::File::open(path).expect("open path for mtime");
    file.set_modified(timestamp).expect("set mtime");
}

fn make_dir(path: &Path) {
    std::fs::create_dir_all(path).expect("create directory");
    std::fs::write(path.join("nested.txt"), b"data").expect("write nested file");
}

#[tokio::test]
async fn startup_sweep_removes_old_work_and_mirror_dirs_only() {
    let root = temp_work_root("sweep-startup");
    make_dir(&root);
    let old_work = root.join("work-0123-dead");
    let old_mirror = root.join(".ma-worker-ro-dead");
    let old_ca = root.join(".runtide-egress-ca-dead");
    let fresh_work = root.join("work-0123-fresh");
    let fresh_mirror = root.join(".ma-worker-ro-fresh");
    let fresh_ca = root.join(".runtide-egress-ca-fresh");
    let unrelated = root.join("notes");
    let plain_file = root.join("work-file");
    for dir in [
        &old_work,
        &old_mirror,
        &old_ca,
        &fresh_work,
        &fresh_mirror,
        &fresh_ca,
        &unrelated,
    ] {
        make_dir(dir);
    }
    std::fs::write(&plain_file, b"keep").expect("write plain file");

    let now = SystemTime::now();
    let old = now - Duration::from_secs(2 * 60 * 60);
    let process_start = now - Duration::from_secs(10 * 60);
    for path in [&old_work, &old_mirror, &old_ca, &unrelated, &plain_file] {
        set_mtime(path, old);
    }
    set_mtime(&fresh_work, now);
    set_mtime(&fresh_mirror, now);
    set_mtime(&fresh_ca, now - Duration::from_secs(5 * 60));

    let config = config_with_root(&root);
    let removed = work_sweep::sweep_orphaned_workdirs(&config, process_start, &[], true)
        .await
        .expect("startup sweep");
    assert_eq!(removed, 3);
    assert!(!old_work.exists());
    assert!(!old_mirror.exists());
    assert!(!old_ca.exists());
    assert!(fresh_work.join("nested.txt").exists());
    assert!(fresh_mirror.join("nested.txt").exists());
    assert!(
        fresh_ca.join("nested.txt").exists(),
        "CA directory created after process start must survive"
    );
    assert!(unrelated.join("nested.txt").exists());
    assert!(plain_file.exists());
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn periodic_sweep_protects_live_work_prefixes_and_keep_workdirs() {
    let root = temp_work_root("sweep-live");
    make_dir(&root);
    let old = SystemTime::now() - Duration::from_secs(2 * 60 * 60);
    let live_prefix = work_sweep::work_dir_prefix("work_live");
    let live = root.join(format!("{live_prefix}claim"));
    let orphan = root.join("work-dead-claim");
    make_dir(&live);
    make_dir(&orphan);
    set_mtime(&live, old);
    set_mtime(&orphan, old);

    let config = config_with_root(&root);
    let process_start = SystemTime::now();
    let removed =
        work_sweep::sweep_orphaned_workdirs(&config, process_start, &[live_prefix], false)
            .await
            .expect("periodic sweep");
    assert_eq!(removed, 1);
    assert!(live.join("nested.txt").exists());
    assert!(!orphan.exists());

    let kept = root.join("work-kept-claim");
    make_dir(&kept);
    set_mtime(&kept, old);
    let mut keep_config = config_with_root(&root);
    keep_config.keep_workdirs = true;
    let removed = work_sweep::sweep_orphaned_workdirs(&keep_config, process_start, &[], true)
        .await
        .expect("keep workdirs sweep");
    assert_eq!(removed, 0);
    assert!(kept.exists());

    let missing_root = config_with_root(&temp_work_root("sweep-missing"));
    let removed = work_sweep::sweep_orphaned_workdirs(&missing_root, process_start, &[], true)
        .await
        .expect("missing work root");
    assert_eq!(removed, 0);
    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[tokio::test]
async fn sweep_never_follows_or_removes_symlinks() {
    let root = temp_work_root("sweep-symlink");
    let victim = temp_work_root("sweep-victim");
    make_dir(&root);
    make_dir(&victim);
    let old = SystemTime::now() - Duration::from_secs(2 * 60 * 60);
    set_mtime(&victim, old);
    std::os::unix::fs::symlink(&victim, root.join("work-link")).expect("work symlink");
    std::os::unix::fs::symlink(&victim, root.join(".ma-worker-ro-link")).expect("mirror symlink");

    let policy = SweepPolicy {
        min_age: Duration::ZERO,
        process_start: SystemTime::now() + Duration::from_secs(3600),
        startup: false,
        live_work_prefixes: Vec::new(),
    };
    let removed = work_sweep::sweep_work_root(&root, SystemTime::now(), &policy)
        .await
        .expect("symlink sweep");
    assert_eq!(removed, 0);
    assert!(victim.join("nested.txt").exists());
    assert!(
        std::fs::symlink_metadata(root.join("work-link"))
            .expect("work symlink metadata")
            .file_type()
            .is_symlink()
    );
    assert!(
        std::fs::symlink_metadata(root.join(".ma-worker-ro-link"))
            .expect("mirror symlink metadata")
            .file_type()
            .is_symlink()
    );
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&victim);
}

#[tokio::test]
async fn worker_startup_sweeps_old_orphans_before_polling() {
    let root = temp_work_root("sweep-worker");
    make_dir(&root);
    let old_work = root.join("work-crashed-claim");
    let old_mirror = root.join(".ma-worker-ro-crashed");
    let fresh_work = root.join("work-fresh-claim");
    for dir in [&old_work, &old_mirror, &fresh_work] {
        make_dir(dir);
    }
    let old = SystemTime::now() - Duration::from_secs(2 * 60 * 60);
    set_mtime(&old_work, old);
    set_mtime(&old_mirror, old);

    let server = MockServer::start(vec![route(
        "GET",
        "/v1/environments/env_1/work/poll",
        vec![Reply::Hang],
    )])
    .await;
    let worker = dev_worker_at(&server.base_url, |config| {
        config.work_root = root.clone();
        config.poll_block_ms = 0;
    });
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(async move { worker.run(shutdown_rx).await });
    server
        .await_request_count("GET", "/v1/environments/env_1/work/poll", 1)
        .await;
    assert!(!old_work.exists());
    assert!(!old_mirror.exists());
    assert!(fresh_work.join("nested.txt").exists());
    shutdown_tx.send(true).expect("shutdown");
    let result = tokio::time::timeout(WAIT_TIMEOUT, task)
        .await
        .expect("worker stop")
        .expect("join");
    assert!(result.is_ok(), "{result:?}");
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn idle_reaper_tick_reclaims_runtime_orphan_workdir() {
    let root = temp_work_root("sweep-tick");
    make_dir(&root);
    let server = MockServer::start(vec![route(
        "GET",
        "/v1/environments/env_1/work/poll",
        vec![Reply::Hang],
    )])
    .await;
    let mut config = config_with_root(&root);
    config.base_url = server.base_url.clone();
    config.poll_block_ms = 0;
    let (base_factory, _created, _cleaned) = fake_factory(production_capabilities());
    let mut cloned = (*base_factory).clone();
    cloned.idle_interval = Some(Duration::from_millis(10));
    let factory = Arc::new(cloned);
    let worker = Worker::with_sandbox_factory(config, factory).expect("worker");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(async move { worker.run(shutdown_rx).await });
    server
        .await_request_count("GET", "/v1/environments/env_1/work/poll", 1)
        .await;

    let orphan = root.join("work-runtime-orphan");
    make_dir(&orphan);
    set_mtime(
        &orphan,
        SystemTime::now() - Duration::from_secs(2 * 60 * 60),
    );
    super::runtime::wait_until(|| !orphan.exists()).await;
    assert!(
        !orphan.exists(),
        "periodic sweep did not reclaim runtime orphan"
    );
    shutdown_tx.send(true).expect("shutdown");
    let result = tokio::time::timeout(WAIT_TIMEOUT, task)
        .await
        .expect("worker stop")
        .expect("join");
    assert!(result.is_ok(), "{result:?}");
    let _ = std::fs::remove_dir_all(&root);
}
