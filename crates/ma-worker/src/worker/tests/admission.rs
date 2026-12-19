// SPDX-License-Identifier: Apache-2.0

//! Sandbox admission: injected factories are admitted per declared capability, and the
//! production profile refuses providers that are not production-ready.

use std::path::PathBuf;

use crate::config::{DeploymentProfile, WorkerConfig};
use crate::sandbox::SandboxCapabilities;

use super::super::Worker;
use super::fakes::{fake_factory, production_capabilities};

#[tokio::test]
async fn worker_uses_injected_sandbox_factory_in_development() {
    let (factory, created, cleaned) = fake_factory(SandboxCapabilities::local());
    let last_root = factory.last_root.clone();
    let mut config = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    config.deployment_profile = DeploymentProfile::Development;
    let worker = Worker::with_sandbox_factory(config, factory).expect("worker");
    let root = PathBuf::from("/tmp/injected-sandbox-root");
    let sandbox = worker
        .create_sandbox(root.clone())
        .await
        .expect("admitted in development");
    assert_eq!(
        created.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "injected factory must create the sandbox"
    );
    assert_eq!(*last_root.lock().expect("last root"), Some(root.clone()));
    assert_eq!(sandbox.workdir(), root.as_path());
    assert!(!cleaned.load(std::sync::atomic::Ordering::SeqCst));
}

#[tokio::test]
async fn production_rejects_non_production_ready_injected_sandbox_and_cleans_up() {
    let (factory, created, cleaned) = fake_factory(SandboxCapabilities::local());
    let mut config = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
    config.deployment_profile = DeploymentProfile::Production;
    assert!(
        config.validate().is_err(),
        "config still rejects the named local provider in production"
    );
    let worker = Worker::with_sandbox_factory(config, factory).expect("worker");
    let error = worker
        .create_sandbox(PathBuf::from("/tmp/rejected-sandbox-root"))
        .await
        .err()
        .expect("production must reject local capabilities");
    assert!(error.to_string().contains("production-ready"), "{error}");
    assert_eq!(created.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(
        cleaned.load(std::sync::atomic::Ordering::SeqCst),
        "rejected sandbox must be cleaned up"
    );
}

#[tokio::test]
async fn production_admits_production_ready_injected_sandbox() {
    let (factory, created, cleaned) = fake_factory(production_capabilities());
    let mut config = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
    config.deployment_profile = DeploymentProfile::Production;
    let worker = Worker::with_sandbox_factory(config, factory).expect("worker");
    let root = PathBuf::from("/tmp/production-sandbox-root");
    let sandbox = worker
        .create_sandbox(root.clone())
        .await
        .expect("production-ready provider admitted");
    assert_eq!(created.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(sandbox.workdir(), root.as_path());
    assert!(!cleaned.load(std::sync::atomic::Ordering::SeqCst));
}
