// SPDX-License-Identifier: Apache-2.0

//! Live target-cluster acceptance gate for the Kubernetes Pod sandbox provider.
//!
//! Ignored by default. Run it from a workload that has the sandbox ServiceAccount token, CA
//! bundle, and shared work-volume mount, with a namespace and sandbox image configured:
//!
//! `MA_SANDBOX_KUBERNETES_E2E=1 MA_SANDBOX_KUBERNETES_E2E_IMAGE=<image> \
//!  MA_SANDBOX_KUBERNETES_E2E_NAMESPACE=<namespace> \
//!  MA_SANDBOX_KUBERNETES_E2E_WORK_ROOT=<mounted work root> \
//!  MA_SANDBOX_KUBERNETES_E2E_WORK_VOLUME=<pvc:claim or hostPath:/path> \
//!  cargo test -p ma-worker --test sandbox_conformance kubernetes_pod_sandbox_manual_target_runtime_gate -- --ignored --nocapture`
//!
//! The gate exercises real Pod creation, persistent `pods/exec`, hardened environment checks,
//! and cleanup. It does not by itself prove CNI NetworkPolicy denial or PID/disk quota
//! enforcement for the cluster; those remain separate target-topology checks documented in
//! `docs/production-sandbox-validation.md`.

use std::path::PathBuf;

use ma_worker::LocalSandboxOptions;
use ma_worker::sandbox::{
    KubernetesPodSandboxFactory, KubernetesPodSandboxOptions, KubernetesWorkVolume, SandboxFactory,
};
use serde_json::json;
use tokio::sync::watch;

fn required_env(name: &str) -> String {
    let value = std::env::var(name).unwrap_or_else(|_| panic!("{name} is required for the gate"));
    if value.trim().is_empty() {
        panic!("{name} must not be empty");
    }
    value
}

#[tokio::test]
#[ignore = "requires a Kubernetes cluster, namespace, RBAC, image, and shared work volume; manual acceptance gate"]
async fn kubernetes_pod_sandbox_manual_target_runtime_gate() {
    assert_eq!(
        std::env::var("MA_SANDBOX_KUBERNETES_E2E").as_deref(),
        Ok("1"),
        "set MA_SANDBOX_KUBERNETES_E2E=1 to run the live Kubernetes sandbox gate"
    );
    let image = required_env("MA_SANDBOX_KUBERNETES_E2E_IMAGE");
    let namespace = required_env("MA_SANDBOX_KUBERNETES_E2E_NAMESPACE");
    let work_root = PathBuf::from(required_env("MA_SANDBOX_KUBERNETES_E2E_WORK_ROOT"));
    let work_volume =
        KubernetesWorkVolume::parse(&required_env("MA_SANDBOX_KUBERNETES_E2E_WORK_VOLUME"))
            .expect("work volume parses");
    let api_url = std::env::var("MA_SANDBOX_KUBERNETES_API_URL")
        .unwrap_or_else(|_| "https://kubernetes.default.svc".to_owned());
    let token_file = PathBuf::from(
        std::env::var("MA_SANDBOX_KUBERNETES_TOKEN_FILE")
            .unwrap_or_else(|_| "/var/run/secrets/kubernetes.io/serviceaccount/token".to_owned()),
    );
    let ca_cert_file = std::env::var("MA_SANDBOX_KUBERNETES_CA_CERT_FILE")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .map(PathBuf::from);
    let node_name = std::env::var("MA_SANDBOX_KUBERNETES_NODE_NAME")
        .ok()
        .filter(|value| !value.trim().is_empty());

    let mut options =
        KubernetesPodSandboxOptions::new(image, work_root.clone(), LocalSandboxOptions::default());
    options.namespace = namespace;
    options.api_url = api_url;
    options.service_account_token_file = token_file;
    options.ca_cert_file = ca_cert_file;
    options.work_volume = work_volume;
    options.node_name = node_name;
    options.quota_enforcement_acknowledged = true;
    let factory =
        KubernetesPodSandboxFactory::new(options).expect("valid kubernetes sandbox options");
    let root = work_root.join(format!("e2e-{}", uuid::Uuid::now_v7().simple()));
    let sandbox = factory
        .create(root.clone())
        .await
        .expect("create kubernetes sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let first = sandbox
        .execute(
            "bash",
            &json!({"command": "printf e2e-ready && touch e2e-marker"}),
            &mut stop,
        )
        .await;
    assert!(!first.is_error, "{}", first.content);
    assert!(first.content.contains("e2e-ready"), "{}", first.content);
    let second = sandbox
        .execute(
            "bash",
            &json!({"command": "test -f e2e-marker && printf persistent"}),
            &mut stop,
        )
        .await;
    assert!(!second.is_error, "{}", second.content);
    assert_eq!(second.content, "persistent");
    let hardened = sandbox
        .execute(
            "bash",
            &json!({
                "command": "test -z \"$KUBERNETES_SERVICE_HOST\" && test ! -e /var/run/secrets/kubernetes.io/serviceaccount/token && printf clean"
            }),
            &mut stop,
        )
        .await;
    assert!(!hardened.is_error, "{}", hardened.content);
    assert_eq!(hardened.content, "clean");
    sandbox.cleanup().await.expect("cleanup sandbox");
    assert!(!root.exists(), "sandbox cleanup removes the workdir");
    factory.shutdown().await.expect("shutdown factory");
}
