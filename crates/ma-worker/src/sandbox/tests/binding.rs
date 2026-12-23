// SPDX-License-Identifier: Apache-2.0

use super::*;

#[tokio::test]
async fn local_binding_identity_distinguishes_missing_replaced_and_incomplete() {
    let root = std::env::temp_dir().join(format!("ma-worker-binding-{}", uuid::Uuid::now_v7()));
    let sandbox = LocalSandbox::create(root.clone(), LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    let identity = sandbox.instance_identity().expect("identity");
    assert!(matches!(
        sandbox.verify_binding().await.expect("verify"),
        SandboxBindingState::Incomplete
    ));
    sandbox
        .write_file(HYDRATION_MARKER_PATH, b"ok")
        .await
        .expect("marker");
    assert!(matches!(
        sandbox.verify_binding().await.expect("verify"),
        SandboxBindingState::Ready { identity: actual } if actual == identity
    ));
    let _ = tokio::fs::remove_dir_all(&root).await;
    assert!(matches!(
        sandbox.verify_binding().await.expect("verify"),
        SandboxBindingState::Missing
    ));
    tokio::fs::create_dir_all(&root)
        .await
        .expect("replaced root");
    assert!(matches!(
        sandbox.verify_binding().await.expect("verify"),
        SandboxBindingState::Replaced { expected, .. } if expected == identity
    ));
    let _ = tokio::fs::remove_dir_all(&root).await;
}
