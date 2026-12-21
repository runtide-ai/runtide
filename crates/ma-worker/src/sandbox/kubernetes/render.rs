// SPDX-License-Identifier: Apache-2.0

//! Kubernetes Pod and NetworkPolicy manifest rendering for the Pod sandbox provider.

use std::collections::BTreeMap;

use serde_json::{Value, json};

use super::options::{KubernetesWorkVolume, validate_namespace, validate_node_name};
use super::runtime::PodSpec;

const CONTAINER_NAME: &str = "sandbox";
const CONTAINER_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";
const ENTRY_CMD: &str = "trap 'exit 0' TERM INT; while :; do sleep 3600 & wait $!; done";
const TMP_SIZE_LIMIT: &str = "64Mi";

/// Fixed environment passed to the sandbox container (no host environment is inherited).
pub(super) fn sandbox_environment(workdir: &str) -> Vec<(String, String)> {
    vec![
        ("PATH".to_owned(), CONTAINER_PATH.to_owned()),
        ("HOME".to_owned(), workdir.to_owned()),
        ("PWD".to_owned(), workdir.to_owned()),
        ("TMPDIR".to_owned(), format!("{workdir}/.tmp")),
        ("TERM".to_owned(), "dumb".to_owned()),
        ("PS1".to_owned(), String::new()),
        ("PS2".to_owned(), String::new()),
        ("HISTFILE".to_owned(), String::new()),
    ]
}

/// Validates all Pod labels against the Kubernetes label value syntax.
pub(super) fn validate_kubernetes_labels(labels: &BTreeMap<String, String>) -> Result<(), String> {
    if labels.get("runtide.managed").map(String::as_str) != Some("true") {
        return Err("sandbox Pod labels must include the managed marker label".to_owned());
    }
    for value in labels.values() {
        validate_label_value(value)?;
    }
    Ok(())
}

fn validate_label_value(value: &str) -> Result<(), String> {
    let valid = !value.is_empty()
        && value.len() <= 63
        && value.chars().all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.')
        })
        && value.starts_with(|character: char| character.is_ascii_alphanumeric())
        && value.ends_with(|character: char| character.is_ascii_alphanumeric());
    if !valid {
        return Err(
            "sandbox label value is not a valid Kubernetes label value (1-63 alphanumeric, '-', '_', '.')"
                .to_owned(),
        );
    }
    Ok(())
}

/// Renders the hardened Pod manifest for `spec` in `namespace`.
pub(super) fn render_pod(namespace: &str, spec: &PodSpec) -> Result<Value, String> {
    validate_namespace(namespace)?;
    validate_node_name(&spec.name)?;
    validate_kubernetes_labels(&spec.labels)?;
    validate_sub_path(&spec.work_sub_path)?;
    if let Some(node_name) = &spec.node_name {
        validate_node_name(node_name)?;
    }
    let mut volume_mounts = vec![json!({
        "name": "work",
        "mountPath": spec.workdir,
        "subPath": spec.work_sub_path,
    })];
    for mount in &spec.read_only_mounts {
        validate_sub_path(&mount.sub_path)?;
        validate_mount_path(&spec.workdir, &mount.mount_path)?;
        volume_mounts.push(json!({
            "name": "work",
            "mountPath": mount.mount_path,
            "subPath": mount.sub_path,
            "readOnly": true,
        }));
    }
    volume_mounts.push(json!({ "name": "tmp", "mountPath": "/tmp" }));

    let env: Vec<Value> = spec
        .env
        .iter()
        .map(|(name, value)| json!({ "name": name, "value": value }))
        .collect();
    let mut pod_spec = json!({
        "restartPolicy": "Never",
        "automountServiceAccountToken": false,
        "enableServiceLinks": false,
        "terminationGracePeriodSeconds": 5,
        "securityContext": {
            "runAsNonRoot": true,
            "runAsUser": spec.run_as_user,
            "runAsGroup": spec.run_as_group,
            "fsGroup": spec.run_as_group,
            "seccompProfile": { "type": "RuntimeDefault" },
        },
        "containers": [{
            "name": CONTAINER_NAME,
            "image": spec.image,
            "command": ["/bin/sh", "-c", ENTRY_CMD],
            "workingDir": spec.workdir,
            "env": env,
            "resources": {
                "limits": {
                    "cpu": format_cpu_quantity(spec.cpus)?,
                    "memory": format!("{}Mi", spec.memory_mb),
                    "ephemeral-storage": format!("{}Mi", spec.disk_mb),
                },
            },
            "securityContext": {
                "allowPrivilegeEscalation": false,
                "readOnlyRootFilesystem": true,
                "runAsNonRoot": true,
                "capabilities": { "drop": ["ALL"] },
            },
            "volumeMounts": volume_mounts,
        }],
        "volumes": [
            render_work_volume(&spec.work_volume)?,
            json!({ "name": "tmp", "emptyDir": { "sizeLimit": TMP_SIZE_LIMIT } }),
        ],
    });
    if let Some(node_name) = &spec.node_name {
        pod_spec["nodeName"] = json!(node_name);
    }
    Ok(json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": spec.name,
            "namespace": namespace,
            "labels": spec.labels,
        },
        "spec": pod_spec,
    }))
}

/// Renders the per-Pod deny-all NetworkPolicy manifest.
pub(super) fn render_network_policy(namespace: &str, spec: &PodSpec) -> Result<Value, String> {
    validate_namespace(namespace)?;
    validate_kubernetes_labels(&spec.labels)?;
    Ok(json!({
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": {
            "name": spec.name,
            "namespace": namespace,
            "labels": spec.labels,
        },
        "spec": {
            "podSelector": { "matchLabels": spec.labels },
            "policyTypes": ["Ingress", "Egress"],
        },
    }))
}

fn render_work_volume(volume: &KubernetesWorkVolume) -> Result<Value, String> {
    match volume {
        KubernetesWorkVolume::PersistentVolumeClaim { claim_name } => {
            if claim_name.is_empty() {
                return Err("kubernetes PVC claim name is required".to_owned());
            }
            Ok(json!({
                "name": "work",
                "persistentVolumeClaim": { "claimName": claim_name },
            }))
        }
        KubernetesWorkVolume::HostPath { path } => {
            if !path.starts_with('/') {
                return Err("kubernetes hostPath volume must be absolute".to_owned());
            }
            Ok(json!({
                "name": "work",
                "hostPath": { "path": path, "type": "Directory" },
            }))
        }
    }
}

fn validate_mount_path(workdir: &str, mount_path: &str) -> Result<(), String> {
    let prefix = format!("{workdir}/");
    let Some(display) = mount_path.strip_prefix(&prefix) else {
        return Err("read-only mount path must stay under the workspace".to_owned());
    };
    validate_sub_path(display)
}

fn validate_sub_path(sub_path: &str) -> Result<(), String> {
    let valid = !sub_path.is_empty()
        && !sub_path.starts_with('/')
        && !sub_path.contains('\\')
        && !sub_path.chars().any(char::is_control)
        && sub_path
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..");
    if !valid {
        return Err(
            "kubernetes subPath must be a safe relative path without '.' or '..'".to_owned(),
        );
    }
    Ok(())
}

fn format_cpu_quantity(cpus: f64) -> Result<String, String> {
    let millicores = (cpus * 1000.0).round();
    if !millicores.is_finite() || millicores < 1.0 || millicores > f64::from(u32::MAX) {
        return Err("kubernetes CPU limit is out of range".to_owned());
    }
    Ok(format!("{}m", millicores as u64))
}
