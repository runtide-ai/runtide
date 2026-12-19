// SPDX-License-Identifier: Apache-2.0

//! Options and validation for the Kubernetes Pod sandbox provider.

use std::path::PathBuf;
use std::sync::Arc;

use url::Url;

use super::super::container::{
    DEFAULT_CONTAINER_CPUS, DEFAULT_CONTAINER_MEMORY_MB, DEFAULT_CONTAINER_PIDS_LIMIT,
    validate_container_cpus, validate_container_disk_mb, validate_container_image,
    validate_container_memory_mb, validate_container_pids_limit,
};
use super::super::contract::LocalSandboxOptions;
use super::super::session::DEFAULT_SESSION_CONTAINER_DISK_MB;
use super::runtime::PodRuntime;

/// Default Kubernetes API server URL used inside a cluster.
pub const DEFAULT_KUBERNETES_API_URL: &str = "https://kubernetes.default.svc";
/// Default projected ServiceAccount token path inside a worker Pod.
pub const DEFAULT_KUBERNETES_TOKEN_FILE: &str =
    "/var/run/secrets/kubernetes.io/serviceaccount/token";
/// Default ServiceAccount CA bundle path inside a worker Pod.
pub const DEFAULT_KUBERNETES_CA_CERT_FILE: &str =
    "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";

/// Shared volume backing the sandbox Pod workspace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KubernetesWorkVolume {
    /// PersistentVolumeClaim mounted by the worker and the sandbox Pod (use RWX across nodes).
    PersistentVolumeClaim {
        /// Claim name.
        claim_name: String,
    },
    /// Node-local host path equal to the worker work root; the Pod must be pinned to that node.
    HostPath {
        /// Absolute host path.
        path: String,
    },
}

impl KubernetesWorkVolume {
    /// Parses `<type>:<value>` (`pvc:<claim>` or `hostPath:<absolute path>`).
    pub fn parse(value: &str) -> Result<Self, String> {
        let trimmed = value.trim();
        if let Some(claim) = trimmed.strip_prefix("pvc:") {
            validate_pvc_name(claim)?;
            return Ok(Self::PersistentVolumeClaim {
                claim_name: claim.to_owned(),
            });
        }
        if let Some(path) = trimmed.strip_prefix("hostPath:") {
            validate_host_path(path)?;
            return Ok(Self::HostPath {
                path: path.to_owned(),
            });
        }
        Err("work volume must be pvc:<claimName> or hostPath:<absolutePath>".to_owned())
    }

    /// Renders the canonical `<type>:<value>` configuration spelling.
    #[must_use]
    pub fn as_config_value(&self) -> String {
        match self {
            Self::PersistentVolumeClaim { claim_name } => format!("pvc:{claim_name}"),
            Self::HostPath { path } => format!("hostPath:{path}"),
        }
    }
}

/// Options for the Kubernetes Pod sandbox provider.
#[derive(Debug, Clone)]
pub struct KubernetesPodSandboxOptions {
    /// Host-side file tool and output options.
    pub local: LocalSandboxOptions,
    /// Sandbox container image (required).
    pub image: String,
    /// Namespace where sandbox Pods and NetworkPolicies are created.
    pub namespace: String,
    /// Kubernetes API server base URL (must be `https` outside test-only insecure mode).
    pub api_url: String,
    /// ServiceAccount token file read per API request.
    pub service_account_token_file: PathBuf,
    /// ServiceAccount CA bundle file used to verify the API server TLS certificate.
    pub ca_cert_file: Option<PathBuf>,
    /// Worker work root; every sandbox workdir must live beneath it.
    pub work_root: PathBuf,
    /// Shared volume backing the workspace.
    pub work_volume: KubernetesWorkVolume,
    /// Worker node name (required for `hostPath` volumes to pin the sandbox Pod).
    pub node_name: Option<String>,
    /// CPU limit in cores.
    pub cpus: f64,
    /// Memory limit in MiB.
    pub memory_mb: u64,
    /// PID limit requested for the deployment (enforced by acknowledged node/runtime policy).
    pub pids_limit: u64,
    /// Disk quota in MiB.
    pub disk_mb: u64,
    /// Operator acknowledgement that PID, disk, and NetworkPolicy enforcement is configured.
    pub quota_enforcement_acknowledged: bool,
    /// Whether plaintext `http://` API URLs are allowed (test-only; rejected in production config).
    pub allow_insecure_http: bool,
    /// Optional runtime override used by offline tests.
    pub runtime: Option<Arc<dyn PodRuntime>>,
}

impl KubernetesPodSandboxOptions {
    /// Creates Kubernetes options with safe defaults for limits and API endpoints.
    #[must_use]
    pub fn new(image: impl Into<String>, work_root: PathBuf, local: LocalSandboxOptions) -> Self {
        Self {
            local,
            image: image.into(),
            namespace: String::new(),
            api_url: DEFAULT_KUBERNETES_API_URL.to_owned(),
            service_account_token_file: PathBuf::from(DEFAULT_KUBERNETES_TOKEN_FILE),
            ca_cert_file: Some(PathBuf::from(DEFAULT_KUBERNETES_CA_CERT_FILE)),
            work_root,
            work_volume: KubernetesWorkVolume::PersistentVolumeClaim {
                claim_name: String::new(),
            },
            node_name: None,
            cpus: DEFAULT_CONTAINER_CPUS,
            memory_mb: DEFAULT_CONTAINER_MEMORY_MB,
            pids_limit: DEFAULT_CONTAINER_PIDS_LIMIT,
            disk_mb: DEFAULT_SESSION_CONTAINER_DISK_MB,
            quota_enforcement_acknowledged: false,
            allow_insecure_http: false,
            runtime: None,
        }
    }

    /// Validates image, placement, limits, and fail-closed settings.
    pub fn validate(&self) -> Result<(), String> {
        validate_container_image(&self.image)?;
        validate_namespace(&self.namespace)?;
        validate_api_url(&self.api_url, self.allow_insecure_http)?;
        if self.service_account_token_file.as_os_str().is_empty() {
            return Err("kubernetes service account token file is required".to_owned());
        }
        if !self.work_root.is_absolute() {
            return Err("kubernetes work_root must be an absolute path".to_owned());
        }
        self.validate_volume()?;
        validate_container_cpus(self.cpus)?;
        validate_container_memory_mb(self.memory_mb)?;
        validate_container_pids_limit(self.pids_limit)?;
        validate_container_disk_mb(self.disk_mb)?;
        if !self.quota_enforcement_acknowledged {
            return Err(
                "kubernetes sandbox quota/network policy enforcement acknowledgement is required"
                    .to_owned(),
            );
        }
        Ok(())
    }

    fn validate_volume(&self) -> Result<(), String> {
        match &self.work_volume {
            KubernetesWorkVolume::PersistentVolumeClaim { claim_name } => {
                validate_pvc_name(claim_name)?;
                if let Some(node_name) = &self.node_name {
                    validate_node_name(node_name)?;
                }
                Ok(())
            }
            KubernetesWorkVolume::HostPath { path } => {
                validate_host_path(path)?;
                if self.work_root.as_path() != std::path::Path::new(path) {
                    return Err(
                        "kubernetes hostPath work volume must equal the worker work_root so relative subPath mounts resolve"
                            .to_owned(),
                    );
                }
                let node_name = self.node_name.as_deref().ok_or_else(|| {
                    "kubernetes hostPath work volume requires MA_SANDBOX_KUBERNETES_NODE_NAME"
                        .to_owned()
                })?;
                validate_node_name(node_name)
            }
        }
    }
}

/// Validates a Kubernetes namespace (DNS-1123 label).
pub(crate) fn validate_namespace(namespace: &str) -> Result<(), String> {
    validate_dns_label("namespace", namespace)
}

/// Validates a Kubernetes node name (DNS-1123 subdomain).
pub(crate) fn validate_node_name(node_name: &str) -> Result<(), String> {
    if node_name.is_empty() || node_name.len() > 253 {
        return Err("kubernetes node name must be between 1 and 253 characters".to_owned());
    }
    for segment in node_name.split('.') {
        validate_dns_label("node name", segment)?;
    }
    Ok(())
}

fn validate_dns_label(field: &str, value: &str) -> Result<(), String> {
    let valid = !value.is_empty()
        && value.len() <= 63
        && value.chars().all(|character| {
            character.is_ascii_lowercase() || character.is_ascii_digit() || character == '-'
        })
        && value.starts_with(|character: char| character.is_ascii_alphanumeric())
        && value.ends_with(|character: char| character.is_ascii_alphanumeric());
    if !valid {
        return Err(format!(
            "kubernetes {field} must be a lowercase DNS-1123 label (1-63 characters)"
        ));
    }
    Ok(())
}

fn validate_pvc_name(claim_name: &str) -> Result<(), String> {
    if claim_name.is_empty() || claim_name.len() > 253 {
        return Err("kubernetes PVC name must be between 1 and 253 characters".to_owned());
    }
    for segment in claim_name.split('.') {
        validate_dns_label("PVC name", segment)?;
    }
    Ok(())
}

fn validate_host_path(path: &str) -> Result<(), String> {
    if path.is_empty()
        || !path.starts_with('/')
        || path.chars().any(char::is_control)
        || path.contains(':')
    {
        return Err(
            "kubernetes hostPath work volume must be an absolute path without control characters or ':'"
                .to_owned(),
        );
    }
    Ok(())
}

fn validate_api_url(raw: &str, allow_insecure_http: bool) -> Result<(), String> {
    let parsed =
        Url::parse(raw).map_err(|_| "kubernetes API URL must be a valid URL".to_owned())?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("kubernetes API URL must not contain credentials".to_owned());
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err("kubernetes API URL must not contain a query string or fragment".to_owned());
    }
    if parsed.path() != "/" && !parsed.path().is_empty() {
        return Err("kubernetes API URL must not contain a path".to_owned());
    }
    match parsed.scheme() {
        "https" => Ok(()),
        "http" if allow_insecure_http => Ok(()),
        "http" => Err("kubernetes API URL must use https".to_owned()),
        _ => Err("kubernetes API URL must use https".to_owned()),
    }
}
