// SPDX-License-Identifier: Apache-2.0

//! Kubernetes Pod sandbox configuration parsing and validation.

use std::path::PathBuf;

use url::{Host, Url};

use super::{ConfigError, DeploymentProfile, WorkerConfig};
use crate::sandbox::{
    KubernetesPodSandboxOptions, KubernetesWorkVolume, LocalSandboxOptions,
    validate_kubernetes_namespace, validate_kubernetes_node_name,
};

const ENV_SANDBOX_KUBERNETES_IMAGE: &str = "MA_SANDBOX_KUBERNETES_IMAGE";
const ENV_SANDBOX_KUBERNETES_NAMESPACE: &str = "MA_SANDBOX_KUBERNETES_NAMESPACE";
const ENV_SANDBOX_KUBERNETES_API_URL: &str = "MA_SANDBOX_KUBERNETES_API_URL";
const ENV_SANDBOX_KUBERNETES_TOKEN_FILE: &str = "MA_SANDBOX_KUBERNETES_TOKEN_FILE";
const ENV_SANDBOX_KUBERNETES_CA_CERT_FILE: &str = "MA_SANDBOX_KUBERNETES_CA_CERT_FILE";
const ENV_SANDBOX_KUBERNETES_WORK_VOLUME: &str = "MA_SANDBOX_KUBERNETES_WORK_VOLUME";
const ENV_SANDBOX_KUBERNETES_NODE_NAME: &str = "MA_SANDBOX_KUBERNETES_NODE_NAME";
const ENV_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED: &str =
    "MA_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED";

impl WorkerConfig {
    /// Applies Kubernetes sandbox settings from the process environment lookup.
    pub(super) fn apply_kubernetes_env_source<F>(&mut self, lookup: &F) -> Result<(), ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        if let Some(value) = lookup(ENV_SANDBOX_KUBERNETES_IMAGE) {
            self.sandbox_kubernetes_image = Some(value);
        }
        if let Some(value) = lookup(ENV_SANDBOX_KUBERNETES_NAMESPACE) {
            self.sandbox_kubernetes_namespace = value;
        }
        if let Some(value) = lookup(ENV_SANDBOX_KUBERNETES_API_URL) {
            self.sandbox_kubernetes_api_url = value;
        }
        if let Some(value) = lookup(ENV_SANDBOX_KUBERNETES_TOKEN_FILE) {
            self.sandbox_kubernetes_token_file = PathBuf::from(value);
        }
        if let Some(value) = lookup(ENV_SANDBOX_KUBERNETES_CA_CERT_FILE) {
            let trimmed = value.trim();
            self.sandbox_kubernetes_ca_cert_file = if trimmed.is_empty() {
                None
            } else {
                Some(PathBuf::from(trimmed))
            };
        }
        if let Some(value) = lookup(ENV_SANDBOX_KUBERNETES_WORK_VOLUME) {
            let trimmed = value.trim();
            self.sandbox_kubernetes_work_volume = if trimmed.is_empty() {
                None
            } else {
                Some(KubernetesWorkVolume::parse(trimmed).map_err(|message| {
                    ConfigError::Invalid(format!(
                        "invalid {ENV_SANDBOX_KUBERNETES_WORK_VOLUME}: {message}"
                    ))
                })?)
            };
        }
        if let Some(value) = lookup(ENV_SANDBOX_KUBERNETES_NODE_NAME) {
            let trimmed = value.trim();
            self.sandbox_kubernetes_node_name = (!trimmed.is_empty()).then(|| trimmed.to_owned());
        }
        if let Some(value) = lookup(ENV_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED) {
            self.sandbox_kubernetes_quota_enforcement_acknowledged = parse_bool(
                ENV_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED,
                &value,
            )?;
        }
        Ok(())
    }

    /// Validates the Kubernetes Pod sandbox provider settings.
    pub(super) fn validate_kubernetes_settings(&self) -> Result<(), ConfigError> {
        let image = self.sandbox_kubernetes_image.as_deref().unwrap_or_default();
        if image.trim().is_empty() {
            return Err(ConfigError::Invalid(format!(
                "invalid {ENV_SANDBOX_KUBERNETES_IMAGE}: container image is required"
            )));
        }
        validate_kubernetes_namespace(&self.sandbox_kubernetes_namespace).map_err(|message| {
            ConfigError::Invalid(format!(
                "invalid {ENV_SANDBOX_KUBERNETES_NAMESPACE}: {message}"
            ))
        })?;
        validate_kubernetes_api_url(&self.sandbox_kubernetes_api_url, self.deployment_profile)
            .map_err(|message| {
                ConfigError::Invalid(format!(
                    "invalid {ENV_SANDBOX_KUBERNETES_API_URL}: {message}"
                ))
            })?;
        if self.sandbox_kubernetes_work_volume.is_none() {
            return Err(ConfigError::Invalid(format!(
                "{ENV_SANDBOX_KUBERNETES_WORK_VOLUME} is required for the kubernetes sandbox provider"
            )));
        }
        if !self.sandbox_kubernetes_quota_enforcement_acknowledged {
            return Err(ConfigError::Invalid(format!(
                "{ENV_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED}=true is required after enforcing per-Pod PID/disk quota and NetworkPolicy controls (see docs/adr/0043-kubernetes-pod-sandbox-backend.md)"
            )));
        }
        if self.sandbox_kubernetes_token_file.as_os_str().is_empty() {
            return Err(ConfigError::Invalid(format!(
                "{ENV_SANDBOX_KUBERNETES_TOKEN_FILE} must not be empty"
            )));
        }
        if let Some(node_name) = &self.sandbox_kubernetes_node_name {
            validate_kubernetes_node_name(node_name).map_err(|message| {
                ConfigError::Invalid(format!(
                    "invalid {ENV_SANDBOX_KUBERNETES_NODE_NAME}: {message}"
                ))
            })?;
        }
        self.kubernetes_sandbox_options(LocalSandboxOptions::default())?
            .validate()
            .map_err(|message| {
                ConfigError::Invalid(format!(
                    "invalid kubernetes sandbox configuration: {message}"
                ))
            })
    }

    /// Builds validated Kubernetes sandbox options for `Worker::new`.
    pub(crate) fn kubernetes_sandbox_options(
        &self,
        local: LocalSandboxOptions,
    ) -> Result<KubernetesPodSandboxOptions, ConfigError> {
        let image = self.sandbox_kubernetes_image.clone().unwrap_or_default();
        let work_volume = self.sandbox_kubernetes_work_volume.clone().ok_or_else(|| {
            ConfigError::Invalid(format!(
                "{ENV_SANDBOX_KUBERNETES_WORK_VOLUME} is required for the kubernetes sandbox provider"
            ))
        })?;
        let allow_insecure_http = self.deployment_profile == DeploymentProfile::Development;
        let mut options = KubernetesPodSandboxOptions::new(image, self.work_root.clone(), local);
        options.namespace = self.sandbox_kubernetes_namespace.clone();
        options.api_url = self.sandbox_kubernetes_api_url.clone();
        options.service_account_token_file = self.sandbox_kubernetes_token_file.clone();
        options.ca_cert_file = self.sandbox_kubernetes_ca_cert_file.clone();
        options.work_volume = work_volume;
        options.node_name = self.sandbox_kubernetes_node_name.clone();
        options.cpus = self.sandbox_container_cpus;
        options.memory_mb = self.sandbox_container_memory_mb;
        options.pids_limit = self.sandbox_container_pids_limit;
        options.disk_mb = self.sandbox_container_disk_mb;
        options.quota_enforcement_acknowledged =
            self.sandbox_kubernetes_quota_enforcement_acknowledged;
        options.allow_insecure_http = allow_insecure_http;
        Ok(options)
    }
}

/// Validates the Kubernetes API URL for the deployment profile.
pub(crate) fn validate_kubernetes_api_url(
    raw: &str,
    profile: DeploymentProfile,
) -> Result<(), String> {
    let parsed = Url::parse(raw).map_err(|_| "must be a valid URL".to_owned())?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("must not contain credentials".to_owned());
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err("must not contain a query string or fragment".to_owned());
    }
    if parsed.path() != "/" && !parsed.path().is_empty() {
        return Err("must not contain a path".to_owned());
    }
    let loopback = matches!(
        parsed.host(),
        Some(Host::Domain(domain)) if domain.eq_ignore_ascii_case("localhost")
    ) || matches!(parsed.host(), Some(Host::Ipv4(ip)) if ip.is_loopback())
        || matches!(parsed.host(), Some(Host::Ipv6(ip)) if ip.is_loopback());
    match parsed.scheme() {
        "https" => Ok(()),
        "http" => {
            if profile == DeploymentProfile::Production {
                return Err("must use https in the production deployment profile".to_owned());
            }
            if !loopback {
                return Err(
                    "may use http only for localhost in the development deployment profile"
                        .to_owned(),
                );
            }
            Ok(())
        }
        _ => Err("must use https".to_owned()),
    }
}

fn parse_bool(name: &str, value: &str) -> Result<bool, ConfigError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(ConfigError::Invalid(format!(
            "invalid {name} value {value:?}: expected true or false"
        ))),
    }
}
