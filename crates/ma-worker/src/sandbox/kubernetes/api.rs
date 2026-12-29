// SPDX-License-Identifier: Apache-2.0

//! Production Kubernetes API runtime: Pod and NetworkPolicy lifecycle over REST plus exec
//! through the `pods/exec` WebSocket subresource.

use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use reqwest::{Client, Method, StatusCode};
use serde_json::Value;
use tokio::sync::OnceCell;
use tokio::time::Instant;
use url::Url;

use super::super::runtime::{ContainerRuntimeAvailability, ContainerRuntimeUnavailableReason};
use super::super::session::ObservedContainer;
use super::exec_transport::{ExecEndpoint, start_exec};
use super::options::KubernetesPodSandboxOptions;
use super::render::{render_network_policy, render_pod};
use super::runtime::{
    PodExecProcess, PodExecSpec, PodInspect, PodRuntime, PodRuntimeError, PodSpec,
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const PROBE_TIMEOUT: Duration = Duration::from_secs(3);
const CREATE_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const DELETE_WAIT_TIMEOUT: Duration = Duration::from_secs(6);
const POLL_INTERVAL: Duration = Duration::from_millis(50);
const MANAGED_SELECTOR: &str = "runtide.managed=true";

/// Kubernetes API client implementing [`PodRuntime`].
pub(in crate::sandbox) struct KubernetesApiRuntime {
    base_url: String,
    namespace: String,
    token_file: PathBuf,
    ca_cert_file: Option<PathBuf>,
    http: OnceCell<Client>,
}

impl std::fmt::Debug for KubernetesApiRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KubernetesApiRuntime")
            .field("base_url", &self.base_url)
            .field("namespace", &self.namespace)
            .field("token_file", &self.token_file)
            .field("ca_cert_file", &self.ca_cert_file)
            .finish()
    }
}

impl KubernetesApiRuntime {
    /// Creates a runtime from validated provider options.
    pub(in crate::sandbox) fn new(options: &KubernetesPodSandboxOptions) -> Self {
        Self {
            base_url: options.api_url.trim_end_matches('/').to_owned(),
            namespace: options.namespace.clone(),
            token_file: options.service_account_token_file.clone(),
            ca_cert_file: options.ca_cert_file.clone(),
            http: OnceCell::new(),
        }
    }

    async fn client(&self) -> Result<&Client, PodRuntimeError> {
        self.http
            .get_or_try_init(|| async {
                ma_tls::ensure_crypto_provider();
                let mut builder = Client::builder()
                    .connect_timeout(CONNECT_TIMEOUT)
                    .timeout(REQUEST_TIMEOUT);
                if self.base_url.starts_with("https://") {
                    let Some(ca_path) = &self.ca_cert_file else {
                        return Err(PodRuntimeError::Message(
                            "kubernetes API CA certificate file is required for https".to_owned(),
                        ));
                    };
                    let pem = tokio::fs::read(ca_path).await.map_err(|error| {
                        PodRuntimeError::Message(format!(
                            "read kubernetes CA certificate {ca_path:?}: {error}"
                        ))
                    })?;
                    let certs = reqwest::Certificate::from_pem_bundle(&pem).map_err(|_| {
                        PodRuntimeError::Message(
                            "kubernetes CA certificate bundle is invalid".to_owned(),
                        )
                    })?;
                    if certs.is_empty() {
                        return Err(PodRuntimeError::Message(
                            "kubernetes CA certificate bundle is empty".to_owned(),
                        ));
                    }
                    for cert in certs {
                        builder = builder.add_root_certificate(cert);
                    }
                }
                builder.build().map_err(|error| {
                    PodRuntimeError::Message(format!("build kubernetes API client: {error}"))
                })
            })
            .await
    }

    async fn bearer_token(&self) -> Result<String, PodRuntimeError> {
        let token = tokio::fs::read_to_string(&self.token_file)
            .await
            .map_err(|error| {
                PodRuntimeError::Message(format!(
                    "read kubernetes service account token {:?}: {error}",
                    self.token_file
                ))
            })?;
        let token = token.trim().to_owned();
        if token.is_empty() {
            return Err(PodRuntimeError::Message(
                "kubernetes service account token file is empty".to_owned(),
            ));
        }
        Ok(token)
    }

    fn pods_url(&self, selector: Option<&str>) -> Result<Url, PodRuntimeError> {
        let mut url = Url::parse(&format!(
            "{}/api/v1/namespaces/{}/pods",
            self.base_url, self.namespace
        ))
        .map_err(|_| PodRuntimeError::Message("invalid kubernetes API URL".to_owned()))?;
        if let Some(selector) = selector {
            url.query_pairs_mut().append_pair("labelSelector", selector);
        }
        Ok(url)
    }

    fn pod_url(&self, name: &str) -> Result<Url, PodRuntimeError> {
        Url::parse(&format!(
            "{}/api/v1/namespaces/{}/pods/{}",
            self.base_url, self.namespace, name
        ))
        .map_err(|_| PodRuntimeError::Message("invalid kubernetes Pod URL".to_owned()))
    }

    fn network_policies_url(&self, selector: Option<&str>) -> Result<Url, PodRuntimeError> {
        let mut url = Url::parse(&format!(
            "{}/apis/networking.k8s.io/v1/namespaces/{}/networkpolicies",
            self.base_url, self.namespace
        ))
        .map_err(|_| PodRuntimeError::Message("invalid kubernetes NetworkPolicy URL".to_owned()))?;
        if let Some(selector) = selector {
            url.query_pairs_mut().append_pair("labelSelector", selector);
        }
        Ok(url)
    }

    fn network_policy_url(&self, name: &str) -> Result<Url, PodRuntimeError> {
        let mut url = self.network_policies_url(None)?;
        url.path_segments_mut()
            .map_err(|()| {
                PodRuntimeError::Message("invalid kubernetes NetworkPolicy URL".to_owned())
            })?
            .push(name);
        Ok(url)
    }

    async fn send(
        &self,
        method: Method,
        url: Url,
        body: Option<&Value>,
        timeout: Duration,
    ) -> Result<(StatusCode, Vec<u8>), PodRuntimeError> {
        let token = self.bearer_token().await?;
        let client = self.client().await?;
        let mut request = client
            .request(method, url)
            .bearer_auth(token)
            .timeout(timeout);
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request.send().await.map_err(|error| {
            let kind = if error.is_timeout() {
                "timed out"
            } else {
                "failed"
            };
            PodRuntimeError::Message(format!("kubernetes API request {kind}"))
        })?;
        let status = response.status();
        let bytes = response.bytes().await.map_err(|_| {
            PodRuntimeError::Message("read kubernetes API response failed".to_owned())
        })?;
        Ok((status, bytes.to_vec()))
    }

    async fn pod_running(&self, name: &str) -> Result<Option<bool>, PodRuntimeError> {
        let url = self.pod_url(name)?;
        let (status, body) = self.send(Method::GET, url, None, REQUEST_TIMEOUT).await?;
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        ensure_success(status, "inspect kubernetes Pod")?;
        let value = parse_json(&body)?;
        Ok(Some(parse_pod_running(&value)))
    }

    async fn wait_for_running(&self, name: &str) -> Result<(), PodRuntimeError> {
        let deadline = Instant::now() + CREATE_TIMEOUT;
        loop {
            if self.pod_running(name).await? == Some(true) {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(PodRuntimeError::TimedOut(format!(
                    "sandbox Pod {name} did not become ready"
                )));
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    async fn wait_for_gone(&self, name: &str) -> Result<(), PodRuntimeError> {
        let deadline = Instant::now() + DELETE_WAIT_TIMEOUT;
        loop {
            let url = self.pod_url(name)?;
            let (status, _) = self.send(Method::GET, url, None, REQUEST_TIMEOUT).await?;
            if status == StatusCode::NOT_FOUND {
                return Ok(());
            }
            ensure_success(status, "wait for kubernetes Pod removal")?;
            if Instant::now() >= deadline {
                return Err(PodRuntimeError::TimedOut(format!(
                    "sandbox Pod {name} was not removed in time"
                )));
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    async fn delete_network_policy(&self, name: &str) -> Result<(), PodRuntimeError> {
        let url = self.network_policy_url(name)?;
        let (status, _) = self
            .send(Method::DELETE, url, None, REQUEST_TIMEOUT)
            .await?;
        if status == StatusCode::NOT_FOUND || status.is_success() {
            return Ok(());
        }
        Err(status_error(status, "delete kubernetes NetworkPolicy"))
    }
}

#[async_trait]
impl PodRuntime for KubernetesApiRuntime {
    fn create_timeout(&self) -> Duration {
        CREATE_TIMEOUT + Duration::from_secs(30)
    }
    async fn probe(&self) -> ContainerRuntimeAvailability {
        let operation = async {
            let url = self.pods_url(Some(MANAGED_SELECTOR))?;
            let (status, _) = self.send(Method::GET, url, None, PROBE_TIMEOUT).await?;
            ensure_success(status, "probe kubernetes API")
        };
        match tokio::time::timeout(PROBE_TIMEOUT, operation).await {
            Ok(Ok(())) => ContainerRuntimeAvailability::Available,
            Ok(Err(_)) => ContainerRuntimeAvailability::Unavailable(
                ContainerRuntimeUnavailableReason::ConnectionFailed,
            ),
            Err(_) => ContainerRuntimeAvailability::Unavailable(
                ContainerRuntimeUnavailableReason::TimedOut,
            ),
        }
    }

    async fn create_and_start(&self, spec: &PodSpec) -> Result<(), PodRuntimeError> {
        let policy =
            render_network_policy(&self.namespace, spec).map_err(PodRuntimeError::Message)?;
        let pod = render_pod(&self.namespace, spec).map_err(PodRuntimeError::Message)?;
        let policy_url = self.network_policies_url(None)?;
        let (status, _) = self
            .send(Method::POST, policy_url, Some(&policy), REQUEST_TIMEOUT)
            .await?;
        if !status.is_success() && status != StatusCode::CONFLICT {
            return Err(status_error(status, "create kubernetes NetworkPolicy"));
        }
        let pods_url = self.pods_url(None)?;
        let created = self
            .send(Method::POST, pods_url, Some(&pod), REQUEST_TIMEOUT)
            .await;
        match created {
            Ok((status, _)) if status.is_success() => {}
            Ok((status, _)) => {
                let _ = self.delete_network_policy(&spec.name).await;
                return Err(status_error(status, "create kubernetes sandbox Pod"));
            }
            Err(error) => {
                let _ = self.delete_network_policy(&spec.name).await;
                return Err(error);
            }
        }
        if let Err(error) = self.wait_for_running(&spec.name).await {
            let _ = self.remove_force(&spec.name).await;
            return Err(error);
        }
        Ok(())
    }

    async fn inspect(&self, name: &str) -> Result<Option<PodInspect>, PodRuntimeError> {
        let url = self.pod_url(name)?;
        let (status, body) = self.send(Method::GET, url, None, REQUEST_TIMEOUT).await?;
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        ensure_success(status, "inspect kubernetes Pod")?;
        let value = parse_json(&body)?;
        Ok(Some(PodInspect {
            running: parse_pod_running(&value),
            uid: value
                .pointer("/metadata/uid")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            generation: value
                .pointer("/metadata/generation")
                .and_then(Value::as_i64)
                .unwrap_or_default(),
            labels: parse_labels(&value),
        }))
    }

    async fn list_managed(&self) -> Result<Vec<ObservedContainer>, PodRuntimeError> {
        let url = self.pods_url(Some(MANAGED_SELECTOR))?;
        let (status, body) = self.send(Method::GET, url, None, REQUEST_TIMEOUT).await?;
        ensure_success(status, "list kubernetes Pods")?;
        Ok(parse_observed_items(&parse_json(&body)?))
    }

    async fn list_managed_network_policies(
        &self,
    ) -> Result<Vec<ObservedContainer>, PodRuntimeError> {
        let url = self.network_policies_url(Some(MANAGED_SELECTOR))?;
        let (status, body) = self.send(Method::GET, url, None, REQUEST_TIMEOUT).await?;
        ensure_success(status, "list kubernetes NetworkPolicies")?;
        Ok(parse_observed_items(&parse_json(&body)?))
    }

    async fn remove_network_policy(&self, name: &str) -> Result<(), PodRuntimeError> {
        self.delete_network_policy(name).await
    }

    async fn start_exec(&self, spec: &PodExecSpec) -> Result<PodExecProcess, PodRuntimeError> {
        let token = self.bearer_token().await?;
        let mut url = Url::parse(&format!(
            "{}/api/v1/namespaces/{}/pods/{}/exec",
            self.base_url, self.namespace, spec.pod
        ))
        .map_err(|_| PodRuntimeError::Message("invalid kubernetes exec URL".to_owned()))?;
        {
            let mut query = url.query_pairs_mut();
            query
                .append_pair("container", "sandbox")
                .append_pair("stdout", "true")
                .append_pair("stderr", "true")
                .append_pair("stdin", if spec.stdin { "true" } else { "false" })
                .append_pair("tty", "false");
            for argument in &spec.command {
                query.append_pair("command", argument);
            }
        }
        start_exec(ExecEndpoint {
            url: url.to_string(),
            token,
            ca_cert_file: self.ca_cert_file.clone(),
        })
        .await
    }

    async fn remove_force(&self, name: &str) -> Result<(), PodRuntimeError> {
        let mut url = self.pod_url(name)?;
        url.query_pairs_mut()
            .append_pair("gracePeriodSeconds", "0")
            .append_pair("propagationPolicy", "Background");
        let (status, _) = self
            .send(Method::DELETE, url, None, REQUEST_TIMEOUT)
            .await?;
        if !status.is_success() && status != StatusCode::NOT_FOUND {
            return Err(status_error(status, "delete kubernetes sandbox Pod"));
        }
        let wait_result = if status == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            self.wait_for_gone(name).await
        };
        let policy_result = self.delete_network_policy(name).await;
        match wait_result {
            Ok(()) => policy_result,
            Err(error) => {
                if let Err(policy_error) = policy_result {
                    tracing::debug!(
                        pod = %name,
                        error = %policy_error,
                        "failed to delete sandbox NetworkPolicy after Pod removal error"
                    );
                }
                Err(error)
            }
        }
    }
}

fn ensure_success(status: StatusCode, context: &str) -> Result<(), PodRuntimeError> {
    if status.is_success() {
        Ok(())
    } else {
        Err(status_error(status, context))
    }
}

fn status_error(status: StatusCode, context: &str) -> PodRuntimeError {
    PodRuntimeError::Message(format!(
        "{context}: kubernetes API returned status {}",
        status.as_u16()
    ))
}

fn parse_json(body: &[u8]) -> Result<Value, PodRuntimeError> {
    serde_json::from_slice(body)
        .map_err(|_| PodRuntimeError::Message("kubernetes API response was not JSON".to_owned()))
}

fn parse_observed_items(value: &Value) -> Vec<ObservedContainer> {
    let mut items: Vec<ObservedContainer> = value
        .get("items")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let name = item
                        .pointer("/metadata/name")
                        .and_then(Value::as_str)?
                        .to_owned();
                    Some(ObservedContainer {
                        name,
                        labels: parse_labels(item),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    items.sort_by(|left, right| left.name.cmp(&right.name));
    items
}

fn parse_labels(value: &Value) -> std::collections::BTreeMap<String, String> {
    value
        .pointer("/metadata/labels")
        .and_then(Value::as_object)
        .map(|labels| {
            labels
                .iter()
                .filter_map(|(key, value)| {
                    value.as_str().map(|value| (key.clone(), value.to_owned()))
                })
                .collect()
        })
        .unwrap_or_default()
}

fn parse_pod_running(value: &Value) -> bool {
    let phase = value
        .pointer("/status/phase")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if phase != "Running" {
        return false;
    }
    value
        .pointer("/status/containerStatuses")
        .and_then(Value::as_array)
        .is_some_and(|statuses| {
            statuses.iter().any(|status| {
                status.pointer("/name").and_then(Value::as_str) == Some("sandbox")
                    && status.pointer("/ready").and_then(Value::as_bool) == Some(true)
            })
        })
}
