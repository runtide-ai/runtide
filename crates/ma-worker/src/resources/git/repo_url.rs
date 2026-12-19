// SPDX-License-Identifier: Apache-2.0

//! Git repository URL validation, checkout parsing, and credential header formatting.

use std::net::IpAddr;
use std::time::Duration;

use base64::Engine;
use secrecy::ExposeSecret;
use serde_json::Value;
use url::{Host, Url};

use crate::client::{GitCredential, WorkerError};
use crate::config::DeploymentProfile;

const GIT_DNS_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub(super) enum Checkout {
    Branch(String),
    Commit(String),
}

pub(super) fn parse_checkout(value: Option<&Value>) -> Result<Option<Checkout>, String> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_null() {
        return Ok(None);
    }
    let kind = value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    match kind {
        "branch" => {
            let name = value
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| "checkout branch name is missing".to_owned())?;
            if !valid_branch_name(name) {
                return Err("checkout branch name is invalid".to_owned());
            }
            Ok(Some(Checkout::Branch(name.to_owned())))
        }
        "commit" => {
            let sha = value
                .get("sha")
                .and_then(Value::as_str)
                .ok_or_else(|| "checkout commit sha is missing".to_owned())?;
            if sha.len() < 7
                || sha.len() > 64
                || !sha
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
            {
                return Err("checkout commit sha is invalid".to_owned());
            }
            Ok(Some(Checkout::Commit(sha.to_owned())))
        }
        other => Err(format!("unsupported checkout type {other:?}")),
    }
}

pub(super) fn valid_branch_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && !name.starts_with('-')
        && !name.ends_with('/')
        && !name.ends_with('.')
        && !name.contains("..")
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b'/'))
}

pub(super) fn ip_is_global(ip: IpAddr) -> bool {
    ma_domain::net::is_global_ip(ip)
}

pub(super) async fn validate_git_url(
    raw_url: &str,
    profile: DeploymentProfile,
) -> Result<(Url, Option<String>), WorkerError> {
    let parsed = Url::parse(raw_url)
        .map_err(|_| WorkerError::Repository("repository URL is invalid".to_owned()))?;
    let authority = raw_url
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or_default();
    if authority.is_empty() || authority.starts_with(['/', '?', '#']) {
        return Err(WorkerError::Repository(
            "repository URL host is invalid".to_owned(),
        ));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(WorkerError::Repository(
            "repository URL must not contain embedded credentials".to_owned(),
        ));
    }
    if parsed.fragment().is_some() {
        return Err(WorkerError::Repository(
            "repository URL must not contain a fragment".to_owned(),
        ));
    }
    let (loopback_host, host_ip, host_domain) = match parsed.host() {
        Some(Host::Ipv4(ip)) => (ip.is_loopback(), Some(IpAddr::V4(ip)), None),
        Some(Host::Ipv6(ip)) => (ip.is_loopback(), Some(IpAddr::V6(ip)), None),
        Some(Host::Domain(domain)) => (
            domain.eq_ignore_ascii_case("localhost"),
            None,
            Some(domain.to_owned()),
        ),
        None => {
            return Err(WorkerError::Repository(
                "repository URL host is invalid".to_owned(),
            ));
        }
    };
    let development_loopback =
        profile == DeploymentProfile::Development && loopback_host && parsed.scheme() == "http";
    match parsed.scheme() {
        "https" => {}
        "http" if development_loopback => {}
        _ => {
            return Err(WorkerError::Repository(
                "repository URL must use https".to_owned(),
            ));
        }
    }
    if development_loopback {
        return Ok((parsed, None));
    }
    if loopback_host {
        return Err(WorkerError::Repository(
            "repository host resolves to a non-global address".to_owned(),
        ));
    }
    if let Some(ip) = host_ip {
        if !ip_is_global(ip) {
            return Err(WorkerError::Repository(
                "repository host resolves to a non-global address".to_owned(),
            ));
        }
        return Ok((parsed, None));
    }
    let domain = host_domain
        .ok_or_else(|| WorkerError::Repository("repository URL host is invalid".to_owned()))?;
    let port = parsed.port_or_known_default().unwrap_or(443);
    let resolved = tokio::time::timeout(
        GIT_DNS_TIMEOUT,
        tokio::net::lookup_host((domain.as_str(), port)),
    )
    .await
    .map_err(|_| WorkerError::Repository("repository host DNS resolution timed out".to_owned()))?
    .map_err(|_| WorkerError::Repository("repository host DNS resolution failed".to_owned()))?;
    let addresses: Vec<IpAddr> = resolved.map(|address| address.ip()).collect();
    if addresses.is_empty() {
        return Err(WorkerError::Repository(
            "repository host DNS resolution failed".to_owned(),
        ));
    }
    if addresses.iter().any(|address| !ip_is_global(*address)) {
        return Err(WorkerError::Repository(
            "repository host resolves to a non-global address".to_owned(),
        ));
    }
    let resolve = git_curlopt_resolve(&domain, port, &addresses);
    Ok((parsed, Some(resolve)))
}

pub(super) fn git_curlopt_resolve(host: &str, port: u16, addresses: &[IpAddr]) -> String {
    let rendered: Vec<String> = addresses
        .iter()
        .map(|address| match address {
            IpAddr::V4(ip) => ip.to_string(),
            IpAddr::V6(ip) => format!("[{ip}]"),
        })
        .collect();
    format!(
        "+{}:{port}:{}",
        host.to_ascii_lowercase(),
        rendered.join(",")
    )
}

pub(super) fn git_origin_for_url(parsed: &Url) -> String {
    let host = match parsed.host() {
        Some(Host::Ipv4(ip)) => ip.to_string(),
        Some(Host::Ipv6(ip)) => format!("[{ip}]"),
        Some(Host::Domain(domain)) => domain.to_owned(),
        None => String::new(),
    };
    let mut origin = format!("{}://{host}", parsed.scheme());
    if let Some(port) = parsed.port() {
        origin.push(':');
        origin.push_str(&port.to_string());
    }
    origin
}

pub(super) fn git_header_config(parsed: &Url, credential: &GitCredential) -> (String, String) {
    let basic = base64::engine::general_purpose::STANDARD.encode(format!(
        "{}:{}",
        credential.username,
        credential.password.expose_secret()
    ));
    (
        format!("http.{}.extraHeader", git_origin_for_url(parsed)),
        format!("Authorization: Basic {basic}"),
    )
}

pub(super) fn credential_secret_markers(credential: &GitCredential) -> Vec<String> {
    let mut markers = Vec::new();
    let password = credential.password.expose_secret();
    if password.is_empty() {
        return markers;
    }
    markers.push(password.to_owned());
    markers.push(
        base64::engine::general_purpose::STANDARD
            .encode(format!("{}:{}", credential.username, password)),
    );
    markers.push(
        base64::engine::general_purpose::STANDARD.encode(format!("x-access-token:{password}")),
    );
    markers.push(base64::engine::general_purpose::STANDARD.encode(password.as_bytes()));
    markers
}
