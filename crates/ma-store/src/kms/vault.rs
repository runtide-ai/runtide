// SPDX-License-Identifier: Apache-2.0

//! Production KMS adapter backed by HashiCorp Vault Transit.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ma_tls::ensure_crypto_provider;
use secrecy::{ExposeSecret, SecretString};
use zeroize::Zeroizing;

use crate::kms::{CryptoError, Kms};

/// Connection settings for the HashiCorp Vault Transit KMS adapter.
#[derive(Clone)]
pub struct VaultTransitConfig {
    /// Vault server base URL, for example `https://vault.example.com:8200`.
    pub address: String,
    /// Vault token used for Transit requests.
    pub token: SecretString,
    /// Transit key name used to wrap workspace DEKs.
    pub transit_key: String,
    /// Optional Vault namespace header.
    pub namespace: Option<String>,
}

impl fmt::Debug for VaultTransitConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VaultTransitConfig")
            .field("address", &self.address)
            .field("token", &"<redacted>")
            .field("transit_key", &self.transit_key)
            .field("namespace", &self.namespace)
            .finish()
    }
}

/// Production KMS adapter backed by HashiCorp Vault Transit.
pub struct VaultTransitKms {
    config: VaultTransitConfig,
    base_url: String,
    client: reqwest::Client,
}

impl fmt::Debug for VaultTransitKms {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VaultTransitKms")
            .field("config", &self.config)
            .field("base_url", &self.base_url)
            .field("client", &"<reqwest::Client>")
            .finish()
    }
}

impl VaultTransitKms {
    /// Builds a Vault Transit client from `config`.
    pub fn new(config: VaultTransitConfig) -> Result<Self, CryptoError> {
        ensure_crypto_provider();
        let address = config.address.trim().trim_end_matches('/');
        let parsed = url::Url::parse(address)
            .map_err(|error| CryptoError::Failure(format!("invalid Vault address: {error}")))?;
        if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
            return Err(CryptoError::Failure(
                "Vault address must be an http or https URL with a host".to_owned(),
            ));
        }
        let loopback = match parsed.host() {
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            Some(url::Host::Domain(host)) => host.eq_ignore_ascii_case("localhost"),
            None => false,
        };
        if parsed.scheme() == "http" && !loopback {
            return Err(CryptoError::Failure(
                "plaintext http Vault address is only allowed for loopback development endpoints"
                    .to_owned(),
            ));
        }
        if config.token.expose_secret().trim().is_empty() {
            return Err(CryptoError::Failure(
                "Vault token must not be empty".to_owned(),
            ));
        }
        if config.transit_key.trim().is_empty() {
            return Err(CryptoError::Failure(
                "Vault transit key must not be empty".to_owned(),
            ));
        }
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|error| CryptoError::Failure(error.to_string()))?;
        let namespace = config
            .namespace
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        Ok(Self {
            base_url: address.to_owned(),
            config: VaultTransitConfig {
                address: parsed.to_string(),
                namespace,
                ..config
            },
            client,
        })
    }

    async fn transit_request(
        &self,
        operation: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, CryptoError> {
        const MAX_ATTEMPTS: u32 = 3;
        let url = format!(
            "{}/v1/transit/{operation}/{}",
            self.base_url, self.config.transit_key
        );
        let mut attempt = 1u32;
        loop {
            let mut request = self
                .client
                .post(&url)
                .header("X-Vault-Token", self.config.token.expose_secret())
                .json(body);
            if let Some(namespace) = &self.config.namespace {
                request = request.header("X-Vault-Namespace", namespace);
            }
            match request.send().await {
                Ok(response) => {
                    let status = response.status();
                    if status.is_success() {
                        return response.json::<serde_json::Value>().await.map_err(|error| {
                            CryptoError::Failure(format!(
                                "vault transit {operation} returned invalid JSON: {error}"
                            ))
                        });
                    }
                    let retryable = status.as_u16() == 429 || status.is_server_error();
                    if retryable && attempt < MAX_ATTEMPTS {
                        let delay_ms = 50u64.saturating_mul(1u64 << (attempt - 1));
                        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                        attempt += 1;
                        continue;
                    }
                    return Err(CryptoError::Failure(format!(
                        "vault transit {operation} failed with status {}",
                        status.as_u16()
                    )));
                }
                Err(error) => {
                    if attempt < MAX_ATTEMPTS {
                        let delay_ms = 50u64.saturating_mul(1u64 << (attempt - 1));
                        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                        attempt += 1;
                        continue;
                    }
                    return Err(CryptoError::Failure(format!(
                        "vault transit {operation} request failed: {error}"
                    )));
                }
            }
        }
    }
}

#[async_trait]
impl Kms for VaultTransitKms {
    fn provider_id(&self) -> &str {
        "vault"
    }

    fn kek_id(&self) -> &str {
        &self.config.transit_key
    }

    fn kek_version(&self) -> &str {
        "v1"
    }

    fn kek_version_for_wrapped(&self, wrapped: &[u8]) -> String {
        let ciphertext = String::from_utf8_lossy(wrapped);
        let mut parts = ciphertext.split(':');
        match (parts.next(), parts.next()) {
            (Some("vault"), Some(version)) if !version.is_empty() => version.to_owned(),
            _ => self.kek_version().to_owned(),
        }
    }

    fn cache_scope(&self) -> String {
        format!(
            "vault:{}:{}:{}",
            self.base_url,
            self.config.namespace.as_deref().unwrap_or(""),
            self.config.transit_key
        )
    }

    async fn wrap_dek(&self, workspace_id: &str, dek: &[u8]) -> Result<Vec<u8>, CryptoError> {
        let encoded_dek = Zeroizing::new(STANDARD.encode(dek));
        let payload = Zeroizing::new(format!("{workspace_id}:{}", encoded_dek.as_str()));
        let encoded_payload = Zeroizing::new(STANDARD.encode(payload.as_bytes()));
        let body = serde_json::json!({
            "plaintext": encoded_payload.as_str(),
        });
        let response = self.transit_request("encrypt", &body).await?;
        let ciphertext = response
            .get("data")
            .and_then(|data| data.get("ciphertext"))
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                CryptoError::Failure(
                    "vault transit encrypt response is missing ciphertext".to_owned(),
                )
            })?;
        Ok(ciphertext.as_bytes().to_vec())
    }

    async fn unwrap_dek(&self, workspace_id: &str, wrapped: &[u8]) -> Result<Vec<u8>, CryptoError> {
        let ciphertext = std::str::from_utf8(wrapped)
            .map_err(|_| CryptoError::Failure("wrapped DEK is not valid UTF-8".to_owned()))?;
        if ciphertext.is_empty() {
            return Err(CryptoError::Failure("wrapped DEK is empty".to_owned()));
        }
        let body = serde_json::json!({ "ciphertext": ciphertext });
        let response = self.transit_request("decrypt", &body).await?;
        let encoded_payload = response
            .get("data")
            .and_then(|data| data.get("plaintext"))
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                CryptoError::Failure(
                    "vault transit decrypt response is missing plaintext".to_owned(),
                )
            })?;
        let payload_bytes = Zeroizing::new(STANDARD.decode(encoded_payload.as_bytes()).map_err(
            |error| CryptoError::Failure(format!("vault transit plaintext is not base64: {error}")),
        )?);
        let payload =
            Zeroizing::new(String::from_utf8(payload_bytes.to_vec()).map_err(|_| {
                CryptoError::Failure("vault transit payload is not UTF-8".to_owned())
            })?);
        let (bound_workspace, encoded_dek) = payload.split_once(':').ok_or_else(|| {
            CryptoError::Failure("vault transit payload is not workspace-bound".to_owned())
        })?;
        if bound_workspace != workspace_id {
            return Err(CryptoError::Failure(
                "vault transit payload workspace mismatch".to_owned(),
            ));
        }
        STANDARD.decode(encoded_dek.as_bytes()).map_err(|error| {
            CryptoError::Failure(format!("vault transit DEK is not base64: {error}"))
        })
    }
}
