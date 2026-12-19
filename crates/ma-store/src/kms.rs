// SPDX-License-Identifier: Apache-2.0

//! Key management trait and AES-256-GCM envelope encryption helpers.

use std::fmt;
use std::time::Duration;

use aes_gcm::aead::{Aead, Payload};
use aes_gcm::{Aes256Gcm, KeyInit, Nonce};
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ma_tls::ensure_crypto_provider;
use secrecy::{ExposeSecret, SecretString};
use sha2::{Digest, Sha256};
use thiserror::Error;
use zeroize::Zeroizing;

/// Errors returned by cryptographic operations.
#[derive(Debug, Error)]
pub enum CryptoError {
    /// Encryption or decryption failed.
    #[error("crypto failure: {0}")]
    Failure(String),
    /// Randomness source failed.
    #[error("random source failed: {0}")]
    Random(String),
}

/// Key-encryption service wrapping workspace data encryption keys.
#[async_trait]
pub trait Kms: Send + Sync + fmt::Debug {
    /// Provider identifier recorded with wrapped workspace keys.
    fn provider_id(&self) -> &str {
        "local"
    }

    /// Key-encryption key identifier recorded with wrapped workspace keys.
    fn kek_id(&self) -> &str {
        "local"
    }

    /// Key-encryption key version recorded with wrapped workspace keys.
    fn kek_version(&self) -> &str {
        "v1"
    }

    /// Returns the effective KEK version for a specific wrapped DEK.
    ///
    /// Providers such as Vault Transit can return ciphertexts carrying the
    /// actual key version (`vault:vN:...`); the default uses `kek_version`.
    fn kek_version_for_wrapped(&self, _wrapped: &[u8]) -> String {
        self.kek_version().to_owned()
    }

    /// Returns a non-secret scope identifier for in-process DEK caching.
    ///
    /// Distinct KMS backends or master secrets should return distinct scopes so
    /// cached DEKs are never shared across incompatible KMS instances.
    fn cache_scope(&self) -> String {
        format!(
            "{}:{}:{}",
            self.provider_id(),
            self.kek_id(),
            self.kek_version()
        )
    }

    /// Wraps a plaintext 32-byte DEK for `workspace_id`.
    async fn wrap_dek(&self, workspace_id: &str, dek: &[u8]) -> Result<Vec<u8>, CryptoError>;
    /// Unwraps a wrapped DEK for `workspace_id`.
    async fn unwrap_dek(&self, workspace_id: &str, wrapped: &[u8]) -> Result<Vec<u8>, CryptoError>;
}

/// Development KMS deriving a KEK from a configured master secret.
///
/// Production deployments replace this with an external KMS implementation.
pub struct LocalKms {
    key: Zeroizing<[u8; 32]>,
}

impl fmt::Debug for LocalKms {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LocalKms")
            .field("key", &"<redacted>")
            .finish()
    }
}

impl LocalKms {
    /// Derives a KEK from `master_secret` via SHA-256.
    pub fn new(master_secret: &str) -> Self {
        Self {
            key: Zeroizing::new(Sha256::digest(master_secret.as_bytes()).into()),
        }
    }
}

#[async_trait]
impl Kms for LocalKms {
    fn provider_id(&self) -> &str {
        "local"
    }

    fn kek_id(&self) -> &str {
        "local"
    }

    fn kek_version(&self) -> &str {
        "v1"
    }

    fn cache_scope(&self) -> String {
        let mut hasher = Sha256::new();
        hasher.update(b"runtide-local-kms-cache-scope:");
        hasher.update(*self.key);
        let digest = hasher.finalize();
        format!("local:{}", hex::encode(&digest[..8]))
    }

    async fn wrap_dek(&self, workspace_id: &str, dek: &[u8]) -> Result<Vec<u8>, CryptoError> {
        let aad = format!("dek:{workspace_id}");
        let (nonce, ciphertext) = seal(&self.key, aad.as_bytes(), dek)?;
        let mut wrapped = nonce;
        wrapped.extend_from_slice(&ciphertext);
        Ok(wrapped)
    }

    async fn unwrap_dek(&self, workspace_id: &str, wrapped: &[u8]) -> Result<Vec<u8>, CryptoError> {
        if wrapped.len() <= 12 {
            return Err(CryptoError::Failure("wrapped DEK is truncated".to_owned()));
        }
        let (nonce, ciphertext) = wrapped.split_at(12);
        let aad = format!("dek:{workspace_id}");
        open(&self.key, aad.as_bytes(), nonce, ciphertext)
    }
}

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

/// Generates `len` cryptographically secure random bytes.
pub fn random_bytes(len: usize) -> Result<Vec<u8>, CryptoError> {
    let mut buffer = vec![0u8; len];
    getrandom::getrandom(&mut buffer).map_err(|error| CryptoError::Random(error.to_string()))?;
    Ok(buffer)
}

/// Encrypts `plaintext` with AES-256-GCM, returning `(nonce, ciphertext)`.
pub fn seal(
    key: &[u8; 32],
    aad: &[u8],
    plaintext: &[u8],
) -> Result<(Vec<u8>, Vec<u8>), CryptoError> {
    let cipher =
        Aes256Gcm::new_from_slice(key).map_err(|error| CryptoError::Failure(error.to_string()))?;
    let nonce = random_bytes(12)?;
    let ciphertext = cipher
        .encrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|_| CryptoError::Failure("encryption failed".to_owned()))?;
    Ok((nonce, ciphertext))
}

/// Decrypts `ciphertext` with AES-256-GCM using `nonce` and `aad`.
pub fn open(
    key: &[u8; 32],
    aad: &[u8],
    nonce: &[u8],
    ciphertext: &[u8],
) -> Result<Vec<u8>, CryptoError> {
    if nonce.len() != 12 {
        return Err(CryptoError::Failure("invalid nonce length".to_owned()));
    }
    let cipher =
        Aes256Gcm::new_from_slice(key).map_err(|error| CryptoError::Failure(error.to_string()))?;
    cipher
        .decrypt(
            Nonce::from_slice(nonce),
            Payload {
                msg: ciphertext,
                aad,
            },
        )
        .map_err(|_| CryptoError::Failure("decryption failed".to_owned()))
}

/// Builds the AAD binding a field to its workspace and record.
pub fn field_aad(workspace_id: &str, record_id: &str, field: &str) -> Vec<u8> {
    format!("{workspace_id}:{record_id}:{field}").into_bytes()
}

/// Returns a 32-byte key parsed from a 64-character hex secret.
pub fn parse_key_hex(value: &str) -> Result<[u8; 32], CryptoError> {
    let bytes = hex::decode(value.trim())
        .map_err(|error| CryptoError::Failure(format!("invalid hex key: {error}")))?;
    bytes
        .try_into()
        .map_err(|_| CryptoError::Failure("key must be 32 bytes".to_owned()))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    #[derive(Debug)]
    struct RecordedRequest {
        method: String,
        path: String,
        headers: HashMap<String, String>,
        body: serde_json::Value,
    }

    async fn spawn_vault_mock() -> (
        String,
        Arc<Mutex<Vec<RecordedRequest>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock vault");
        let addr = listener.local_addr().expect("addr");
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let recorded_task = recorded.clone();
        let ciphertexts: Arc<Mutex<HashMap<String, String>>> = Arc::new(Mutex::new(HashMap::new()));
        let handle = tokio::spawn(async move {
            let mut counter = 0usize;
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let mut buffer = Vec::new();
                let mut chunk = [0u8; 4096];
                let header_end = loop {
                    let read = match socket.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(read) => read,
                    };
                    buffer.extend_from_slice(&chunk[..read]);
                    if let Some(position) =
                        buffer.windows(4).position(|window| window == b"\r\n\r\n")
                    {
                        break position + 4;
                    }
                };
                let header_text = String::from_utf8_lossy(&buffer[..header_end]).to_string();
                let mut lines = header_text.lines();
                let request_line = lines.next().unwrap_or_default();
                let mut request_parts = request_line.split_whitespace();
                let method = request_parts.next().unwrap_or_default().to_owned();
                let path = request_parts.next().unwrap_or_default().to_owned();
                let mut headers = HashMap::new();
                for line in lines {
                    if let Some((name, value)) = line.split_once(':') {
                        headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
                    }
                }
                let content_length = headers
                    .get("content-length")
                    .and_then(|value| value.parse::<usize>().ok())
                    .unwrap_or(0);
                while buffer.len() < header_end + content_length {
                    let read = match socket.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(read) => read,
                    };
                    buffer.extend_from_slice(&chunk[..read]);
                }
                let body_end = buffer.len().min(header_end + content_length);
                let body: serde_json::Value =
                    serde_json::from_slice(&buffer[header_end..body_end]).unwrap_or_default();
                recorded_task
                    .lock()
                    .expect("recorded requests")
                    .push(RecordedRequest {
                        method,
                        path: path.clone(),
                        headers,
                        body: body.clone(),
                    });
                let (status, reason, response_body) = if path.starts_with("/v1/transit/encrypt/") {
                    if path.ends_with("/denied") {
                        (403, "Forbidden", serde_json::json!({"errors": ["denied"]}))
                    } else {
                        counter += 1;
                        let ciphertext = format!("vault:v1:mock-{counter}");
                        let plaintext = body
                            .get("plaintext")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or_default()
                            .to_owned();
                        ciphertexts
                            .lock()
                            .expect("ciphertexts")
                            .insert(ciphertext.clone(), plaintext);
                        (
                            200,
                            "OK",
                            serde_json::json!({"data": {"ciphertext": ciphertext}}),
                        )
                    }
                } else if path.starts_with("/v1/transit/decrypt/") {
                    let ciphertext = body
                        .get("ciphertext")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or_default();
                    let plaintext = ciphertexts
                        .lock()
                        .expect("ciphertexts")
                        .get(ciphertext)
                        .cloned();
                    match plaintext {
                        Some(plaintext) => (
                            200,
                            "OK",
                            serde_json::json!({"data": {"plaintext": plaintext}}),
                        ),
                        None => (
                            400,
                            "Bad Request",
                            serde_json::json!({"errors": ["unknown ciphertext"]}),
                        ),
                    }
                } else {
                    (
                        404,
                        "Not Found",
                        serde_json::json!({"errors": ["not found"]}),
                    )
                };
                let payload = response_body.to_string();
                let response = format!(
                    "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}",
                    payload.len()
                );
                let _ = socket.write_all(response.as_bytes()).await;
            }
        });
        (format!("http://{addr}"), recorded, handle)
    }

    #[tokio::test]
    async fn local_kms_round_trips_dek() {
        let kms = LocalKms::new("dev master secret");
        assert_eq!(kms.provider_id(), "local");
        assert_eq!(kms.kek_id(), "local");
        assert_eq!(kms.kek_version(), "v1");
        let dek = [7u8; 32];
        let wrapped = kms.wrap_dek("ws_1", &dek).await.expect("wrap");
        assert_ne!(wrapped, dek);
        assert_eq!(kms.unwrap_dek("ws_1", &wrapped).await.expect("unwrap"), dek);
        assert!(kms.unwrap_dek("ws_2", &wrapped).await.is_err());
    }

    #[tokio::test]
    async fn vault_transit_kms_round_trips_bound_dek_and_sends_headers() {
        let (address, recorded, server) = spawn_vault_mock().await;
        let kms = VaultTransitKms::new(VaultTransitConfig {
            address: format!("{address}/"),
            token: "vault-secret-token".into(),
            transit_key: "runtide-workspace".to_owned(),
            namespace: Some("tenant-a".to_owned()),
        })
        .expect("vault kms");
        assert_eq!(kms.provider_id(), "vault");
        assert_eq!(kms.kek_id(), "runtide-workspace");
        assert_eq!(kms.kek_version(), "v1");
        let dek = [7u8; 32];
        let wrapped = kms.wrap_dek("ws_1", &dek).await.expect("wrap");
        assert_eq!(wrapped, b"vault:v1:mock-1");
        assert_eq!(kms.kek_version_for_wrapped(&wrapped), "v1");
        assert_eq!(kms.kek_version_for_wrapped(b"vault:v3:cipher"), "v3");
        assert_eq!(kms.unwrap_dek("ws_1", &wrapped).await.expect("unwrap"), dek);
        assert!(kms.unwrap_dek("ws_2", &wrapped).await.is_err());

        let requests = recorded.lock().expect("requests");
        assert_eq!(requests.len(), 3);
        for request in &*requests {
            assert_eq!(request.method, "POST");
            assert_eq!(
                request.headers.get("x-vault-token").map(String::as_str),
                Some("vault-secret-token")
            );
            assert_eq!(
                request.headers.get("x-vault-namespace").map(String::as_str),
                Some("tenant-a")
            );
        }
        assert_eq!(requests[0].path, "/v1/transit/encrypt/runtide-workspace");
        assert_eq!(requests[1].path, "/v1/transit/decrypt/runtide-workspace");
        let encoded = requests[0]
            .body
            .get("plaintext")
            .and_then(serde_json::Value::as_str)
            .expect("plaintext");
        let decoded = STANDARD.decode(encoded).expect("decode plaintext");
        let payload = String::from_utf8(decoded).expect("payload utf8");
        let (workspace_id, encoded_dek) = payload.split_once(':').expect("workspace prefix");
        assert_eq!(workspace_id, "ws_1");
        assert_eq!(STANDARD.decode(encoded_dek).expect("dek"), dek);
        drop(requests);
        server.abort();
    }

    #[tokio::test]
    async fn vault_transit_kms_maps_http_errors_without_leaking_token() {
        let (address, _recorded, server) = spawn_vault_mock().await;
        let kms = VaultTransitKms::new(VaultTransitConfig {
            address,
            token: "vault-secret-token".into(),
            transit_key: "denied".to_owned(),
            namespace: None,
        })
        .expect("vault kms");
        let error = kms
            .wrap_dek("ws_1", &[1u8; 32])
            .await
            .expect_err("denied status");
        let message = error.to_string();
        assert!(message.contains("403"), "{message}");
        assert!(!message.contains("vault-secret-token"), "{message}");
        server.abort();
    }

    #[test]
    fn vault_transit_config_validates_and_redacts() {
        assert!(
            VaultTransitKms::new(VaultTransitConfig {
                address: "not a url".to_owned(),
                token: "token".into(),
                transit_key: "key".to_owned(),
                namespace: None,
            })
            .is_err()
        );
        assert!(
            VaultTransitKms::new(VaultTransitConfig {
                address: "http://127.0.0.1:8200".to_owned(),
                token: " ".into(),
                transit_key: "key".to_owned(),
                namespace: None,
            })
            .is_err()
        );
        let config = VaultTransitConfig {
            address: "http://127.0.0.1:8200".to_owned(),
            token: "vault-secret-token".into(),
            transit_key: "key".to_owned(),
            namespace: Some("ns".to_owned()),
        };
        let debug = format!("{config:?}");
        assert!(!debug.contains("vault-secret-token"), "{debug}");
        assert!(debug.contains("<redacted>"), "{debug}");
        let kms = VaultTransitKms::new(config).expect("kms");
        let debug = format!("{kms:?}");
        assert!(!debug.contains("vault-secret-token"), "{debug}");
    }

    #[test]
    fn seal_open_round_trip_and_aad_binding() {
        let key = [3u8; 32];
        let (nonce, ciphertext) = seal(&key, b"aad", b"secret").expect("seal");
        assert_ne!(ciphertext, b"secret");
        assert_eq!(
            open(&key, b"aad", &nonce, &ciphertext).expect("open"),
            b"secret"
        );
        assert!(open(&key, b"other", &nonce, &ciphertext).is_err());
        assert!(open(&key, b"aad", &nonce[..11], &ciphertext).is_err());
    }

    #[test]
    fn parse_key_hex_validates_length() {
        assert!(parse_key_hex(&"ab".repeat(32)).is_ok());
        assert!(parse_key_hex("abcd").is_err());
        assert!(parse_key_hex("zz".repeat(32).as_str()).is_err());
    }

    #[test]
    fn debug_redacts_key_material() {
        let kms = LocalKms::new("hidden-master-secret");
        let debug = format!("{kms:?}");
        assert_eq!(debug, "LocalKms { key: \"<redacted>\" }");
        assert!(!debug.contains("hidden-master-secret"), "{debug}");
    }

    #[test]
    fn field_aad_is_bound_to_record() {
        assert_ne!(
            field_aad("ws", "cred_1", "token"),
            field_aad("ws", "cred_2", "token")
        );
    }
}
