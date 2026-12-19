// SPDX-License-Identifier: Apache-2.0

//! Offline conformance tests for the ADR 0040 credential-injecting egress proxy.
//!
//! All tests use local loopback listeners, fake DNS resolvers, and local upstream transports.
//! They never require external network access, a Docker daemon, or fixed sleeps.

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    clippy::disallowed_methods
)]

#[path = "egress_proxy/container.rs"]
mod container;
#[path = "egress_proxy/protocol.rs"]
mod protocol;
#[path = "egress_proxy/tls_flow.rs"]
mod tls_flow;

use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use ma_worker::sandbox::{
    EgressConfig, EgressProxyIdentity, EgressProxySession, EgressResolveError, EgressResolver,
    EgressUpstream, UpstreamError, UpstreamRequest, UpstreamResponse,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

/// Global address returned by fake resolvers for allowed destinations.
fn global_ip() -> IpAddr {
    "93.184.216.34".parse().expect("global fixture ip")
}

fn identity(label: &str) -> EgressProxyIdentity {
    EgressProxyIdentity {
        worker_id: "worker-1".to_owned(),
        session_id: format!("session-{label}"),
        work_id: format!("work-{label}"),
        claim_generation: 7,
    }
}

fn config_with_https(host: &str) -> EgressConfig {
    let mut config = EgressConfig::default();
    config.allow_https(host).expect("allowlist entry");
    config
}

#[derive(Debug, Clone)]
enum ResolverAnswer {
    Addresses(Vec<IpAddr>),
    Empty,
    Timeout,
    Failed,
}

/// Fake proxy-side resolver with recorded calls and optional per-call answer sequences.
#[derive(Debug, Clone, Default)]
struct FakeResolver {
    answers: Arc<Mutex<BTreeMap<String, Vec<ResolverAnswer>>>>,
    calls: Arc<Mutex<Vec<(String, u16)>>>,
}

impl FakeResolver {
    fn new() -> Self {
        Self::default()
    }

    fn with(host: &str, answers: Vec<ResolverAnswer>) -> Self {
        let resolver = Self::new();
        resolver
            .answers
            .lock()
            .expect("answers lock")
            .insert(host.to_owned(), answers);
        resolver
    }

    fn set(&self, host: &str, answers: Vec<ResolverAnswer>) {
        self.answers
            .lock()
            .expect("answers lock")
            .insert(host.to_owned(), answers);
    }

    fn calls(&self) -> Vec<(String, u16)> {
        self.calls.lock().expect("calls lock").clone()
    }
}

#[async_trait]
impl EgressResolver for FakeResolver {
    async fn resolve(
        &self,
        host: &str,
        port: u16,
        _timeout: Duration,
    ) -> Result<Vec<IpAddr>, EgressResolveError> {
        self.calls
            .lock()
            .expect("calls lock")
            .push((host.to_owned(), port));
        let mut answers = self.answers.lock().expect("answers lock");
        let Some(list) = answers.get_mut(host) else {
            return Err(EgressResolveError::Failed);
        };
        if list.is_empty() {
            return Err(EgressResolveError::Failed);
        }
        let answer = if list.len() > 1 {
            list.remove(0)
        } else {
            list[0].clone()
        };
        match answer {
            ResolverAnswer::Addresses(addresses) => Ok(addresses),
            ResolverAnswer::Empty => Ok(Vec::new()),
            ResolverAnswer::Timeout => Err(EgressResolveError::TimedOut),
            ResolverAnswer::Failed => Err(EgressResolveError::Failed),
        }
    }
}

/// Cloneable snapshot of a forwarded upstream request.
#[derive(Debug, Clone)]
struct RecordedRequest {
    host: String,
    port: u16,
    https: bool,
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    pinned: Vec<IpAddr>,
}

impl RecordedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    fn header_values(&self, name: &str) -> Vec<&str> {
        self.headers
            .iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
            .collect()
    }
}

/// Recording upstream fake with configurable response or error.
#[derive(Debug, Clone)]
struct RecordingUpstream {
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    response: Arc<Mutex<Result<UpstreamResponse, UpstreamError>>>,
}

impl RecordingUpstream {
    fn responding(status: u16, headers: Vec<(String, String)>, body: &[u8]) -> Self {
        Self {
            requests: Arc::new(Mutex::new(Vec::new())),
            response: Arc::new(Mutex::new(Ok(UpstreamResponse {
                status,
                headers,
                body: body.to_vec(),
            }))),
        }
    }

    fn failing(error: UpstreamError) -> Self {
        Self {
            requests: Arc::new(Mutex::new(Vec::new())),
            response: Arc::new(Mutex::new(Err(error))),
        }
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        self.requests.lock().expect("requests lock").clone()
    }
}

#[async_trait]
impl EgressUpstream for RecordingUpstream {
    async fn send(&self, request: UpstreamRequest) -> Result<UpstreamResponse, UpstreamError> {
        self.requests
            .lock()
            .expect("requests lock")
            .push(RecordedRequest {
                host: request.host,
                port: request.port,
                https: request.https,
                method: request.method,
                path: request.path,
                headers: request.headers,
                body: request.body,
                pinned: request.pinned,
            });
        self.response.lock().expect("response lock").clone()
    }
}

async fn start_proxy(
    label: &str,
    config: EgressConfig,
    resolver: FakeResolver,
    upstream: RecordingUpstream,
) -> (Arc<EgressProxySession>, SocketAddr) {
    let proxy = EgressProxySession::new_with_dependencies(
        identity(label),
        config,
        Arc::new(resolver),
        Arc::new(upstream),
    )
    .expect("proxy session");
    let addr = proxy
        .start_on(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("proxy listener");
    let proxy = Arc::new(proxy);
    (proxy, addr)
}

#[derive(Debug, Clone)]
struct TestResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl TestResponse {
    fn body_text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

fn parse_response(raw: &[u8]) -> TestResponse {
    let Some(split) = raw.windows(4).position(|window| window == b"\r\n\r\n") else {
        panic!("response head missing: {}", String::from_utf8_lossy(raw));
    };
    let head = std::str::from_utf8(&raw[..split]).expect("utf8 response head");
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or_default();
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .expect("status code");
    let headers: Vec<(String, String)> = lines
        .filter_map(|line| {
            line.split_once(':')
                .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_owned()))
        })
        .collect();
    TestResponse {
        status,
        headers,
        body: raw[split + 4..].to_vec(),
    }
}

async fn read_to_end(stream: &mut TcpStream) -> Vec<u8> {
    let mut buffer = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut buffer)).await;
    match read {
        Ok(Ok(_)) => buffer,
        Ok(Err(error)) => panic!("read failed: {error}"),
        Err(_) => buffer,
    }
}

async fn connect_proxy_response(proxy: SocketAddr, host: &str, port: u16) -> TestResponse {
    let mut stream = TcpStream::connect(proxy).await.expect("connect proxy");
    let request = format!("CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\n\r\n");
    stream
        .write_all(request.as_bytes())
        .await
        .expect("write connect");
    stream.flush().await.expect("flush connect");
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let read = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut chunk))
            .await
            .expect("connect response timeout")
            .expect("connect response read");
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if buffer.windows(4).any(|window| window == b"\r\n\r\n")
            && (buffer.starts_with(b"HTTP/1.1 4")
                || buffer.starts_with(b"HTTP/1.1 5")
                || buffer.starts_with(b"HTTP/1.1 3"))
        {
            // Denial/redirect responses carry Content-Length and close; keep reading until EOF.
        }
    }
    parse_response(&buffer)
}

async fn plain_response(proxy: SocketAddr, raw_request: &[u8]) -> Option<TestResponse> {
    let mut stream = TcpStream::connect(proxy).await.expect("connect proxy");
    stream.write_all(raw_request).await.expect("write request");
    stream.flush().await.expect("flush request");
    let raw = read_to_end(&mut stream).await;
    if raw.is_empty() {
        None
    } else {
        Some(parse_response(&raw))
    }
}

fn tls_client_config(ca_der: Vec<u8>) -> ClientConfig {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from(ca_der))
        .expect("add proxy CA root");
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("tls versions")
        .with_root_certificates(roots)
        .with_no_client_auth()
}

fn server_config(cert_der: Vec<u8>, key_der: Vec<u8>) -> ServerConfig {
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("tls versions")
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(cert_der)],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_der)),
        )
        .expect("server cert")
}

/// Performs a CONNECT then TLS request through `proxy` using the proxy's public CA.
async fn tls_request(
    proxy: SocketAddr,
    ca_der: Vec<u8>,
    sni: &str,
    target_host: &str,
    target_port: u16,
    raw_http_request: &[u8],
) -> Result<TestResponse, String> {
    let mut stream = TcpStream::connect(proxy)
        .await
        .map_err(|error| error.to_string())?;
    let connect = format!(
        "CONNECT {target_host}:{target_port} HTTP/1.1\r\nHost: {target_host}:{target_port}\r\n\r\n"
    );
    stream
        .write_all(connect.as_bytes())
        .await
        .map_err(|error| error.to_string())?;
    stream.flush().await.map_err(|error| error.to_string())?;
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        let read = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut byte))
            .await
            .map_err(|_| "connect timeout".to_owned())?
            .map_err(|error| error.to_string())?;
        if read == 0 {
            return Err("proxy closed during CONNECT".to_owned());
        }
        head.push(byte[0]);
        if head.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let head_text = String::from_utf8_lossy(&head);
    if !head_text.starts_with("HTTP/1.1 200") {
        return Err(format!("connect rejected: {}", head_text.trim()));
    }
    let connector = TlsConnector::from(Arc::new(tls_client_config(ca_der)));
    let server_name = ServerName::try_from(sni.to_owned()).map_err(|error| error.to_string())?;
    let mut tls = tokio::time::timeout(
        Duration::from_secs(5),
        connector.connect(server_name, stream),
    )
    .await
    .map_err(|_| "tls handshake timeout".to_owned())?
    .map_err(|error| error.to_string())?;
    tls.write_all(raw_http_request)
        .await
        .map_err(|error| error.to_string())?;
    tls.flush().await.map_err(|error| error.to_string())?;
    let mut raw = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), tls.read_to_end(&mut raw)).await;
    if raw.is_empty() {
        return Err("empty TLS response".to_owned());
    }
    Ok(parse_response(&raw))
}
