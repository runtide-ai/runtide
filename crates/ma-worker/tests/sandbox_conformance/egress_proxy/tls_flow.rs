// SPDX-License-Identifier: Apache-2.0

//! TLS interception, SNI/Host validation, header sanitization/injection, upstream TLS, and
//! metadata-only logging tests.

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine;
use ma_worker::sandbox::{
    CredentialBinding, EgressProxySession, EgressUpstream, ReqwestUpstream, UpstreamError,
    UpstreamRequest, UpstreamResponse, basic_authorization_secret,
};
use secrecy::SecretString;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;

use super::{
    FakeResolver, RecordingUpstream, ResolverAnswer, config_with_https, global_ip, identity,
    server_config, start_proxy, tls_request,
};

const TEST_CA_B64: &str = "MIIBizCCATCgAwIBAgIUCggVtA/b90IOU5Ru1K6WuDqn/pQwCgYIKoZIzj0EAwIwIzEhMB8GA1UEAwwYUnVudGlkZSBUZXN0IFVwc3RyZWFtIENBMB4XDTI2MTIxOTA5MzQxOVoXDTM2MTIxNjA5MzQxOVowIzEhMB8GA1UEAwwYUnVudGlkZSBUZXN0IFVwc3RyZWFtIENBMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEGNWrjHIYDAFySegB4y4x/A8aS8aW3X1XXBlxc1ix9IL5wfO431U0v4FkQEDws1nnNWyN0Hl8DLI+qi0cllPYH6NCMEAwHQYDVR0OBBYEFG59ylMi2oRIWDBkERDN9PWUR8spMA8GA1UdEwEB/wQFMAMBAf8wDgYDVR0PAQH/BAQDAgEGMAoGCCqGSM49BAMCA0kAMEYCIQC/vDr640FGpVa6V1txaQAjuubkSoVJw4ZrXjPCQvkBsgIhAIDKVVosC66ZQw91j5Ds386WTR/7XmG4PNIN7CJj/2CB";
const TEST_SERVER_B64: &str = "MIIBkzCCATigAwIBAgIUPObVv7MFBi/JuoA4XdOm5NW+maMwCgYIKoZIzj0EAwIwIzEhMB8GA1UEAwwYUnVudGlkZSBUZXN0IFVwc3RyZWFtIENBMB4XDTI2MTIxOTA5MzkwOVoXDTI3MTIxOTA5MzkwOVowGzEZMBcGA1UEAwwQYXBpLmV4YW1wbGUudGVzdDBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABHbB+x6/Q1M3G4Q5xyyr1aU+xJ3UECqzVu2Gx27ACZBd/RYm0ict7665l9+5EXsavA9IZiYykuMoM1rV/TDThcejUjBQMBsGA1UdEQQUMBKCEGFwaS5leGFtcGxlLnRlc3QwEwYDVR0lBAwwCgYIKwYBBQUHAwEwDgYDVR0PAQH/BAQDAgeAMAwGA1UdEwEB/wQCMAAwCgYIKoZIzj0EAwIDSQAwRgIhAJSPrgMFOIHjHZqf2KtlipduByKPkscNg6+iO/YLHgG5AiEA8rnRpAc8cpVPGcRyvFswJTLX6BFS1dHquapxT8HhRkY=";
const TEST_KEY_B64: &str = "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgmUWVJxiZX/XK4Xz0aw6cIsT35xTfqm950GLiYZBfsVOhRANCAAR2wfsev0NTNxuEOccsq9WlPsSd1BAqs1bthsduwAmQXf0WJtInLe+uuZffuRF7GrwPSGYmMpLjKDNa1f0w04XH";

fn decode_fixture(value: &str) -> Vec<u8> {
    base64::engine::general_purpose::STANDARD
        .decode(value)
        .expect("fixture base64")
}

fn tls_server_config() -> rustls::ServerConfig {
    server_config(
        decode_fixture(TEST_SERVER_B64),
        decode_fixture(TEST_KEY_B64),
    )
}

async fn read_request_record<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
) -> Result<Vec<u8>, io::Error> {
    let mut raw = Vec::new();
    let mut content_length = 0usize;
    loop {
        let mut line = Vec::new();
        let read = reader.read_until(b'\n', &mut line).await?;
        if read == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "eof"));
        }
        raw.extend_from_slice(&line);
        if line == b"\r\n" {
            break;
        }
        let text = String::from_utf8_lossy(&line);
        if let Some((name, value)) = text.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            content_length = value.trim().parse().unwrap_or(0);
        }
    }
    if content_length > 0 {
        let mut body = vec![0u8; content_length];
        reader.read_exact(&mut body).await?;
        raw.extend_from_slice(&body);
    }
    Ok(raw)
}

type RecordedTlsRequests = Arc<Mutex<Vec<Vec<u8>>>>;

fn spawn_tls_upstream() -> (SocketAddr, RecordedTlsRequests, JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind upstream");
    listener.set_nonblocking(true).expect("nonblocking");
    let addr = listener.local_addr().expect("upstream addr");
    let listener = TcpListener::from_std(listener).expect("tokio listener");
    let records = Arc::new(Mutex::new(Vec::new()));
    let record_clone = Arc::clone(&records);
    let acceptor = TlsAcceptor::from(Arc::new(tls_server_config()));
    let handle = tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                break;
            };
            let acceptor = acceptor.clone();
            let records = Arc::clone(&record_clone);
            tokio::spawn(async move {
                let Ok(tls) = acceptor.accept(tcp).await else {
                    return;
                };
                let (read_half, mut write_half) = tokio::io::split(tls);
                let mut reader = BufReader::new(read_half);
                let Ok(record) = read_request_record(&mut reader).await else {
                    return;
                };
                records.lock().expect("records").push(record);
                let _ = write_half
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nX-Upstream: yes\r\nContent-Length: 11\r\nConnection: close\r\n\r\nupstream-ok",
                    )
                    .await;
                let _ = write_half.flush().await;
            });
        }
    });
    (addr, records, handle)
}

#[derive(Debug)]
struct LocalTlsUpstream {
    local_addr: SocketAddr,
    ca_der: Vec<u8>,
}

#[async_trait]
impl EgressUpstream for LocalTlsUpstream {
    async fn send(&self, request: UpstreamRequest) -> Result<UpstreamResponse, UpstreamError> {
        let certificate =
            reqwest::Certificate::from_der(&self.ca_der).map_err(|_| UpstreamError::Request)?;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .add_root_certificate(certificate)
            .resolve_to_addrs(&request.host, &[self.local_addr])
            .build()
            .map_err(|_| UpstreamError::Request)?;
        let url = format!(
            "https://{}:{}{}",
            request.host,
            self.local_addr.port(),
            request.path
        );
        let method = reqwest::Method::from_bytes(request.method.as_bytes())
            .map_err(|_| UpstreamError::Request)?;
        let mut builder = client.request(method, url).body(request.body);
        for (name, value) in &request.headers {
            if name.eq_ignore_ascii_case("host") {
                continue;
            }
            builder = builder.header(name, value);
        }
        let response = builder.send().await.map_err(|error| {
            if error.is_timeout() {
                UpstreamError::Timeout
            } else {
                UpstreamError::Connect
            }
        })?;
        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .filter_map(|(name, value)| {
                value
                    .to_str()
                    .ok()
                    .map(|text| (name.as_str().to_owned(), text.to_owned()))
            })
            .collect();
        let body = response
            .bytes()
            .await
            .map_err(|_| UpstreamError::Connect)?
            .to_vec();
        Ok(UpstreamResponse {
            status,
            headers,
            body,
        })
    }
}

#[tokio::test]
async fn tls_proxy_injects_authorization_and_strips_client_credentials_and_hop_headers() {
    let resolver = FakeResolver::with(
        "api.example.test",
        vec![ResolverAnswer::Addresses(vec![global_ip()])],
    );
    let upstream = RecordingUpstream::responding(200, vec![], b"response-body");
    let (proxy, addr) = start_proxy(
        "inject-auth",
        config_with_https("api.example.test"),
        resolver,
        upstream.clone(),
    )
    .await;
    let binding = CredentialBinding::authorization("git:resource").expect("binding");
    let injected = basic_authorization_secret("x-access-token", "synthetic-git-token");
    proxy
        .register_credential("api.example.test", 443, binding, injected.clone())
        .expect("register");
    let ca = proxy.ca_der().expect("ca der");
    let response = tls_request(
        addr,
        ca,
        "api.example.test",
        "api.example.test",
        443,
        b"GET /repo/info/refs?service=git-upload-pack HTTP/1.1\r\nHost: api.example.test\r\nAuthorization: Bearer attacker\r\nProxy-Authorization: Basic attacker\r\nCookie: sid=attacker\r\nX-Session-Id: other-session\r\nX-Forwarded-User: other\r\nConnection: close, X-Hop\r\nX-Hop: drop-me\r\nX-Keep: yes\r\n\r\n",
    )
    .await
    .expect("tls request");
    assert_eq!(response.status, 200);
    assert_eq!(response.body_text(), "response-body");
    let requests = upstream.requests();
    assert_eq!(requests.len(), 1);
    let forwarded = &requests[0];
    assert_eq!(
        forwarded.header("authorization"),
        Some(injected.expose_secret_for_test())
    );
    assert_eq!(forwarded.header_values("authorization").len(), 1);
    assert_eq!(forwarded.header("x-keep"), Some("yes"));
    for stripped in [
        "proxy-authorization",
        "cookie",
        "x-session-id",
        "x-forwarded-user",
        "x-hop",
        "connection",
    ] {
        assert!(
            forwarded.header(stripped).is_none(),
            "{stripped} must be stripped"
        );
    }
    assert_eq!(forwarded.host, "api.example.test");
    assert_eq!(forwarded.port, 443);
    assert!(forwarded.https);
    assert_eq!(forwarded.path, "/repo/info/refs?service=git-upload-pack");
    proxy.shutdown().await.expect("shutdown");
}

trait SecretTestExt {
    fn expose_secret_for_test(&self) -> &str;
}

impl SecretTestExt for SecretString {
    fn expose_secret_for_test(&self) -> &str {
        use secrecy::ExposeSecret;
        self.expose_secret()
    }
}

#[tokio::test]
async fn tls_proxy_replaces_configured_injection_header_instead_of_appending() {
    let resolver = FakeResolver::with(
        "api.example.test",
        vec![ResolverAnswer::Addresses(vec![global_ip()])],
    );
    let upstream = RecordingUpstream::responding(200, vec![], b"ok");
    let (proxy, addr) = start_proxy(
        "inject-replace",
        config_with_https("api.example.test"),
        resolver,
        upstream.clone(),
    )
    .await;
    let binding = CredentialBinding::new("api-token", "X-Api-Key").expect("binding");
    let secret = SecretString::from("synthetic-api-key".to_owned());
    proxy
        .register_credential("api.example.test", 443, binding, secret)
        .expect("register");
    let ca = proxy.ca_der().expect("ca der");
    let response = tls_request(
        addr,
        ca,
        "api.example.test",
        "api.example.test",
        443,
        b"GET /v1 HTTP/1.1\r\nHost: api.example.test\r\nX-Api-Key: attacker-value\r\nAuthorization: Bearer attacker\r\n\r\n",
    )
    .await
    .expect("tls request");
    assert_eq!(response.status, 200);
    let requests = upstream.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].header_values("x-api-key"),
        vec!["synthetic-api-key"]
    );
    assert!(requests[0].header("authorization").is_none());
    proxy.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn tls_proxy_denies_when_credentials_are_unavailable_without_upstream_contact() {
    let resolver = FakeResolver::with(
        "api.example.test",
        vec![ResolverAnswer::Addresses(vec![global_ip()])],
    );
    let upstream = RecordingUpstream::responding(200, vec![], b"must not be reached");
    let (proxy, addr) = start_proxy(
        "credential-unavailable",
        config_with_https("api.example.test"),
        resolver,
        upstream.clone(),
    )
    .await;
    let binding = CredentialBinding::authorization("git:resource").expect("binding");
    proxy
        .register_credential(
            "api.example.test",
            443,
            binding,
            SecretString::from("synthetic-token".to_owned()),
        )
        .expect("register");
    proxy.clear_credentials();
    let ca = proxy.ca_der().expect("ca der");
    let response = tls_request(
        addr,
        ca,
        "api.example.test",
        "api.example.test",
        443,
        b"GET / HTTP/1.1\r\nHost: api.example.test\r\nAuthorization: Bearer attacker\r\n\r\n",
    )
    .await
    .expect("tls response");
    assert_eq!(response.status, 403);
    assert!(response.body_text().contains("credential_unavailable"));
    assert!(!response.body_text().contains("synthetic-token"));
    assert!(
        upstream.requests().is_empty(),
        "credential resolution failure must not contact upstream"
    );
    proxy.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn tls_proxy_rejects_sni_and_host_mismatches_before_upstream_contact() {
    let resolver = FakeResolver::with(
        "api.example.test",
        vec![ResolverAnswer::Addresses(vec![global_ip()])],
    );
    let upstream = RecordingUpstream::responding(200, vec![], b"ok");
    let (proxy, addr) = start_proxy(
        "sni-host",
        config_with_https("api.example.test"),
        resolver,
        upstream.clone(),
    )
    .await;
    let ca = proxy.ca_der().expect("ca der");

    let sni_mismatch = tls_request(
        addr,
        ca.clone(),
        "other.example.test",
        "api.example.test",
        443,
        b"GET / HTTP/1.1\r\nHost: api.example.test\r\n\r\n",
    )
    .await;
    assert!(
        sni_mismatch.is_err(),
        "SNI mismatch must fail the TLS handshake"
    );

    for host_header in [
        "other.example.test",
        "api.example.test:8443",
        "evil.example.test",
    ] {
        let request = format!("GET / HTTP/1.1\r\nHost: {host_header}\r\n\r\n");
        let response = tls_request(
            addr,
            ca.clone(),
            "api.example.test",
            "api.example.test",
            443,
            request.as_bytes(),
        )
        .await
        .expect("tls response");
        assert_eq!(response.status, 403, "Host: {host_header}");
        assert!(response.body_text().contains("host_mismatch"));
    }
    let missing_host = tls_request(
        addr,
        ca.clone(),
        "api.example.test",
        "api.example.test",
        443,
        b"GET / HTTP/1.1\r\nX-Test: missing-host\r\n\r\n",
    )
    .await
    .expect("tls response");
    assert_eq!(missing_host.status, 400);
    assert!(upstream.requests().is_empty());
    proxy.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn local_https_upstream_round_trip_uses_proxy_ca_and_injected_header() {
    let (upstream_addr, records, upstream_task) = spawn_tls_upstream();
    let resolver = FakeResolver::with(
        "api.example.test",
        vec![ResolverAnswer::Addresses(vec![global_ip()])],
    );
    let transport = LocalTlsUpstream {
        local_addr: upstream_addr,
        ca_der: decode_fixture(TEST_CA_B64),
    };
    let proxy = EgressProxySession::new_with_dependencies(
        identity("local-https"),
        config_with_https("api.example.test"),
        Arc::new(resolver),
        Arc::new(transport),
    )
    .expect("proxy");
    let addr = proxy
        .start_on(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("start");
    let binding = CredentialBinding::authorization("git:resource").expect("binding");
    let injected = basic_authorization_secret("x-access-token", "synthetic-tls-token");
    proxy
        .register_credential("api.example.test", 443, binding, injected.clone())
        .expect("register");
    let ca = proxy.ca_der().expect("ca der");
    let response = tls_request(
        addr,
        ca.clone(),
        "api.example.test",
        "api.example.test",
        443,
        b"GET /repo HTTP/1.1\r\nHost: api.example.test\r\nCookie: attacker\r\n\r\n",
    )
    .await
    .expect("tls request");
    assert_eq!(response.status, 200);
    assert_eq!(response.body_text(), "upstream-ok");
    assert!(
        response
            .headers
            .iter()
            .any(|(name, value)| name == "x-upstream" && value == "yes"),
        "upstream response headers are forwarded: {:?}",
        response.headers
    );
    let recorded = records.lock().expect("records").clone();
    assert_eq!(recorded.len(), 1);
    let raw = String::from_utf8_lossy(&recorded[0]).to_ascii_lowercase();
    assert!(raw.contains("authorization: basic "));
    assert!(!raw.contains("cookie:"));
    assert!(!raw.contains("attacker"));
    for target in ["/a/../b", "/%2e%2e/admin", "/a%2fb"] {
        let request = format!("GET {target} HTTP/1.1\r\nHost: api.example.test\r\n\r\n");
        let response = tls_request(
            addr,
            ca.clone(),
            "api.example.test",
            "api.example.test",
            443,
            request.as_bytes(),
        )
        .await
        .expect("ambiguous path response");
        assert_eq!(response.status, 400, "target {target}");
        assert!(response.body_text().contains("ambiguous_path"), "{target}");
    }
    let trailer_request = "POST /repo HTTP/1.1\r\nHost: api.example.test\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\ntrailer: x\r\n\r\n";
    let trailer_response = tls_request(
        addr,
        ca.clone(),
        "api.example.test",
        "api.example.test",
        443,
        trailer_request.as_bytes(),
    )
    .await
    .expect("trailer rejection response");
    assert_eq!(trailer_response.status, 400);
    assert_eq!(records.lock().expect("records").len(), 1);
    proxy.shutdown().await.expect("shutdown");
    upstream_task.abort();
}

#[tokio::test]
async fn production_upstream_does_not_follow_redirects_and_pins_host() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind plain upstream");
    let addr = listener.local_addr().expect("addr");
    let connections = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&connections);
    let recorded_hosts = Arc::new(Mutex::new(Vec::new()));
    let host_log = Arc::clone(&recorded_hosts);
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            let host_log = Arc::clone(&host_log);
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut byte = [0u8; 1];
                while stream.read_exact(&mut byte).await.is_ok() {
                    head.push(byte[0]);
                    if head.ends_with(b"\r\n\r\n") {
                        break;
                    }
                }
                let text = String::from_utf8_lossy(&head).into_owned();
                host_log.lock().expect("hosts").push(text);
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1/elsewhere\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                let _ = stream.flush().await;
            });
        }
    });
    let response = ReqwestUpstream
        .send(UpstreamRequest {
            host: "api.example.test".to_owned(),
            port: addr.port(),
            https: false,
            method: "GET".to_owned(),
            path: "/start".to_owned(),
            headers: Vec::new(),
            body: Vec::new(),
            pinned: vec![IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)],
            connect_timeout: Duration::from_secs(1),
            request_timeout: Duration::from_secs(2),
            max_response_bytes: 1024,
        })
        .await
        .expect("upstream response");
    assert_eq!(response.status, 302);
    assert_eq!(
        connections.load(Ordering::SeqCst),
        1,
        "redirect must not be followed"
    );
    let hosts = recorded_hosts.lock().expect("hosts").clone();
    assert!(
        hosts[0]
            .to_ascii_lowercase()
            .contains("host: api.example.test")
    );
    server.abort();
}

#[tokio::test]
async fn production_upstream_rejects_untrusted_tls_certificates() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind tls upstream");
    listener.set_nonblocking(true).expect("nonblocking");
    let addr = listener.local_addr().expect("addr");
    let listener = TcpListener::from_std(listener).expect("tokio listener");
    let acceptor = TlsAcceptor::from(Arc::new(tls_server_config()));
    let server = tokio::spawn(async move {
        if let Ok((tcp, _)) = listener.accept().await {
            let _ = acceptor.accept(tcp).await;
        }
    });
    let result = ReqwestUpstream
        .send(UpstreamRequest {
            host: "api.example.test".to_owned(),
            port: addr.port(),
            https: true,
            method: "GET".to_owned(),
            path: "/".to_owned(),
            headers: Vec::new(),
            body: Vec::new(),
            pinned: vec![IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)],
            connect_timeout: Duration::from_secs(1),
            request_timeout: Duration::from_secs(2),
            max_response_bytes: 1024,
        })
        .await;
    assert!(
        matches!(result, Err(UpstreamError::Connect)),
        "untrusted upstream TLS must fail verification: {result:?}"
    );
    server.abort();
}

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

impl io::Write for LogBuffer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("log buffer").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuffer {
    type Writer = LogBuffer;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[tokio::test(flavor = "current_thread")]
async fn proxy_logs_only_metadata_and_never_headers_bodies_or_tokens() {
    let log_buffer = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(log_buffer.clone())
        .with_ansi(false)
        .finish();
    let _ = tracing::subscriber::set_global_default(subscriber);
    let resolver = FakeResolver::with(
        "api.example.test",
        vec![ResolverAnswer::Addresses(vec![global_ip()])],
    );
    let upstream = RecordingUpstream::responding(200, vec![], b"upstream-body-secret-marker");
    let (proxy, addr) = start_proxy(
        "log-redaction",
        config_with_https("api.example.test"),
        resolver,
        upstream,
    )
    .await;
    let binding = CredentialBinding::authorization("git:resource").expect("binding");
    proxy
        .register_credential(
            "api.example.test",
            443,
            binding,
            SecretString::from("Bearer default-secret-token".to_owned()),
        )
        .expect("register");
    let ca = proxy.ca_der().expect("ca der");
    let response = tls_request(
        addr,
        ca,
        "api.example.test",
        "api.example.test",
        443,
        b"POST /log?token=query-secret-marker HTTP/1.1\r\nHost: api.example.test\r\nX-Custom: header-secret-marker\r\nCookie: cookie-secret-marker\r\nContent-Length: 18\r\n\r\nbody-secret-marker",
    )
    .await
    .expect("tls request");
    assert_eq!(response.status, 200);
    proxy.shutdown().await.expect("shutdown");
    tokio::task::yield_now().await;
    let raw_logs = String::from_utf8_lossy(&log_buffer.0.lock().expect("log").clone()).into_owned();
    let logs = raw_logs
        .lines()
        .filter(|line| line.contains("session-log-redaction"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(!logs.contains("default-secret-token"), "{logs}");
    assert!(!logs.contains("query-secret-marker"), "{logs}");
    assert!(!logs.contains("header-secret-marker"), "{logs}");
    assert!(!logs.contains("cookie-secret-marker"), "{logs}");
    assert!(!logs.contains("body-secret-marker"), "{logs}");
    assert!(!logs.contains("upstream-body-secret-marker"), "{logs}");
    assert!(!logs.contains("Authorization"), "{logs}");
    assert!(!logs.contains("X-Custom"), "{logs}");
    assert!(logs.contains("api.example.test"), "{logs}");
    assert!(logs.contains("egress exchange"), "{logs}");
    assert!(logs.contains("status=200"), "{logs}");
    assert!(logs.contains("denial_reason=\"none\""), "{logs}");
}
