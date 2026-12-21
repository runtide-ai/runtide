// SPDX-License-Identifier: Apache-2.0

//! Kubernetes `pods/exec` WebSocket transport: HTTPS upgrade, TLS verification, channel framing,
//! and exit-status mapping.

use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use futures_util::stream;
use rustls::pki_types::CertificateDer;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, mpsc, oneshot};
use url::Url;

use super::runtime::{
    PodExecChunk, PodExecProcess, PodExitFuture, PodOutputStream, PodRuntimeError,
};
use super::ws::{AsyncIo, WsConn, WsFrame, WsReader, WsWriter, accept_key, new_client_key};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_HEADER_BYTES: usize = 16 * 1024;
const OUTPUT_CHANNEL_CAPACITY: usize = 64;

/// Target of one Kubernetes exec WebSocket upgrade.
pub(in crate::sandbox) struct ExecEndpoint {
    /// Full `https://` or test-only `http://` exec URL.
    pub url: String,
    /// Bearer token for the Kubernetes API server.
    pub token: String,
    /// CA bundle used to verify `https` connections.
    pub ca_cert_file: Option<PathBuf>,
}

impl std::fmt::Debug for ExecEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExecEndpoint")
            .field("url", &self.url)
            .field("token", &"<redacted>")
            .field("ca_cert_file", &self.ca_cert_file)
            .finish()
    }
}

/// Connects to the API server and starts a Kubernetes exec stream.
pub(in crate::sandbox) async fn start_exec(
    endpoint: ExecEndpoint,
) -> Result<PodExecProcess, PodRuntimeError> {
    let url = Url::parse(&endpoint.url)
        .map_err(|_| PodRuntimeError::Message("invalid kubernetes exec URL".to_owned()))?;
    let stream = connect_stream(&url, endpoint.ca_cert_file.as_deref()).await?;
    let key = new_client_key()?;
    let conn = upgrade(stream, &url, &endpoint.token, &key).await?;
    let (output_tx, output_rx) = mpsc::channel(OUTPUT_CHANNEL_CAPACITY);
    let (exit_tx, exit_rx) = oneshot::channel();
    let (reader, writer) = conn.split();
    let writer = Arc::new(Mutex::new(writer));
    let (stdin_writer, mut stdin_reader) = tokio::io::duplex(64 * 1024);
    let stdin_task_writer = Arc::clone(&writer);
    tokio::spawn(async move {
        let mut buffer = [0u8; 8192];
        loop {
            match stdin_reader.read(&mut buffer).await {
                Ok(0) | Err(_) => return,
                Ok(read) => {
                    let mut guard = stdin_task_writer.lock().await;
                    if guard.write_channel(0, &buffer[..read]).await.is_err() {
                        return;
                    }
                }
            }
        }
    });
    tokio::spawn(exec_reader(reader, writer, output_tx, exit_tx));
    let output: PodOutputStream = Box::pin(stream::unfold(output_rx, |mut receiver| async move {
        receiver.recv().await.map(|item| (item, receiver))
    }));
    let exit: PodExitFuture = Box::pin(async move {
        exit_rx.await.unwrap_or_else(|_| {
            Err(PodRuntimeError::Message(
                "kubernetes exec stream closed before status".to_owned(),
            ))
        })
    });
    let stdin: Pin<Box<dyn AsyncWrite + Send>> = Box::pin(stdin_writer);
    Ok(PodExecProcess {
        output,
        exit,
        stdin: Some(stdin),
    })
}

async fn connect_stream(
    url: &Url,
    ca_cert_file: Option<&Path>,
) -> Result<Box<dyn AsyncIo>, PodRuntimeError> {
    let host = url
        .host_str()
        .ok_or_else(|| PodRuntimeError::Message("kubernetes exec URL has no host".to_owned()))?;
    let port = url
        .port_or_known_default()
        .ok_or_else(|| PodRuntimeError::Message("kubernetes exec URL has no port".to_owned()))?;
    let tcp = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect((host, port)))
        .await
        .map_err(|_| PodRuntimeError::TimedOut("kubernetes API connect timed out".to_owned()))?
        .map_err(|error| {
            PodRuntimeError::Message(format!("kubernetes API connect failed: {error}"))
        })?;
    match url.scheme() {
        "http" => Ok(Box::new(tcp)),
        "https" => {
            let ca_path = ca_cert_file.ok_or_else(|| {
                PodRuntimeError::Message(
                    "kubernetes API CA certificate file is required for https".to_owned(),
                )
            })?;
            let path_owned = ca_path.to_path_buf();
            let pem = tokio::fs::read_to_string(&path_owned)
                .await
                .map_err(|error| {
                    PodRuntimeError::Message(format!(
                        "read kubernetes CA certificate {:?}: {error}",
                        path_owned
                    ))
                })?;
            let certs = parse_pem_certificates(&pem)?;
            let mut roots = rustls::RootCertStore::empty();
            for cert in certs {
                roots.add(cert).map_err(|error| {
                    PodRuntimeError::Message(format!("invalid kubernetes CA certificate: {error}"))
                })?;
            }
            ma_tls::ensure_crypto_provider();
            #[allow(deprecated)]
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let config = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|_| {
                    PodRuntimeError::Message("rustls TLS protocol configuration failed".to_owned())
                })?
                .with_root_certificates(roots)
                .with_no_client_auth();
            let server_name =
                rustls::pki_types::ServerName::try_from(host.to_owned()).map_err(|_| {
                    PodRuntimeError::Message("invalid kubernetes API hostname".to_owned())
                })?;
            let tls = tokio_rustls::TlsConnector::from(Arc::new(config))
                .connect(server_name, tcp)
                .await
                .map_err(|error| {
                    PodRuntimeError::Message(format!(
                        "kubernetes API TLS handshake failed: {error}"
                    ))
                })?;
            Ok(Box::new(tls))
        }
        _ => Err(PodRuntimeError::Message(
            "kubernetes API URL must use https".to_owned(),
        )),
    }
}

fn parse_pem_certificates(pem: &str) -> Result<Vec<CertificateDer<'static>>, PodRuntimeError> {
    let mut certs = Vec::new();
    let mut collecting = false;
    let mut encoded = String::new();
    for line in pem.lines() {
        let line = line.trim();
        if line == "-----BEGIN CERTIFICATE-----" {
            collecting = true;
            encoded.clear();
        } else if line == "-----END CERTIFICATE-----" {
            if collecting {
                let der = base64::engine::general_purpose::STANDARD
                    .decode(encoded.as_bytes())
                    .map_err(|_| {
                        PodRuntimeError::Message(
                            "kubernetes CA certificate is not valid base64".to_owned(),
                        )
                    })?;
                certs.push(CertificateDer::from(der));
                collecting = false;
            }
        } else if collecting {
            encoded.push_str(line);
        }
    }
    if certs.is_empty() {
        return Err(PodRuntimeError::Message(
            "kubernetes CA certificate file contains no certificates".to_owned(),
        ));
    }
    Ok(certs)
}

async fn upgrade(
    mut io: Box<dyn AsyncIo>,
    url: &Url,
    token: &str,
    key: &str,
) -> Result<WsConn, PodRuntimeError> {
    let host = url
        .host_str()
        .ok_or_else(|| PodRuntimeError::Message("kubernetes exec URL has no host".to_owned()))?;
    let port = url
        .port_or_known_default()
        .ok_or_else(|| PodRuntimeError::Message("kubernetes exec URL has no port".to_owned()))?;
    let host_header = if port == 443 || port == 80 {
        host.to_owned()
    } else {
        format!("{host}:{port}")
    };
    let path = match url.query() {
        Some(query) => format!("{}?{query}", url.path()),
        None => url.path().to_owned(),
    };
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {host_header}\r\nAuthorization: Bearer {token}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: v4.channel.k8s.io\r\n\r\n"
    );
    io.write_all(request.as_bytes()).await.map_err(|error| {
        PodRuntimeError::Message(format!("kubernetes exec upgrade failed: {error}"))
    })?;
    io.flush().await.map_err(|error| {
        PodRuntimeError::Message(format!("kubernetes exec upgrade failed: {error}"))
    })?;
    let mut buffer = Vec::with_capacity(1024);
    loop {
        if let Some(index) = find_header_end(&buffer) {
            let headers = String::from_utf8_lossy(&buffer[..index]).into_owned();
            let leftover = buffer[index + 4..].to_vec();
            validate_upgrade(&headers, key)?;
            return Ok(WsConn::new(io, leftover));
        }
        if buffer.len() >= MAX_HEADER_BYTES {
            return Err(PodRuntimeError::Message(
                "kubernetes exec upgrade headers exceed the size limit".to_owned(),
            ));
        }
        let mut chunk = [0u8; 1024];
        let read = io.read(&mut chunk).await.map_err(|error| {
            PodRuntimeError::Message(format!("kubernetes exec upgrade failed: {error}"))
        })?;
        if read == 0 {
            return Err(PodRuntimeError::Message(
                "kubernetes exec connection closed during upgrade".to_owned(),
            ));
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

fn find_header_end(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|window| window == b"\r\n\r\n")
}

fn validate_upgrade(headers: &str, key: &str) -> Result<(), PodRuntimeError> {
    let mut lines = headers.split("\r\n");
    let status = lines.next().unwrap_or_default();
    if !status.contains(" 101 ") {
        return Err(PodRuntimeError::Message(
            "kubernetes exec upgrade was rejected by the API server".to_owned(),
        ));
    }
    let mut accept = None;
    let mut protocol = None;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim().to_ascii_lowercase();
        let value = value.trim();
        if name == "sec-websocket-accept" {
            accept = Some(value.to_owned());
        } else if name == "sec-websocket-protocol" {
            protocol = Some(value.to_owned());
        }
    }
    if accept.as_deref() != Some(accept_key(key).as_str()) {
        return Err(PodRuntimeError::Message(
            "kubernetes exec upgrade accept key did not match".to_owned(),
        ));
    }
    if protocol
        .as_deref()
        .is_some_and(|value| value != "v4.channel.k8s.io")
    {
        return Err(PodRuntimeError::Message(
            "kubernetes exec server selected an unsupported subprotocol".to_owned(),
        ));
    }
    Ok(())
}

enum ChannelPayload {
    Stdout(Vec<u8>),
    Stderr(Vec<u8>),
    Status(i64),
    Ignore,
}

async fn exec_reader(
    mut reader: WsReader,
    writer: Arc<Mutex<WsWriter>>,
    output: mpsc::Sender<Result<PodExecChunk, PodRuntimeError>>,
    exit: oneshot::Sender<Result<i64, PodRuntimeError>>,
) {
    let mut exit = Some(exit);
    let mut resolved = false;
    loop {
        match reader.read_frame().await {
            Ok(WsFrame::Binary(payload)) => match decode_channel_payload(&payload) {
                Ok(ChannelPayload::Stdout(bytes)) => {
                    if output.send(Ok(PodExecChunk::Stdout(bytes))).await.is_err() {
                        break;
                    }
                }
                Ok(ChannelPayload::Stderr(bytes)) => {
                    if output.send(Ok(PodExecChunk::Stderr(bytes))).await.is_err() {
                        break;
                    }
                }
                Ok(ChannelPayload::Ignore) => {}
                Ok(ChannelPayload::Status(code)) => {
                    if let Some(sender) = exit.take() {
                        let _ = sender.send(Ok(code));
                    }
                    resolved = true;
                    let _ = writer.lock().await.close().await;
                    break;
                }
                Err(error) => {
                    let _ = output.send(Err(error.clone())).await;
                    if let Some(sender) = exit.take() {
                        let _ = sender.send(Err(error));
                    }
                    resolved = true;
                    break;
                }
            },
            Ok(WsFrame::Ping(payload)) => {
                if writer.lock().await.pong(&payload).await.is_err() {
                    break;
                }
            }
            Ok(WsFrame::Pong) | Ok(WsFrame::Other) => {}
            Ok(WsFrame::Close) => break,
            Err(error) => {
                let _ = output.send(Err(error.clone())).await;
                if let Some(sender) = exit.take() {
                    let _ = sender.send(Err(error));
                }
                resolved = true;
                break;
            }
        }
    }
    if !resolved {
        let error =
            PodRuntimeError::Message("kubernetes exec stream closed before status".to_owned());
        if let Some(sender) = exit.take() {
            let _ = sender.send(Err(error.clone()));
        }
        let _ = output.send(Err(error)).await;
    }
}

fn decode_channel_payload(payload: &[u8]) -> Result<ChannelPayload, PodRuntimeError> {
    let Some((&channel, data)) = payload.split_first() else {
        return Ok(ChannelPayload::Ignore);
    };
    match channel {
        1 => Ok(ChannelPayload::Stdout(data.to_vec())),
        2 => Ok(ChannelPayload::Stderr(data.to_vec())),
        3 => Ok(ChannelPayload::Status(parse_exec_status(data)?)),
        _ => Ok(ChannelPayload::Ignore),
    }
}

/// Parses a Kubernetes `v4.channel.k8s.io` status JSON payload into an exit code.
pub(in crate::sandbox) fn parse_exec_status(data: &[u8]) -> Result<i64, PodRuntimeError> {
    let value: Value = serde_json::from_slice(data)
        .map_err(|_| PodRuntimeError::Message("kubernetes exec status was not JSON".to_owned()))?;
    match value.get("status").and_then(Value::as_str) {
        Some("Success") => Ok(0),
        Some("Failure") => {
            let causes = value
                .pointer("/details/causes")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            for cause in causes {
                if cause.get("reason").and_then(Value::as_str) == Some("ExitCode")
                    && let Some(code) = cause
                        .get("message")
                        .and_then(Value::as_str)
                        .and_then(|message| message.parse::<i64>().ok())
                {
                    return Ok(code);
                }
            }
            Ok(-1)
        }
        _ => Err(PodRuntimeError::Message(
            "kubernetes exec status payload is missing a status".to_owned(),
        )),
    }
}
