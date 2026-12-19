// SPDX-License-Identifier: Apache-2.0

//! Request tracing with a minimal OTLP/HTTP JSON span exporter.
//!
//! When `MA_OTEL_EXPORTER_OTLP_ENDPOINT` is unset no exporter task is started
//! and no network traffic occurs. When set, spans are sampled, queued through
//! a bounded non-blocking channel, batched, and POSTed to `<endpoint>/v1/traces`
//! using the OTLP/HTTP JSON encoding. Dropped spans under backpressure are
//! counted rather than blocking request handling; shutdown flushes pending
//! batches with a caller-supplied timeout.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use secrecy::SecretString;
use serde_json::{Map, Value, json};
use time::OffsetDateTime;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::logging::is_sensitive_field;

const OTEL_QUEUE_CAPACITY: usize = 1024;
const OTEL_BATCH_MAX: usize = 64;
const OTEL_FLUSH_INTERVAL: Duration = Duration::from_secs(2);
const OTEL_REQUEST_TIMEOUT: Duration = Duration::from_secs(3);
const REDACTED: &str = "<redacted>";

/// Runtime settings for request observability.
#[derive(Clone)]
pub struct ObservabilitySettings {
    /// Optional bearer token protecting `/metrics`.
    pub metrics_token: Option<SecretString>,
    /// Optional OTLP/HTTP endpoint; spans are not exported when unset.
    pub otel_endpoint: Option<String>,
    /// `service.name` resource attribute on exported spans.
    pub service_name: String,
    /// Sampling fraction in `0.0..=1.0`.
    pub sample_rate: f64,
}

impl fmt::Debug for ObservabilitySettings {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ObservabilitySettings")
            .field(
                "metrics_token",
                &self.metrics_token.as_ref().map(|_| REDACTED),
            )
            .field("otel_endpoint", &self.otel_endpoint)
            .field("service_name", &self.service_name)
            .field("sample_rate", &self.sample_rate)
            .finish()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct SpanData {
    trace_id: String,
    span_id: String,
    parent_span_id: Option<String>,
    name: String,
    start_unix_nanos: u64,
    end_unix_nanos: u64,
    attributes: Vec<(String, Value)>,
    status_code: u8,
}

/// In-progress request span that records attributes and exports on finish.
pub(crate) struct RequestSpan {
    exporter: Arc<OtelExporter>,
    trace_id: String,
    span_id: String,
    name: String,
    start_unix_nanos: u64,
    attributes: Vec<(String, Value)>,
}

impl fmt::Debug for RequestSpan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RequestSpan")
            .field("trace_id", &self.trace_id)
            .field("span_id", &self.span_id)
            .field("name", &self.name)
            .finish()
    }
}

impl RequestSpan {
    /// Finishes the span and enqueues it without blocking.
    pub(crate) fn finish(mut self, status: u16, duration: Duration) {
        let elapsed_nanos = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        self.attributes
            .push(("http.response.status_code".to_owned(), json!(status)));
        self.attributes.push((
            "http.server.request.duration_ms".to_owned(),
            json!(duration.as_millis().min(u128::from(u64::MAX)) as u64),
        ));
        let span = SpanData {
            trace_id: self.trace_id,
            span_id: self.span_id,
            parent_span_id: None,
            name: self.name,
            start_unix_nanos: self.start_unix_nanos,
            end_unix_nanos: self.start_unix_nanos.saturating_add(elapsed_nanos),
            attributes: self.attributes,
            status_code: if status >= 400 { 2 } else { 1 },
        };
        let _ = self.exporter.try_enqueue(span);
    }
}

struct GlobalObservability {
    metrics_token: Option<SecretString>,
    sample_rate: f64,
    exporter: Option<Arc<OtelExporter>>,
}

#[allow(clippy::disallowed_types)]
static GLOBAL: std::sync::OnceLock<GlobalObservability> = std::sync::OnceLock::new();

/// Initializes process-wide observability from typed config.
///
/// Calling this more than once keeps the first configuration and returns
/// `Ok(())`; startup calls it exactly once.
pub fn init(settings: &ObservabilitySettings) -> Result<(), String> {
    if GLOBAL.get().is_some() {
        return Ok(());
    }
    if !settings.sample_rate.is_finite() || !(0.0..=1.0).contains(&settings.sample_rate) {
        return Err("OTEL sample rate must be between 0.0 and 1.0".to_owned());
    }
    let exporter = match settings
        .otel_endpoint
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(endpoint) => Some(OtelExporter::start(
            normalize_otlp_endpoint(endpoint),
            settings.service_name.clone(),
        )?),
        None => None,
    };
    let global = GlobalObservability {
        metrics_token: settings.metrics_token.clone(),
        sample_rate: settings.sample_rate,
        exporter,
    };
    let _ = GLOBAL.set(global);
    Ok(())
}

/// Returns the optional `/metrics` bearer token.
#[must_use]
pub(crate) fn metrics_token() -> Option<SecretString> {
    GLOBAL.get().and_then(|global| global.metrics_token.clone())
}

/// Starts a sampled request span when the exporter is configured.
pub(crate) fn start_request_span(
    method: &str,
    path: &str,
    request_id: Option<&str>,
) -> Option<RequestSpan> {
    let global = GLOBAL.get()?;
    let exporter = global.exporter.as_ref()?;
    let trace_id = new_trace_id();
    if !should_sample(&trace_id, global.sample_rate) {
        return None;
    }
    let mut attributes = vec![
        ("http.request.method".to_owned(), json!(method)),
        ("url.path".to_owned(), json!(path)),
    ];
    if let Some(request_id) = request_id {
        attributes.push(("runtide.request_id".to_owned(), json!(request_id)));
    }
    Some(RequestSpan {
        exporter: exporter.clone(),
        trace_id,
        span_id: new_span_id(),
        name: format!("{method} {path}"),
        start_unix_nanos: now_unix_nanos(),
        attributes,
    })
}

/// Flushes and stops the background exporter task, bounded by `timeout`.
pub async fn shutdown(timeout: Duration) {
    if let Some(exporter) = GLOBAL.get().and_then(|global| global.exporter.as_ref()) {
        exporter.shutdown(timeout).await;
    }
}

fn normalize_otlp_endpoint(endpoint: &str) -> String {
    let trimmed = endpoint.trim().trim_end_matches('/');
    if trimmed.ends_with("/v1/traces") {
        trimmed.to_owned()
    } else {
        format!("{trimmed}/v1/traces")
    }
}

fn new_trace_id() -> String {
    uuid::Uuid::now_v7().simple().to_string()
}

fn new_span_id() -> String {
    let id = uuid::Uuid::now_v7().simple().to_string();
    id.get(..16).unwrap_or(id.as_str()).to_owned()
}

fn now_unix_nanos() -> u64 {
    u64::try_from(OffsetDateTime::now_utc().unix_timestamp_nanos()).unwrap_or(0)
}

fn should_sample(trace_id: &str, sample_rate: f64) -> bool {
    if sample_rate >= 1.0 {
        return true;
    }
    if !sample_rate.is_finite() || sample_rate <= 0.0 {
        return false;
    }
    let start = trace_id.len().saturating_sub(16);
    let suffix = trace_id.get(start..).unwrap_or_default();
    let bucket = u64::from_str_radix(suffix, 16).unwrap_or(0);
    (bucket as f64 / u64::MAX as f64) < sample_rate
}

fn try_send_span(sender: &mpsc::Sender<SpanData>, dropped: &AtomicU64, span: SpanData) -> bool {
    match sender.try_send(span) {
        Ok(()) => true,
        Err(mpsc::error::TrySendError::Full(_)) => {
            dropped.fetch_add(1, Ordering::Relaxed);
            false
        }
        Err(mpsc::error::TrySendError::Closed(_)) => false,
    }
}

struct OtelExporter {
    sender: mpsc::Sender<SpanData>,
    dropped: Arc<AtomicU64>,
    shutdown: watch::Sender<bool>,
    join: Mutex<Option<JoinHandle<()>>>,
}

impl fmt::Debug for OtelExporter {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OtelExporter")
            .field("dropped", &self.dropped.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl OtelExporter {
    fn start(endpoint: String, service_name: String) -> Result<Arc<Self>, String> {
        let client = reqwest::Client::builder()
            .timeout(OTEL_REQUEST_TIMEOUT)
            .build()
            .map_err(|error| format!("failed to build OTLP HTTP client: {error}"))?;
        let (sender, receiver) = mpsc::channel(OTEL_QUEUE_CAPACITY);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let dropped = Arc::new(AtomicU64::new(0));
        let worker = tokio::spawn(run_export_worker(
            client,
            endpoint,
            service_name,
            receiver,
            shutdown_rx,
        ));
        Ok(Arc::new(Self {
            sender,
            dropped,
            shutdown: shutdown_tx,
            join: Mutex::new(Some(worker)),
        }))
    }

    fn try_enqueue(&self, span: SpanData) -> bool {
        try_send_span(&self.sender, &self.dropped, span)
    }

    async fn shutdown(&self, timeout: Duration) {
        let _ = self.shutdown.send(true);
        let join = self.join.lock().ok().and_then(|mut guard| guard.take());
        if let Some(join) = join {
            let _ = tokio::time::timeout(timeout, join).await;
        }
    }
}

async fn run_export_worker(
    client: reqwest::Client,
    endpoint: String,
    service_name: String,
    mut receiver: mpsc::Receiver<SpanData>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut batch = Vec::with_capacity(OTEL_BATCH_MAX);
    let mut ticker = tokio::time::interval(OTEL_FLUSH_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await;
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            maybe_span = receiver.recv() => match maybe_span {
                Some(span) => {
                    batch.push(span);
                    if batch.len() >= OTEL_BATCH_MAX {
                        flush_batch(&client, &endpoint, &service_name, &mut batch).await;
                    }
                }
                None => break,
            },
            _ = ticker.tick() => {
                if !batch.is_empty() {
                    flush_batch(&client, &endpoint, &service_name, &mut batch).await;
                }
            }
        }
    }
    while let Ok(span) = receiver.try_recv() {
        batch.push(span);
        if batch.len() >= OTEL_BATCH_MAX {
            flush_batch(&client, &endpoint, &service_name, &mut batch).await;
        }
    }
    if !batch.is_empty() {
        flush_batch(&client, &endpoint, &service_name, &mut batch).await;
    }
}

async fn flush_batch(
    client: &reqwest::Client,
    endpoint: &str,
    service_name: &str,
    batch: &mut Vec<SpanData>,
) {
    if batch.is_empty() {
        return;
    }
    let payload = build_otlp_payload(service_name, batch);
    batch.clear();
    match client
        .post(endpoint)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .json(&payload)
        .send()
        .await
    {
        Ok(response) if !response.status().is_success() => {
            tracing::warn!(status = %response.status(), "OTLP trace export rejected");
        }
        Ok(_) => {}
        Err(_) => {
            tracing::warn!("OTLP trace export request failed");
        }
    }
}

fn otlp_attribute_value(value: &Value) -> Value {
    match value {
        Value::String(text) => json!({ "stringValue": text }),
        Value::Bool(flag) => json!({ "boolValue": flag }),
        Value::Number(number) => {
            if let Some(integer) = number.as_i64() {
                json!({ "intValue": integer.to_string() })
            } else if let Some(integer) = number.as_u64() {
                json!({ "intValue": integer.to_string() })
            } else {
                json!({ "doubleValue": number.as_f64() })
            }
        }
        other => json!({ "stringValue": other.to_string() }),
    }
}

fn build_otlp_payload(service_name: &str, spans: &[SpanData]) -> Value {
    let mut exported_spans = Vec::with_capacity(spans.len());
    for span in spans {
        let mut attributes = Vec::with_capacity(span.attributes.len());
        for (key, value) in &span.attributes {
            let (key, value) = if is_sensitive_field(key) {
                (REDACTED.to_owned(), Value::String(REDACTED.to_owned()))
            } else {
                (key.clone(), value.clone())
            };
            attributes.push(json!({
                "key": key,
                "value": otlp_attribute_value(&value),
            }));
        }
        let mut object = Map::new();
        object.insert("traceId".to_owned(), json!(span.trace_id));
        object.insert("spanId".to_owned(), json!(span.span_id));
        if let Some(parent) = &span.parent_span_id {
            object.insert("parentSpanId".to_owned(), json!(parent));
        }
        object.insert("name".to_owned(), json!(span.name));
        object.insert("kind".to_owned(), json!(2));
        object.insert(
            "startTimeUnixNano".to_owned(),
            json!(span.start_unix_nanos.to_string()),
        );
        object.insert(
            "endTimeUnixNano".to_owned(),
            json!(span.end_unix_nanos.to_string()),
        );
        object.insert("attributes".to_owned(), Value::Array(attributes));
        object.insert("status".to_owned(), json!({ "code": span.status_code }));
        exported_spans.push(Value::Object(object));
    }
    json!({
        "resourceSpans": [{
            "resource": {
                "attributes": [{
                    "key": "service.name",
                    "value": { "stringValue": service_name }
                }]
            },
            "scopeSpans": [{
                "scope": {
                    "name": "runtide-ma-server",
                    "version": env!("CARGO_PKG_VERSION")
                },
                "spans": exported_spans
            }]
        }]
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_span(attributes: Vec<(String, Value)>) -> SpanData {
        SpanData {
            trace_id: "0123456789abcdef0123456789abcdef".to_owned(),
            span_id: "0123456789abcdef".to_owned(),
            parent_span_id: None,
            name: "GET /v1/agents".to_owned(),
            start_unix_nanos: 100,
            end_unix_nanos: 200,
            attributes,
            status_code: 1,
        }
    }

    #[test]
    fn otlp_payload_is_spec_shaped_and_redacts_sensitive_attributes() {
        let payload = build_otlp_payload(
            "runtide-test",
            &[sample_span(vec![
                ("http.request.method".to_owned(), json!("POST")),
                (
                    "authorization".to_owned(),
                    json!("Bearer super-secret-token"),
                ),
                ("api_key".to_owned(), json!("ma_key_secret")),
                ("retries".to_owned(), json!(2)),
            ])],
        );
        let spans = payload["resourceSpans"][0]["scopeSpans"][0]["spans"]
            .as_array()
            .expect("spans array");
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0]["traceId"], "0123456789abcdef0123456789abcdef");
        assert_eq!(spans[0]["spanId"], "0123456789abcdef");
        assert_eq!(spans[0]["startTimeUnixNano"], "100");
        assert_eq!(spans[0]["endTimeUnixNano"], "200");
        assert_eq!(spans[0]["status"]["code"], 1);
        let attributes = spans[0]["attributes"].as_array().expect("attributes");
        let by_key: std::collections::BTreeMap<&str, &Value> = attributes
            .iter()
            .filter_map(|attribute| {
                attribute["key"]
                    .as_str()
                    .map(|key| (key, &attribute["value"]))
            })
            .collect();
        assert_eq!(by_key["http.request.method"]["stringValue"], "POST");
        assert_eq!(by_key["retries"]["intValue"], "2");
        assert_eq!(by_key["<redacted>"]["stringValue"], "<redacted>");
        assert_eq!(
            payload["resourceSpans"][0]["resource"]["attributes"][0]["value"]["stringValue"],
            "runtide-test"
        );
        let rendered = payload.to_string();
        assert!(!rendered.contains("super-secret-token"));
        assert!(!rendered.contains("ma_key_secret"));
    }

    #[test]
    fn bounded_queue_drops_instead_of_blocking_when_full() {
        let (sender, mut receiver) = mpsc::channel::<SpanData>(2);
        let dropped = AtomicU64::new(0);
        let span = || sample_span(Vec::new());
        assert!(try_send_span(&sender, &dropped, span()));
        assert!(try_send_span(&sender, &dropped, span()));
        assert!(!try_send_span(&sender, &dropped, span()));
        assert_eq!(dropped.load(Ordering::Relaxed), 1);
        assert!(receiver.try_recv().is_ok());
        assert!(receiver.try_recv().is_ok());
        assert!(receiver.try_recv().is_err());
    }

    #[test]
    fn sampling_respects_bounds_and_threshold() {
        assert!(should_sample("0123456789abcdef0000000000000000", 1.0));
        assert!(should_sample("00000000000000000000000000000000", 0.5));
        assert!(!should_sample("ffffffffffffffffffffffffffffffff", 0.5));
        assert!(!should_sample("00000000000000000000000000000000", 0.0));
    }

    #[test]
    fn otlp_endpoint_appends_traces_path_once() {
        assert_eq!(
            normalize_otlp_endpoint("http://collector:4318"),
            "http://collector:4318/v1/traces"
        );
        assert_eq!(
            normalize_otlp_endpoint("http://collector:4318/"),
            "http://collector:4318/v1/traces"
        );
        assert_eq!(
            normalize_otlp_endpoint("http://collector:4318/v1/traces/"),
            "http://collector:4318/v1/traces"
        );
    }

    #[test]
    fn settings_debug_redacts_metrics_token() {
        let settings = ObservabilitySettings {
            metrics_token: Some(SecretString::from("metrics-secret")),
            otel_endpoint: None,
            service_name: "test".to_owned(),
            sample_rate: 0.5,
        };
        let debug = format!("{settings:?}");
        assert!(!debug.contains("metrics-secret"), "{debug}");
        assert!(debug.contains("<redacted>"), "{debug}");
    }

    fn install_crypto_provider() {
        ma_tls::ensure_crypto_provider();
    }

    async fn serve_once(response: &'static str) -> (String, JoinHandle<Vec<u8>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test listener");
        let addr = listener.local_addr().expect("listener address");
        let handle = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut buffer = Vec::new();
            let mut chunk = [0u8; 4096];
            let mut expected_total = None;
            loop {
                let read = stream.read(&mut chunk).await.expect("read request");
                if read == 0 {
                    break;
                }
                buffer.extend_from_slice(&chunk[..read]);
                if expected_total.is_none()
                    && let Some(headers_end) =
                        buffer.windows(4).position(|window| window == b"\r\n\r\n")
                {
                    let headers =
                        String::from_utf8_lossy(&buffer[..headers_end]).to_ascii_lowercase();
                    let content_length = headers
                        .lines()
                        .find_map(|line| {
                            line.strip_prefix("content-length:")
                                .and_then(|value| value.trim().parse::<usize>().ok())
                        })
                        .unwrap_or(0);
                    expected_total = Some(headers_end + 4 + content_length);
                }
                if expected_total.is_some_and(|total| buffer.len() >= total) {
                    break;
                }
            }
            stream
                .write_all(response.as_bytes())
                .await
                .expect("write response");
            stream.flush().await.expect("flush response");
            buffer
        });
        (format!("http://{addr}/v1/traces"), handle)
    }

    #[tokio::test]
    async fn exporter_flushes_on_shutdown_and_encodes_request_span() {
        install_crypto_provider();
        let (endpoint, server) = serve_once("HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n").await;
        let exporter =
            OtelExporter::start(endpoint, "runtide-test".to_owned()).expect("start exporter");
        let request_span = RequestSpan {
            exporter: exporter.clone(),
            trace_id: new_trace_id(),
            span_id: new_span_id(),
            name: "GET /v1/agents".to_owned(),
            start_unix_nanos: now_unix_nanos(),
            attributes: vec![("http.request.method".to_owned(), json!("GET"))],
        };
        request_span.finish(200, Duration::from_millis(5));
        exporter.shutdown(Duration::from_secs(2)).await;
        let request = tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("server timed out")
            .expect("server join");
        let rendered = String::from_utf8_lossy(&request);
        assert!(rendered.contains("runtide-test"), "{rendered}");
        assert!(rendered.contains("http.response.status_code"), "{rendered}");
        assert!(format!("{exporter:?}").contains("dropped"));
    }

    #[tokio::test]
    async fn exporter_flushes_full_batch_and_handles_rejected_export() {
        install_crypto_provider();
        let (endpoint, server) =
            serve_once("HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\n\r\n").await;
        let exporter =
            OtelExporter::start(endpoint, "batch-test".to_owned()).expect("start exporter");
        for _ in 0..OTEL_BATCH_MAX {
            assert!(exporter.try_enqueue(sample_span(Vec::new())));
        }
        let request = tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("batch flush timed out")
            .expect("server join");
        assert!(String::from_utf8_lossy(&request).contains("batch-test"));
        exporter.shutdown(Duration::from_secs(2)).await;
    }

    #[tokio::test]
    async fn exporter_survives_transport_failure_on_shutdown() {
        install_crypto_provider();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind listener");
        let addr = listener.local_addr().expect("listener address");
        drop(listener);
        let exporter = OtelExporter::start(
            format!("http://{addr}/v1/traces"),
            "transport-test".to_owned(),
        )
        .expect("start exporter");
        assert!(exporter.try_enqueue(sample_span(Vec::new())));
        exporter.shutdown(Duration::from_secs(5)).await;
    }

    #[test]
    fn otlp_attribute_encoding_covers_all_value_kinds() {
        let parent_span = SpanData {
            parent_span_id: Some("fedcba9876543210".to_owned()),
            ..sample_span(vec![
                ("enabled".to_owned(), json!(true)),
                ("unsigned".to_owned(), json!(u64::MAX)),
                ("ratio".to_owned(), json!(1.5)),
                ("nested".to_owned(), json!({"a": 1})),
            ])
        };
        let payload = build_otlp_payload("svc", &[parent_span]);
        let span = &payload["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
        assert_eq!(span["parentSpanId"], "fedcba9876543210");
        let attributes = span["attributes"].as_array().expect("attributes");
        let values: std::collections::BTreeMap<&str, &Value> = attributes
            .iter()
            .filter_map(|attribute| {
                attribute["key"]
                    .as_str()
                    .map(|key| (key, &attribute["value"]))
            })
            .collect();
        assert_eq!(values["enabled"]["boolValue"], true);
        assert_eq!(values["unsigned"]["intValue"], u64::MAX.to_string());
        assert_eq!(values["ratio"]["doubleValue"], 1.5);
        assert!(values["nested"]["stringValue"].as_str().is_some());
        assert_eq!(new_span_id().len(), 16);
        assert_eq!(new_trace_id().len(), 32);
    }

    #[tokio::test]
    async fn observability_init_validates_settings_and_noop_export() {
        let invalid = ObservabilitySettings {
            metrics_token: None,
            otel_endpoint: None,
            service_name: "test".to_owned(),
            sample_rate: 2.0,
        };
        assert!(init(&invalid).is_err());
        let settings = ObservabilitySettings {
            sample_rate: 1.0,
            ..invalid
        };
        assert!(init(&settings).is_ok());
        assert!(init(&settings).is_ok());
        assert!(metrics_token().is_none());
        assert!(start_request_span("GET", "/v1/agents", Some("req-1")).is_none());
        shutdown(Duration::from_millis(1)).await;
    }
}
