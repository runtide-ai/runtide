// SPDX-License-Identifier: Apache-2.0

//! Structured text/JSON logging with sensitive-field redaction.

use std::fmt;

use serde_json::{Map, Value};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::field::RecordFields;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::registry::LookupSpan;

use crate::config::LogFormat;

const REDACTED: &str = "<redacted>";
const SENSITIVE_FIELD_FRAGMENTS: &[&str] = &[
    "secret",
    "token",
    "password",
    "key",
    "authorization",
    "cookie",
    "credential",
];

/// Returns whether a structured field name carries a secret value.
#[must_use]
pub(crate) fn is_sensitive_field(name: &str) -> bool {
    SENSITIVE_FIELD_FRAGMENTS
        .iter()
        .any(|fragment| contains_ascii_case_insensitive(name, fragment))
}

fn contains_ascii_case_insensitive(haystack: &str, needle: &str) -> bool {
    if needle.is_empty() {
        return true;
    }
    haystack
        .as_bytes()
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle.as_bytes()))
}

fn redact_for_field(name: &str, value: Value) -> Value {
    if is_sensitive_field(name) {
        Value::String(REDACTED.to_owned())
    } else {
        value
    }
}

#[derive(Debug, Default)]
struct EventFields {
    message: Option<String>,
    fields: Map<String, Value>,
}

impl EventFields {
    fn record_text(&mut self, name: &str, value: String) {
        if name == "message" {
            self.message = Some(value);
            return;
        }
        let value = redact_for_field(name, Value::String(value));
        self.fields.insert(name.to_owned(), value);
    }

    fn record_value(&mut self, name: &str, value: Value) {
        let value = redact_for_field(name, value);
        self.fields.insert(name.to_owned(), value);
    }
}

impl Visit for EventFields {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.record_text(field.name(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.record_text(field.name(), value.to_owned());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.record_value(field.name(), Value::from(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.record_value(field.name(), Value::from(value));
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.record_value(field.name(), Value::from(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.record_value(field.name(), Value::from(value));
    }
}

#[derive(Debug)]
struct RedactingFieldVisitor<'writer> {
    writer: Writer<'writer>,
    result: fmt::Result,
    first: bool,
}

impl RedactingFieldVisitor<'_> {
    fn record_value(&mut self, name: &str, value: String) {
        let value = if is_sensitive_field(name) {
            REDACTED.to_owned()
        } else {
            value
        };
        if !self.first {
            self.result = self.result.and_then(|_| write!(self.writer, " "));
        }
        self.first = false;
        self.result = self
            .result
            .and_then(|_| write!(self.writer, "{name}={value}"));
    }
}

impl Visit for RedactingFieldVisitor<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.record_value(field.name(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.record_value(field.name(), value.to_owned());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.record_value(field.name(), value.to_string());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.record_value(field.name(), value.to_string());
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.record_value(field.name(), value.to_string());
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.record_value(field.name(), value.to_string());
    }
}

/// Text-format field formatter that applies the same sensitive-name
/// redaction rules as [`JsonEventFormatter`].
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct RedactingFields;

impl<'writer> FormatFields<'writer> for RedactingFields {
    fn format_fields<R: RecordFields>(&self, writer: Writer<'writer>, fields: R) -> fmt::Result {
        let mut visitor = RedactingFieldVisitor {
            writer,
            result: Ok(()),
            first: true,
        };
        fields.record(&mut visitor);
        visitor.result
    }
}

fn event_timestamp() -> String {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_default()
}

/// Formats each event as one JSON object with timestamp, level, target,
/// message, and fields.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct JsonEventFormatter;

impl<S, N> FormatEvent<S, N> for JsonEventFormatter
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let metadata = event.metadata();
        let mut visitor = EventFields::default();
        event.record(&mut visitor);
        let mut root = Map::new();
        root.insert("timestamp".to_owned(), Value::String(event_timestamp()));
        root.insert(
            "level".to_owned(),
            Value::String(metadata.level().as_str().to_owned()),
        );
        root.insert(
            "target".to_owned(),
            Value::String(metadata.target().to_owned()),
        );
        root.insert(
            "message".to_owned(),
            Value::String(visitor.message.unwrap_or_default()),
        );
        root.insert("fields".to_owned(), Value::Object(visitor.fields));
        let line = serde_json::to_string(&Value::Object(root)).map_err(|_| fmt::Error)?;
        writeln!(writer, "{line}")
    }
}

/// Installs the global tracing subscriber using `format`.
///
/// `RUST_LOG` continues to control filtering; JSON logs are written as one
/// object per line with sensitive fields redacted.
pub fn init(format: LogFormat) -> Result<(), String> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    match format {
        LogFormat::Text => tracing_subscriber::fmt()
            .with_env_filter(filter)
            .fmt_fields(RedactingFields)
            .try_init()
            .map_err(|error| error.to_string()),
        LogFormat::Json => tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(false)
            .event_format(JsonEventFormatter)
            .try_init()
            .map_err(|error| error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;
    use std::io::Write;
    use std::sync::{Arc, Mutex};
    use tracing_subscriber::fmt::MakeWriter;

    #[derive(Clone, Default)]
    struct SharedBuffer(Arc<Mutex<Vec<u8>>>);

    impl SharedBuffer {
        fn contents(&self) -> String {
            let bytes = self.0.lock().expect("buffer lock");
            String::from_utf8(bytes.clone()).expect("utf8")
        }
    }

    impl Write for SharedBuffer {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().expect("buffer lock").extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for SharedBuffer {
        type Writer = SharedBuffer;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    #[cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]
    fn format_json(f: impl FnOnce()) -> Value {
        let buffer = SharedBuffer::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buffer.clone())
            .with_ansi(false)
            .event_format(JsonEventFormatter)
            .finish();
        tracing::subscriber::with_default(subscriber, f);
        let output = buffer.contents();
        let line = output.lines().next().expect("one JSON log line");
        serde_json::from_str(line).expect("valid JSON log line")
    }

    struct RedactedDebug;

    impl fmt::Debug for RedactedDebug {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("<redacted>")
        }
    }

    #[test]
    fn sensitive_field_names_are_detected_case_insensitively() {
        for name in [
            "secret",
            "api_key",
            "password",
            "Authorization",
            "cookie",
            "credential",
            "access_token",
            "monkey",
        ] {
            assert!(is_sensitive_field(name), "{name}");
        }
        for name in ["message", "path", "status", "workspace_id", "error_type"] {
            assert!(!is_sensitive_field(name), "{name}");
        }
    }

    #[test]
    fn json_formatter_emits_structured_fields_and_redacts_secrets() {
        #[cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]
        let value = format_json(|| {
            tracing::info!(
                target: "ma_server::test",
                api_key = "ma_key_supersecret",
                authorization = "Bearer top-secret-token",
                cookie = "session=abc",
                credential = "cred-value",
                password = "pw-value",
                access_token = "tok-value",
                secret_blob = "blob-value",
                safe = "visible",
                count = 3,
                debug = ?RedactedDebug,
                "request completed"
            );
        });
        assert!(
            value["timestamp"]
                .as_str()
                .is_some_and(|ts| ts.contains('T'))
        );
        assert_eq!(value["level"], "INFO");
        assert_eq!(value["target"], "ma_server::test");
        assert_eq!(value["message"], "request completed");
        let fields = value["fields"].as_object().expect("fields object");
        for name in [
            "api_key",
            "authorization",
            "cookie",
            "credential",
            "password",
            "access_token",
            "secret_blob",
        ] {
            assert_eq!(fields[name], "<redacted>", "{name}");
        }
        assert_eq!(fields["safe"], "visible");
        assert_eq!(fields["count"], 3);
        assert_eq!(fields["debug"], "<redacted>");
        let rendered = value.to_string();
        for secret in [
            "ma_key_supersecret",
            "top-secret-token",
            "session=abc",
            "cred-value",
            "pw-value",
            "tok-value",
            "blob-value",
        ] {
            assert!(!rendered.contains(secret), "{secret} leaked in {rendered}");
        }
    }

    #[test]
    fn json_formatter_masks_numeric_sensitive_fields() {
        let value = format_json(|| {
            tracing::warn!(token_count = 42, "numeric");
        });
        assert_eq!(value["fields"]["token_count"], "<redacted>");
        assert_eq!(value["level"], "WARN");
    }

    #[test]
    fn text_formatter_redacts_sensitive_fields() {
        let buffer = SharedBuffer::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buffer.clone())
            .with_ansi(false)
            .fmt_fields(RedactingFields)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(
                target: "ma_server::test",
                api_key = "ma_key_supersecret",
                token_count = 42,
                safe = "visible",
                "request completed"
            );
        });
        let output = buffer.contents();
        assert!(output.contains("api_key=<redacted>"), "{output}");
        assert!(output.contains("token_count=<redacted>"), "{output}");
        assert!(output.contains("safe=visible"), "{output}");
        assert!(!output.contains("ma_key_supersecret"), "{output}");
    }
}
