// SPDX-License-Identifier: Apache-2.0

//! Worker log formatting and secret redaction.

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

use crate::LogFormat;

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

fn is_sensitive_field(name: &str) -> bool {
    let lowered = name.to_ascii_lowercase();
    SENSITIVE_FIELD_FRAGMENTS
        .iter()
        .any(|fragment| lowered.contains(fragment))
}

fn redact_field(name: &str, value: Value) -> Value {
    if is_sensitive_field(name) {
        Value::String(REDACTED.to_owned())
    } else {
        value
    }
}

#[derive(Debug, Default)]
struct WorkerEventFields {
    message: Option<String>,
    fields: Map<String, Value>,
}

impl WorkerEventFields {
    fn record_text(&mut self, name: &str, value: String) {
        if name == "message" {
            self.message = Some(value);
            return;
        }
        let value = redact_field(name, Value::String(value));
        self.fields.insert(name.to_owned(), value);
    }

    fn record_value(&mut self, name: &str, value: Value) {
        let value = redact_field(name, value);
        self.fields.insert(name.to_owned(), value);
    }
}

impl Visit for WorkerEventFields {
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

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct WorkerJsonEventFormatter;

impl<S, N> FormatEvent<S, N> for WorkerJsonEventFormatter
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
        let mut visitor = WorkerEventFields::default();
        event.record(&mut visitor);
        let mut root = Map::new();
        root.insert(
            "timestamp".to_owned(),
            Value::String(
                OffsetDateTime::now_utc()
                    .format(&Rfc3339)
                    .unwrap_or_default(),
            ),
        );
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

#[derive(Debug)]
struct WorkerRedactingFieldVisitor<'writer> {
    writer: Writer<'writer>,
    result: fmt::Result,
    first: bool,
}

impl WorkerRedactingFieldVisitor<'_> {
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

impl Visit for WorkerRedactingFieldVisitor<'_> {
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

#[derive(Debug, Clone, Copy, Default)]
struct WorkerRedactingFields;

impl<'writer> FormatFields<'writer> for WorkerRedactingFields {
    fn format_fields<R: RecordFields>(&self, writer: Writer<'writer>, fields: R) -> fmt::Result {
        let mut visitor = WorkerRedactingFieldVisitor {
            writer,
            result: Ok(()),
            first: true,
        };
        fields.record(&mut visitor);
        visitor.result
    }
}

pub(crate) fn init_tracing(format: LogFormat) -> Result<(), String> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    match format {
        LogFormat::Text => tracing_subscriber::fmt()
            .with_env_filter(filter)
            .fmt_fields(WorkerRedactingFields)
            .try_init()
            .map_err(|error| error.to_string()),
        LogFormat::Json => tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(false)
            .event_format(WorkerJsonEventFormatter)
            .try_init()
            .map_err(|error| error.to_string()),
    }
}
