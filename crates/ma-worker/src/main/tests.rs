// SPDX-License-Identifier: Apache-2.0
//! Worker logging output tests.

use crate::logging::WorkerJsonEventFormatter;
use serde_json::Value;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};
use tracing_subscriber::fmt::MakeWriter;

#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl Write for Buffer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("buffer").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Buffer {
    type Writer = Buffer;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[test]
fn json_logging_redacts_sensitive_fields() {
    let buffer = Buffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(buffer.clone())
        .with_ansi(false)
        .event_format(WorkerJsonEventFormatter)
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        tracing::info!(
            authorization = "Bearer secret",
            safe = "ok",
            "worker started"
        );
    });
    let bytes = buffer.0.lock().expect("buffer").clone();
    let line = String::from_utf8(bytes).expect("utf8");
    let value: Value = serde_json::from_str(line.trim()).expect("json");
    assert_eq!(value["message"], "worker started");
    assert_eq!(value["level"], "INFO");
    assert_eq!(value["fields"]["authorization"], "<redacted>");
    assert_eq!(value["fields"]["safe"], "ok");
    assert!(!line.contains("Bearer secret"), "{line}");
}
