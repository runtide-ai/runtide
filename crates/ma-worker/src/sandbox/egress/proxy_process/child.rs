// SPDX-License-Identifier: Apache-2.0

//! Isolated egress proxy child control loop (newline-delimited JSON over stdin/stdout).

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use super::super::egress::EgressProxySession;
use super::handle_child_command;

pub(super) async fn run_child() -> Result<(), String> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .try_init();
    let mut reader = BufReader::new(tokio::io::stdin());
    let mut stdout = tokio::io::stdout();
    let mut session: Option<EgressProxySession> = None;
    loop {
        let mut line = String::new();
        let read = reader
            .read_line(&mut line)
            .await
            .map_err(|_| "read control command failed".to_owned())?;
        if read == 0 {
            break;
        }
        let command: Value = match serde_json::from_str(line.trim()) {
            Ok(value) => value,
            Err(_) => {
                write_response(&mut stdout, &json!({"ok": false})).await?;
                continue;
            }
        };
        let (response, stop) = handle_child_command(&mut session, &command).await;
        write_response(&mut stdout, &response).await?;
        if stop {
            break;
        }
    }
    if let Some(session) = session {
        let _ = session.shutdown().await;
    }
    Ok(())
}

async fn write_response(stdout: &mut tokio::io::Stdout, response: &Value) -> Result<(), String> {
    let line = serde_json::to_string(response).map_err(|_| "encode response failed".to_owned())?;
    stdout
        .write_all(line.as_bytes())
        .await
        .map_err(|_| "write control response failed".to_owned())?;
    stdout
        .write_all(b"\n")
        .await
        .map_err(|_| "write control response failed".to_owned())?;
    stdout
        .flush()
        .await
        .map_err(|_| "flush control response failed".to_owned())
}
