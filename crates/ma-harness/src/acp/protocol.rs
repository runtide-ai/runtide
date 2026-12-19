// SPDX-License-Identifier: Apache-2.0

//! JSON-RPC 2.0 framing for ACP Lane A.

use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;

/// JSON-RPC protocol version.
pub const JSONRPC_VERSION: &str = "2.0";
/// Default maximum encoded JSON-RPC frame size for control/notification frames.
pub const DEFAULT_MAX_FRAME_BYTES: usize = 256 * 1024;
/// Maximum encoded JSON-RPC frame size for outbound prompt payloads and stdio IO.
pub const MAX_STEP_FRAME_BYTES: usize = 4 * 1024 * 1024;

/// JSON-RPC request/response identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RequestId {
    /// Numeric identifier.
    Number(u64),
    /// String identifier.
    String(String),
}

impl fmt::Display for RequestId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Number(value) => write!(formatter, "{value}"),
            Self::String(value) => formatter.write_str(value),
        }
    }
}

/// JSON-RPC error payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JsonRpcError {
    /// Numeric error code.
    pub code: i64,
    /// Human-readable error message.
    pub message: String,
    /// Optional structured error data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

/// JSON-RPC request frame.
#[derive(Debug, Clone, PartialEq)]
pub struct JsonRpcRequest {
    /// Request identifier.
    pub id: RequestId,
    /// JSON-RPC method.
    pub method: String,
    /// Optional method parameters.
    pub params: Option<Value>,
}

/// JSON-RPC frame.
#[derive(Debug, Clone, PartialEq)]
pub enum JsonRpcFrame {
    /// Method request expecting a response.
    Request(JsonRpcRequest),
    /// Method notification without an id.
    Notification {
        /// JSON-RPC method.
        method: String,
        /// Optional method parameters.
        params: Option<Value>,
    },
    /// Successful response.
    Response {
        /// Matching request id.
        id: RequestId,
        /// Result payload.
        result: Value,
    },
    /// Error response.
    Error {
        /// Matching request id.
        id: RequestId,
        /// Error payload.
        error: JsonRpcError,
    },
}

/// ACP protocol and transport mapping failures.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum AcpProtocolError {
    /// Encoded frame exceeded the configured limit.
    #[error("ACP frame is {size} bytes, exceeding limit {limit}")]
    FrameTooLarge {
        /// Observed size.
        size: usize,
        /// Configured limit.
        limit: usize,
    },
    /// JSON-RPC version was not exactly `2.0`.
    #[error("unsupported JSON-RPC version {0:?}")]
    UnsupportedVersion(String),
    /// JSON-RPC payload was malformed.
    #[error("malformed ACP JSON-RPC frame: {0}")]
    Malformed(String),
    /// Remote JSON-RPC error response.
    #[error("ACP remote error {code}: {message}")]
    Remote {
        /// Numeric error code.
        code: i64,
        /// Remote error message.
        message: String,
    },
    /// Invalid tool proposal.
    #[error("invalid ACP tool proposal: {0}")]
    InvalidTool(String),
    /// ACP stream ended without a finish update.
    #[error("ACP stream ended without a finish update")]
    MissingFinish,
    /// Step mapping failed.
    #[error("ACP mapping failed: {0}")]
    Mapping(String),
}

/// Encodes one JSON-RPC frame and enforces the frame byte limit.
pub fn encode_frame(frame: &JsonRpcFrame, max_bytes: usize) -> Result<Vec<u8>, AcpProtocolError> {
    let value = match frame {
        JsonRpcFrame::Request(request) => {
            let mut object = serde_json::Map::new();
            object.insert(
                "jsonrpc".to_owned(),
                Value::String(JSONRPC_VERSION.to_owned()),
            );
            object.insert("id".to_owned(), request_id_value(&request.id)?);
            object.insert("method".to_owned(), Value::String(request.method.clone()));
            if let Some(params) = &request.params {
                object.insert("params".to_owned(), params.clone());
            }
            Value::Object(object)
        }
        JsonRpcFrame::Notification { method, params } => {
            let mut object = serde_json::Map::new();
            object.insert(
                "jsonrpc".to_owned(),
                Value::String(JSONRPC_VERSION.to_owned()),
            );
            object.insert("method".to_owned(), Value::String(method.clone()));
            if let Some(params) = params {
                object.insert("params".to_owned(), params.clone());
            }
            Value::Object(object)
        }
        JsonRpcFrame::Response { id, result } => json!({
            "jsonrpc": JSONRPC_VERSION,
            "id": request_id_value(id)?,
            "result": result,
        }),
        JsonRpcFrame::Error { id, error } => json!({
            "jsonrpc": JSONRPC_VERSION,
            "id": request_id_value(id)?,
            "error": error,
        }),
    };
    let encoded = serde_json::to_vec(&value)
        .map_err(|error| AcpProtocolError::Malformed(error.to_string()))?;
    check_frame_size(encoded.len(), max_bytes)?;
    Ok(encoded)
}

/// Encodes one JSON-RPC frame as a single newline-terminated line.
pub fn encode_line(frame: &JsonRpcFrame, max_bytes: usize) -> Result<Vec<u8>, AcpProtocolError> {
    let mut encoded = encode_frame(frame, max_bytes)?;
    if encoded.len() + 1 > max_bytes {
        return Err(AcpProtocolError::FrameTooLarge {
            size: encoded.len() + 1,
            limit: max_bytes,
        });
    }
    encoded.push(b'\n');
    Ok(encoded)
}

/// Decodes one JSON-RPC frame from raw bytes, rejecting malformed payloads.
pub fn decode_frame(bytes: &[u8], max_bytes: usize) -> Result<JsonRpcFrame, AcpProtocolError> {
    check_frame_size(bytes.len(), max_bytes)?;
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|error| AcpProtocolError::Malformed(error.to_string()))?;
    let object = value
        .as_object()
        .ok_or_else(|| AcpProtocolError::Malformed("frame must be a JSON object".to_owned()))?;
    let version = object
        .get("jsonrpc")
        .and_then(Value::as_str)
        .ok_or_else(|| AcpProtocolError::Malformed("missing jsonrpc field".to_owned()))?;
    if version != JSONRPC_VERSION {
        return Err(AcpProtocolError::UnsupportedVersion(version.to_owned()));
    }
    if object.contains_key("method") {
        decode_call_frame(object)
    } else {
        decode_response_frame(object)
    }
}

fn decode_call_frame(
    object: &serde_json::Map<String, Value>,
) -> Result<JsonRpcFrame, AcpProtocolError> {
    reject_keys(
        object,
        &["jsonrpc", "id", "method", "params"],
        "request/notification",
    )?;
    if object.contains_key("result") || object.contains_key("error") {
        return Err(AcpProtocolError::Malformed(
            "call frame must not contain result or error".to_owned(),
        ));
    }
    let method = object
        .get("method")
        .and_then(Value::as_str)
        .filter(|method| !method.trim().is_empty())
        .ok_or_else(|| AcpProtocolError::Malformed("method must be a non-empty string".to_owned()))?
        .to_owned();
    let params = validate_params(object.get("params"))?;
    if let Some(id_value) = object.get("id") {
        let id = decode_request_id(id_value)?;
        Ok(JsonRpcFrame::Request(JsonRpcRequest { id, method, params }))
    } else {
        Ok(JsonRpcFrame::Notification { method, params })
    }
}

fn decode_response_frame(
    object: &serde_json::Map<String, Value>,
) -> Result<JsonRpcFrame, AcpProtocolError> {
    reject_keys(object, &["jsonrpc", "id", "result", "error"], "response")?;
    let id = object
        .get("id")
        .ok_or_else(|| AcpProtocolError::Malformed("response missing id".to_owned()))?;
    let id = decode_request_id(id)?;
    match (object.get("result"), object.get("error")) {
        (Some(_), Some(_)) => Err(AcpProtocolError::Malformed(
            "response must not contain both result and error".to_owned(),
        )),
        (Some(result), None) => Ok(JsonRpcFrame::Response {
            id,
            result: result.clone(),
        }),
        (None, Some(error)) => {
            let error = serde_json::from_value::<JsonRpcError>(error.clone())
                .map_err(|error| AcpProtocolError::Malformed(format!("invalid error: {error}")))?;
            Ok(JsonRpcFrame::Error { id, error })
        }
        (None, None) => Err(AcpProtocolError::Malformed(
            "response missing result or error".to_owned(),
        )),
    }
}

fn reject_keys(
    object: &serde_json::Map<String, Value>,
    allowed: &[&str],
    subject: &str,
) -> Result<(), AcpProtocolError> {
    if let Some(key) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
        return Err(AcpProtocolError::Malformed(format!(
            "{subject} contains unknown field {key:?}"
        )));
    }
    Ok(())
}

fn validate_params(params: Option<&Value>) -> Result<Option<Value>, AcpProtocolError> {
    match params {
        None | Some(Value::Null) => Ok(None),
        Some(value @ (Value::Object(_) | Value::Array(_))) => Ok(Some(value.clone())),
        Some(_) => Err(AcpProtocolError::Malformed(
            "params must be an object, array, or null".to_owned(),
        )),
    }
}

fn decode_request_id(value: &Value) -> Result<RequestId, AcpProtocolError> {
    serde_json::from_value::<RequestId>(value.clone())
        .map_err(|error| AcpProtocolError::Malformed(format!("invalid request id: {error}")))
}

fn request_id_value(id: &RequestId) -> Result<Value, AcpProtocolError> {
    serde_json::to_value(id)
        .map_err(|error| AcpProtocolError::Malformed(format!("invalid request id: {error}")))
}

fn check_frame_size(size: usize, limit: usize) -> Result<(), AcpProtocolError> {
    if size > limit {
        return Err(AcpProtocolError::FrameTooLarge { size, limit });
    }
    Ok(())
}
