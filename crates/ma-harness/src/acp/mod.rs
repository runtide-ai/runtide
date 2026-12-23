// SPDX-License-Identifier: Apache-2.0

//! Lane A Agent Client Protocol (ACP) bridge support.

pub mod driver;
mod driver_support;
pub mod mapper;
pub mod protocol;
pub mod standard;
pub mod transport;

pub use agent_client_protocol_schema::v1::{
    ContentBlock, PermissionOptionKind, RequestPermissionRequest, RequestPermissionResponse,
    SessionId, SessionUpdate, StopReason, TextContent,
};
pub use driver::{
    AcpBridgeConfig, AcpBridgeDriver, DEFAULT_ACP_TURN_TIMEOUT_SECONDS,
    MAX_ACP_TURN_TIMEOUT_SECONDS,
};
pub use mapper::{
    AcpAssembledOutput, AcpContextUsage, AcpPreview, AcpStreamMapper, AcpToolCallObservation,
};
pub use protocol::{
    AcpProtocolError, DEFAULT_MAX_FRAME_BYTES, JSONRPC_VERSION, JsonRpcError, JsonRpcFrame,
    JsonRpcRequest, MAX_STEP_FRAME_BYTES, RequestId, decode_frame, encode_frame, encode_line,
};
pub use standard::{
    ACP_PROTOCOL_VERSION, AcpPermissionMode, AcpPromptResult, build_cancel_notification,
    build_initialize_request, build_new_session_request, build_prompt_request,
    build_session_update_notification, build_set_model_request, initialize_capabilities,
    parse_initialize_response, parse_new_session, parse_new_session_response,
    parse_permission_request, parse_prompt_response, parse_session_notification,
    permission_response_frame, render_acp_incremental_prompt, render_acp_prompt,
    resolve_permission_request, unsupported_method_response,
};
pub use transport::{
    AcpOpenRequest, AcpStepEvent, AcpStepStream, AcpTransport, AcpTransportConfig,
    AcpTransportError, DEFAULT_STDIO_IDLE_TTL_SECONDS, DEFAULT_STDIO_MAX_PROCESSES,
    DEFAULT_STDIO_MAX_SESSIONS_PER_PROCESS, HttpAcpConfig, HttpAcpTransport,
    PooledStdioAcpTransport, StdioAcpConfig, StdioAcpTransport,
};

#[path = "tests.rs"]
mod tests;
