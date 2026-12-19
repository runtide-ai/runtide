// SPDX-License-Identifier: Apache-2.0

//! Shared mock agent for the pooled-stdio reliability submodules.
//!
//! Runs the standard Zed ACP v1 handshake, then behaves per `mode`. Every inbound frame is
//! appended to the request log as a JSON line, exactly like the suite-wide multiplexing mock, so
//! the shared `Fixture` helpers (`calls`, `events`, `pids`, `last_text`) work unchanged.

use super::*;

/// Standard ACP v1 mock agent with upstream failure, oversized-output, stderr, and misplaced
/// reverse-request behaviours. Args: `mode`, request-log path, pid-file path.
///
/// `frames` floods well above the one-shot stdio frame budget; the emitted count is recorded in
/// the log so tests read it back instead of duplicating the constant.
pub(super) const ERROR_MOCK: &str = r#"
import json, os, sys

mode, log_path, pid_path = sys.argv[1], sys.argv[2], sys.argv[3]
with open(pid_path, "w") as handle:
    handle.write(str(os.getpid()))
# Starts logged by earlier processes: injected failures fire once per fixture, not per process,
# so the recovery turn of each test runs a clean agent.
prior = 0
if os.path.exists(log_path):
    with open(log_path) as existing:
        prior = sum(1 for line in existing if '"event": "start"' in line)
log = open(log_path, "a")

def emit(obj):
    log.write(json.dumps(obj) + "\n")
    log.flush()

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def fail(req, code, message):
    send({"jsonrpc": "2.0", "id": req["id"], "error": {"code": code, "message": message}})

def reply_update(sid, update):
    send({"jsonrpc": "2.0", "method": "session/update",
          "params": {"sessionId": sid, "update": update}})

def prompt_text(params):
    return "|".join(block.get("text", "") for block in params.get("prompt", []))

if mode == "stderr_secret":
    sys.stderr.write("authentication failed for token %s\n"
                     % os.environ.get("ACP_TEST_SECRET", "none"))
    sys.stderr.flush()
    sys.stderr.close()

emit({"dir": "event", "event": "start", "pid": os.getpid(), "mode": mode})
sessions = 0
prompts = 0
while True:
    line = sys.stdin.readline()
    if not line:
        break
    frame = json.loads(line)
    method = frame.get("method")
    if method is None:
        emit({"dir": "in", "method": None, "frame": frame})
        continue
    emit({"dir": "in", "method": method, "id": frame.get("id"), "params": frame.get("params")})
    params = frame.get("params") or {}
    if method == "initialize":
        if mode == "init_error" and prior == 0:
            fail(frame, -32603, "agent failed to start: missing credential")
            continue
        send({"jsonrpc": "2.0", "id": frame["id"],
              "result": {"protocolVersion": 1, "agentCapabilities": {"loadSession": False}}})
    elif method == "session/new":
        sessions += 1
        if mode == "new_error" and sessions == 1:
            fail(frame, -32603, "session/new failed: workspace unavailable")
            continue
        send({"jsonrpc": "2.0", "id": frame["id"], "result": {"sessionId": "acp-%d" % sessions}})
    elif method == "session/prompt":
        sid = params["sessionId"]
        text = prompt_text(params)
        prompts += 1
        emit({"dir": "event", "event": "prompt", "sessionId": sid, "turn": prompts, "text": text})
        if mode == "prompt_error" and prompts == 1:
            fail(frame, -32000, "quota exhausted for the account")
            continue
        if mode == "stderr_secret":
            os._exit(1)
        if mode == "huge_line" and prior == 0 and prompts == 1:
            reply_update(sid, {"sessionUpdate": "agent_message_chunk",
                               "content": {"type": "text", "text": "x" * (5 * 1024 * 1024)}})
            continue
        if mode == "wrong_session":
            emit({"dir": "event", "event": "foreign_permission", "sessionId": "acp-other"})
            send({"jsonrpc": "2.0", "id": 500, "method": "session/request_permission",
                  "params": {"sessionId": "acp-other",
                             "toolCall": {"toolCallId": "call_x", "title": "run"},
                             "options": [{"optionId": "allow_1", "name": "Allow",
                                          "kind": "allow_once"}]}})
        if mode == "frames" and prior == 0 and prompts == 1:
            for _ in range(4200):
                reply_update(sid, {"sessionUpdate": "usage_update", "used": 1, "size": 10})
            emit({"dir": "event", "event": "flood", "sessionId": sid, "frames": 4200})
        reply_update(sid, {"sessionUpdate": "agent_message_chunk",
                           "content": {"type": "text", "text": "reply:%s:%s" % (sid, text)}})
        send({"jsonrpc": "2.0", "id": frame["id"], "result": {"stopReason": "end_turn"}})
    elif method == "session/cancel":
        emit({"dir": "event", "event": "cancel", "sessionId": params.get("sessionId")})
"#;

/// Builds a pooled fixture that runs [`ERROR_MOCK`] instead of the suite-wide multiplexing agent.
pub(super) fn error_fixture(mode: &str, label: &str) -> Fixture {
    let mut fx = fixture(mode, label);
    let args = vec![
        "-c".to_owned(),
        ERROR_MOCK.to_owned(),
        mode.to_owned(),
        fx.dir.join("requests.jsonl").display().to_string(),
        fx.dir.join("agent.pid").display().to_string(),
    ];
    fx.config.args = args;
    fx
}

/// Extracts a transport failure from `open`; the opened stream is not `Debug`.
pub(super) async fn open_error(
    transport: &PooledStdioAcpTransport,
    request: AcpOpenRequest,
) -> AcpTransportError {
    match transport.open(request, OPEN_TIMEOUT).await {
        Ok(_stream) => panic!("expected the open to fail"),
        Err(error) => error,
    }
}
