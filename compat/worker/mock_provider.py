#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Deterministic Anthropic Messages SSE mock for worker compatibility tests.

The first request for a session streams a `bash` tool_use that writes
`official-worker-marker.txt`; any request carrying a `tool_result` streams the
final text response. No Anthropic account or network access is required.
"""

import argparse
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MARKER_COMMAND = "printf official-worker-ok > official-worker-marker.txt"
FINAL_TEXT = "official-worker-done"


def sse(event: str, payload: dict) -> bytes:
    return (f"event: {event}\ndata: {json.dumps(payload, separators=(',', ':'))}\n\n").encode()


def message_start(model: str) -> list[bytes]:
    return [
        sse(
            "message_start",
            {
                "type": "message_start",
                "message": {
                    "id": "msg_mock",
                    "type": "message",
                    "role": "assistant",
                    "content": [],
                    "model": model,
                    "stop_reason": None,
                    "stop_sequence": None,
                    "usage": {"input_tokens": 10, "output_tokens": 0},
                },
            },
        )
    ]


def message_end(stop_reason: str) -> list[bytes]:
    return [
        sse(
            "message_delta",
            {
                "type": "message_delta",
                "delta": {"stop_reason": stop_reason, "stop_sequence": None},
                "usage": {"output_tokens": 5},
            },
        ),
        sse("message_stop", {"type": "message_stop"}),
    ]


def tool_use_stream(model: str, probe_unknown_tools: bool = False) -> bytes:
    chunks = message_start(model)
    index = 0
    if probe_unknown_tools:
        for tool_id, name, payload in (
            (
                "toolu_probe_delegate",
                "delegate_to_agent",
                {"agent_id": "agt_probe", "message": "probe unknown delegation tool"},
            ),
            (
                "toolu_probe_web_search",
                "web_search",
                {"query": "runtide official worker probe"},
            ),
        ):
            chunks += tool_use_block(index, tool_id, name, payload)
            index += 1
    chunks += tool_use_block(
        index,
        "toolu_official_worker",
        "bash",
        {"command": MARKER_COMMAND},
    )
    chunks += message_end("tool_use")
    return b"".join(chunks)


def tool_use_block(index: int, tool_id: str, name: str, payload: dict) -> list[bytes]:
    input_json = json.dumps(payload, separators=(",", ":"))
    return [
        sse(
            "content_block_start",
            {
                "type": "content_block_start",
                "index": index,
                "content_block": {
                    "type": "tool_use",
                    "id": tool_id,
                    "name": name,
                    "input": {},
                },
            },
        ),
        sse(
            "content_block_delta",
            {
                "type": "content_block_delta",
                "index": index,
                "delta": {"type": "input_json_delta", "partial_json": input_json},
            },
        ),
        sse("content_block_stop", {"type": "content_block_stop", "index": index}),
    ]


def text_stream(model: str, text: str) -> bytes:
    chunks = message_start(model)
    chunks += [
        sse(
            "content_block_start",
            {
                "type": "content_block_start",
                "index": 0,
                "content_block": {"type": "text", "text": ""},
            },
        ),
        sse(
            "content_block_delta",
            {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": text},
            },
        ),
        sse("content_block_stop", {"type": "content_block_stop", "index": 0}),
    ]
    chunks += message_end("end_turn")
    return b"".join(chunks)


def has_tool_result(request: dict) -> bool:
    for message in request.get("messages", []):
        content = message.get("content", [])
        if isinstance(content, list):
            for block in content:
                if isinstance(block, dict) and block.get("type") == "tool_result":
                    return True
    return False


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    probe_unknown_tools = False

    def log_message(self, format, *args):  # noqa: A002
        return

    def do_GET(self):  # noqa: N802
        if self.path == "/healthz":
            body = b'{"status":"ok"}'
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_error(404)

    def do_POST(self):  # noqa: N802
        if not self.path.startswith("/v1/messages"):
            self.send_error(404)
            return
        length = int(self.headers.get("content-length", "0"))
        raw = self.rfile.read(length)
        try:
            request = json.loads(raw or b"{}")
        except json.JSONDecodeError:
            self.send_error(400)
            return
        model = request.get("model", "claude-sonnet-4-6")
        body = (
            text_stream(model, FINAL_TEXT)
            if has_tool_result(request)
            else tool_use_stream(model, self.probe_unknown_tools)
        )
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.send_header("cache-control", "no-cache")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18081)
    parser.add_argument(
        "--probe-unknown-tools",
        action="store_true",
        help="Emit delegate_to_agent and web_search tool_use blocks before bash to probe worker handling",
    )
    args = parser.parse_args()
    Handler.probe_unknown_tools = args.probe_unknown_tools
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"mock provider listening on http://{args.host}:{args.port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        return 0
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
