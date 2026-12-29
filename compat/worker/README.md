# Official EnvironmentWorker / ant CLI compatibility smokes

These smokes run the official Anthropic environment-worker implementations against a local Runtide
server. They need **no real Anthropic account or API key**: a local deterministic mock Anthropic
Messages provider (`mock_provider.py`) streams a `bash` tool call followed by a final text reply,
and the server is configured with `MA_ANTHROPIC_BASE_URL` pointing at it. The CI
`official-worker-compat` matrix starts the mock provider with `--probe-unknown-tools`, so each
official worker receives unknown `send_to_agent` and `web_search` tool-use events before the
`bash` call; a worker that stops or reports a fatal tool error for them fails its smoke. Every
worker smoke also asserts from the paginated session event log that both probe `agent.tool_use`
events appeared, each settled with an error tool result, and neither was reported as a successful
tool result.

Files:

- `mock_provider.py` — local `/v1/messages` SSE mock provider. `--probe-unknown-tools`
  additionally emits `agent.tool_use` blocks for `send_to_agent` and `web_search` before the
  `bash` call so the official-worker smoke matrix verifies that each worker ignores unknown tool
  names instead of reporting an error or stopping work (ADR 0045 / ADR 0072); smokes fail if
  either probe is missing from the event log, has no tool result, or settles as a success.
- `python_worker_smoke.py` — official Python `EnvironmentWorker`.
- `typescript/` — official TypeScript `EnvironmentWorker` (`@anthropic-ai/sdk` 1.21.0).
- `go/` — official Go `EnvironmentWorker` (`anthropic-sdk-go` v1.84.0).
- `ant/smoke.py` — official `ant beta:worker poll` CLI (pinned v2.20.0 release with checksum).

Local run outline (with Postgres and `ma-server` configured to use the mock provider):

```sh
python3 compat/worker/mock_provider.py --host 127.0.0.1 --port 18081 --probe-unknown-tools &
RUNTIDE_BASE_URL=http://127.0.0.1:18080 \
RUNTIDE_API_KEY="$(cat .local-admin-key)" \
python3 compat/worker/ant/smoke.py
```

See `docs/testing.md` for the full CI matrix and environment requirements.
