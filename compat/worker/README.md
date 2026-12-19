# Official EnvironmentWorker / ant CLI compatibility smokes

These smokes run the official Anthropic environment-worker implementations against a local Runtide
server. They need **no real Anthropic account or API key**: a local deterministic mock Anthropic
Messages provider (`mock_provider.py`) streams a `bash` tool call followed by a final text reply,
and the server is configured with `MA_ANTHROPIC_BASE_URL` pointing at it.

Files:

- `mock_provider.py` — local `/v1/messages` SSE mock provider.
- `python_worker_smoke.py` — official Python `EnvironmentWorker`.
- `typescript/` — official TypeScript `EnvironmentWorker` (`@anthropic-ai/sdk` 1.21.0).
- `go/` — official Go `EnvironmentWorker` (`anthropic-sdk-go` v1.84.0).
- `ant/smoke.py` — official `ant beta:worker poll` CLI (pinned v2.20.0 release with checksum).

Local run outline (with Postgres and `ma-server` configured to use the mock provider):

```sh
python3 compat/worker/mock_provider.py --host 127.0.0.1 --port 18081 &
RUNTIDE_BASE_URL=http://127.0.0.1:18080 \
RUNTIDE_API_KEY="$(cat .local-admin-key)" \
python3 compat/worker/ant/smoke.py
```

See `docs/testing.md` for the full CI matrix and environment requirements.
