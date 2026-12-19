# Python SDK compatibility smoke

Runs a smoke test against a local Runtide server using the pinned official
`anthropic==0.125.0` SDK.

## Run

Install into a temporary virtual environment (keeps the repo clean):

```sh
VENV="$(mktemp -d)/venv"
python3 -m venv "$VENV"
"$VENV/bin/pip" install -r compat/python/requirements.txt
RUNTIDE_API_KEY="$(cat .local-admin-key)" \
RUNTIDE_BASE_URL=http://127.0.0.1:8080 \
"$VENV/bin/python" compat/python/smoke.py
```

`RUNTIDE_BASE_URL` defaults to `http://127.0.0.1:8080`. `RUNTIDE_API_KEY` is
required. `RUNTIDE_SMOKE_SSE_TIMEOUT_MS` (default `15000`) bounds the session SSE
stream test. The script exits nonzero on failure.
