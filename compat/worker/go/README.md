# Go EnvironmentWorker compatibility smoke

Official [`anthropic-sdk-go`](https://github.com/anthropics/anthropic-sdk-go)
`lib/environments.EnvironmentWorker` compatibility smoke against a running
Runtide server. Pin: `v1.84.0` (see `spec/pins.md`).

## Run

```sh
cd compat/worker/go
RUNTIDE_API_KEY="$(cat ../../../.local-admin-key)" go run .
```

Environment:

- `RUNTIDE_API_KEY` (required): workspace API key.
- `RUNTIDE_BASE_URL` (optional): server base URL, defaults to
  `http://127.0.0.1:8080`.
- `RUNTIDE_WORKER_TIMEOUT_MS` (optional): wait timeout in milliseconds,
  defaults to `30000`.

The smoke creates a self-hosted environment, issues an environment key, creates
an agent and session, runs the official `EnvironmentWorker` with the default
agent toolset, and waits for it to execute the bash tool (writing
`official-worker-marker.txt` in its workdir) and for the session events to
reach the final `agent.message`. It then cancels the worker and performs
best-effort cleanup.

Existing Go 1.24 or newer toolchain is required (`go 1.24` in `go.mod`).
