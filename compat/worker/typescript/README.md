# TypeScript EnvironmentWorker compatibility smoke

Runs an official [`@anthropic-ai/sdk`](https://github.com/anthropics/anthropic-sdk-typescript)
`EnvironmentWorker` smoke against a local Runtide server with a mock Anthropic provider.
The SDK is pinned to `1.21.0`.

The smoke creates a self-hosted environment, issues an environment key through the
Runtide admin API, creates an agent and session, starts the official
`EnvironmentWorker` with the default host toolset, and sends a `user.message`. It waits
for the worker to write `official-worker-marker.txt` in its temp workdir and for the
session events to contain both `user.tool_result` and the final `agent.message`
(`official-worker-done`), then cancels the worker and cleans up best effort.

## Run

```sh
cd compat/worker/typescript
npm install --no-audit --no-fund
RUNTIDE_API_KEY="$(cat ../../../.local-admin-key)" \
RUNTIDE_BASE_URL=http://127.0.0.1:8080 \
npm run smoke
```

Environment:

- `RUNTIDE_API_KEY` (required): workspace admin API key.
- `RUNTIDE_BASE_URL` (optional): server base URL, defaults to `http://127.0.0.1:8080`.
- `RUNTIDE_WORKER_TIMEOUT_MS` (optional): bound for marker and session-event
  convergence in milliseconds, defaults to `30000`.

The mock provider must be wired to the server (for example the repository's
`compat/worker/mock_provider.py`). The script exits nonzero on any failed assertion
and performs best-effort cleanup of created sessions, agents, environments, keys, and
its temporary workdir.
