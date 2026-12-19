# Go SDK compatibility smoke

Official [`anthropic-sdk-go`](https://github.com/anthropics/anthropic-sdk-go) compatibility
smoke test against a running Runtide server. Pin: `v1.84.0` (see `spec/pins.md`).

## Run

```sh
cd compat/go
RUNTIDE_API_KEY="$(cat ../../.local-admin-key)" go run .
```

Environment:

- `RUNTIDE_API_KEY` (required): workspace API key.
- `RUNTIDE_BASE_URL` (optional): server base URL, defaults to `http://127.0.0.1:8080`.
- `RUNTIDE_SMOKE_SSE_TIMEOUT_MS` (optional): SSE stream timeout in milliseconds,
  defaults to `15000`.

Existing Go 1.24 or newer toolchain is required (`go 1.24` in `go.mod`).
The smoke exits nonzero on any failed assertion and performs best-effort cleanup of
created resources.
