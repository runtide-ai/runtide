<!-- SPDX-License-Identifier: Apache-2.0 -->
# Java SDK compatibility smoke

Runs the official `com.anthropic:anthropic-java` SDK (pinned to `3.22.0` in
`spec/pins.md`) against a local Runtide server.

## Run

```bash
export RUNTIDE_API_KEY=... # workspace API key
# Optional: RUNTIDE_BASE_URL (default http://127.0.0.1:8080)
# Optional: RUNTIDE_SMOKE_SSE_TIMEOUT_MS (default 15000)
./run.sh
```

The script compiles `src/main/java/Smoke.java` with Maven (JDK 17+) and runs the
smoke. It exits nonzero on any assertion failure. Created resources are cleaned
up best-effort.
