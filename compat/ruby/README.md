# Ruby SDK compatibility smoke

Runs the official [`anthropic`](https://github.com/anthropics/anthropic-sdk-ruby)
gem (pinned to `2.22.0` in `spec/pins.md`) against a local Runtide server.

## Run

```sh
cd compat/ruby
bundle install
RUNTIDE_API_KEY="$(cat ../../.local-admin-key)" \
RUNTIDE_BASE_URL=http://127.0.0.1:8080 \
bundle exec ruby smoke.rb
```

`RUNTIDE_BASE_URL` defaults to `http://127.0.0.1:8080`. `RUNTIDE_API_KEY` is
required. `RUNTIDE_SMOKE_SSE_TIMEOUT_MS` (default `15000`) bounds the session SSE
stream test. Ruby 3.2 or newer is required by the SDK. The script exits nonzero
on failure and performs best-effort cleanup of created resources.

## Coverage

This Tier 2 smoke covers the `environments`, `agents`, `files`, and `sessions`
resource groups (including session events/SSE, update, and archive). Memory
stores, skills, and vaults are covered by the Tier 1 smokes
(`compat/typescript`, `compat/python`, `compat/go`, `compat/java`); the checked
per-language matrix lives in `../coverage.json`.
