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
