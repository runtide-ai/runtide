# PHP SDK compatibility smoke

Runs the official [`anthropic-ai/sdk`](https://github.com/anthropics/anthropic-sdk-php)
Composer package (pinned to `1.22.0` in `spec/pins.md`) against a local Runtide
server.

## Run

```sh
cd compat/php
composer install
RUNTIDE_API_KEY="$(cat ../../.local-admin-key)" \
RUNTIDE_BASE_URL=http://127.0.0.1:8080 \
php smoke.php
```

`RUNTIDE_BASE_URL` defaults to `http://127.0.0.1:8080`. `RUNTIDE_API_KEY` is
required. `RUNTIDE_SMOKE_SSE_TIMEOUT_MS` (default `15000`) bounds the session SSE
stream test. PHP 8.1 or newer and a PSR-18 HTTP client (Guzzle is required by
`composer.json`) are needed. The script exits nonzero on failure and performs
best-effort cleanup of created resources.

## Coverage

This Tier 2 smoke covers the `environments`, `agents`, `files`, and `sessions`
resource groups (including session events/SSE, update, and archive). Memory
stores, skills, and vaults are covered by the Tier 1 smokes
(`compat/typescript`, `compat/python`, `compat/go`, `compat/java`); the checked
per-language matrix lives in `../coverage.json`.
