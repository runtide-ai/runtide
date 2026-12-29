# C# SDK compatibility smoke

Runs the official [`Anthropic`](https://github.com/anthropics/anthropic-sdk-csharp)
NuGet package (pinned to `13.22.0` in `spec/pins.md`) against a local Runtide
server.

## Run

```sh
export RUNTIDE_API_KEY=... # workspace API key
# Optional: RUNTIDE_BASE_URL (default http://127.0.0.1:8080)
# Optional: RUNTIDE_SMOKE_SSE_TIMEOUT_MS (default 15000)
dotnet run --project compat/csharp
```

Requires the .NET 8 SDK. The smoke exits nonzero on any failed assertion and
performs best-effort cleanup of created resources.

## Coverage

This Tier 2 smoke covers the `environments`, `agents`, `files`, and `sessions`
resource groups (including session events/SSE, update, and archive). Memory
stores, skills, and vaults are covered by the Tier 1 smokes
(`compat/typescript`, `compat/python`, `compat/go`, `compat/java`); the checked
per-language matrix lives in `../coverage.json`.
