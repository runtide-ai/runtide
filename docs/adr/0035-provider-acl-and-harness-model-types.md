# ADR 0035: Provider Anti-Corruption Layer and Harness Model Types

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0004](0004-events-and-state.md), [ADR 0029](0029-deployments-and-models-api.md)

## Context

`opencode-ai = "=0.1.1"` accelerates multi-provider protocol handling (HTTP request assembly,
Anthropic Messages SSE parsing, tool-call JSON decoding, and provider error classification) inside
`ma-provider`. However, `opencode-ai` types previously leaked across crate boundaries into both
`ma-harness` (`context.rs`, `policy.rs`, `provider.rs`, `retry.rs`) and `ma-server`
(`harness/model.rs`, `harness/support.rs`, and 7 integration test targets).

Leaking a pre-1.0, exact-pinned (`=0.1.1`) external SDK across the harness domain and server
control plane creates three architectural risks:

1. **Blast radius on upgrades or replacement**: Any breaking change in `opencode-ai` (or replacing
   it with another provider adapter) forces edits across `ma-harness`, `ma-server`, and integration
   tests instead of staying localized inside `ma-provider`.
2. **Persistence coupling**: `harness_model_attempts.provider_state` stores serialized
   `AssistantMessage` JSON for same-route reasoning/thinking replay. Coupling that persisted JSON
   directly to a third-party crate's serde representation risks silent deserialization drift across
   upgrades.
3. **Domain boundary erosion**: `ma-harness` is the provider-neutral event-to-context projection
   and policy core; its public API should not expose third-party SDK error or streaming types.

## Decision

1. **Keep `opencode-ai = "=0.1.1"` confined strictly to `ma-provider`.**
   - `ma-provider` retains `opencode-ai` as its internal protocol and streaming engine so we keep
     its protocol work while isolating external SDK churn.
   - `ma-harness` and `ma-server` remove `opencode-ai` from their `Cargo.toml` dependencies and
     import no `opencode_ai` symbols anywhere in `src/` or `tests/`.

2. **`ma-harness::model` owns the minimal canonical model and stream types.**
   - `ma-harness` defines provider-neutral `Message`, `UserContentPart`, `AssistantMessage`,
     `AssistantContentPart`, `TextPart`, `ReasoningPart`, `ToolCallPart`, `ToolMessage`,
     `ToolResultPart`, `ToolResultValue`, `ToolDefinition`, `ToolEntry`, `ModelUsage`,
     `FinishReason`, `FinishDetails`, `ModelStreamEvent`, and `ModelEventStream`.
   - `ModelProviderRoute::stream` returns `Result<ModelEventStream, ProviderFailure>`, where every
     stream item is `Result<ModelStreamEvent, ProviderFailure>`. Mid-stream provider errors are
     classified inside `ma-provider` before crossing into `ma-harness` or `ma-server`.
   - `ma-harness::retry` classifies provider-neutral `ProviderErrorKind` and `ProviderFailure`
     instead of `opencode_ai::AiError`.

3. **Preserve wire and persistence compatibility for `provider_state`.**
   - `ma_harness::model::AssistantMessage` and `AssistantContentPart` use the same internally tagged
     JSON shape (`type: "text" | "reasoning" | "tool-call"`, `#[serde(other)] Other`) previously
     written by `opencode-ai = "=0.1.1"` into `harness_model_attempts.provider_state`, including
     camelCase `providerExecuted` on tool calls and optional top-level `native` metadata, so existing
     persisted rows deserialize without a database migration.
   - `ma-provider` carries a conversion module (`convert/mod.rs`) plus round-trip unit tests asserting
     exact JSON compatibility between `opencode_ai::AssistantMessage` and
     `ma_harness::model::AssistantMessage`.

## Consequences

- **Easier**: Upgrading `opencode-ai`, adding OpenAI/Gemini/Bedrock adapters, or replacing the
  underlying provider transport touches only `crates/ma-provider/`. `ma-harness` and `ma-server`
  compile with a smaller, fully owned domain model.
- **Harder**: `ma-provider/src/convert/mod.rs` maintains explicit mapping functions between
  `ma_harness::model::*` and `opencode_ai::*`.
- **Docs updated**: `docs/architecture.md` reflects that `ma-harness` owns provider-neutral model
  types and `opencode-ai` is encapsulated in `ma-provider`.
- **Out of scope**: Replacing `opencode-ai` inside `ma-provider` or enabling additional upstream
  model providers (OpenAI/Google) in `ProviderRouter`.

## Rejected alternatives

- **Rewrite the Anthropic Messages SSE client from scratch immediately**: Unnecessary rework when
  `opencode-ai = "=0.1.1"` already passes the streaming and tool-call suite; the ACL captures the
  decoupling benefit at a fraction of the cost and leaves future replacement trivial.
- **Keep `opencode-ai` re-exported through `ma-harness`**: Continues coupling `ma-harness` and
  `ma-server` to third-party enum variants, `#[non_exhaustive]` shapes, and `AiError`.
