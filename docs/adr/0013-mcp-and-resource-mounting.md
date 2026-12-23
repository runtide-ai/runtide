# ADR 0013: MCP tool execution and worker resource mounting

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0002](0002-wire-contract-and-conventions.md), [ADR 0003](0003-tenancy-and-auth.md), [ADR 0004](0004-events-and-state.md), [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0006](0006-deployment-and-sandbox-isolation.md), [ADR 0007](0007-compatibility-acceptance-and-release.md), [ADR 0011](0011-session-version-and-event-extensions.md), [Harness design](../design/ma-harness.md)
- **Amends**: [ADR 0010](0010-credential-dispatch-and-idempotency.md) (adds the session-token-only worker git-credential route to the route-to-extractor matrix)
- **Amended by**: [ADR 0030](0030-mcp-oauth-refresh-and-live-validation.md) (implements OAuth refresh and live validation; post-clone git push/fetch remains deferred), [ADR 0053](0053-mcp-discovery-budgets-and-deferred-tool-exposure.md) (MCP tool discovery becomes bounded and fail-closed), [ADR 0056](0056-mcp-outcome-unknown-retry-authorization.md) (post-dispatch MCP call failures become outcome-unknown and same-input retries require confirmation)

## Context

This decision covers two connected capabilities:

1. The server harness connects to agent-configured MCP servers, discovers their tools, runs
   server-side MCP tool calls with credentials resolved from session vaults, and records canonical
   `agent.mcp_tool_use` / `agent.mcp_tool_result` events without leaking credentials into events,
   logs, or the worker sandbox.
2. The reference worker completes resource mounting: `read_write` memory stores sync local changes
   back with CAS conflict detection, and `github_repository` resources are cloned at the requested
   checkout without persisting the GitHub token in the sandbox.

The repository already has the control-plane, event-log, worker-queue, and harness foundations: agent `mcp_servers`/`mcp_toolset` validation,
session `vault_ids` storage, encrypted vault credentials, encrypted GitHub resource tokens,
canonical harness lifecycle/recovery/fencing, and the official client/worker compatibility matrix.
It does not yet have an MCP client, a runtime credential resolver, MCP event builders/dispatch,
memory write-back, or GitHub cloning. The pinned OpenAPI snapshot defines the wire shapes, and
`ma-harness` already reserves `agent.mcp_tool_use`/`agent.mcp_tool_result`; the `harness_tool_calls`
schema already permits `family = 'mcp'`.

## Decision

### 1. MCP transport, discovery, permissions, and events

- **Client dependency.** Use the `modelcontextprotocol/rust-sdk` (`rmcp`) crate, pinned to an exact
  version in the workspace `Cargo.toml`, inside `ma-harness`. It uses Streamable HTTP transport
  only. Legacy HTTP+SSE and stdio transports are out of scope.
- **Tool catalog.** For each active `mcp_toolset`, the harness discovers tools from its named
  `mcp_servers` entry and evaluates each discovered tool through the existing permission-policy
  model using the toolset `default_config` and per-tool `configs`. Disabled or unknown tools fail
  closed. Model-facing names use the official composed `{mcp_server_name}_{tool_name}` form;
  collisions are rejected before the model request rather than silently renamed.
- **Execution.** MCP calls run in the server harness, not in a worker. Calls are sequential per
  session run. Discovery and calls are bounded by the harness model/tool timeout path and
  observe interrupt and lease-renewal events. A call that has emitted `agent.mcp_tool_use` is never
  retried automatically after an uncertain completion; lease loss/interrupt/recovery closes it with
  an error `agent.mcp_tool_result` and the same fencing rules as builtin tool calls.
- **Events and storage.** Persist `agent.mcp_tool_use` with `name`, `mcp_server_name`, `input`,
  optional `evaluated_permission`, and `processed_at`; persist `agent.mcp_tool_result` with
  `mcp_tool_use_id`, content, `is_error`, and `processed_at`. Track open calls in
  `harness_tool_calls` with `family = 'mcp'` and correlation to the result event. Recovery must
  close an in-flight MCP call instead of re-running it.
- **Errors.** MCP authentication/connection failures use the official session error types
  (`mcp_authentication_failed_error`, `mcp_connection_failed_error`) with the server name and the
  existing retry classification; failures after a tool-use event become an error MCP tool result.
- **Outbound safety.** Only `http`/`https` MCP URLs are accepted; credentials in URLs are rejected.
  Redirects are disabled when sending credentials. In `production`, MCP endpoints require HTTPS and
  loopback/link-local/private-network targets are rejected unless the host is explicitly allowlisted
  by configuration; the `development` profile allows local loopback endpoints for tests.

### 2. Vault credential resolution

- A runtime resolver owned by the server (constructed from `Store` and `Arc<dyn Kms>`) resolves
  credentials for a session's configured `vault_ids` and matches active credentials by normalized
  `auth.mcp_server_url` to the MCP server URL. Zero matches means an unauthenticated connection;
  more than one active match is an ambiguity error (fail closed).
- The initial MCP client supports `static_bearer` credentials and `mcp_oauth` credentials that already contain an
  unexpired stored `access_token`: both inject `Authorization: Bearer <token>` on the outbound MCP
  HTTP request only. Automatic OAuth refresh, live `mcp_oauth_validate` probing, and browser/OAuth
  authorization flows are deferred and recorded in `docs/compatibility.md`.
- Plaintext credentials exist only in server process memory for the outbound request. They are
  never written to events, audit rows, logs, session snapshots, worker secrets, sandbox files, or
  error messages. Archived vaults/credentials fail closed.

### 3. Worker memory write-back

- For `read_write` memory-store mounts, the worker records the baseline SHA-256/content for each
  hydrated memory file. After each tool call and on clean session end, it reconciles local changes
  with the memory API: new files create, changed files update with
  `expected_content_sha256`, deleted files delete with the expected hash precondition. Files under
  `read_only` mounts are never written back, and write/edit tools reject changes under read-only
  mount roots.
- A CAS or path conflict (`409 memory_precondition_failed_error` /
  `memory_path_conflict_error`) never overwrites server state or silently drops local changes. It
  surfaces as an error on the associated tool result when a tool call is in flight (or as the
  worker's final sync error at session end), stops further sync for that store, and leaves the
  server record untouched. The server remains the CAS authority.
- Mounted directories/files use private permissions (`0700` directories, `0600` files). Paths use
  the memory `path` normalized under the resource `mount_path`; existing path validation rules
  apply.

### 4. GitHub repository hydration and credential boundary

- **Hydration.** The worker hydrates each active `github_repository` resource during `hydrate()`
  from public session metadata only: `id`, `url`, `mount_path` (default
  `/workspace/<repo-name>`), and `checkout`. The token is never added to the session payload, work
  claim, work secret, public resource responses, events, or logs.
- **Worker credential extension.** The server adds a worker-only route:
  `POST /v1/runtide/session-resources/{resource_id}/git-credential`. Authentication accepts only
  the session token carried by the current work claim; workspace API keys and other credentials
  are rejected. The server verifies that the session is active and that `resource_id` belongs to
  the token's workspace/session, is an active `github_repository`, and has not been archived or
  deleted. On success it returns:
  `{ "username": "x-access-token", "password": "<resource-token>" }`.
  The response is `Cache-Control: no-store`; its body is never logged, emitted as an event, or
  copied into audit rows. Token rotation is observed by the next credential request; the worker
  does not cache credentials across clones.
- **Token delivery to git.** The worker runs clone and checkout as controlled git child processes
  against the sandbox working tree, never through the model-visible shell. Credentials reach only
  that short-lived git child process through a URL-scoped
  `http.<repository-origin>.extraHeader` (`Authorization: Basic` with
  `x-access-token:<token>`) supplied as temporary child-process configuration or through an
  inherited one-shot askpass pipe. `GIT_TERMINAL_PROMPT=0` is set. The token is never placed in the
  clone URL, git argv, `.git/config`, `~/.git-credentials`, a sandbox environment file, a
  persistent sandbox environment variable, or any workspace file.
- **Clone and checkout semantics.** The clone is created at the resource `mount_path` from the
  bare HTTPS URL and must resolve the requested `checkout` branch or commit. A branch mismatch or
  unreachable commit fails the hydration; the worker never silently checks out a different ref.
  The worker resets/verifies `remote.origin.url` is the bare URL and verifies `.git/config`
  contains no token before marking hydration successful. Clone, checkout, or verification failure
  removes the partial target directory and fails the work item before any agent turn starts.
- **Scope.** Initial hydration covers clone and checkout only. Persistent in-sandbox credentials for later
  `git push`/`git fetch` are out of scope and are recorded as a compatibility delta. If later
  required, in-sandbox git authentication uses a session-scoped helper that resolves credentials
  per operation (the Orca pattern) rather than storing a token in the sandbox. OMA's GitHub App
  Bonds, token-omitted anonymous clones, `github_repo` aliases, and `local_path` mounts are not
  part of the official contract.

### 5. Tests and acceptance

- Local mock Streamable HTTP MCP server tests: discovery, tool permission allow/deny/ask, tool call
  + result events, bearer credential injection from vault, auth failure, timeout, interrupt/cancel,
  lease loss/recovery, and credential redaction.
- Worker tests: memory write-back create/update/delete with CAS success and 409 conflict, read-only
  rejection, final sync, cleanup, and permissions; local git fixture clone with branch/commit
  checkout and failure cleanup.
- GitHub credential tests: session-token-only authorization; cross-workspace, cross-session,
  archived, and deleted resource rejection; token rotation reflected by the next credential
  request; `no-store`; and token absent from session/work payloads, events, logs, `.git/config`,
  remote URLs, sandbox files, and git argv.
- Existing official client/worker compatibility matrix and stress/fault tests remain required.

## Consequences

- `ma-harness` gains the pinned `rmcp` dependency and a server-side MCP module; `ma-store` gains a
  runtime credential resolver; `ma-server` injects the resolver/KMS dependency into the harness.
- MCP tool runs become server-side work tracked in `harness_tool_calls` (`family = 'mcp'`); the
  existing schema already allows this, so no migration is required for the family. MCP calls have
  at-most-once semantics after `agent.mcp_tool_use` emission.
- `docs/compatibility.md` records the `/v1/runtide` git-credential extension, the OAuth-refresh
  deferral, and the post-clone git push/fetch deferral.
- GitHub tokens and MCP credentials never cross into sandbox files, event payloads, or logs. A
  GitHub token exists transiently in server memory, the worker's HTTP response, and the
  worker-owned git child process environment/pipe for the duration of one clone; it is not
  persisted by either process.
- A compromised worker can read the GitHub tokens of sessions it is currently authorized to run.
  This is the same trust boundary as worker access to session file and memory content; per-resource
  tokens and rotation mitigate cross-session exposure.
- The worker gains write-back CAS logic and clone/checkout support without adding a new crate
  boundary. No schema migration is required: encrypted resource tokens and rotation already exist.
- The server gains a session-token-authenticated credential route and KMS-backed resolution path;
  the route is an implementation extension and is not part of the public Anthropic wire API.

## Rejected alternatives

- **Hand-written MCP JSON-RPC client.** Rejected: `rmcp` is the maintained Rust SDK and the
  repository already selected it in the harness design; hand-writing transport/lifecycle would add
  security and compatibility risk.
- **Putting GitHub tokens in the public session-resource response or work secret.** Rejected: the
  public schema forbids returning the token, and work-secret embedding makes rotation and claim
  replay harder to reason about. A session-token-scoped short-lived credential endpoint keeps the
  token memory-only and auditable.
- **Server-side clone and stream the working tree into the sandbox.** Rejected: it requires
  a new blob/tunnel transfer protocol and works poorly for large repositories; worker-side clone
  matches the official worker resource-hydration boundary. It can be revisited if a future remote
  sandbox provider requires it.
- **Embedding the GitHub token in the clone URL or git argv (Orca host-clone pattern).** Rejected:
  the token would be visible in host process arguments and risks lingering in error logs or remote
  configuration. A URL-scoped child-process header or one-shot askpass pipe gives the same
  host-side clone behavior without exposing secrets in argv or persisted files.
- **Persisting a credential helper in the sandbox.** Rejected for the initial scope: initial hydration only
  requires clone/checkout, and storing push/fetch credentials inside the sandbox widens the
  credential lifetime. A future per-operation session-scoped helper can add authenticated
  post-clone git operations without changing the clone credential boundary.
- **OMA command-scoped sandbox `GIT_CONFIG_*` injection.** Rejected: it only attaches credentials
  to commands beginning with `git`, leaving `cd repo && git ...` without authentication and
  putting the token into sandbox-visible environment for the git invocation. The worker keeps the
  credential in its own one-shot git child instead.
- **Placeholder + egress-proxy token substitution.** Rejected initially because the reference
  worker's local sandbox has no outbound credential-proxy layer; this is the preferred upgrade
  when a remote sandbox provider offers enforced egress transforms.
- **Bond-backed GitHub App credentials or anonymous token-omitted clones.** Rejected:
  the official Claude contract requires `authorization_token`; adding workspace Bonds, GitHub App
  linking, or anonymous clone semantics would introduce a second credential model before the
  official one is complete.
- **Full OAuth refresh and live MCP probing.** Rejected for the initial scope: it adds an
  external authorization flow and token-refresh state machine; static bearer and stored unexpired
  OAuth access tokens satisfy the vault-backed MCP acceptance test and can be extended without
  changing the wire/event contract.
- **Automatic retry of MCP tool calls after an uncertain completion.** Rejected: MCP tools can have
  side effects. Only pre-execution connection failures are retryable; uncertain calls close with an
  error result and require explicit authorization to repeat.
- **Silent memory conflict overwrite or merge.** Rejected: the memory API defines CAS
  preconditions; conflicts must surface as errors and preserve server authority.
