# Runtide starter kits

Runnable, minimal examples for driving a local or deployed Runtide workspace
with the official Anthropic SDKs. All examples point the stock SDK client at
Runtide by base URL only; no SDK patches, no private dependencies, no keys in
the repository.

Set the workspace credentials once (never print or commit them):

```sh
export RUNTIDE_BASE_URL=http://127.0.0.1:8080
export RUNTIDE_API_KEY=ma_key_...
```

Running the session examples also requires a started `ma-server` (with a model
key such as `MA_ANTHROPIC_API_KEY` configured) and an `ma-worker` process
claiming tool work for the created self-hosted environment. Each example
creates new agents/environments/sessions in the workspace and leaves them in
place for inspection.

## Runnable examples

### 1. Python hello session — `python/hello_session.py`

```sh
python3 -m pip install anthropic
python3 examples/starter-kits/python/hello_session.py
```

Creates a self-hosted environment, an agent, and a session; sends one
`user.message`; prints each streamed event type; exits when the session
reports `session.status_idle` (or `session.status_terminated`). Reads
`RUNTIDE_BASE_URL` (default `http://127.0.0.1:8080`) and `RUNTIDE_API_KEY`
(required).

### 2. TypeScript hello session — `typescript/hello_session.ts`

```sh
cd examples/starter-kits/typescript
npm install
npm start          # node hello_session.ts (Node.js >= 22.18, native type stripping)
npm run typecheck  # optional tsc --noEmit check
```

Same flow as the Python example using `@anthropic-ai/sdk` (pinned to the
version in `spec/pins.md`): create environment/agent/session, send one
`user.message`, print streamed events and the agent's reply text, and exit on
`session.status_idle` reporting the `stop_reason` type. Optional
`RUNTIDE_TURN_TIMEOUT_SECONDS` (default 120) aborts the wait with a hint about
starting the worker.

### 3. Human approval (HITL) — `python/hitl_approval.py`

```sh
python3 examples/starter-kits/python/hitl_approval.py           # answer with allow
RUNTIDE_DEMO_DENY=1 python3 examples/starter-kits/python/hitl_approval.py  # deny branch
```

Creates an agent whose `bash` tool carries
`"permission_policy": {"type": "always_ask"}`, sends a task that triggers the
tool, and drives the documented approval contract end to end:

1. the model emits `agent.tool_use`; the session then goes idle with
   `session.status_idle` whose `stop_reason.type == "requires_action"` and
   whose `stop_reason.event_ids` list the pending `agent.tool_use` event ids;
2. the script matches each id to the recorded `agent.tool_use` and submits a
   `user.tool_confirmation` with `result: "allow"` (or `"deny"` plus
   `deny_message` when `RUNTIDE_DEMO_DENY=1`);
3. the turn resumes and the script reads on until the final `stop_reason`
   (`end_turn`), printing the agent's closing message.

Optional variables: `RUNTIDE_MODEL` (default `claude-sonnet-4-6`) and
`RUNTIDE_TURN_TIMEOUT_SECONDS` (stream read timeout, default 120).

### 4. External ACP harness turn — `acp/run_acp_harness.sh`

Runs one session turn on an external standard Zed ACP v1 harness (Codex,
Claude Code, OMP, or any ACP v1 stdio executable you have installed). The
server reads harness definitions from `MA_ACP_HARNESSES_JSON` at startup, so
the example has two steps.

```sh
# Step 1: print the matching config and start ma-server with it.
export ACP_HARNESS_ID=codex                       # e.g. codex, claude-code, omp
export ACP_COMMAND=/absolute/path/to/codex-acp    # the installed executable
export MA_ACP_HARNESSES_JSON="$(examples/starter-kits/acp/run_acp_harness.sh --print-config)"
make run-server

# Step 2: verify registration, bind the agent, run one live turn.
export RUNTIDE_API_KEY=ma_key_...
examples/starter-kits/acp/run_acp_harness.sh
```

The script checks every prerequisite (`curl`/`python3`, API key, harness id,
executable absolute path) and fails with a concrete next step instead of a
fake pass: a distinct exit code when the server is unreachable (3) or the
harness id/version is not registered on the running server (4, with the exact
`MA_ACP_HARNESSES_JSON` restart hint), and exit code 5 on a session error or
turn timeout. On success it prints the bound agent id and the harness's
`agent.message` reply. Optional variables: `ACP_ARGS`, `ACP_CWD`,
`ACP_HARNESS_VERSION`, `ACP_PERMISSION_MODE` (`deny` default, `allow_once`),
`ACP_ENV_ALLOWLIST`, `ACP_MODEL`, `ACP_TURN_TIMEOUT`. In production
deployments, stdio ACP commands additionally require an absolute `command` and
explicit opt-in via `MA_ACP_ALLOW_STDIO_IN_PRODUCTION=true`.

## Scenario templates

Supplementary snippets (not standalone programs); the runnable examples above
cover the basics they build on.

### 1. GitHub pull-request fix

Create an agent with a GitHub repository resource and send a focused task:

```python
import os

agent = client.beta.agents.create(
    name="pr-fix-agent",
    model="claude-sonnet-4-6",
    tools=[{"type": "agent_toolset_20260401"}],
)
session = client.beta.sessions.create(
    agent=agent.id,
    environment_id=environment_id,
    resources=[{
        "type": "github_repository",
        "url": "https://github.com/example/repo.git",
        "authorization_token": os.environ["GITHUB_TOKEN"],
        "mount_path": "/workspace/repo",
        "checkout": {"type": "branch", "name": "main"},
    }],
)
```

Set `GITHUB_TOKEN` to a repository-scoped token before creating the session. Then send a
`user.message` describing the failing test or bug.

### 2. Scheduled audit deployment

Use a deployment with a 5-field POSIX cron schedule and an Asia/Shanghai timezone:

```python
deployment = client.beta.deployments.create(
    name="weekly-audit",
    agent=agent.id,
    environment_id=environment_id,
    schedule={
        "type": "cron",
        "expression": "0 9 * * 1",
        "timezone": "Asia/Shanghai",
    },
    initial_events=[{
        "type": "user.message",
        "content": [{"type": "text", "text": "Audit open issues and summarize risks."}],
    }],
)
```

Use `POST /v1/deployments/{id}/run` for an immediate synchronous smoke run and
`GET /v1/deployment_runs?deployment_id={id}` to inspect history.

### 3. Internal MCP operations

Attach a Streamable HTTP MCP server through an agent toolset:

```python
agent = client.beta.agents.create(
    name="mcp-ops-agent",
    model="claude-sonnet-4-6",
    mcp_servers=[{"type": "url", "name": "internal", "url": "https://mcp.example.internal/mcp"}],
    tools=[{"type": "mcp_toolset", "mcp_server_name": "internal"}],
)
```

Store MCP credentials in a Vault and inject them through the server; never place bearer tokens in
sandbox files or session event payloads.

### 4. Human approval checkpoint

See the runnable `python/hitl_approval.py` above: it creates an `always_ask`
agent tool, watches for `session.status_idle.stop_reason.type ==
"requires_action"`, and answers each pending `agent.tool_use` with a
`user.tool_confirmation`. The event shapes follow `docs/compatibility.md`.
