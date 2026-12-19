// SPDX-License-Identifier: Apache-2.0
/**
 * Minimal official-SDK starter for a Runtide workspace (TypeScript).
 *
 * Creates a self-hosted environment, an agent, and a session with the pinned
 * @anthropic-ai/sdk (zero API surface changes, only the base URL points at
 * Runtide), sends one user message, and waits for the turn to finish.
 *
 * Run with Node.js >= 22.18 (native TypeScript type stripping):
 *   npm install
 *   node hello_session.ts
 *
 * Environment:
 *   RUNTIDE_BASE_URL             default http://127.0.0.1:8080
 *   RUNTIDE_API_KEY              required workspace API key
 *   RUNTIDE_TURN_TIMEOUT_SECONDS default 120
 */
import { Anthropic } from "@anthropic-ai/sdk";

const baseURL = process.env.RUNTIDE_BASE_URL ?? "http://127.0.0.1:8080";
const apiKey = process.env.RUNTIDE_API_KEY;
if (!apiKey) {
  console.error("RUNTIDE_API_KEY is required");
  process.exit(2);
}
const turnTimeoutMs =
  Number(process.env.RUNTIDE_TURN_TIMEOUT_SECONDS ?? "120") * 1000;

const client = new Anthropic({ apiKey, baseURL, maxRetries: 0 });

// Session stream events are read through a minimal structural view so this
// example does not depend on SDK union members for beta event shapes.
interface SessionEvent {
  type: string;
  stop_reason?: { type?: string; event_ids?: string[] };
  content?: Array<{ type?: string; text?: string }>;
}

const environment = await client.beta.environments.create({
  name: "starter-environment",
  config: { type: "self_hosted" },
});
const agent = await client.beta.agents.create({
  name: "starter-agent",
  model: "claude-sonnet-4-6",
  tools: [{ type: "agent_toolset_20260401" }],
});
const session = await client.beta.sessions.create({
  agent: agent.id,
  environment_id: environment.id,
  title: "hello from starter kit (typescript)",
});

const abort = new AbortController();
const timer = setTimeout(() => abort.abort(), turnTimeoutMs);
let finished = false;
try {
  const stream = await client.beta.sessions.events.stream(session.id, undefined, {
    signal: abort.signal,
  });
  await client.beta.sessions.events.send(session.id, {
    events: [
      {
        type: "user.message",
        content: [{ type: "text", text: "Say hello from Runtide." }],
      },
    ],
  });
  for await (const raw of stream) {
    const event = raw as unknown as SessionEvent;
    console.log(event.type);
    if (event.type === "agent.message") {
      const text = (event.content ?? [])
        .filter((block) => block.type === "text" && block.text)
        .map((block) => block.text)
        .join("\n");
      if (text) console.log(`agent: ${text}`);
    }
    if (event.type === "session.status_idle") {
      const reason = event.stop_reason?.type ?? "unknown";
      console.log(`turn finished: stop_reason=${reason}`);
      if (reason === "requires_action") {
        console.log(
          "this turn needs tool approvals; see python/hitl_approval.py",
        );
      }
      finished = true;
      break;
    }
    if (event.type === "session.status_terminated" || event.type === "session.error") {
      finished = event.type === "session.status_terminated";
      break;
    }
  }
} catch (error) {
  if (abort.signal.aborted) {
    console.error(
      `timed out after ${turnTimeoutMs}ms waiting for the turn to finish; ` +
        "is ma-server reachable and an ma-worker consuming this environment?",
    );
    process.exit(1);
  }
  throw error;
} finally {
  clearTimeout(timer);
}
if (!finished) {
  console.error("stream ended before the session reached a terminal state");
  process.exit(1);
}
