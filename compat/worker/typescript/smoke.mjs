#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
// Official @anthropic-ai/sdk EnvironmentWorker compatibility smoke against local Runtide.

import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Anthropic } from "@anthropic-ai/sdk";
import { EnvironmentWorker } from "@anthropic-ai/sdk/helpers/beta/environments";

const baseURL = process.env.RUNTIDE_BASE_URL ?? "http://127.0.0.1:8080";
const apiKey = process.env.RUNTIDE_API_KEY;
if (!apiKey) {
  console.error("RUNTIDE_API_KEY is required");
  process.exit(2);
}
const timeoutMs = Number(process.env.RUNTIDE_WORKER_TIMEOUT_MS ?? 30000);
const stamp = `${Date.now()}-${randomUUID().slice(0, 8)}`;
const markerText = "official-worker-ok";
const finalText = "official-worker-done";
const probeTools = ["send_to_agent", "web_search"];

const admin = new Anthropic({
  apiKey,
  baseURL,
  timeout: 30000,
  maxRetries: 0,
});
const workerClient = new Anthropic({
  apiKey: "unused",
  baseURL,
  timeout: 30000,
  maxRetries: 0,
});

function assert(condition, message) {
  if (!condition) throw new Error(message);
}

async function createEnvironmentKey(environmentId) {
  const response = await fetch(
    `${baseURL}/v1/runtide/admin/environments/${environmentId}/keys`,
    {
      method: "POST",
      headers: {
        "x-api-key": apiKey,
        "anthropic-version": "2023-06-01",
        "anthropic-beta": "managed-agents-2026-04-01",
        "content-type": "application/json",
      },
      body: "{}",
      signal: AbortSignal.timeout(15000),
    },
  );
  if (!response.ok) {
    throw new Error(`environment key request failed with HTTP ${response.status}`);
  }
  const payload = await response.json();
  assert(
    typeof payload.key === "string" && payload.key.startsWith("ma_env_"),
    "missing environment key",
  );
  return payload;
}

async function revokeEnvironmentKey(environmentId, keyId) {
  if (!keyId) return;
  await fetch(
    `${baseURL}/v1/runtide/admin/environments/${environmentId}/keys/${keyId}`,
    {
      method: "DELETE",
      headers: {
        "x-api-key": apiKey,
        "anthropic-version": "2023-06-01",
        "anthropic-beta": "managed-agents-2026-04-01",
      },
      signal: AbortSignal.timeout(5000),
    },
  );
}

function messageText(event) {
  if (!Array.isArray(event.content)) return "";
  return event.content
    .filter((block) => block?.type === "text" && typeof block.text === "string")
    .map((block) => block.text)
    .join("");
}

async function sessionProgress(sessionId) {
  let sawToolResult = false;
  let sawFinal = false;
  let sawIdle = false;
  const probeUses = new Map();
  const probeResults = new Map();
  for await (const event of admin.beta.sessions.events.list(sessionId, {
    limit: 100,
    order: "asc",
  })) {
    if (event.type === "user.tool_result") sawToolResult = true;
    if (event.type === "session.status_idle") sawIdle = true;
    if (event.type === "agent.message" && messageText(event).includes(finalText)) {
      sawFinal = true;
    }
    if (event.type === "agent.tool_use" && probeTools.includes(event.name)) {
      probeUses.set(event.id, event.name);
    }
    if (event.type === "agent.tool_result" || event.type === "user.tool_result") {
      const id = event.tool_use_id;
      if (id) {
        const results = probeResults.get(id) ?? [];
        results.push(event.is_error === true);
        probeResults.set(id, results);
      }
    }
  }
  return { sawToolResult, sawFinal, sawIdle, probeUses, probeResults };
}

function assertProbeResults(progress) {
  const seenNames = new Set(progress.probeUses.values());
  for (const name of probeTools) {
    assert(seenNames.has(name), `session events missing probe tool_use ${name}`);
  }
  for (const [toolUseId, name] of progress.probeUses) {
    const results = progress.probeResults.get(toolUseId) ?? [];
    assert(results.length > 0, `probe tool_use ${name} missing tool result`);
    assert(
      results.every(Boolean),
      `probe tool_use ${name} was reported as a successful tool result`,
    );
  }
}

async function fileHasMarker(path) {
  try {
    return (await readFile(path, "utf8")) === markerText;
  } catch {
    return false;
  }
}

let environment = null;
let environmentKeyId = null;
let agent = null;
let session = null;
let workdir = null;
let abort = null;
let workerRun = null;
let workerError = null;

try {
  environment = await admin.beta.environments.create({
    name: `official-worker-env-${stamp}`,
    config: { type: "self_hosted" },
  });

  const keyPayload = await createEnvironmentKey(environment.id);
  environmentKeyId = keyPayload.id;
  const environmentKey = keyPayload.key;

  agent = await admin.beta.agents.create({
    name: `official-worker-agent-${stamp}`,
    model: "claude-sonnet-4-6",
    tools: [{ type: "agent_toolset_20260401" }],
  });

  session = await admin.beta.sessions.create({
    agent: agent.id,
    environment_id: environment.id,
    title: `official-worker-${stamp}`,
  });

  workdir = await mkdtemp(join(tmpdir(), "runtide-official-worker-"));
  const markerPath = join(workdir, "official-worker-marker.txt");

  abort = new AbortController();
  const worker = new EnvironmentWorker({
    client: workerClient,
    environmentId: environment.id,
    environmentKey,
    workdir,
    maxIdleMs: 500,
    memorySyncIntervalMs: null,
    workerId: `official-ts-worker-${stamp}`,
    signal: abort.signal,
  });

  workerRun = worker.run().catch((error) => {
    if (!abort.signal.aborted) workerError = error;
  });

  await admin.beta.sessions.events.send(session.id, {
    events: [
      {
        type: "user.message",
        content: [{ type: "text", text: "run the worker smoke" }],
      },
    ],
  });

  const deadline = Date.now() + timeoutMs;
  let markerSeen = false;
  let progress = null;
  while (Date.now() < deadline) {
    if (workerError) {
      throw new Error(`EnvironmentWorker stopped unexpectedly: ${workerError}`);
    }
    markerSeen = await fileHasMarker(markerPath);
    if (markerSeen) {
      progress = await sessionProgress(session.id);
      if (progress.sawToolResult && progress.sawFinal && progress.sawIdle) break;
    }
    await new Promise((resolve) => setTimeout(resolve, 200));
  }

  markerSeen = markerSeen || (await fileHasMarker(markerPath));
  if (markerSeen && !(progress?.sawToolResult && progress?.sawFinal && progress?.sawIdle)) {
    progress = await sessionProgress(session.id);
  }

  assert(markerSeen, "official worker did not execute the bash tool marker");
  assert(progress, "session events were not inspected");
  assert(progress.sawToolResult, "session events missing user.tool_result");
  assert(progress.sawFinal, "session events missing final agent.message");
  assert(progress.sawIdle, "session events missing session.status_idle");
  assertProbeResults(progress);

  console.log("TypeScript EnvironmentWorker smoke passed");
} catch (error) {
  console.error(error);
  process.exitCode = 1;
} finally {
  if (abort) abort.abort();
  if (workerRun) {
    let timer;
    await Promise.race([
      workerRun,
      new Promise((resolve) => {
        timer = setTimeout(resolve, 5000);
      }),
    ]);
    clearTimeout(timer);
  }
  try {
    if (session) await admin.beta.sessions.delete(session.id);
  } catch {
    // Best-effort cleanup.
  }
  try {
    if (agent) await admin.beta.agents.archive(agent.id);
  } catch {
    // Best-effort cleanup.
  }
  try {
    if (environmentKeyId && environment) {
      await revokeEnvironmentKey(environment.id, environmentKeyId);
    }
  } catch {
    // Best-effort cleanup.
  }
  try {
    if (environment) await admin.beta.environments.delete(environment.id);
  } catch {
    // Best-effort cleanup.
  }
  try {
    if (workdir) await rm(workdir, { recursive: true, force: true });
  } catch {
    // Best-effort cleanup.
  }
}
