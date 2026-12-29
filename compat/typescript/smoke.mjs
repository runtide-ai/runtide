#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
// Official @anthropic-ai/sdk compatibility smoke against a local Runtide server.

import { createHash } from "node:crypto";
import { Anthropic } from "@anthropic-ai/sdk";

const baseURL = process.env.RUNTIDE_BASE_URL ?? "http://127.0.0.1:8080";
const apiKey = process.env.RUNTIDE_API_KEY;
if (!apiKey) {
  console.error("RUNTIDE_API_KEY is required");
  process.exit(2);
}
const client = new Anthropic({ apiKey, baseURL, maxRetries: 0 });
const stamp = `${Date.now()}`;
const created = [];

function assert(condition, message) {
  if (!condition) throw new Error(message);
}

async function withTimeout(promise, ms, label, onTimeout) {
  let timer;
  promise.catch(() => {});
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => {
      onTimeout?.();
      reject(new Error(`${label} timed out after ${ms}ms`));
    }, ms);
  });
  try {
    return await Promise.race([promise, timeout]);
  } finally {
    clearTimeout(timer);
  }
}

function expectStatus(promise, status, label) {
  return promise.then(
    () => {
      throw new Error(`${label}: expected HTTP ${status}, got success`);
    },
    (error) => {
      assert(error?.status === status, `${label}: expected HTTP ${status}, got ${error?.status}`);
      assert(error?.error?.type === "error", `${label}: missing error envelope type`);
      assert(typeof error?.error?.error?.message === "string", `${label}: missing error message`);
      return error;
    },
  );
}

async function cleanup() {
  for (const step of created.reverse()) {
    try {
      await step();
    } catch {
      // Best-effort cleanup; CI uses a disposable database.
    }
  }
}

try {
  // Error envelope: unsupported cloud environments are rejected.
  await expectStatus(
    client.beta.environments.create({
      name: `sdk-smoke-cloud-${stamp}`,
      config: { type: "cloud" },
    }),
    400,
    "cloud environment",
  );

  // Idempotency-Key replay.
  const idemKey = `sdk-smoke-${stamp}`;
  const env = await client.beta.environments.create(
    {
      name: `sdk-smoke-env-${stamp}`,
      config: { type: "self_hosted" },
      metadata: { smoke: "1" },
    },
    { headers: { "Idempotency-Key": idemKey } },
  );
  created.push(() => client.beta.environments.delete(env.id));
  const envReplay = await client.beta.environments.create(
    {
      name: `sdk-smoke-env-${stamp}`,
      config: { type: "self_hosted" },
      metadata: { smoke: "1" },
    },
    { headers: { "Idempotency-Key": idemKey } },
  );
  assert(envReplay.id === env.id, "idempotent environment create returned a different id");
  const envList = await client.beta.environments.list({ limit: 10 }).then((page) => page.data);
  assert(envList.some((item) => item.id === env.id), "environment list missing created item");
  const envFetched = await client.beta.environments.retrieve(env.id);
  assert(envFetched.id === env.id, "environment retrieve mismatch");
  const envUpdated = await client.beta.environments.update(env.id, {
    description: "sdk smoke",
  });
  assert(envUpdated.description === "sdk smoke", "environment update mismatch");

  // Agent CRUD, versions, and optimistic concurrency.
  const agent = await client.beta.agents.create({
    name: `sdk-smoke-agent-${stamp}`,
    model: "claude-sonnet-4-6",
    description: "sdk smoke",
    tools: [{ type: "agent_toolset_20260401" }],
    metadata: { smoke: "1" },
  });
  created.push(() => client.beta.agents.archive(agent.id));
  assert(agent.version === 1, "new agent version should be 1");
  const agentFetched = await client.beta.agents.retrieve(agent.id);
  assert(agentFetched.id === agent.id, "agent retrieve mismatch");
  const agentList = await client.beta.agents.list({ limit: 10 }).then((page) => page.data);
  assert(agentList.some((item) => item.id === agent.id), "agent list missing created item");
  const agentUpdated = await client.beta.agents.update(agent.id, {
    version: 1,
    description: "sdk smoke v2",
  });
  assert(agentUpdated.version === 2, "agent update should create version 2");
  const versions = await client.beta.agents.versions
    .list(agent.id, { limit: 10 })
    .then((page) => page.data);
  assert(versions.some((item) => item.version === 2), "agent versions missing v2");

  // Files upload/list/metadata/download/delete.
  const fileContent = `sdk smoke file ${stamp}\n`;
  const file = await client.beta.files.upload({
    file: new File([fileContent], `smoke-${stamp}.txt`, { type: "text/plain" }),
  });
  created.push(() => client.beta.files.delete(file.id));
  const metadata = await client.beta.files.retrieveMetadata(file.id);
  assert(metadata.id === file.id, "file metadata mismatch");
  assert(metadata.size_bytes === Buffer.byteLength(fileContent), "file size mismatch");
  const files = await client.beta.files.list({ limit: 10 }).then((page) => page.data);
  assert(files.some((item) => item.id === file.id), "file list missing uploaded file");
  const download = await client.beta.files.download(file.id);
  const downloaded = await download.text();
  assert(downloaded === fileContent, "file download content mismatch");

  // Memory store and memories CRUD + version list.
  const store = await client.beta.memoryStores.create({
    name: `sdk-smoke-store-${stamp}`,
    description: "sdk smoke",
  });
  created.push(() => client.beta.memoryStores.delete(store.id));
  const storeFetched = await client.beta.memoryStores.retrieve(store.id);
  assert(storeFetched.id === store.id, "memory store retrieve mismatch");
  const stores = await client.beta.memoryStores.list({ limit: 10 }).then((page) => page.data);
  assert(stores.some((item) => item.id === store.id), "memory store list missing item");
  const memory = await client.beta.memoryStores.memories.create(store.id, {
    path: `/notes/smoke-${stamp}.md`,
    content: "first",
    view: "full",
  });
  let memoryDeleted = false;
  let currentMemorySha = memory.content_sha256;
  created.push(async () => {
    if (memoryDeleted) return;
    await client.beta.memoryStores.memories.delete(memory.id, {
      memory_store_id: store.id,
      expected_content_sha256: currentMemorySha,
    });
    memoryDeleted = true;
  });
  assert(memory.content === "first", "memory create content mismatch");
  const memorySha = createHash("sha256").update("second").digest("hex");
  const memoryUpdated = await client.beta.memoryStores.memories.update(memory.id, {
    memory_store_id: store.id,
    content: "second",
    view: "full",
  });
  assert(memoryUpdated.content === "second", "memory update content mismatch");
  assert(memoryUpdated.content_sha256 === memorySha, "memory update hash mismatch");
  currentMemorySha = memoryUpdated.content_sha256;
  const memories = await client.beta.memoryStores.memories
    .list(store.id, { limit: 10 })
    .then((page) => page.data);
  assert(memories.some((item) => item.id === memory.id), "memory list missing item");
  await expectStatus(
    client.beta.memoryStores.memories.delete(memory.id, {
      memory_store_id: store.id,
      expected_content_sha256: memory.content_sha256,
    }),
    409,
    "memory delete precondition",
  );
  const deletedMemory = await client.beta.memoryStores.memories.delete(memory.id, {
    memory_store_id: store.id,
    expected_content_sha256: memoryUpdated.content_sha256,
  });
  assert(deletedMemory.id === memory.id, "memory delete id mismatch");
  memoryDeleted = true;
  const memoryVersions = await client.beta.memoryStores.memoryVersions
    .list(store.id, { limit: 10 })
    .then((page) => page.data);
  assert(memoryVersions.length >= 3, "memory versions should include create, update, and delete");

  // Skill creation, version listing/content, and retrieval.
  const skillManifest = `---\nname: sdk-smoke-${stamp}\ndescription: sdk smoke\n---\n# Smoke\n`;
  const skill = await client.beta.skills.create({
    files: [
      new File([skillManifest], `sdk-smoke-${stamp}/SKILL.md`, { type: "text/markdown" }),
    ],
    display_name: `sdk-smoke-${stamp}`,
  });
  created.push(() => client.beta.skills.delete(skill.id));
  const skillFetched = await client.beta.skills.retrieve(skill.id);
  assert(skillFetched.id === skill.id, "skill retrieve mismatch");
  const skillVersions = await client.beta.skills.versions
    .list(skill.id, { limit: 10 })
    .then((page) => page.data);
  assert(skillVersions.length >= 1, "skill versions missing initial version");
  const skillZip = await client.beta.skills.versions.download(skillVersions[0].version, {
    skill_id: skill.id,
  });
  const zipBytes = await skillZip.arrayBuffer();
  assert(zipBytes.byteLength > 0, "skill content download empty");

  // Vaults and credentials.
  const vault = await client.beta.vaults.create({
    display_name: `sdk-smoke-vault-${stamp}`,
    metadata: { smoke: "1" },
  });
  created.push(() => client.beta.vaults.delete(vault.id));
  const vaultFetched = await client.beta.vaults.retrieve(vault.id);
  assert(vaultFetched.id === vault.id, "vault retrieve mismatch");
  const credential = await client.beta.vaults.credentials.create(vault.id, {
    display_name: `sdk-smoke-cred-${stamp}`,
    auth: {
      type: "static_bearer",
      token: "sdk-smoke-secret",
      mcp_server_url: "https://example.invalid/mcp",
    },
  });
  assert(credential.id.startsWith("vcrd_"), "credential id prefix mismatch");
  const credentialFetched = await client.beta.vaults.credentials.retrieve(credential.id, {
    vault_id: vault.id,
  });
  assert(credentialFetched.id === credential.id, "credential retrieve mismatch");
  assert(!JSON.stringify(credentialFetched).includes("sdk-smoke-secret"), "secret leaked in credential response");

  // Session, events, SSE tail, threads, and session resources.
  const session = await client.beta.sessions.create({
    agent: agent.id,
    environment_id: env.id,
    title: "sdk smoke session",
    metadata: { quickstart: "sdk-compat" },
  });
  created.push(() => client.beta.sessions.delete(session.id));

  const abort = new AbortController();
  const sseTimeoutMs = Number(process.env.RUNTIDE_SMOKE_SSE_TIMEOUT_MS ?? 15000);
  const streamPromise = client.beta.sessions.events.stream(
    session.id,
    { event_deltas: ["agent.message", "agent.thinking"] },
    { signal: abort.signal },
  );
  let sawInterrupt = false;
  try {
    const stream = await withTimeout(
      streamPromise,
      sseTimeoutMs,
      "session SSE stream open",
      () => abort.abort(),
    );
    await withTimeout(
      client.beta.sessions.events.send(session.id, {
        events: [{ type: "user.interrupt" }],
      }),
      sseTimeoutMs,
      "session event send",
      () => abort.abort(),
    );
    await withTimeout(
      (async () => {
        for await (const event of stream) {
          if (event.type === "user.interrupt") {
            sawInterrupt = true;
            break;
          }
        }
      })(),
      sseTimeoutMs,
      "session SSE event delivery",
      () => abort.abort(),
    );
  } finally {
    abort.abort();
  }
  assert(sawInterrupt, "session SSE stream did not deliver user.interrupt");

  const sentEvents = await client.beta.sessions.events
    .list(session.id, { limit: 100, order: "asc" })
    .then((page) => page.data);
  assert(sentEvents.some((event) => event.type === "user.interrupt"), "event list missing interrupt");
  const sessionFetched = await client.beta.sessions.retrieve(session.id);
  assert(sessionFetched.title === "sdk smoke session", "session retrieve mismatch");
  const updatedSession = await client.beta.sessions.update(session.id, {
    title: "sdk smoke renamed",
  });
  assert(updatedSession.title === "sdk smoke renamed", "session update mismatch");
  const sessionList = await client.beta.sessions.list({ limit: 10 }).then((page) => page.data);
  assert(sessionList.some((item) => item.id === session.id), "session list missing item");

  const threads = await client.beta.sessions.threads
    .list(session.id, { limit: 10 })
    .then((page) => page.data);
  assert(threads.length >= 1, "session threads missing");
  const thread = await client.beta.sessions.threads.retrieve(threads[0].id, {
    session_id: session.id,
  });
  assert(thread.id === threads[0].id, "thread retrieve mismatch");

  const resource = await client.beta.sessions.resources.add(session.id, {
    type: "file",
    file_id: file.id,
    mount_path: `/mnt/session/uploads/smoke-${stamp}.txt`,
  });
  const resources = await client.beta.sessions.resources
    .list(session.id, { limit: 10 })
    .then((page) => page.data);
  assert(resources.some((item) => item.id === resource.id), "session resource list missing item");
  const resourceFetched = await client.beta.sessions.resources.retrieve(resource.id, {
    session_id: session.id,
  });
  assert(resourceFetched.id === resource.id, "session resource retrieve mismatch");
  await client.beta.sessions.resources.delete(resource.id, { session_id: session.id });

  console.log("TypeScript SDK smoke passed");
} catch (error) {
  console.error(error);
  process.exitCode = 1;
} finally {
  await cleanup();
}
