import { spawnSync } from "node:child_process";
import { existsSync, readFileSync, statSync } from "node:fs";
import { dirname } from "node:path";
import { pathToFileURL } from "node:url";

const [extensionPath, childMode] = process.argv.slice(2);
if (!extensionPath) throw new Error("missing extension path");
const discoveryPath = `${dirname(extensionPath)}/paseo-control.json`;

function assert(condition, message) {
  if (!condition) throw new Error(message);
}

function createEventBus() {
  const handlers = new Map();
  return {
    emit(channel, data) {
      for (const handler of Array.from(handlers.get(channel) ?? [])) handler(data);
    },
    on(channel, handler) {
      let set = handlers.get(channel);
      if (!set) {
        set = new Set();
        handlers.set(channel, set);
      }
      set.add(handler);
      return () => {
        set.delete(handler);
        if (set.size === 0 && handlers.get(channel) === set) handlers.delete(channel);
      };
    },
    listenerCount(channel) {
      return handlers.get(channel)?.size ?? 0;
    },
  };
}

async function waitFor(predicate, label, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`timed out waiting for ${label}`);
}

async function requestJson(port, path, options = {}) {
  const response = await fetch(`http://127.0.0.1:${port}${path}`, options);
  const text = await response.text();
  let body;
  try {
    body = JSON.parse(text);
  } catch {
    body = text;
  }
  return { status: response.status, body };
}

async function postControl(port, token, payload) {
  return await requestJson(port, "/control", {
    method: "POST",
    headers: {
      Authorization: `Bearer ${token}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify(payload),
  });
}

async function collectEvents(port, token, durationMs) {
  const controller = new AbortController();
  const response = await fetch(`http://127.0.0.1:${port}/events`, {
    headers: { Authorization: `Bearer ${token}` },
    signal: controller.signal,
  });
  assert(response.status === 200, `events status ${response.status}`);
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  const events = [];
  const deadline = Date.now() + durationMs;
  try {
    while (Date.now() < deadline) {
      const remaining = Math.max(1, deadline - Date.now());
      const result = await Promise.race([
        reader.read(),
        new Promise((resolve) => setTimeout(() => resolve({ timeout: true }), remaining)),
      ]);
      if (result.timeout) break;
      if (result.done) break;
      buffer += decoder.decode(result.value, { stream: true });
      let index;
      while ((index = buffer.indexOf("\n")) >= 0) {
        const line = buffer.slice(0, index);
        buffer = buffer.slice(index + 1);
        if (line.trim()) events.push(JSON.parse(line));
      }
    }
  } finally {
    controller.abort();
    try {
      await reader.cancel();
    } catch {
      // Aborted after the collection window.
    }
  }
  return events;
}

if (childMode === "serve") {
  const bus = createEventBus();
  const listeners = new Map();
  const extension = await import(pathToFileURL(extensionPath).href);
  extension.default({
    on: (name, listener) => {
      const list = listeners.get(name) ?? [];
      list.push(listener);
      listeners.set(name, list);
    },
    events: bus,
    sendUserMessage: () => undefined,
    appendEntry: () => undefined,
  });
  bus.on("paseo:control:describe", (data) => {
    bus.emit("paseo:control:describe:reply", {
      version: 1,
      requestId: data.requestId,
      target: data.target,
      available: true,
    });
  });
  bus.on("paseo:subagent:control", (data) => {
    if (data.action === "list") {
      bus.emit("paseo:subagent:control:reply", {
        version: 1,
        requestId: data.requestId,
        ok: true,
        runs: [{ id: "run-1", status: "running", capabilities: ["stop", "background"] }],
      });
      return;
    }
    bus.emit("paseo:subagent:control:reply", {
      version: 1,
      requestId: data.requestId,
      ok: true,
      id: data.id,
      status: "canceled",
    });
  });
  bus.on("paseo:bg-run:control", (data) => {
    bus.emit("paseo:bg-run:control:reply", {
      version: 1,
      requestId: data.requestId,
      ok: true,
      runs: [],
    });
  });
  await waitFor(() => existsSync(discoveryPath), "serve discovery");
  const context = {
    sessionManager: { getEntries: () => [] },
    isIdle: () => false,
    hasPendingMessages: () => true,
  };
  for (const listener of listeners.get("session_start") ?? []) await listener({}, context);
  process.on("SIGTERM", () => process.exit(0));
  setInterval(() => {}, 1000);
  await new Promise(() => {});
}

if (childMode === "exit") {
  const bus = createEventBus();
  const extension = await import(pathToFileURL(extensionPath).href);
  extension.default({
    on: () => undefined,
    events: bus,
    sendUserMessage: () => undefined,
    appendEntry: () => undefined,
  });
  await waitFor(() => existsSync(discoveryPath), "child discovery");
  process.exit(0);
}

const events = createEventBus();
const listeners = new Map();
const sent = [];
const appended = [];
const extension = await import(pathToFileURL(extensionPath).href);
assert(typeof extension.default === "function", "no default export");
extension.default({
  on: (name, listener) => {
    const list = listeners.get(name) ?? [];
    list.push(listener);
    listeners.set(name, list);
  },
  events,
  sendUserMessage: (message, options) => sent.push({ message, options }),
  appendEntry: (type, data) => appended.push({ type, data }),
  registerMcpServer: () => {
    throw new Error("burrow's template must not register MCP servers");
  },
});

await waitFor(() => existsSync(discoveryPath), "discovery");
assert((statSync(dirname(discoveryPath)).mode & 0o777) === 0o700, "dir is not 0700");
assert((statSync(discoveryPath).mode & 0o777) === 0o600, "discovery is not 0600");
const first = JSON.parse(readFileSync(discoveryPath, "utf8"));
assert(first.version === 1, "version");
assert(Number.isInteger(first.port) && first.port > 0 && first.port <= 65535, "port");
assert(/^[0-9a-f]{64}$/.test(first.token), "token shape");
assert(first.pid === process.pid, "pid");

let response = await requestJson(first.port, "/control", {
  method: "POST",
  body: JSON.stringify({ op: "unknown" }),
});
assert(response.status === 401, "missing token must be 401");
response = await requestJson(first.port, "/control", {
  method: "POST",
  headers: { Authorization: "Bearer wrong" },
  body: JSON.stringify({ op: "unknown" }),
});
assert(response.status === 401, "wrong token must be 401");
const eventsResponse = await fetch(`http://127.0.0.1:${first.port}/events`);
assert(eventsResponse.status === 401, "events without token must be 401");
await eventsResponse.body?.cancel();

response = await postControl(first.port, first.token, { op: "unknown" });
assert(response.status === 200, "authorized status");
assert(response.body.ok === false && response.body.reason === "Unknown control operation", "unknown op");

// Missing peer fails fast with no_control_channel instead of waiting out the
// 500 ms control timeout.
const beforeMissing = Date.now();
events.emit("paseo:control:availability", { version: 1, target: "subagent", available: true });
events.emit("paseo:control:availability", { version: 1, target: "bg-run", available: true });

response = await postControl(first.port, first.token, { op: "subagent_control", action: "list" });
const missingElapsed = Date.now() - beforeMissing;
assert(response.body.ok === false, "missing peer refusal");
assert(response.body.code === "no_control_channel", "missing peer code");
assert(response.body.reason.includes("not loaded"), `missing peer reason: ${response.body.reason}`);
assert(missingElapsed < 1500, `missing peer took ${missingElapsed} ms`);

// pi.events relay and refusal codes.
events.on("paseo:control:describe", (data) => {
  events.emit("paseo:control:describe:reply", {
    version: 1,
    requestId: data.requestId,
    target: data.target,
    available: true,
  });
});
events.on("paseo:subagent:control", (data) => {
  if (data.action === "list") {
    events.emit("paseo:subagent:control:reply", {
      version: 1,
      requestId: data.requestId,
      ok: true,
      runs: [{ id: "run-1", status: "running", capabilities: ["stop", "background"] }],
    });
    return;
  }
  if (data.action === "stop") {
    events.emit("paseo:subagent:control:reply", {
      version: 1,
      requestId: data.requestId,
      ok: true,
      id: data.id,
      status: "canceled",
    });
    return;
  }
  if (data.id === "run-unsupported") {
    events.emit("paseo:subagent:control:reply", {
      version: 1,
      requestId: data.requestId,
      ok: false,
      id: data.id,
      code: "unsupported_version",
      reason: "Pi subagent control does not support protocol version 2",
    });
    return;
  }
  events.emit("paseo:subagent:control:reply", {
    version: 1,
    requestId: data.requestId,
    ok: false,
    id: data.id,
    reason: "run-1 already finished — nothing to background",
  });
});
events.on("paseo:bg-run:control", (data) => {
  if (data.action === "list") {
    events.emit("paseo:bg-run:control:reply", {
      version: 1,
      requestId: data.requestId,
      ok: true,
      runs: [
        { id: "bg_1", label: "build", status: "running", capabilities: ["stop"] },
        { id: "bg_0", label: "old", status: "completed", capabilities: [] },
      ],
    });
    return;
  }
  events.emit("paseo:bg-run:control:reply", {
    version: 1,
    requestId: data.requestId,
    ok: true,
    id: data.id,
    status: "killed",
  });
});

events.emit("paseo:control:availability", { version: 1, target: "subagent", available: true });
events.emit("paseo:control:availability", { version: 1, target: "bg-run", available: true });

response = await postControl(first.port, first.token, { op: "subagent_control", action: "list" });
assert(response.body.ok === true, "list ok");
assert(response.body.runs[0].id === "run-1", "list run");
assert(!("version" in response.body) && !("requestId" in response.body), "envelope stripped");
response = await postControl(first.port, first.token, { op: "subagent_control", action: "stop", id: "run-1" });
assert(response.body.ok === true && response.body.status === "canceled", "stop");
response = await postControl(first.port, first.token, { op: "subagent_control", action: "background", id: "run-1" });
assert(response.body.ok === false, "background refusal");
assert(!("code" in response.body), "live service refusal stays codeless");
assert(response.body.reason.includes("already finished"), "provider reason");
response = await postControl(first.port, first.token, { op: "subagent_control", action: "background", id: "run-unsupported" });
assert(response.body.code === "unsupported_version", "unsupported_version propagated");
response = await postControl(first.port, first.token, { op: "bg_run_stop", id: "bg_1" });
assert(response.body.ok === true && response.body.status === "killed", "bg stop");

const context = {
  sessionManager: {
    getEntries: () => [
      {
        type: "message",
        id: "entry-1",
        parentId: null,
        message: { role: "user", content: [{ type: "text", text: "hello" }] },
      },
    ],
  },
  isIdle: () => false,
  hasPendingMessages: () => true,
  navigateTree: async (targetId) => ({ targetId }),
};

for (const listener of listeners.get("session_start") ?? []) await listener({}, context);
await new Promise((resolve) => setTimeout(resolve, 260));
let streamed = await collectEvents(first.port, first.token, 150);
assert(streamed.some((event) => event.type === "entry_capture"), "entry_capture event");
assert(
  streamed.some(
    (event) => event.type === "background_work" && event.items.length === 1 && event.items[0].id === "bg_1",
  ),
  `background_work event: ${JSON.stringify(streamed)}`,
);

response = await postControl(first.port, first.token, { op: "steer_queue", id: "m1", text: "hello" });
assert(response.body.queued === true, "steer queue");
response = await postControl(first.port, first.token, { op: "steer_withdraw", id: "m2" });
assert(response.body.withdrawn === false, "withdraw missing");
response = await postControl(first.port, first.token, { op: "steer_queue", id: "m3", text: "second" });
assert(response.body.queued === true, "second steer queue");
for (const listener of listeners.get("turn_end") ?? []) {
  await listener({ message: { stopReason: "stop" } }, context);
}
assert(sent.length === 1 && sent[0].message === "hello" && sent[0].options.deliverAs === "steer", "steer released to pi");
streamed = await collectEvents(first.port, first.token, 100);
assert(streamed.some((event) => event.type === "steer_released" && event.id === "m1"), "steer_released event");
response = await postControl(first.port, first.token, { op: "steer_withdraw", id: "m3" });
assert(response.body.withdrawn === true, "withdraw held steer");
response = await postControl(first.port, first.token, { op: "steer_clear" });
assert(response.body.cleared === true, "steer clear");
response = await postControl(first.port, first.token, { op: "capture_entries", reason: "test" });
assert(response.body.treeEntries.length === 1 && response.body.treeEntries[0].text === "hello", "capture_entries");

for (const listener of listeners.get("session_shutdown") ?? []) await listener({}, context);
await waitFor(() => !existsSync(discoveryPath), "shutdown unlink");
await assertPortClosed(first.port);

for (const listener of listeners.get("session_start") ?? []) await listener({}, context);
await waitFor(() => existsSync(discoveryPath), "restarted discovery");
const second = JSON.parse(readFileSync(discoveryPath, "utf8"));
assert(second.token !== first.token, "token rotates");
assert((statSync(discoveryPath).mode & 0o777) === 0o600, "restarted discovery mode");
for (const listener of listeners.get("session_shutdown") ?? []) await listener({}, context);
await waitFor(() => !existsSync(discoveryPath), "second shutdown unlink");

// Process exit removes the discovery file when it still carries our token.
const child = spawnSync(process.execPath, [new URL(import.meta.url).pathname, extensionPath, "exit"], {
  encoding: "utf8",
  timeout: 5000,
});
assert(child.status === 0, `child exit ${child.status}: ${child.stderr}`);
assert(!existsSync(discoveryPath), "process exit unlinked discovery");
console.log("bridge smoke ok");

async function assertPortClosed(port) {
  let failed = false;
  try {
    await fetch(`http://127.0.0.1:${port}/control`, { method: "POST", body: "{}" });
  } catch {
    failed = true;
  }
  assert(failed, "old control port still answered after shutdown");
}
