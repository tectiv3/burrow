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

function sentText(message) {
  const text =
    typeof message === "string"
      ? message
      : (message.find((part) => part?.type === "text")?.text ?? "");
  const marker = /^\u2063burrow-steer:[^\u2063]*\u2063/.exec(text);
  return marker ? text.slice(marker[0].length) : text;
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

const contextEntries = [
  {
    type: "message",
    id: "entry-1",
    parentId: null,
    message: { role: "user", content: [{ type: "text", text: "hello" }] },
  },
];
const context = {
  sessionManager: { getEntries: () => contextEntries },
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
assert(
  sent.length === 1 &&
    sentText(sent[0].message) === "hello" &&
    sent[0].options.deliverAs === "steer",
  "steer released to pi",
);
const markerMatch = /^\u2063burrow-steer:([^\u2063]*)\u2063/.exec(sent[0].message);
assert(markerMatch && /^[0-9a-f]{32}$/.test(markerMatch[1]), "steer marker carries a nonce");
const consumedMarker = markerMatch[0];
const releasedMessage = {
  role: "user",
  content: [{ type: "text", text: sent[0].message }],
};
for (const listener of listeners.get("message_start") ?? []) {
  await listener({ message: releasedMessage }, context);
}
assert(
  releasedMessage.content[0].text === "hello",
  `steer marker stripped: ${releasedMessage.content[0].text}`,
);
assert(
  !releasedMessage.content[0].text.includes("burrow-steer"),
  "steer marker fully stripped",
);
contextEntries.push({
  type: "message",
  id: "entry-released",
  parentId: null,
  message: releasedMessage,
});
for (const listener of listeners.get("message_end") ?? []) {
  await listener({ message: releasedMessage }, context);
}
for (const listener of listeners.get("message_start") ?? []) {
  await listener({ message: { role: "assistant" } }, context);
}
streamed = await collectEvents(first.port, first.token, 100);
assert(streamed.some((event) => event.type === "steer_released" && event.id === "m1"), "steer_released event");
assert(
  streamed.some(
    (event) =>
      event.type === "submitted_user_entry" &&
      event.entry?.id === "entry-released" &&
      event.entry?.steerId === "m1" &&
      event.entry?.text === "hello",
  ),
  `submitted_user_entry carries steer id: ${JSON.stringify(streamed)}`,
);
response = await postControl(first.port, first.token, { op: "steer_withdraw", id: "m3" });
assert(response.body.withdrawn === true, "withdraw held steer");
response = await postControl(first.port, first.token, { op: "steer_clear" });
assert(response.body.cleared === true, "steer clear");
response = await postControl(first.port, first.token, { op: "capture_entries", reason: "test" });
assert(
  response.body.treeEntries.length === 2 &&
    response.body.treeEntries.every((entry) => entry.text === "hello"),
  "capture_entries",
);

// Freed steer FIFO: one release per step, in order.
sent.length = 0;
response = await postControl(first.port, first.token, { op: "steer_queue", id: "fifo-a", text: "first" });
assert(response.body.queued === true, "fifo queue a");
response = await postControl(first.port, first.token, { op: "steer_queue", id: "fifo-b", text: "second" });
assert(response.body.queued === true, "fifo queue b");
for (const listener of listeners.get("turn_end") ?? []) {
  await listener({ message: { stopReason: "stop" } }, context);
}
assert(sent.length === 1 && sentText(sent[0].message) === "first", `fifo releases one: ${JSON.stringify(sent)}`);
for (const listener of listeners.get("turn_end") ?? []) {
  await listener({ message: { stopReason: "stop" } }, context);
}
assert(sent.length === 2 && sentText(sent[1].message) === "second", `fifo releases next: ${JSON.stringify(sent)}`);

// Forged markers in ordinary user text are left untouched and never settle a steer.
sent.length = 0;
const forgedText = `${consumedMarker}forged`;
const forgedMessage = {
  role: "user",
  content: [{ type: "text", text: forgedText }],
};
for (const listener of listeners.get("message_start") ?? []) {
  await listener({ message: forgedMessage }, context);
}
assert(forgedMessage.content[0].text === forgedText, "replayed marker is not stripped");
contextEntries.push({
  type: "message",
  id: "entry-forged",
  parentId: null,
  message: forgedMessage,
});
for (const listener of listeners.get("message_end") ?? []) {
  await listener({ message: forgedMessage }, context);
}
const oldStyleText = "\u2063burrow-steer:m1\u2063ordinary";
const oldStyleMessage = {
  role: "user",
  content: [{ type: "text", text: oldStyleText }],
};
for (const listener of listeners.get("message_start") ?? []) {
  await listener({ message: oldStyleMessage }, context);
}
assert(oldStyleMessage.content[0].text === oldStyleText, "id-shaped marker is not stripped");
contextEntries.push({
  type: "message",
  id: "entry-old-style",
  parentId: null,
  message: oldStyleMessage,
});
for (const listener of listeners.get("message_end") ?? []) {
  await listener({ message: oldStyleMessage }, context);
}
for (const listener of listeners.get("message_start") ?? []) {
  await listener({ message: { role: "assistant" } }, context);
}
streamed = await collectEvents(first.port, first.token, 100);
assert(
  streamed.some(
    (event) =>
      event.type === "submitted_user_entry" &&
      event.entry?.id === "entry-forged" &&
      event.entry?.text === forgedText &&
      !("steerId" in event.entry),
  ),
  `forged marker entry kept its text without a steer id: ${JSON.stringify(streamed)}`,
);
assert(
  streamed.some(
    (event) =>
      event.type === "submitted_user_entry" &&
      event.entry?.id === "entry-old-style" &&
      event.entry?.text === oldStyleText &&
      !("steerId" in event.entry),
  ),
  `id-shaped marker entry kept its text without a steer id: ${JSON.stringify(streamed)}`,
);

// Image-only steers strip the marker to empty text and keep their images.
const image = { type: "image", data: "iVBORw0KGgo=", mimeType: "image/png" };
response = await postControl(first.port, first.token, {
  op: "steer_queue",
  id: "m-img",
  text: "",
  images: [image],
});
assert(response.body.queued === true, "image-only steer queue");
for (const listener of listeners.get("turn_end") ?? []) {
  await listener({ message: { stopReason: "stop" } }, context);
}
assert(
  sent.length === 1 &&
    Array.isArray(sent[0].message) &&
    sent[0].message[0]?.type === "text" &&
    /^\u2063burrow-steer:[0-9a-f]{32}\u2063$/.test(sent[0].message[0].text) &&
    sent[0].message[1]?.mimeType === image.mimeType,
  `image-only steer released with marker: ${JSON.stringify(sent)}`,
);
const imageMessage = {
  role: "user",
  content: [{ ...sent[0].message[0] }, { ...sent[0].message[1] }],
};
for (const listener of listeners.get("message_start") ?? []) {
  await listener({ message: imageMessage }, context);
}
assert(imageMessage.content[0].text === "", "image-only marker stripped to empty text");
assert(
  imageMessage.content[1].type === "image" && imageMessage.content[1].data === image.data,
  "image preserved",
);
contextEntries.push({
  type: "message",
  id: "entry-image",
  parentId: null,
  message: imageMessage,
});
for (const listener of listeners.get("message_end") ?? []) {
  await listener({ message: imageMessage }, context);
}
for (const listener of listeners.get("message_start") ?? []) {
  await listener({ message: { role: "assistant" } }, context);
}
streamed = await collectEvents(first.port, first.token, 100);
assert(
  streamed.some(
    (event) =>
      event.type === "submitted_user_entry" &&
      event.entry?.id === "entry-image" &&
      event.entry?.steerId === "m-img" &&
      event.entry?.text === "",
  ),
  `image-only submitted entry carries steer id: ${JSON.stringify(streamed)}`,
);

// Only the minted outer marker is removed; user text resembling a marker remains.
sent.length = 0;
const markerLikeText = "\u2063burrow-steer:forged\u2063keep me";
response = await postControl(first.port, first.token, {
  op: "steer_queue",
  id: "m-delta",
  text: markerLikeText,
});
assert(response.body.queued === true, "marker-like text steer queue");
for (const listener of listeners.get("turn_end") ?? []) {
  await listener({ message: { stopReason: "stop" } }, context);
}
assert(sent.length === 1, "marker-like steer released");
const deltaMessage = {
  role: "user",
  content: [{ type: "text", text: sent[0].message }],
};
for (const listener of listeners.get("message_start") ?? []) {
  await listener({ message: deltaMessage }, context);
}
assert(
  deltaMessage.content[0].text === markerLikeText,
  `only the minted marker is stripped: ${deltaMessage.content[0].text}`,
);
contextEntries.push({
  type: "message",
  id: "entry-delta",
  parentId: null,
  message: deltaMessage,
});
for (const listener of listeners.get("message_end") ?? []) {
  await listener({ message: deltaMessage }, context);
}
for (const listener of listeners.get("message_start") ?? []) {
  await listener({ message: { role: "assistant" } }, context);
}
streamed = await collectEvents(first.port, first.token, 100);
assert(
  streamed.some(
    (event) =>
      event.type === "submitted_user_entry" &&
      event.entry?.id === "entry-delta" &&
      event.entry?.steerId === "m-delta" &&
      event.entry?.text === markerLikeText,
  ),
  `marker-like text preserves steer id and text: ${JSON.stringify(streamed)}`,
);

// message_end alone also strips the marker before persistence/capture.
sent.length = 0;
response = await postControl(first.port, first.token, {
  op: "steer_queue",
  id: "m-end-only",
  text: "end only",
});
assert(response.body.queued === true, "end-only steer queue");
for (const listener of listeners.get("turn_end") ?? []) {
  await listener({ message: { stopReason: "stop" } }, context);
}
assert(sent.length === 1, "end-only steer released");
const endOnlyMessage = {
  role: "user",
  content: [{ type: "text", text: sent[0].message }],
};
for (const listener of listeners.get("message_end") ?? []) {
  await listener({ message: endOnlyMessage }, context);
}
assert(
  endOnlyMessage.content[0].text === "end only",
  `message_end strips marker: ${endOnlyMessage.content[0].text}`,
);
contextEntries.push({
  type: "message",
  id: "entry-end-only",
  parentId: null,
  message: endOnlyMessage,
});
for (const listener of listeners.get("message_start") ?? []) {
  await listener({ message: { role: "assistant" } }, context);
}
streamed = await collectEvents(first.port, first.token, 100);
assert(
  streamed.some(
    (event) =>
      event.type === "submitted_user_entry" &&
      event.entry?.id === "entry-end-only" &&
      event.entry?.steerId === "m-end-only" &&
      event.entry?.text === "end only",
  ),
  `message_end fallback carries steer id without marker: ${JSON.stringify(streamed)}`,
);

// Aborted turns and an aborted settle release nothing; settling clears the hold.
sent.length = 0;
response = await postControl(first.port, first.token, { op: "steer_queue", id: "abort-a", text: "held" });
assert(response.body.queued === true, "abort queue");
for (const listener of listeners.get("turn_end") ?? []) {
  await listener({ message: { stopReason: "aborted" } }, context);
}
assert(sent.length === 0, "aborted turn must not release a steer");
for (const listener of listeners.get("agent_before_settle") ?? []) {
  await listener({ outcome: "aborted" }, context);
}
assert(sent.length === 0, "aborted settle must not release a steer");
for (const listener of listeners.get("agent_settled") ?? []) {
  await listener({}, context);
}
for (const listener of listeners.get("turn_end") ?? []) {
  await listener({ message: { stopReason: "stop" } }, context);
}
assert(sent.length === 0, "settled session clears held steers");

// Request body over 1 MiB is refused.
response = await postControl(first.port, first.token, {
  op: "steer_queue",
  id: "too-big",
  text: "x".repeat(1024 * 1024),
});
assert(response.status === 400, `1 MiB cap status ${response.status}`);

// The event queue keeps at most the newest 500 events.
await collectEvents(first.port, first.token, 50);
await new Promise((resolve) => setTimeout(resolve, 50));
for (let index = 0; index < 300; index += 1) {
  for (const listener of listeners.get("turn_end") ?? []) {
    await listener({ message: { stopReason: "aborted" } }, context);
  }
}
streamed = await collectEvents(first.port, first.token, 250);
assert(streamed.length === 500, `event queue cap: got ${streamed.length}`);
assert(streamed.at(-1).type === "background_work", `newest retained: ${streamed.at(-1).type}`);

// session_shutdown drops held steers and pending submitted-user entries so a
// restarted session cannot release or settle them.
sent.length = 0;
response = await postControl(first.port, first.token, {
  op: "steer_queue",
  id: "shutdown-stale",
  text: "stale steer",
});
assert(response.body.queued === true, "shutdown queue");
const staleMessage = { role: "user", content: [{ type: "text", text: "stale user" }] };
contextEntries.push({
  type: "message",
  id: "stale-entry",
  parentId: null,
  message: staleMessage,
});
for (const listener of listeners.get("message_end") ?? []) {
  await listener({ message: staleMessage }, context);
}

for (const listener of listeners.get("session_shutdown") ?? []) await listener({}, context);
await waitFor(() => !existsSync(discoveryPath), "shutdown unlink");
await assertPortClosed(first.port);

for (const listener of listeners.get("session_start") ?? []) await listener({}, context);
await waitFor(() => existsSync(discoveryPath), "restarted discovery");
const second = JSON.parse(readFileSync(discoveryPath, "utf8"));
assert(second.token !== first.token, "token rotates");
assert((statSync(discoveryPath).mode & 0o777) === 0o600, "restarted discovery mode");
for (const listener of listeners.get("message_start") ?? []) {
  await listener({ message: { role: "assistant" } }, context);
}
for (const listener of listeners.get("turn_end") ?? []) {
  await listener({ message: { stopReason: "stop" } }, context);
}
assert(sent.length === 0, `shutdown must clear held steers: ${JSON.stringify(sent)}`);
const afterRestart = await collectEvents(second.port, second.token, 150);
assert(
  !afterRestart.some(
    (event) =>
      (event.type === "steer_released" && event.id === "shutdown-stale") ||
      (event.type === "submitted_user_entry" && event.entry?.id === "stale-entry"),
  ),
  `restarted session emitted stale steer state: ${JSON.stringify(afterRestart)}`,
);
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
