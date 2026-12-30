import { randomBytes, timingSafeEqual } from "node:crypto";
import {
  chmodSync,
  mkdirSync,
  readFileSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { createServer } from "node:http";
import { dirname } from "node:path";

const PI_CONTROL_DISCOVERY_FILE = __BURROW_CONTROL_DISCOVERY_PATH__;
const PI_CONTROL_DISCOVERY_VERSION = 1;
const PI_CONTROL_HTTP_PATH = "/control";
const PI_CONTROL_EVENTS_PATH = "/events";
const PI_CONTROL_MAX_REQUEST_BYTES = 1024 * 1024;
const PI_CONTROL_MAX_QUEUED_EVENTS = 500;
// pi.events wire contract shared with pi-extensions/paseo-control.ts (protocol version 1).
const PI_EVENTS_CONTRACT_VERSION = 1;
const PI_CONTROL_DESCRIBE_REQUEST_CHANNEL = "paseo:control:describe";
const PI_CONTROL_DESCRIBE_REPLY_CHANNEL = "paseo:control:describe:reply";
const PI_CONTROL_AVAILABILITY_CHANNEL = "paseo:control:availability";
const PI_SUBAGENT_CONTROL_TARGET = "subagent";
const PI_BG_RUN_CONTROL_TARGET = "bg-run";
const PI_SUBAGENT_CONTROL_REQUEST_CHANNEL = "paseo:subagent:control";
const PI_SUBAGENT_CONTROL_REPLY_CHANNEL = "paseo:subagent:control:reply";
const PI_BG_RUN_CONTROL_REQUEST_CHANNEL = "paseo:bg-run:control";
const PI_BG_RUN_CONTROL_REPLY_CHANNEL = "paseo:bg-run:control:reply";
const PI_BG_RUN_CONTROL_CHANGE_CHANNEL = "paseo:bg-run:control:changed";
const PI_SUBAGENT_CONTROL_UNAVAILABLE_REASON =
  "Pi subagent control is unavailable: the pi-extensions subagent extension is not loaded";
const PI_SUBAGENT_CONTROL_SHUT_DOWN_REASON =
  "Pi subagent control is unavailable: the session is shut down";
const PI_BG_RUN_UNAVAILABLE_REASON =
  "Pi background work control is unavailable: the bg-run extension is not loaded";
const PI_BG_RUN_SHUT_DOWN_REASON =
  "Pi background work control is unavailable: the session is shut down";
// Describe and control replies arrive in-process before any I/O; these only bound a missing peer.
const PI_CONTROL_DESCRIBE_TIMEOUT_MS = 200;
const PI_SUBAGENT_CONTROL_REPLY_TIMEOUT_MS = 500;
const PI_BG_RUN_LIST_REPLY_TIMEOUT_MS = 500;
// bg_kill waits for SIGTERM, then SIGKILL after 10s, before the job settles.
const PI_BG_RUN_STOP_REPLY_TIMEOUT_MS = 14000;
const PASEO_PI_REWIND_ENTRY_TYPE = "paseo_rewind";

function isRecord(value) {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function errorMessage(error) {
  return error instanceof Error ? error.message : String(error);
}

function readTextContent(content) {
  if (typeof content === "string") {
    return content;
  }
  if (!Array.isArray(content)) {
    return "";
  }
  return content
    .filter((part) => part && part.type === "text" && typeof part.text === "string")
    .map((part) => part.text)
    .join("\n\n");
}

function toCapturedUserEntry(entry) {
  return {
    id: entry.id,
    parentId: entry.parentId ?? null,
    text: readTextContent(entry.message.content),
  };
}

// Pi builds a fresh user message object from sendUserMessage and exposes no
// source at message_end, so a released steer's text carries an invisible
// marker until message_start strips it before the model, wire or persistence
// sees it. The marker carries a random per-release nonce rather than the
// steer id, so ordinary user text that looks like a marker is left alone.
const STEER_MARKER_START = "\u2063burrow-steer:";
const STEER_MARKER_END = "\u2063";
// Bound unconsumed markers when Pi never starts a released message.
const MAX_STEER_MARKERS = 256;
const steerMarkers = new Map();

function mintSteerText(text, id) {
  const nonce = randomBytes(16).toString("hex");
  if (steerMarkers.size >= MAX_STEER_MARKERS) {
    const oldest = steerMarkers.keys().next().value;
    steerMarkers.delete(oldest);
  }
  steerMarkers.set(nonce, id);
  return `${STEER_MARKER_START}${nonce}${STEER_MARKER_END}${text}`;
}

function takeSteerMarker(message) {
  if (message?.role !== "user" || !Array.isArray(message.content)) {
    return null;
  }
  for (const part of message.content) {
    if (part?.type !== "text" || typeof part.text !== "string") {
      continue;
    }
    if (!part.text.startsWith(STEER_MARKER_START)) {
      continue;
    }
    const end = part.text.indexOf(STEER_MARKER_END, STEER_MARKER_START.length);
    if (end < 0) {
      continue;
    }
    const nonce = part.text.slice(STEER_MARKER_START.length, end);
    const id = steerMarkers.get(nonce);
    if (id === undefined) {
      continue;
    }
    steerMarkers.delete(nonce);
    part.text = part.text.slice(end + STEER_MARKER_END.length);
    return id;
  }
  return null;
}

function toCapturedUserEntries(entries) {
  return entries
    .filter((entry) => entry.type === "message" && entry.message?.role === "user")
    .map(toCapturedUserEntry);
}

function captureTreeEntries(ctx) {
  if (!ctx || typeof ctx.sessionManager?.getEntries !== "function") {
    return [];
  }
  return toCapturedUserEntries(ctx.sessionManager.getEntries());
}

// The process-exit hook is shared through one symbol so loading the extension in tests never
// stacks process listeners.
const PI_CONTROL_EXIT_REGISTRY = Symbol.for("paseo.pi.control.exit");
let piControlExitUnregister = null;

function registerExitCleanup(cleanup) {
  let registry = globalThis[PI_CONTROL_EXIT_REGISTRY];
  if (!registry) {
    registry = { handlers: new Set() };
    globalThis[PI_CONTROL_EXIT_REGISTRY] = registry;
    process.once("exit", () => {
      for (const handler of [...registry.handlers]) {
        try {
          handler();
        } catch {
          // Process exit cleanup is best effort.
        }
      }
    });
  }
  registry.handlers.add(cleanup);
  return () => {
    registry.handlers.delete(cleanup);
  };
}

function removeDiscoveryFile(token) {
  try {
    const parsed = JSON.parse(readFileSync(PI_CONTROL_DISCOVERY_FILE, "utf8"));
    if (isRecord(parsed) && parsed.token === token) {
      unlinkSync(PI_CONTROL_DISCOVERY_FILE);
    }
  } catch {
    // Missing or replaced discovery file: nothing of ours to remove.
  }
}

let piControlServer = null;
let piControlToken = null;
let piControlEventClients = new Set();
let piControlQueuedEvents = [];
let piControlContext;
let piControlBgRunChangeUnsubscribe = null;
let piControlAvailabilityUnsubscribe = null;
// Pi can only clear its whole queue, and that also deletes messages other extensions queued.
// So a steer its sender may take back waits here, and Pi gets it at the end of a step.
const heldSteers = [];

// Cached availability per control target: null (unknown), or { available, code?, reason? }.
let piControlAvailability = { subagent: null, "bg-run": null };

function emitControlEvent(event) {
  const line = JSON.stringify(event) + "\n";
  let delivered = false;
  for (const response of [...piControlEventClients]) {
    try {
      response.write(line);
      delivered = true;
    } catch {
      piControlEventClients.delete(response);
    }
  }
  if (!delivered) {
    if (piControlQueuedEvents.length >= PI_CONTROL_MAX_QUEUED_EVENTS) {
      piControlQueuedEvents.shift();
    }
    piControlQueuedEvents.push(event);
  }
}

function emitBackgroundWork(items) {
  emitControlEvent({ type: "background_work", items });
}

function isRunningBgRun(job) {
  return isRecord(job) && job.status === "running";
}

function controlUnavailableReason(target) {
  return target === PI_BG_RUN_CONTROL_TARGET
    ? PI_BG_RUN_UNAVAILABLE_REASON
    : PI_SUBAGENT_CONTROL_UNAVAILABLE_REASON;
}

function controlShutDownReason(target) {
  return target === PI_BG_RUN_CONTROL_TARGET
    ? PI_BG_RUN_SHUT_DOWN_REASON
    : PI_SUBAGENT_CONTROL_SHUT_DOWN_REASON;
}

function attachControlAvailability(pi) {
  if (piControlAvailabilityUnsubscribe || typeof pi.events?.on !== "function") {
    return;
  }
  try {
    piControlAvailabilityUnsubscribe = pi.events.on(
      PI_CONTROL_AVAILABILITY_CHANNEL,
      (data) => {
        if (!isRecord(data) || data.version !== PI_EVENTS_CONTRACT_VERSION) {
          return;
        }
        if (
          data.target !== PI_SUBAGENT_CONTROL_TARGET &&
          data.target !== PI_BG_RUN_CONTROL_TARGET
        ) {
          return;
        }
        if (typeof data.available !== "boolean") {
          return;
        }
        piControlAvailability[data.target] = { available: data.available };
      },
    );
  } catch {
    piControlAvailabilityUnsubscribe = null;
  }
}

function requestPiEvents(pi, requestChannel, replyChannel, payload, timeoutMs) {
  return new Promise((resolve) => {
    if (
      typeof pi.events?.on !== "function" ||
      typeof pi.events?.emit !== "function"
    ) {
      resolve(null);
      return;
    }
    const requestId = randomBytes(16).toString("hex");
    let settled = false;
    let unsubscribe = () => {};
    const finish = (value) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try {
        unsubscribe();
      } catch {
        // The bus may already be gone.
      }
      resolve(value);
    };
    const timer = setTimeout(() => finish(null), timeoutMs);
    timer.unref?.();
    try {
      unsubscribe = pi.events.on(replyChannel, (data) => {
        if (!isRecord(data) || data.requestId !== requestId) {
          return;
        }
        if (data.version !== PI_EVENTS_CONTRACT_VERSION) {
          return;
        }
        finish(data);
      });
    } catch {
      finish(null);
      return;
    }
    try {
      pi.events.emit(requestChannel, {
        version: PI_EVENTS_CONTRACT_VERSION,
        ...payload,
        requestId,
      });
    } catch {
      finish(null);
    }
  });
}

async function probeControlAvailability(pi, target) {
  const cached = piControlAvailability[target];
  if (cached) {
    if (cached.available) {
      return cached;
    }
    return {
      ...cached,
      code: cached.code || "no_control_channel",
      reason: cached.reason || controlShutDownReason(target),
    };
  }
  const reply = await requestPiEvents(
    pi,
    PI_CONTROL_DESCRIBE_REQUEST_CHANNEL,
    PI_CONTROL_DESCRIBE_REPLY_CHANNEL,
    { target },
    PI_CONTROL_DESCRIBE_TIMEOUT_MS,
  );
  let result;
  if (
    !isRecord(reply) ||
    reply.target !== target ||
    (reply.available !== true && reply.available !== false)
  ) {
    result = {
      available: false,
      code: "no_control_channel",
      reason: controlUnavailableReason(target),
    };
  } else if (reply.available === true) {
    result = { available: true };
  } else if (reply.code === "unsupported_version") {
    result = {
      available: false,
      code: "unsupported_version",
      reason:
        typeof reply.reason === "string"
          ? reply.reason
          : controlUnavailableReason(target),
    };
  } else {
    result = {
      available: false,
      code: "no_control_channel",
      reason: controlShutDownReason(target),
    };
  }
  piControlAvailability[target] = result;
  return result;
}

async function requestControlReply(
  pi,
  target,
  requestChannel,
  replyChannel,
  payload,
  timeoutMs,
) {
  const availability = await probeControlAvailability(pi, target);
  if (!availability.available) {
    return { failure: availability };
  }
  const reply = await requestPiEvents(
    pi,
    requestChannel,
    replyChannel,
    payload,
    timeoutMs,
  );
  if (!isRecord(reply)) {
    const failure = {
      available: false,
      code: "no_control_channel",
      reason: controlUnavailableReason(target),
    };
    piControlAvailability[target] = failure;
    return { failure };
  }
  if (reply.ok === false && reply.code === "no_control_channel") {
    const failure = {
      available: false,
      code: "no_control_channel",
      reason:
        typeof reply.reason === "string"
          ? reply.reason
          : controlShutDownReason(target),
    };
    piControlAvailability[target] = failure;
    return { reply, failure };
  }
  if (reply.ok === false && reply.code === "unsupported_version") {
    const failure = {
      available: false,
      code: "unsupported_version",
      reason:
        typeof reply.reason === "string"
          ? reply.reason
          : controlUnavailableReason(target),
    };
    piControlAvailability[target] = failure;
    return { reply, failure };
  }
  return { reply };
}

function stripControlEnvelope(reply) {
  const { requestId: _requestId, version: _version, ...result } = reply;
  return result;
}

async function publishBackgroundWork(pi) {
  const { reply } = await requestControlReply(
    pi,
    PI_BG_RUN_CONTROL_TARGET,
    PI_BG_RUN_CONTROL_REQUEST_CHANNEL,
    PI_BG_RUN_CONTROL_REPLY_CHANNEL,
    { action: "list" },
    PI_BG_RUN_LIST_REPLY_TIMEOUT_MS,
  );
  if (!isRecord(reply) || reply.ok !== true || !Array.isArray(reply.runs)) {
    return;
  }
  emitBackgroundWork(reply.runs.filter(isRunningBgRun));
}

function attachBgRun(pi, ctx) {
  piControlContext = ctx;
  if (piControlBgRunChangeUnsubscribe || typeof pi.events?.on !== "function") {
    return;
  }
  try {
    piControlBgRunChangeUnsubscribe = pi.events.on(
      PI_BG_RUN_CONTROL_CHANGE_CHANNEL,
      (data) => {
        if (
          !isRecord(data) ||
          data.version !== PI_EVENTS_CONTRACT_VERSION ||
          !Array.isArray(data.runs)
        ) {
          return;
        }
        piControlAvailability[PI_BG_RUN_CONTROL_TARGET] = { available: true };
        emitBackgroundWork(data.runs.filter(isRunningBgRun));
      },
    );
  } catch {
    piControlBgRunChangeUnsubscribe = null;
  }
}

function detachBgRun() {
  const unsubscribe = piControlBgRunChangeUnsubscribe;
  piControlBgRunChangeUnsubscribe = null;
  try {
    unsubscribe?.();
  } catch {
    // The bus may already be gone.
  }
}

async function dispatchSubagentControl(pi, payload) {
  const action = typeof payload.action === "string" ? payload.action : "";
  const id = typeof payload.id === "string" ? payload.id : "";
  const request = action === "list" ? { action: "list" } : { action, id };
  const { reply, failure } = await requestControlReply(
    pi,
    PI_SUBAGENT_CONTROL_TARGET,
    PI_SUBAGENT_CONTROL_REQUEST_CHANNEL,
    PI_SUBAGENT_CONTROL_REPLY_CHANNEL,
    request,
    PI_SUBAGENT_CONTROL_REPLY_TIMEOUT_MS,
  );
  if (failure) {
    return {
      ok: false,
      id: action === "list" ? "" : id,
      code: failure.code || "no_control_channel",
      reason: failure.reason || controlUnavailableReason(PI_SUBAGENT_CONTROL_TARGET),
    };
  }
  return stripControlEnvelope(reply);
}

async function dispatchBgRunStop(pi, payload) {
  const id = typeof payload.id === "string" ? payload.id : "";
  const { reply, failure } = await requestControlReply(
    pi,
    PI_BG_RUN_CONTROL_TARGET,
    PI_BG_RUN_CONTROL_REQUEST_CHANNEL,
    PI_BG_RUN_CONTROL_REPLY_CHANNEL,
    { action: "stop", id },
    PI_BG_RUN_STOP_REPLY_TIMEOUT_MS,
  );
  if (failure) {
    return {
      ok: false,
      id,
      ...(failure.code ? { code: failure.code } : {}),
      reason: failure.reason || controlUnavailableReason(PI_BG_RUN_CONTROL_TARGET),
    };
  }
  return stripControlEnvelope(reply);
}

function emitEntryCapture(ctx, reason) {
  piControlContext = ctx;
  emitControlEvent({
    type: "entry_capture",
    reason,
    treeEntries: captureTreeEntries(ctx),
  });
}

function queueSteer(payload) {
  const ctx = piControlContext;
  if (!ctx || typeof ctx.isIdle !== "function" || ctx.isIdle()) {
    return { queued: false };
  }
  if (typeof payload.id !== "string" || typeof payload.text !== "string") {
    return { queued: false };
  }
  heldSteers.push({
    id: payload.id,
    text: payload.text,
    images: Array.isArray(payload.images) ? payload.images : [],
  });
  return { queued: true };
}

function withdrawSteer(id) {
  const index = heldSteers.findIndex((steer) => steer.id === id);
  if (index < 0) {
    return { withdrawn: false };
  }
  heldSteers.splice(index, 1);
  return { withdrawn: true };
}

async function dispatchNavigateTree(pi, payload) {
  const targetId = typeof payload.targetId === "string" ? payload.targetId : "";
  const ctx = piControlContext;
  if (!ctx || typeof ctx.navigateTree !== "function") {
    return { ok: false, error: "Pi session navigation context is unavailable" };
  }
  try {
    const result = await ctx.navigateTree(targetId, { summarize: false });
    // Pi reopens a session at its last entry, so record the rewind on the new branch to keep it.
    pi.appendEntry(PASEO_PI_REWIND_ENTRY_TYPE, { targetId });
    return { ok: true, result, treeEntries: captureTreeEntries(ctx) };
  } catch (error) {
    return { ok: false, error: errorMessage(error) };
  }
}

function dispatchControl(pi, payload) {
  if (!isRecord(payload) || typeof payload.op !== "string") {
    return Promise.resolve({ ok: false, reason: "Malformed control request" });
  }
  switch (payload.op) {
    case "subagent_control":
      return dispatchSubagentControl(pi, payload);
    case "bg_run_stop":
      return dispatchBgRunStop(pi, payload);
    case "steer_queue":
      return Promise.resolve(queueSteer(payload));
    case "steer_withdraw":
      return Promise.resolve(withdrawSteer(typeof payload.id === "string" ? payload.id : ""));
    case "steer_clear":
      heldSteers.length = 0;
      return Promise.resolve({ cleared: true });
    case "navigate_tree":
      return dispatchNavigateTree(pi, payload);
    case "capture_entries": {
      const ctx = piControlContext;
      if (!ctx || typeof ctx.sessionManager?.getEntries !== "function") {
        throw new Error("Pi session capture context is unavailable");
      }
      return Promise.resolve({ treeEntries: captureTreeEntries(ctx) });
    }
    default:
      return Promise.resolve({ ok: false, reason: "Unknown control operation" });
  }
}

function hasValidToken(header) {
  if (!piControlToken || typeof header !== "string" || !header.startsWith("Bearer ")) {
    return false;
  }
  const provided = Buffer.from(header.slice("Bearer ".length), "utf8");
  const expected = Buffer.from(piControlToken, "utf8");
  return provided.length === expected.length && timingSafeEqual(provided, expected);
}

function sendJson(response, status, body) {
  if (response.destroyed || response.writableEnded) {
    return;
  }
  response.writeHead(status, { "Content-Type": "application/json" });
  response.end(JSON.stringify(body));
}

async function readJsonRequest(request) {
  const chunks = [];
  let size = 0;
  for await (const chunk of request) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    size += buffer.byteLength;
    if (size > PI_CONTROL_MAX_REQUEST_BYTES) {
      throw new Error("Pi control request body is too large");
    }
    chunks.push(buffer);
  }
  if (chunks.length === 0) {
    return {};
  }
  return JSON.parse(Buffer.concat(chunks).toString("utf8"));
}

function attachEventClient(request, response) {
  response.writeHead(200, {
    "Content-Type": "application/x-ndjson",
    "Cache-Control": "no-cache",
    Connection: "keep-alive",
  });
  const cleanup = () => {
    piControlEventClients.delete(response);
  };
  request.on("aborted", cleanup);
  response.on("close", cleanup);
  response.on("error", cleanup);
  piControlEventClients.add(response);
  const queued = piControlQueuedEvents;
  piControlQueuedEvents = [];
  for (const event of queued) {
    try {
      response.write(JSON.stringify(event) + "\n");
    } catch {
      piControlEventClients.delete(response);
      break;
    }
  }
}

async function handleControlHttp(pi, request, response) {
  if (!hasValidToken(request.headers.authorization)) {
    response.writeHead(401, { "Content-Type": "application/json" });
    response.end(JSON.stringify({ error: "Unauthorized" }));
    return;
  }
  const url = new URL(request.url ?? "/", "http://127.0.0.1");
  if (request.method === "GET" && url.pathname === PI_CONTROL_EVENTS_PATH) {
    attachEventClient(request, response);
    return;
  }
  if (request.method === "POST" && url.pathname === PI_CONTROL_HTTP_PATH) {
    let payload;
    try {
      payload = await readJsonRequest(request);
    } catch {
      sendJson(response, 400, { error: "Malformed control request" });
      return;
    }
    try {
      const result = await dispatchControl(pi, payload);
      sendJson(response, 200, result);
    } catch (error) {
      sendJson(response, 500, { error: errorMessage(error) });
    }
    return;
  }
  sendJson(response, 404, { error: "Not Found" });
}

function stopControlServer() {
  const server = piControlServer;
  const token = piControlToken;
  piControlServer = null;
  piControlToken = null;
  const unregisterExit = piControlExitUnregister;
  piControlExitUnregister = null;
  try {
    unregisterExit?.();
  } catch {
    // Process exit cleanup is best effort.
  }
  if (token) {
    removeDiscoveryFile(token);
  }
  if (server) {
    try {
      server.close();
    } catch {
      // The server may already be closed.
    }
    try {
      server.closeAllConnections?.();
    } catch {
      // Optional on older Node.
    }
  }
  for (const response of piControlEventClients) {
    try {
      response.end();
    } catch {
      // Client already gone.
    }
  }
  piControlEventClients.clear();
  piControlQueuedEvents = [];
}

function ensureControlServer(pi) {
  if (piControlServer) {
    return;
  }
  const token = randomBytes(32).toString("hex");
  piControlToken = token;
  const server = createServer((request, response) => {
    void handleControlHttp(pi, request, response).catch((error) => {
      if (!response.headersSent) {
        sendJson(response, 500, { error: errorMessage(error) });
      } else {
        response.destroy();
      }
    });
  });
  piControlServer = server;
  server.on("connection", (socket) => {
    socket.unref?.();
    socket.on("error", () => {
      // A client disconnecting mid-stream is normal.
    });
  });
  server.on("error", () => {
    if (piControlServer === server) {
      piControlServer = null;
      piControlToken = null;
    }
  });
  server.unref?.();
  piControlExitUnregister = registerExitCleanup(() => {
    stopControlServer();
  });
  server.listen(0, "127.0.0.1", () => {
    if (piControlServer !== server) {
      try {
        server.close();
      } catch {
        // Already closed.
      }
      return;
    }
    const address = server.address();
    if (!address || typeof address === "string") {
      stopControlServer();
      return;
    }
    try {
      const dir = dirname(PI_CONTROL_DISCOVERY_FILE);
      mkdirSync(dir, { recursive: true, mode: 0o700 });
      try {
        chmodSync(dir, 0o700);
      } catch {
        // Best effort on platforms without POSIX modes.
      }
      writeFileSync(
        PI_CONTROL_DISCOVERY_FILE,
        JSON.stringify({
          version: PI_CONTROL_DISCOVERY_VERSION,
          port: address.port,
          token,
          pid: process.pid,
        }),
        { encoding: "utf8", mode: 0o600 },
      );
      try {
        chmodSync(PI_CONTROL_DISCOVERY_FILE, 0o600);
      } catch {
        // Best effort on platforms without POSIX modes.
      }
    } catch {
      stopControlServer();
    }
  });
}

// One per step, like Pi's default steering mode, so the rest can still be taken back.
export default function paseoIntegration(pi) {
  const submittedUserMessages = [];
  let submittedSteerIds = new WeakMap();

  async function releaseSteer(ctx) {
    const steer = heldSteers.shift();
    if (!steer) {
      return;
    }
    emitControlEvent({ type: "steer_released", id: steer.id });
    const text = mintSteerText(steer.text, steer.id);
    pi.sendUserMessage(
      steer.images.length > 0
        ? [{ type: "text", text }, ...steer.images]
        : text,
      { deliverAs: "steer" },
    );
    // Pi queues it after running input handlers and reads the queue once this hook returns.
    const deadline = Date.now() + 2000;
    do {
      await new Promise((resolve) => setTimeout(resolve, 0));
    } while (!ctx.hasPendingMessages() && Date.now() < deadline);
  }

  function emitSubmittedUserEntries(ctx) {
    piControlContext = ctx;
    const entries = ctx.sessionManager.getEntries();
    for (let index = 0; index < submittedUserMessages.length; index += 1) {
      const submitted = submittedUserMessages[index];
      const message = submitted.message;
      // Pi assigns the entry ID after message_end, then persists this same message object.
      // Reference equality preserves the exact association even when another extension edits it.
      const entry = entries.find(
        (candidate) => candidate.type === "message" && candidate.message === message,
      );
      if (!entry) {
        continue;
      }
      submittedUserMessages.splice(index, 1);
      index -= 1;
      const captured = toCapturedUserEntry(entry);
      if (submitted.steerId) {
        captured.steerId = submitted.steerId;
      }
      emitControlEvent({
        type: "submitted_user_entry",
        entry: captured,
      });
    }
  }

  attachControlAvailability(pi);
  ensureControlServer(pi);

  pi.on("session_start", async (_event, ctx) => {
    piControlContext = ctx;
    ensureControlServer(pi);
    emitEntryCapture(ctx, "session_start");
    attachBgRun(pi, ctx);
    publishBackgroundWork(pi);
  });

  pi.on("session_shutdown", async () => {
    detachBgRun();
    heldSteers.length = 0;
    submittedUserMessages.length = 0;
    submittedSteerIds = new WeakMap();
    steerMarkers.clear();
    piControlContext = undefined;
    stopControlServer();
  });

  pi.on("turn_start", async (_event, ctx) => {
    piControlContext = ctx;
    attachBgRun(pi, ctx);
    publishBackgroundWork(pi);
  });

  pi.on("message_end", async (event) => {
    if (event.message?.role === "user") {
      let steerId = submittedSteerIds.get(event.message) ?? null;
      if (steerId === null) {
        // Fallback for a Pi that skips message_start: strip before persistence.
        steerId = takeSteerMarker(event.message);
        if (steerId !== null) {
          submittedSteerIds.set(event.message, steerId);
        }
      }
      submittedUserMessages.push({
        message: event.message,
        steerId,
      });
    }
  });

  pi.on("message_start", async (event, ctx) => {
    piControlContext = ctx;
    if (event.message?.role === "user") {
      const steerId = takeSteerMarker(event.message);
      if (steerId !== null) {
        submittedSteerIds.set(event.message, steerId);
      }
    }
    if (event.message?.role === "assistant") {
      emitSubmittedUserEntries(ctx);
    }
  });

  pi.on("turn_end", async (event, ctx) => {
    piControlContext = ctx;
    emitSubmittedUserEntries(ctx);
    emitEntryCapture(ctx, "turn_end");
    attachBgRun(pi, ctx);
    publishBackgroundWork(pi);
    if (event.message?.stopReason !== "aborted") {
      await releaseSteer(ctx);
    }
  });

  // Steers that arrive after the last step still belong to this run: Pi continues it when a
  // message is queued by the time these hooks return.
  pi.on("agent_end", async (event, ctx) => {
    piControlContext = ctx;
    if (event.messages?.at(-1)?.stopReason !== "aborted") {
      await releaseSteer(ctx);
    }
  });

  pi.on("agent_before_settle", async (event, ctx) => {
    piControlContext = ctx;
    if (event.outcome !== "aborted") {
      await releaseSteer(ctx);
    }
  });

  pi.on("agent_settled", async () => {
    heldSteers.length = 0;
  });
}
