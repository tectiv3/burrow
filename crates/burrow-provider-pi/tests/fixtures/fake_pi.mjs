#!/usr/bin/env node
import { appendFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

const args = process.argv.slice(2);
if (args.includes("--version")) {
  process.stdout.write("pi 1.2.3\n");
  process.exit(0);
}
if (process.env.BURROW_FAKE_PI_ARGS) {
  appendFileSync(
    process.env.BURROW_FAKE_PI_ARGS,
    JSON.stringify({
      args,
      mcpServers: process.env.BURROW_PI_MCP_SERVERS ?? null,
    }) + "\n",
  );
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
  };
}

const events = createEventBus();
const listeners = new Map();
const pi = {
  on(name, listener) {
    const list = listeners.get(name) ?? [];
    list.push(listener);
    listeners.set(name, list);
  },
  events,
  sendUserMessage: () => undefined,
  appendEntry: () => undefined,
  registerMcpServer: () => undefined,
};

const extensions = [];
for (let index = 0; index < args.length; index += 1) {
  if (args[index] === "--extension" && index + 1 < args.length) {
    extensions.push(args[index + 1]);
    index += 1;
  }
}
for (const extension of extensions) {
  const module = await import(pathToFileURL(extension).href);
  await module.default(pi);
}

events.on("paseo:control:describe", (data) => {
  events.emit("paseo:control:describe:reply", {
    version: 1,
    requestId: data.requestId,
    target: data.target,
    available: true,
  });
});
events.on("paseo:subagent:control", (data) => {
  events.emit("paseo:subagent:control:reply", {
    version: 1,
    requestId: data.requestId,
    ok: true,
    ...(data.action === "list"
      ? {
          runs: [
            {
              id: "run-1",
              status: "running",
              capabilities: ["stop", "background"],
            },
          ],
        }
      : { id: data.id, status: "canceled" }),
  });
});
events.on("paseo:bg-run:control", (data) => {
  events.emit("paseo:bg-run:control:reply", {
    version: 1,
    requestId: data.requestId,
    ok: true,
    runs:
      data.action === "list"
        ? [{ id: "bg_1", label: "build", status: "running", capabilities: ["stop"] }]
        : [{ id: data.id, status: "killed" }],
  });
});

const context = {
  sessionManager: { getEntries: () => [] },
  isIdle: () => true,
  hasPendingMessages: () => false,
};
for (const listener of listeners.get("session_start") ?? []) {
  await listener({}, context);
}

process.stdin.setEncoding("utf8");
let buffer = "";
process.stdin.on("data", (chunk) => {
  buffer += chunk;
  let newline;
  while ((newline = buffer.indexOf("\n")) >= 0) {
    const line = buffer.slice(0, newline);
    buffer = buffer.slice(newline + 1);
    if (!line.trim()) continue;
    let frame;
    try {
      frame = JSON.parse(line);
    } catch {
      continue;
    }
    if (frame.type === "get_state") {
      process.stdout.write(
        JSON.stringify({
          type: "response",
          id: frame.id,
          command: "get_state",
          success: true,
          data: { isStreaming: false, sessionId: "fake-session", model: null },
        }) + "\n",
      );
    }
  }
});
process.stdin.on("end", async () => {
  for (const listener of listeners.get("session_shutdown") ?? []) {
    try {
      await listener({}, context);
    } catch {
      // The fake exit path is best effort.
    }
  }
  process.exit(0);
});
process.on("SIGTERM", () => process.exit(0));
setInterval(() => {}, 1000);
