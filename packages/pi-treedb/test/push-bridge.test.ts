import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import {
  classifyPushDelivery,
  createPiTreeDBExtension,
  formatPushMessage,
  TreeDBPushBridge,
  type AgentMessageRecord,
} from "../src/index.js";

async function waitFor(predicate: () => boolean, timeoutMs = 3000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((r) => setTimeout(r, 15));
  }
  assert.fail(`timed out after ${timeoutMs}ms waiting for condition`);
}

test("classifyPushDelivery routes urgent/scheduler/lease messages to steer and normal messages to followUp", () => {
  assert.equal(
    classifyPushDelivery({
      id: "m1",
      from_agent_id: "peer-1",
      to_agent_id: "me",
      priority: "normal",
      subject: "FYI review ready",
      body: "Take a look when free.",
    }),
    "followUp",
  );
  assert.equal(
    classifyPushDelivery({
      id: "m2",
      from_agent_id: "peer-1",
      to_agent_id: "me",
      priority: "urgent",
      body: "Stop merge immediately",
    }),
    "steer",
  );
  assert.equal(
    classifyPushDelivery({
      id: "m3",
      from_agent_id: "treedb-compute-scheduler",
      to_agent_id: "me",
      priority: "normal",
      subject: "Host available",
      body: "Accept within 60s",
    }),
    "steer",
  );
  assert.equal(
    classifyPushDelivery({
      id: "m4",
      from_agent_id: "coord-bot",
      to_agent_id: "me",
      priority: "normal",
      subject: "20m check-in required for compute_lease",
      body: "Affirm lease",
    }),
    "steer",
  );

  const formatted = formatPushMessage(
    {
      id: "m3",
      from_agent_id: "treedb-compute-scheduler",
      to_agent_id: "me",
      subject: "Lease offer host111",
      body: "host111 reserved for 60s",
    },
    "steer",
  );
  assert.match(formatted, /URGENT STEER/);
  assert.match(formatted, /mcp__treedb__compute_lease/);
});

test("TreeDBPushBridge connects with deliver_unread=false, skips self-echo, reconnects with after_id/Last-Event-ID, and deduplicates", async () => {
  interface SeenReq {
    url: string;
    searchParams: URLSearchParams;
    lastEventId: string | undefined;
  }

  const seenReqs: SeenReq[] = [];
  const activeResponses = new Set<ServerResponse>();
  let connectionNum = 0;

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const parsedUrl = new URL(req.url ?? "/", "http://127.0.0.1");
    seenReqs.push({
      url: req.url ?? "/",
      searchParams: parsedUrl.searchParams,
      lastEventId: typeof req.headers["last-event-id"] === "string" ? req.headers["last-event-id"] : undefined,
    });
    connectionNum += 1;

    res.writeHead(200, {
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache",
      Connection: "keep-alive",
    });
    activeResponses.add(res);
    res.on("close", () => activeResponses.delete(res));

    res.write(`event: connected\ndata: ${JSON.stringify({ agent_id: "pi-demo-1234", transport: "sse", cursor: "msg_000" })}\n\n`);

    if (connectionNum === 1) {
      // 1. Self-echo broadcast (from self, to someone else) -> MUST be skipped!
      const selfEcho: AgentMessageRecord = {
        id: "msg_001",
        from_agent_id: "pi-demo-1234",
        to_agent_id: "*",
        broadcast: true,
        priority: "normal",
        body: "my own broadcast",
      };
      res.write(`event: message\nid: ${selfEcho.id}\ndata: ${JSON.stringify(selfEcho)}\n\n`);

      // 2. Urgent scheduler lease offer -> MUST deliver as steer!
      const leaseOffer: AgentMessageRecord = {
        id: "msg_002",
        from_agent_id: "treedb-compute-scheduler",
        to_agent_id: "pi-demo-1234",
        priority: "normal",
        subject: "Compute lease offer: host111",
        body: "Accept lease_99 within 60s.",
      };
      res.write(`event: message\nid: ${leaseOffer.id}\ndata: ${JSON.stringify(leaseOffer)}\n\n`);

      // Simulate server-side drop to test exponential backoff reconnect + after_id + dedup.
      setTimeout(() => {
        res.end();
      }, 30);
    } else if (connectionNum === 2) {
      // Replay msg_002 (duplicate!) -> MUST be deduplicated by in-memory LRU!
      const dupMsg: AgentMessageRecord = {
        id: "msg_002",
        from_agent_id: "treedb-compute-scheduler",
        to_agent_id: "pi-demo-1234",
        priority: "normal",
        subject: "Compute lease offer: host111",
        body: "Accept lease_99 within 60s.",
      };
      res.write(`event: message\nid: ${dupMsg.id}\ndata: ${JSON.stringify(dupMsg)}\n\n`);

      // Deliver a new normal peer message -> MUST deliver as followUp!
      const peerMsg: AgentMessageRecord = {
        id: "msg_003",
        from_agent_id: "peer-agent",
        to_agent_id: "pi-demo-1234",
        priority: "normal",
        subject: "Status check",
        body: "How is #495 looking?",
      };
      res.write(`event: message\nid: ${peerMsg.id}\ndata: ${JSON.stringify(peerMsg)}\n\n`);

      // Self-directed reminder (from self AND explicitly to self) -> MUST NOT be skipped!
      const selfNote: AgentMessageRecord = {
        id: "msg_004",
        from_agent_id: "pi-demo-1234",
        to_agent_id: "pi-demo-1234",
        priority: "normal",
        subject: "Self reminder",
        body: "Check CI status",
      };
      res.write(`event: message\nid: ${selfNote.id}\ndata: ${JSON.stringify(selfNote)}\n\n`);
    }
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const addr = server.address();
  assert.ok(addr && typeof addr === "object");
  const baseUrl = `http://127.0.0.1:${addr.port}`;

  const delivered: Array<{ msg: AgentMessageRecord; formatted: string; deliverAs: string }> = [];
  const bridge = new TreeDBPushBridge({
    httpBaseUrl: baseUrl,
    agentId: "pi-demo-1234",
    sessionId: "sess-uuid-1234",
    host: "dev-laptop",
    initialBackoffMs: 25,
    maxBackoffMs: 100,
    onMessage: (msg, formatted, deliverAs) => {
      delivered.push({ msg, formatted, deliverAs });
    },
  });

  try {
    bridge.start();
    await waitFor(() => delivered.length >= 3);

    // Give a brief tick to verify duplicate msg_002 was NOT delivered a second time.
    await new Promise((r) => setTimeout(r, 60));
    assert.equal(delivered.length, 3);

    // Verify first request query params: deliver_unread=false, NO transport, NO no_replay.
    assert.ok(seenReqs.length >= 2);
    const req1 = seenReqs[0]!;
    assert.equal(req1.searchParams.get("agent_id"), "pi-demo-1234");
    assert.equal(req1.searchParams.get("session_id"), "sess-uuid-1234");
    assert.equal(req1.searchParams.get("deliver_unread"), "false");
    assert.equal(req1.searchParams.has("transport"), false);
    assert.equal(req1.searchParams.has("no_replay"), false);

    // Verify reconnect passed after_id=msg_002 and Last-Event-ID=msg_002.
    const req2 = seenReqs[1]!;
    assert.equal(req2.searchParams.get("after_id"), "msg_002");
    assert.equal(req2.lastEventId, "msg_002");

    // Verify classification and ordering (msg_001 skipped, msg_002 -> steer, msg_003/msg_004 -> followUp).
    assert.equal(delivered[0]!.msg.id, "msg_002");
    assert.equal(delivered[0]!.deliverAs, "steer");
    assert.equal(delivered[1]!.msg.id, "msg_003");
    assert.equal(delivered[1]!.deliverAs, "followUp");
    assert.equal(delivered[2]!.msg.id, "msg_004");
    assert.equal(delivered[2]!.deliverAs, "followUp");

    await bridge.stop();
    assert.equal(bridge.getStatus().state, "stopped");
  } finally {
    await bridge.stop();
    for (const r of activeResponses) {
      r.end();
    }
    await new Promise<void>((resolve, reject) => server.close((e) => (e ? reject(e) : resolve())));
  }
});

test("extension wires SSE push bridge into pi.sendMessage, respects --treedb-no-push, and aborts cleanly on session_shutdown", async () => {
  let sseConnections = 0;
  let sseAborted = false;
  const activeResponses = new Set<ServerResponse>();

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const parsedUrl = new URL(req.url ?? "/", "http://127.0.0.1");
    if (parsedUrl.pathname === "/api/messages/stream") {
      sseConnections += 1;
      res.writeHead(200, {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
      });
      activeResponses.add(res);
      res.on("close", () => {
        sseAborted = true;
        activeResponses.delete(res);
      });
      res.write(`event: connected\ndata: {"cursor":"msg_0"}\n\n`);
      const urgent: AgentMessageRecord = {
        id: "msg_live_1",
        from_agent_id: "coordinator",
        to_agent_id: parsedUrl.searchParams.get("agent_id") ?? "me",
        priority: "urgent",
        subject: "Rebase required",
        body: "Main moved; please rebase.",
      };
      res.write(`event: message\nid: ${urgent.id}\ndata: ${JSON.stringify(urgent)}\n\n`);
      return;
    }

    // Minimal MCP HTTP responder for session_start presence/list_repos.
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => {
      const msg = JSON.parse(Buffer.concat(chunks).toString("utf8")) as { id?: number; method: string };
      res.setHeader("Content-Type", "application/json");
      if (msg.method === "initialize") {
        res.end(JSON.stringify({ jsonrpc: "2.0", id: msg.id, result: { protocolVersion: "2025-03-26", capabilities: {} } }));
        return;
      }
      if (msg.method === "notifications/initialized") {
        res.statusCode = 202;
        res.end("");
        return;
      }
      res.end(
        JSON.stringify({
          jsonrpc: "2.0",
          id: msg.id,
          result: { content: [{ type: "text", text: JSON.stringify({ repos: [] }) }], isError: false },
        }),
      );
    });
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const addr = server.address();
  assert.ok(addr && typeof addr === "object");
  const mcpUrl = `http://127.0.0.1:${addr.port}/mcp`;

  const dir = mkdtempSync(join(tmpdir(), "pi-treedb-push-ext-"));
  const userMcpPath = join(dir, "mcp.json");
  writeFileSync(userMcpPath, JSON.stringify({ mcpServers: { treedb: { url: mcpUrl } } }));

  const sent: Array<{ message: any; options: any }> = [];
  const handlers = new Map<string, Array<(e: any, ctx: any) => any>>();
  const flags = new Map<string, unknown>();
  const statuses = new Map<string, string | undefined>();
  const notifications: Array<{ msg: string; level: string }> = [];

  const makePi = () =>
    ({
      registerFlag(name: string, opts: { default?: unknown }) {
        if (!flags.has(name) && opts.default !== undefined) flags.set(name, opts.default);
      },
      getFlag: (name: string) => flags.get(name),
      registerCommand() {},
      registerMcpServer() {},
      unregisterMcpServer() {},
      getMcpServers: () => [],
      sendMessage(message: any, options: any) {
        sent.push({ message, options });
      },
      on(event: string, fn: (e: any, ctx: any) => any) {
        const arr = handlers.get(event) ?? [];
        arr.push(fn);
        handlers.set(event, arr);
        return () => {};
      },
    }) as unknown as ExtensionAPI;

  const ctx = {
    cwd: dir,
    hasUI: true,
    isProjectTrusted: () => false,
    sessionManager: { getSessionId: () => "cafe1234-0000-0000-0000-000000000001" },
    ui: {
      notify(msg: string, level = "info") {
        notifications.push({ msg, level });
      },
      setStatus(key: string, text: string | undefined) {
        statuses.set(key, text);
      },
    },
  } as unknown as ExtensionContext;

  const savedPushOuter = process.env.TREEDB_PI_PUSH;
  delete process.env.TREEDB_PI_PUSH;
  try {
    createPiTreeDBExtension({
      userMcpJsonPath: userMcpPath,
      pushInitialBackoffMs: 25,
      gitResolver: async () => undefined,
    })(makePi());

    await handlers.get("session_start")![0]!({ type: "session_start", reason: "startup" }, ctx);
    await waitFor(() => sent.length >= 1);

    assert.equal(sseConnections, 1);
    assert.equal(sent[0]!.message.customType, "treedb-push");
    assert.equal(sent[0]!.message.display, true);
    assert.equal(sent[0]!.options.triggerTurn, true);
    assert.equal(sent[0]!.options.deliverAs, "steer");
    assert.match(sent[0]!.message.content, /Rebase required/);
    assert.match(statuses.get("treedb") ?? "", /TreeDB: live/);
    assert.ok(notifications.some((n) => n.level === "warning" && n.msg.includes("coordinator")));

    // Shutdown cleanly aborts SSE stream.
    await handlers.get("session_shutdown")![0]!({ type: "session_shutdown" }, ctx);
    await waitFor(() => sseAborted);
    assert.equal(statuses.get("treedb"), undefined);

    // --treedb-no-push prevents SSE connection entirely.
    handlers.clear();
    flags.clear();
    flags.set("treedb-no-push", true);
    createPiTreeDBExtension({
      userMcpJsonPath: userMcpPath,
      gitResolver: async () => undefined,
    })(makePi());
    await handlers.get("session_start")![0]!({ type: "session_start", reason: "startup" }, ctx);
    await new Promise((r) => setTimeout(r, 60));
    assert.equal(sseConnections, 1, "--treedb-no-push must not open an SSE stream");
    await handlers.get("session_shutdown")![0]!({ type: "session_shutdown" }, ctx);

    // TREEDB_PI_PUSH=0 env var also disables SSE push bridge.
    process.env.TREEDB_PI_PUSH = "0";
    handlers.clear();
    flags.clear();
    createPiTreeDBExtension({
      userMcpJsonPath: userMcpPath,
      gitResolver: async () => undefined,
    })(makePi());
    await handlers.get("session_start")![0]!({ type: "session_start", reason: "startup" }, ctx);
    await new Promise((r) => setTimeout(r, 60));
    assert.equal(sseConnections, 1, "TREEDB_PI_PUSH=0 must not open an SSE stream");
    await handlers.get("session_shutdown")![0]!({ type: "session_shutdown" }, ctx);
  } finally {
    if (savedPushOuter === undefined) delete process.env.TREEDB_PI_PUSH;
    else process.env.TREEDB_PI_PUSH = savedPushOuter;
    for (const r of activeResponses) {
      r.end();
    }
    await new Promise<void>((resolve, reject) => server.close((e) => (e ? reject(e) : resolve())));
    rmSync(dir, { recursive: true, force: true });
  }
});

test("TreeDBPushBridge post-subscribe catch-up, failed/truncated cursor hold, onMessage retry, W3C EOF discard, AbortSignal stop, live >50 advance, and CWE-319/CWE-201 guards", async () => {
  // 1. CWE-319: custom operator header on remote plaintext HTTP SSE refuses to connect cleanly.
  const unsafeBridge = new TreeDBPushBridge({
    httpBaseUrl: "http://192.168.0.185:7337",
    agentId: "pi-demo",
    sessionId: "sess-1",
    headers: { "X-Custom-Secret": "secret" },
    onMessage: () => {},
  });
  unsafeBridge.start();
  await waitFor(() => unsafeBridge.getStatus().state === "stopped" && Boolean(unsafeBridge.getStatus().lastError));
  assert.match(unsafeBridge.getStatus().lastError ?? "", /plaintext remote HTTP/i);
  await unsafeBridge.stop();

  // 2. CWE-201: credentialed SSE request MUST NOT follow 302 redirect!
  let redirectTargetHits = 0;
  const redirTarget = createServer((_req, res) => {
    redirectTargetHits += 1;
    res.writeHead(200, { "Content-Type": "text/event-stream" });
    res.end();
  });
  await new Promise<void>((r) => redirTarget.listen(0, "127.0.0.1", () => r()));
  const redirTargetAddr = redirTarget.address();
  assert.ok(redirTargetAddr && typeof redirTargetAddr === "object");

  const redirSource = createServer((_req, res) => {
    res.writeHead(302, { Location: `http://127.0.0.1:${redirTargetAddr.port}/api/messages/stream` });
    res.end();
  });
  await new Promise<void>((r) => redirSource.listen(0, "127.0.0.1", () => r()));
  const redirSourceAddr = redirSource.address();
  assert.ok(redirSourceAddr && typeof redirSourceAddr === "object");

  const redirBridge = new TreeDBPushBridge({
    httpBaseUrl: `http://127.0.0.1:${redirSourceAddr.port}`,
    agentId: "pi-demo",
    sessionId: "sess-1",
    headers: { Authorization: "Bearer secret-token" },
    initialBackoffMs: 500,
    maxBackoffMs: 500,
    onMessage: () => {},
  });
  try {
    redirBridge.start();
    await waitFor(() => Boolean(redirBridge.getStatus().lastError));
    assert.match(redirBridge.getStatus().lastError ?? "", /Refusing to follow HTTP 302 redirect/i);
    assert.equal(redirectTargetHits, 0, "credentialed SSE redirect target must NEVER be contacted");
  } finally {
    await redirBridge.stop();
    await new Promise<void>((r, rej) => redirSource.close((e) => (e ? rej(e) : r())));
    await new Promise<void>((r, rej) => redirTarget.close((e) => (e ? rej(e) : r())));
  }

  // 3. Post-subscribe catch-up covers messages arriving DURING reconnect with zero window gap,
  //    while failed and truncated (100-msg cap) catch-ups hold lastEventId at pre-gap cursor!
  let connCount = 0;
  const seenAfterIds: Array<string | null> = [];
  const activeRes = new Set<ServerResponse>();
  let currentRes: ServerResponse | undefined;
  let releaseCatchUp!: () => void;
  let catchUpInvoked!: () => void;
  let catchUpStartedPromise = new Promise<void>((r) => {
    catchUpInvoked = r;
  });

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const u = new URL(req.url ?? "/", "http://127.0.0.1");
    seenAfterIds.push(u.searchParams.get("after_id"));
    connCount += 1;
    res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
    activeRes.add(res);
    currentRes = res;
    res.on("close", () => activeRes.delete(res));

    res.write(`event: connected\ndata: {"cursor":"msg_000"}\n\n`);
    if (connCount === 1) {
      const m1: AgentMessageRecord = {
        id: "msg_001",
        from_agent_id: "peer",
        to_agent_id: "me",
        body: "first",
      };
      res.write(`event: message\nid: ${m1.id}\ndata: ${JSON.stringify(m1)}\n\n`);
      // Truncated trailing SSE frame without terminating blank line MUST be discarded at EOF!
      const truncatedEof: AgentMessageRecord = {
        id: "msg_eof_partial",
        from_agent_id: "peer",
        to_agent_id: "me",
        body: "truncated at EOF",
      };
      res.write(`event: message\nid: ${truncatedEof.id}\ndata: ${JSON.stringify(truncatedEof)}`);
      setTimeout(() => res.end(), 20);
    } else if (connCount === 2 || connCount === 3) {
      // Connections 2 (failed catch-up) and 3 (truncated 100-msg catch-up) drop shortly after catch-up completes.
      setTimeout(() => res.end(), 60);
    }
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", () => r()));
  const addr = server.address();
  assert.ok(addr && typeof addr === "object");
  const baseUrl = `http://127.0.0.1:${addr.port}`;

  const deliveredIds: string[] = [];
  let catchUpCalls = 0;
  let abortObserved = false;
  const bridge = new TreeDBPushBridge({
    httpBaseUrl: baseUrl,
    agentId: "me",
    sessionId: "sess-1",
    initialBackoffMs: 20,
    maxBackoffMs: 50,
    onReconnectCatchUp: async (afterId, signal) => {
      catchUpCalls += 1;
      assert.equal(afterId, "msg_001", "pre-gap cursor must stay at msg_001 until catch-up succeeds untruncated");
      if (catchUpCalls === 1) {
        // Attempt 1 (conn 2): simulated failed inbox call -> ok: false, truncated: true!
        return { ok: false, messages: [], truncated: true };
      }
      if (catchUpCalls === 2) {
        // Attempt 2 (conn 3): simulated 100-message server-cap truncation -> truncated: true!
        const batch: AgentMessageRecord[] = [];
        for (let i = 2; i <= 101; i += 1) {
          batch.push({
            id: `msg_${String(i).padStart(3, "0")}`,
            from_agent_id: "peer",
            to_agent_id: "me",
            body: `capped ${i}`,
          });
        }
        return { ok: true, messages: batch, truncated: true };
      }
      // Attempt 3 (conn 4): post-subscribe catch-up while a LIVE message arrives during catch-up!
      assert.equal(connCount, 4, "onReconnectCatchUp must run AFTER SSE connection #4 is established");
      const midReconnectLive: AgentMessageRecord = {
        id: "msg_103",
        from_agent_id: "peer",
        to_agent_id: "me",
        body: "arrived while catch-up was in flight",
      };
      currentRes?.write(`event: message\nid: ${midReconnectLive.id}\ndata: ${JSON.stringify(midReconnectLive)}\n\n`);
      return {
        ok: true,
        truncated: false,
        messages: [
          {
            id: "msg_102",
            from_agent_id: "peer",
            to_agent_id: "me",
            body: "final missed before live",
          },
        ],
      };
    },
    onMessage: (msg) => {
      deliveredIds.push(msg.id);
    },
  });

  try {
    bridge.start();
    await waitFor(() => deliveredIds.includes("msg_103") && connCount >= 4);
    assert.ok(!deliveredIds.includes("msg_eof_partial"), "incomplete SSE event at EOF must be discarded");
    // Conn 2 (after conn 1), Conn 3 (after failed catch-up), Conn 4 (after truncated catch-up) MUST all pass after_id=msg_001!
    assert.equal(seenAfterIds[1], "msg_001");
    assert.equal(seenAfterIds[2], "msg_001", "failed catch-up must NOT advance lastEventId");
    assert.equal(seenAfterIds[3], "msg_001", "truncated 100-msg catch-up must NOT advance lastEventId");
    assert.ok(deliveredIds.includes("msg_102"));
    assert.ok(deliveredIds.includes("msg_103"), "live message arriving during post-subscribe catch-up must not be lost");
    assert.equal(bridge.getStatus().lastEventId, "msg_103", "cursor must advance cleanly once catch-up succeeds untruncated");
    await bridge.stop();
  } finally {
    await bridge.stop();
    for (const r of activeRes) r.end();
    await new Promise<void>((r, rej) => server.close((e) => (e ? rej(e) : r())));
  }

  // 4. Verify onMessage failure does NOT commit seenIds/lastEventId (retried on reconnect),
  //    AND stop() aborts an in-flight onReconnectCatchUp via AbortSignal,
  //    AND >50 steady-state live messages on a reconnected stream without catch-up advance lastEventId!
  let retryConn = 0;
  let throwOnce = true;
  const retryDelivered: string[] = [];
  const retryAfterIds: Array<string | null> = [];
  const retryActive = new Set<ServerResponse>();
  const retryServer = createServer((req: IncomingMessage, res: ServerResponse) => {
    const u = new URL(req.url ?? "/", "http://127.0.0.1");
    retryAfterIds.push(u.searchParams.get("after_id"));
    retryConn += 1;
    res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
    retryActive.add(res);
    res.on("close", () => retryActive.delete(res));

    if (retryConn === 1) {
      res.write(`event: connected\ndata: {"cursor":"msg_000"}\n\n`);
      res.write(
        `event: message\nid: msg_001\ndata: ${JSON.stringify({ id: "msg_001", from_agent_id: "peer", to_agent_id: "me", body: "ok" })}\n\n`,
      );
      res.write(
        `event: message\nid: msg_002\ndata: ${JSON.stringify({ id: "msg_002", from_agent_id: "peer", to_agent_id: "me", body: "fail once" })}\n\n`,
      );
    } else if (retryConn === 2) {
      // Connect-time cursor is msg_002; send keepalive and then 55 live post-connected messages (>50 cap)!
      res.write(`event: connected\ndata: {"cursor":"msg_002"}\n\n`);
      res.write(
        `event: message\nid: msg_002\ndata: ${JSON.stringify({ id: "msg_002", from_agent_id: "peer", to_agent_id: "me", body: "fail once" })}\n\n`,
      );
      res.write(`: keepalive 1\n\n`);
      for (let i = 3; i <= 57; i += 1) {
        const id = `msg_${String(i).padStart(3, "0")}`;
        res.write(
          `event: message\nid: ${id}\ndata: ${JSON.stringify({ id, from_agent_id: "peer", to_agent_id: "me", body: `live ${i}` })}\n\n`,
        );
      }
    }
  });
  await new Promise<void>((r) => retryServer.listen(0, "127.0.0.1", () => r()));
  const retryAddr = retryServer.address();
  assert.ok(retryAddr && typeof retryAddr === "object");

  const retryBridge = new TreeDBPushBridge({
    httpBaseUrl: `http://127.0.0.1:${retryAddr.port}`,
    agentId: "me",
    sessionId: "sess-retry",
    initialBackoffMs: 20,
    maxBackoffMs: 40,
    onMessage: async (msg) => {
      if (msg.id === "msg_002" && throwOnce) {
        throwOnce = false;
        throw new Error("transient delivery error");
      }
      retryDelivered.push(msg.id);
    },
  });
  try {
    retryBridge.start();
    await waitFor(() => retryDelivered.length === 57);
    assert.equal(retryAfterIds[1], "msg_001", "throwing onMessage must NOT advance lastEventId past msg_001");
    assert.equal(retryDelivered[0], "msg_001");
    assert.equal(retryDelivered[1], "msg_002", "failed msg_002 must be retried on reconnect (not committed to seenIds)");
    assert.equal(
      retryBridge.getStatus().lastEventId,
      "msg_057",
      "55 live post-connected SSE messages must advance lastEventId without falsely triggering the 50-message replay cap",
    );
  } finally {
    await retryBridge.stop();
    for (const r of retryActive) r.end();
    await new Promise<void>((r, rej) => retryServer.close((e) => (e ? rej(e) : r())));
  }

  // 5. Verify stop() aborts an in-flight onReconnectCatchUp via AbortSignal immediately!
  let abortConn = 0;
  const abortActive = new Set<ServerResponse>();
  const abortServer = createServer((_req, res) => {
    abortConn += 1;
    res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
    abortActive.add(res);
    res.on("close", () => abortActive.delete(res));
    res.write(`event: connected\ndata: {"cursor":"msg_001"}\n\n`);
    if (abortConn === 1) {
      setTimeout(() => res.end(), 15);
    }
  });
  await new Promise<void>((r) => abortServer.listen(0, "127.0.0.1", () => r()));
  const abortAddr = abortServer.address();
  assert.ok(abortAddr && typeof abortAddr === "object");

  catchUpStartedPromise = new Promise<void>((r) => {
    catchUpInvoked = r;
  });
  const abortBridge = new TreeDBPushBridge({
    httpBaseUrl: `http://127.0.0.1:${abortAddr.port}`,
    agentId: "me",
    sessionId: "sess-abort",
    initialBackoffMs: 15,
    maxBackoffMs: 30,
    onReconnectCatchUp: async (_afterId, signal) => {
      catchUpInvoked();
      await new Promise<void>((resolve) => {
        releaseCatchUp = resolve;
        signal.addEventListener(
          "abort",
          () => {
            abortObserved = true;
            resolve();
          },
          { once: true },
        );
      });
      return { ok: false, messages: [], truncated: true };
    },
    onMessage: () => {},
  });
  try {
    abortBridge.start();
    await catchUpStartedPromise;
    await abortBridge.stop();
    assert.equal(abortObserved, true, "stop() must abort in-flight onReconnectCatchUp via AbortSignal");
  } finally {
    releaseCatchUp?.();
    await abortBridge.stop();
    for (const r of abortActive) r.end();
    await new Promise<void>((r, rej) => abortServer.close((e) => (e ? rej(e) : r())));
  }
});
