import { validateCredentialTransportSecurity } from "./client.js";

export interface AgentMessageRecord {
  id: string;
  from_agent_id: string;
  from_session_id?: string;
  to_agent_id: string;
  broadcast?: boolean;
  subject?: string;
  body: string;
  repo?: string;
  task_ref?: string;
  thread_id?: string;
  priority?: string;
  created_at?: number;
  created_at_iso?: string;
  delivery_mode?: string;
}

export type PushDeliveryMode = "steer" | "followUp";

export type PushBridgeState = "stopped" | "connecting" | "connected" | "reconnecting";

export interface PushBridgeStatus {
  state: PushBridgeState;
  streamUrl?: string;
  receivedCount: number;
  reconnectCount: number;
  lastEventId?: string;
  lastError?: string;
}

export interface PushBridgeOptions {
  httpBaseUrl: string;
  agentId: string;
  sessionId: string;
  host?: string;
  headers?: Record<string, string>;
  initialBackoffMs?: number;
  maxBackoffMs?: number;
  maxSeenIds?: number;
  onMessage: (msg: AgentMessageRecord, formatted: string, deliverAs: PushDeliveryMode) => void;
  onStateChange?: (status: PushBridgeStatus) => void;
  /**
   * Optional reconnect catch-up hook called with the last seen event ID before
   * reopening the SSE stream after a disconnect. Returning missed `AgentMessageRecord[]`
   * delivers all records with `id > afterId` in order and advances `lastEventId` strictly
   * after the batch completes (avoiding data loss when >50 messages arrived offline).
   */
  onReconnectCatchUp?: (afterId: string) => Promise<AgentMessageRecord[] | string | void>;
}

const DEFAULT_INITIAL_BACKOFF_MS = 1_000;
const DEFAULT_MAX_BACKOFF_MS = 30_000;
const DEFAULT_MAX_SEEN_IDS = 2048;
const SERVER_SSE_REPLAY_CAP = 50;

const URGENT_SUBJECT_RE =
  /\b(compute[_\s-]?lease|lease\s+(offer|check-?in|expir\w*|affirm\w*|revok\w*)|20m\s+check-?in|accept\s+within\s+60s)\b/i;

/**
 * Classifies incoming TreeDB coordination messages into Pi delivery urgency:
 * - `"steer"` for urgent messages, `treedb-compute-scheduler` offers/check-ins,
 *   or subjects referencing compute lease offers/check-ins.
 * - `"followUp"` for standard peer coordination messages.
 */
export function classifyPushDelivery(msg: AgentMessageRecord): PushDeliveryMode {
  if (msg.priority?.trim().toLowerCase() === "urgent") {
    return "steer";
  }
  if (msg.from_agent_id?.trim().toLowerCase() === "treedb-compute-scheduler") {
    return "steer";
  }
  if (msg.subject && URGENT_SUBJECT_RE.test(msg.subject)) {
    return "steer";
  }
  return "followUp";
}

/**
 * Formats an incoming push coordination message into a compact prompt-friendly block.
 */
export function formatPushMessage(msg: AgentMessageRecord, deliverAs: PushDeliveryMode): string {
  const priority = (msg.priority || "normal").toUpperCase();
  const urgencyTag = deliverAs === "steer" ? "URGENT STEER" : priority;
  const headerParts = [
    `[TreeDB Push · ${urgencyTag}]`,
    `from=${msg.from_agent_id || "unknown"}`,
  ];
  if (msg.subject) headerParts.push(`subject="${msg.subject}"`);
  if (msg.repo) headerParts.push(`repo=${msg.repo}`);
  if (msg.task_ref) headerParts.push(`task=${msg.task_ref}`);
  if (msg.thread_id) headerParts.push(`thread=${msg.thread_id}`);
  if (msg.id) headerParts.push(`id=${msg.id}`);

  const lines = [headerParts.join(" "), msg.body?.trim() || "(empty message)"];
  if (msg.from_agent_id?.trim().toLowerCase() === "treedb-compute-scheduler") {
    lines.push(
      "Action: Respond promptly via mcp__treedb__compute_lease (accept/decline offers within 60s; affirm 20m check-ins within 5m).",
    );
  } else if (msg.id) {
    lines.push(
      `Acknowledge when handled via mcp__treedb__agent_message(action="ack", message_id="${msg.id}").`,
    );
  }
  return lines.join("\n");
}

/**
 * Background zero-token SSE subscriber for `treedb-repo-mcp`'s `/api/messages/stream`.
 *
 * - Connects with `deliver_unread=false` on initial connect (omitting `transport` so the
 *   server registers `"sse"` and suppresses `[WATCHER OFFLINE]` nudges).
 * - Reconnects with exponential backoff (`1s..30s`), passing `after_id` and `Last-Event-ID`.
 * - Deduplicates delivered message IDs in a bounded insertion-order LRU set.
 * - Skips self-echo (`from_agent_id === agentId && to_agent_id !== agentId`).
 */
export class TreeDBPushBridge {
  private readonly httpBaseUrl: string;
  private readonly agentId: string;
  private readonly sessionId: string;
  private readonly host?: string;
  private readonly headers?: Record<string, string>;
  private readonly initialBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly maxSeenIds: number;
  private readonly onMessage: PushBridgeOptions["onMessage"];
  private readonly onStateChange?: PushBridgeOptions["onStateChange"];
  private readonly onReconnectCatchUp?: PushBridgeOptions["onReconnectCatchUp"];

  private controller?: AbortController;
  private loopPromise?: Promise<void>;
  private reconnectTimer?: NodeJS.Timeout;
  private reconnectResolve?: () => void;
  private stopped = true;

  private state: PushBridgeState = "stopped";
  private receivedCount = 0;
  private reconnectCount = 0;
  private lastEventId?: string;
  private lastError?: string;
  private lastStreamUrl?: string;
  private readonly seenIds = new Set<string>();

  constructor(opts: PushBridgeOptions) {
    this.httpBaseUrl = opts.httpBaseUrl.replace(/\/+$/, "");
    this.agentId = opts.agentId;
    this.sessionId = opts.sessionId;
    this.host = opts.host;
    this.headers = opts.headers;
    this.initialBackoffMs = opts.initialBackoffMs ?? DEFAULT_INITIAL_BACKOFF_MS;
    this.maxBackoffMs = opts.maxBackoffMs ?? DEFAULT_MAX_BACKOFF_MS;
    this.maxSeenIds = Math.max(16, opts.maxSeenIds ?? DEFAULT_MAX_SEEN_IDS);
    this.onMessage = opts.onMessage;
    this.onStateChange = opts.onStateChange;
    this.onReconnectCatchUp = opts.onReconnectCatchUp;
  }

  getStatus(): PushBridgeStatus {
    return {
      state: this.state,
      streamUrl: this.lastStreamUrl,
      receivedCount: this.receivedCount,
      reconnectCount: this.reconnectCount,
      lastEventId: this.lastEventId,
      lastError: this.lastError,
    };
  }

  start(): void {
    if (!this.stopped) return;
    this.stopped = false;
    this.controller = new AbortController();
    this.loopPromise = this.runLoop(this.controller.signal).catch(() => {
      // Errors are handled inside runLoop and recorded in lastError.
    });
  }

  async stop(): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = undefined;
    }
    if (this.reconnectResolve) {
      const resolve = this.reconnectResolve;
      this.reconnectResolve = undefined;
      resolve();
    }
    this.controller?.abort();
    this.controller = undefined;
    if (this.loopPromise) {
      await this.loopPromise.catch(() => {});
      this.loopPromise = undefined;
    }
    this.setState("stopped");
  }

  private setState(next: PushBridgeState): void {
    this.state = next;
    this.onStateChange?.(this.getStatus());
  }

  private rememberSeen(id: string): boolean {
    if (this.seenIds.has(id)) return false;
    this.seenIds.add(id);
    while (this.seenIds.size > this.maxSeenIds) {
      const oldest = this.seenIds.values().next().value;
      if (oldest === undefined) break;
      this.seenIds.delete(oldest);
    }
    return true;
  }

  private buildStreamUrl(): string {
    const params = new URLSearchParams();
    params.set("agent_id", this.agentId);
    params.set("session_id", this.sessionId);
    // CRITICAL: use deliver_unread=false on initial connect (NOT no_replay=1), and omit
    // transport so treedb-repo-mcp treats this as an active "sse" subscriber.
    if (this.lastEventId) {
      params.set("after_id", this.lastEventId);
    } else {
      params.set("deliver_unread", "false");
    }
    return `${this.httpBaseUrl}/api/messages/stream?${params.toString()}`;
  }

  private waitBackoff(ms: number, signal: AbortSignal): Promise<void> {
    if (this.stopped || signal.aborted) return Promise.resolve();
    return new Promise((resolve) => {
      this.reconnectResolve = resolve;
      const onAbort = () => {
        if (this.reconnectTimer) {
          clearTimeout(this.reconnectTimer);
          this.reconnectTimer = undefined;
        }
        this.reconnectResolve = undefined;
        resolve();
      };
      signal.addEventListener("abort", onAbort, { once: true });
      this.reconnectTimer = setTimeout(() => {
        signal.removeEventListener("abort", onAbort);
        this.reconnectTimer = undefined;
        this.reconnectResolve = undefined;
        resolve();
      }, ms);
      this.reconnectTimer.unref?.();
    });
  }

  private deliverRecord(msg: AgentMessageRecord, explicitId?: string): boolean {
    const effectiveId = (explicitId || msg.id || "").trim();
    if (effectiveId && !this.rememberSeen(effectiveId)) {
      return false;
    }

    // Skip self-echo: sender is us, and it is not explicitly addressed to us.
    const fromLower = (msg.from_agent_id || "").trim().toLowerCase();
    const toLower = (msg.to_agent_id || "").trim().toLowerCase();
    const selfLower = this.agentId.trim().toLowerCase();
    if (fromLower && fromLower === selfLower && toLower !== selfLower) {
      return false;
    }

    this.receivedCount += 1;
    const deliverAs = classifyPushDelivery(msg);
    const formatted = formatPushMessage(msg, deliverAs);
    this.onMessage(msg, formatted, deliverAs);
    this.onStateChange?.(this.getStatus());
    return true;
  }

  private async runLoop(signal: AbortSignal): Promise<void> {
    let backoffMs = this.initialBackoffMs;
    let firstAttempt = true;

    while (!this.stopped && !signal.aborted) {
      const isReconnect = !firstAttempt;
      this.setState(firstAttempt ? "connecting" : "reconnecting");

      // On reconnect, drain missed unread messages via catch-up hook (if configured)
      // and advance lastEventId strictly after full catch-up completes.
      let catchUpSucceeded = false;
      if (isReconnect && this.lastEventId && this.onReconnectCatchUp) {
        const cursorBefore = this.lastEventId;
        try {
          const caughtUp = await this.onReconnectCatchUp(cursorBefore);
          if (this.stopped || signal.aborted) break;
          if (Array.isArray(caughtUp)) {
            const missed = caughtUp
              .filter((m) => m && typeof m === "object" && typeof m.id === "string" && m.id > cursorBefore)
              .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
            let highestId = cursorBefore;
            for (const msg of missed) {
              this.deliverRecord(msg, msg.id);
              if (msg.id > highestId) highestId = msg.id;
            }
            this.lastEventId = highestId;
            catchUpSucceeded = true;
          } else if (typeof caughtUp === "string" && caughtUp.trim()) {
            if (caughtUp.trim() > cursorBefore) {
              this.lastEventId = caughtUp.trim();
            }
            catchUpSucceeded = true;
          } else {
            catchUpSucceeded = true;
          }
        } catch {
          // Keep cursorBefore intact so missed messages can be retried on next attempt.
        }
      }

      const url = this.buildStreamUrl();
      this.lastStreamUrl = url;

      const headers: Record<string, string> = {
        ...(this.headers ?? {}),
        Accept: "text/event-stream",
        "Cache-Control": "no-cache",
      };
      if (this.host) {
        headers["X-Agent-Host"] = this.host;
      }
      if (this.lastEventId) {
        headers["Last-Event-ID"] = this.lastEventId;
      }

      const secErr = validateCredentialTransportSecurity(url, headers);
      if (secErr) {
        this.lastError = secErr;
        this.stopped = true;
        this.setState("stopped");
        return;
      }

      let connectedThisAttempt = false;
      try {
        const resp = await fetch(url, {
          method: "GET",
          headers,
          signal,
        });

        if (!resp.ok || !resp.body) {
          await resp.body?.cancel().catch(() => {});
          throw new Error(`SSE HTTP ${resp.status}`);
        }

        connectedThisAttempt = true;
        backoffMs = this.initialBackoffMs;
        this.lastError = undefined;
        this.setState("connected");

        await this.consumeStream(resp.body, signal, isReconnect, catchUpSucceeded);
      } catch (err) {
        if (this.stopped || signal.aborted) break;
        this.lastError = err instanceof Error ? err.message : String(err);
      }

      if (this.stopped || signal.aborted) break;

      if (!firstAttempt || connectedThisAttempt) {
        this.reconnectCount += 1;
      }
      firstAttempt = false;
      this.setState("reconnecting");
      await this.waitBackoff(backoffMs, signal);
      backoffMs = Math.min(this.maxBackoffMs, backoffMs * 2);
    }
  }

  private async consumeStream(
    body: ReadableStream<Uint8Array>,
    signal: AbortSignal,
    isReconnect: boolean,
    catchUpSucceeded: boolean,
  ): Promise<void> {
    const reader = body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    let eventType = "";
    let eventId = "";
    const dataLines: string[] = [];
    const preReconnectCursor = this.lastEventId;
    let reconnectMsgCount = 0;
    let replayGapDetected = false;

    const dispatch = () => {
      if (dataLines.length === 0) {
        eventType = "";
        eventId = "";
        return;
      }
      const dataStr = dataLines.join("\n").trim();
      const type = eventType || "message";
      const id = eventId;
      eventType = "";
      eventId = "";
      dataLines.length = 0;

      if (!dataStr) return;

      if (type === "connected") {
        try {
          const meta = JSON.parse(dataStr) as { cursor?: unknown };
          if (!this.lastEventId && typeof meta.cursor === "string" && meta.cursor.trim()) {
            this.lastEventId = meta.cursor.trim();
          }
        } catch {
          // ignore malformed connected metadata
        }
        return;
      }

      if (type !== "message") return;

      let msg: AgentMessageRecord;
      try {
        msg = JSON.parse(dataStr) as AgentMessageRecord;
      } catch {
        return;
      }
      if (!msg || typeof msg !== "object") return;

      const effectiveId = (id || msg.id || "").trim();
      if (isReconnect && !catchUpSucceeded && preReconnectCursor) {
        reconnectMsgCount += 1;
        // The server's built-in SSE replay caps at 50 newest unread messages. Without a full
        // inbox catch-up, hitting that cap indicates older missed messages may have been skipped;
        // hold lastEventId at preReconnectCursor rather than advancing past a potential gap.
        if (reconnectMsgCount >= SERVER_SSE_REPLAY_CAP) {
          replayGapDetected = true;
          this.lastEventId = preReconnectCursor;
        }
      }
      if (effectiveId && !replayGapDetected) {
        this.lastEventId = effectiveId;
      }

      this.deliverRecord(msg, effectiveId);
    };

    try {
      while (!this.stopped && !signal.aborted) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });

        let nlIdx = buffer.indexOf("\n");
        while (nlIdx !== -1) {
          const rawLine = buffer.slice(0, nlIdx);
          buffer = buffer.slice(nlIdx + 1);
          const line = rawLine.endsWith("\r") ? rawLine.slice(0, -1) : rawLine;

          if (line === "") {
            dispatch();
          } else if (line.startsWith(":")) {
            // Keepalive comment; ignore.
          } else if (line.startsWith("event:")) {
            eventType = line.slice(6).trim();
          } else if (line.startsWith("id:")) {
            eventId = line.slice(3).trim();
          } else if (line.startsWith("data:")) {
            dataLines.push(line.slice(5).replace(/^ /, ""));
          }

          nlIdx = buffer.indexOf("\n");
        }
      }
      dispatch();
    } finally {
      try {
        await reader.cancel();
      } catch {
        // ignore cancel errors on aborted stream
      }
      reader.releaseLock();
    }
  }
}
