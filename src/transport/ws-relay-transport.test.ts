import { describe, expect, it, vi } from "vitest";

import type { GetUpdatesResp } from "../api/types.js";
import { redactBody } from "../util/redact.js";

import { createUpdatesTransport, sleepWithAbort } from "./index.js";
import type { WebSocketLike } from "./types.js";
import { extractCursorSeq, selectMonotonicCursor } from "./ws-frame-codec.js";
import {
  DEFAULT_WS_IDLE_KEEPALIVE_MS,
  WebSocketRelayTransport,
  buildWsUrl,
} from "./ws-relay-transport.js";

class MockWebSocket implements WebSocketLike {
  readyState = 0;
  readonly sent: string[] = [];
  closed = false;
  private listeners = new Map<string, Array<(...args: any[]) => void>>();

  send(data: string | Uint8Array): void {
    this.sent.push(typeof data === "string" ? data : Buffer.from(data).toString("utf-8"));
  }

  close(): void {
    this.closed = true;
    this.readyState = 3;
  }

  addEventListener(type: string, listener: (...args: any[]) => void): void {
    const arr = this.listeners.get(type) ?? [];
    arr.push(listener);
    this.listeners.set(type, arr);
  }

  removeEventListener(type: string, listener: (...args: any[]) => void): void {
    const arr = this.listeners.get(type) ?? [];
    this.listeners.set(
      type,
      arr.filter((fn) => fn !== listener),
    );
  }

  emitOpen(): void {
    this.readyState = 1;
    for (const fn of this.listeners.get("open") ?? []) fn();
  }

  emitMessage(payload: Record<string, unknown>): void {
    const data = JSON.stringify(payload);
    for (const fn of this.listeners.get("message") ?? []) fn({ data });
  }

  emitError(err: Error): void {
    for (const fn of this.listeners.get("error") ?? []) fn(err);
  }

  emitClose(code = 1006, reason = "abnormal"): void {
    this.readyState = 3;
    for (const fn of this.listeners.get("close") ?? []) fn({ code, reason });
  }
}

describe("WebSocketRelayTransport", () => {
  it("builds wss/ws URLs from http/https baseUrl and appends _cradle_hostname for routeTag", () => {
    expect(buildWsUrl("https://ilinkai.weixin.qq.com", "/ilink/bot/ws")).toEqual({
      wsUrl: "wss://ilinkai.weixin.qq.com/ilink/bot/ws",
      host: "ilinkai.weixin.qq.com",
    });
    expect(buildWsUrl("http://127.0.0.1:8080", "ilink/bot/ws")).toEqual({
      wsUrl: "ws://127.0.0.1:8080/ilink/bot/ws",
      host: "127.0.0.1:8080",
    });
    expect(buildWsUrl("https://ilinkai.weixin.qq.com", "/ilink/bot/ws", "10086")).toEqual({
      wsUrl: "wss://ilinkai.weixin.qq.com/ilink/bot/ws?_cradle_hostname=g10086",
      host: "ilinkai.weixin.qq.com",
    });
  });

  it("executes Path B initial sync, catches up has_more batches, then enters RELAY_WAIT for Path A push", async () => {
    const mockWs = new MockWebSocket();
    let cursor = "cursor-0";
    const batches: GetUpdatesResp[] = [];
    const controller = new AbortController();

    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      token: "bot-tok",
      accountId: "acc-1",
      wsIdleKeepaliveMs: 60_000,
      webSocketFactory: () => mockWs,
    });

    const sessionPromise = transport.runSessionOnce(
      {
        getCursor: () => cursor,
        onBatch: async (resp) => {
          batches.push(resp);
          if (resp.get_updates_buf) {
            cursor = resp.get_updates_buf;
          }
          if (batches.length === 4) {
            controller.abort();
          }
        },
        onStaleToken: async () => {},
      },
      controller.signal,
    );

    mockWs.emitOpen();
    expect(mockWs.sent).toHaveLength(1);
    const firstFrame = JSON.parse(mockWs.sent[0]);
    expect(firstFrame.http.path).toBe("/ilink/bot/getupdates");
    expect(firstFrame.http.header["X-WX-Transport-Mode"]).toBe("ws");
    expect(JSON.parse(firstFrame.content).get_updates_buf).toBe("cursor-0");

    // Batch 1: has_more = true -> must immediately send second Path B with updated cursor-1
    mockWs.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({
        ret: 0,
        msgs: [{ message_id: 1 }],
        get_updates_buf: "cursor-1",
        has_more: true,
      }),
    });

    await vi.waitFor(() => expect(mockWs.sent).toHaveLength(2));
    expect(JSON.parse(JSON.parse(mockWs.sent[1]).content).get_updates_buf).toBe("cursor-1");

    // Batch 2: has_more = false with messages -> sends Path B ACK with cursor-2 to commit KV read_seq
    mockWs.emitMessage({
      cmd: 0,
      seq: 2,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({
        ret: 0,
        msgs: [{ message_id: 2 }],
        get_updates_buf: "cursor-2",
        has_more: false,
      }),
    });

    await vi.waitFor(() => expect(mockWs.sent).toHaveLength(3));
    expect(JSON.parse(JSON.parse(mockWs.sent[2]).content).get_updates_buf).toBe("cursor-2");

    // Batch 3: empty Path B ACK reply -> enters RELAY_WAIT
    mockWs.emitMessage({
      cmd: 0,
      seq: 3,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({
        ret: 0,
        msgs: [],
        get_updates_buf: "cursor-2",
        has_more: false,
      }),
    });

    await vi.waitFor(() => expect(transport.getState()).toBe("RELAY_WAIT"));
    expect(mockWs.sent).toHaveLength(3);

    // Batch 4: Server-pushed Path A frame (scene=notify)
    mockWs.emitMessage({
      cmd: 123,
      seq: 0,
      scene: "notify",
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({
        ret: 0,
        msgs: [{ message_id: 3 }],
        get_updates_buf: "cursor-3",
        has_more: false,
      }),
    });

    const outcome = await sessionPromise;
    expect(outcome.aborted).toBe(true);
    expect(outcome.connected).toBe(true);
    expect(batches).toHaveLength(4);
    expect(cursor).toBe("cursor-3");
  });

  it("handles stale token (-14) by closing WS with staleToken=true and no error", async () => {
    const mockWs = new MockWebSocket();
    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      token: "expired-tok",
      accountId: "acc-1",
      webSocketFactory: () => mockWs,
    });

    const sessionPromise = transport.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });

    mockWs.emitOpen();
    mockWs.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: -14, errmsg: "session timeout" }),
    });

    const outcome = await sessionPromise;
    expect(outcome.staleToken).toBe(true);
    expect(outcome.error).toBeUndefined();
    expect(mockWs.closed).toBe(true);
  });

  it("reports server_disabled when backend returns -503 kill-switch", async () => {
    const mockWs = new MockWebSocket();
    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      token: "tok",
      accountId: "acc-1",
      webSocketFactory: () => mockWs,
    });

    const sessionPromise = transport.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });

    mockWs.emitOpen();
    mockWs.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: -503 }),
    });

    const outcome = await sessionPromise;
    expect(outcome.error?.reason).toBe("server_disabled");
  });

  it("sends periodic Path B keepalive after wsIdleKeepaliveMs in RELAY_WAIT", async () => {
    const mockWs = new MockWebSocket();
    const controller = new AbortController();
    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      token: "tok",
      accountId: "acc-1",
      wsIdleKeepaliveMs: 30,
      webSocketFactory: () => mockWs,
    });

    const sessionPromise = transport.runSessionOnce(
      {
        getCursor: () => "cur-keepalive",
        onBatch: async () => {},
        onStaleToken: async () => {},
      },
      controller.signal,
    );

    mockWs.emitOpen();
    mockWs.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [], has_more: false }),
    });

    await vi.waitFor(() => expect(mockWs.sent).toHaveLength(2), { timeout: 1000 });
    controller.abort();
    const outcome = await sessionPromise;
    expect(outcome.aborted).toBe(true);
  });

  it("handles gateway DirectNotify(cmd=123, statusCode=0) wakeup in RELAY_WAIT and coalesces in-flight wakeup", async () => {
    const mockWs = new MockWebSocket();
    let capturedHeaders: Record<string, string> | undefined;
    let cursor = "cur-0";
    const receivedMsgIds: string[] = [];
    const controller = new AbortController();

    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      token: "bot-tok",
      accountId: "acc-1",
      routeTag: "10086",
      wsIdleKeepaliveMs: 60_000,
      webSocketFactory: (_url, _protocols, options) => {
        capturedHeaders = options?.headers;
        return mockWs;
      },
    });

    const sessionPromise = transport.runSessionOnce(
      {
        getCursor: () => cursor,
        onBatch: async (resp) => {
          for (const m of resp.msgs ?? []) {
            if (m.message_id !== undefined) receivedMsgIds.push(String(m.message_id));
          }
          if (resp.get_updates_buf) cursor = resp.get_updates_buf;
          if (receivedMsgIds.length >= 2) {
            controller.abort();
          }
        },
        onStaleToken: async () => {},
      },
      controller.signal,
    );

    expect(capturedHeaders).toEqual({ SKRouteTag: "10086" });

    mockWs.emitOpen();
    expect(mockWs.sent).toHaveLength(1);
    expect(JSON.parse(mockWs.sent[0]).http.header.SKRouteTag).toBe("10086");
    expect(JSON.parse(mockWs.sent[0]).http.query).toBe("_cradle_hostname=g10086");

    // Initial Path B returns empty -> enters RELAY_WAIT
    mockWs.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [], get_updates_buf: "cur-1", has_more: false }),
    });
    await vi.waitFor(() => expect(transport.getState()).toBe("RELAY_WAIT"));

    // Wakeup #1 in RELAY_WAIT -> must immediately send Path B #2
    mockWs.emitMessage({
      cmd: 123,
      seq: 0,
      scene: "notify",
      encoding: "base64",
      http: { statusCode: 0, header: {} },
      content: "YQ==",
    });
    await vi.waitFor(() => expect(mockWs.sent).toHaveLength(2));
    expect(JSON.parse(JSON.parse(mockWs.sent[1]).content).get_updates_buf).toBe("cur-1");

    // Wakeup #2 arrives WHILE Path B #2 is still in flight -> must coalesce into Path B #3 after #2 completes
    mockWs.emitMessage({
      cmd: 123,
      seq: 0,
      scene: "notify",
      encoding: "base64",
      http: { statusCode: 0, header: {} },
      content: "YQ==",
    });
    expect(mockWs.sent).toHaveLength(2);

    mockWs.emitMessage({
      cmd: 0,
      seq: 2,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({
        ret: 0,
        msgs: [{ message_id: 101 }],
        get_updates_buf: "cur-2",
        has_more: false,
      }),
    });
    await vi.waitFor(() => expect(mockWs.sent).toHaveLength(3));
    expect(JSON.parse(JSON.parse(mockWs.sent[2]).content).get_updates_buf).toBe("cur-2");

    mockWs.emitMessage({
      cmd: 0,
      seq: 3,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({
        ret: 0,
        msgs: [{ message_id: 102 }],
        get_updates_buf: "cur-3",
        has_more: false,
      }),
    });

    const outcome = await sessionPromise;
    expect(outcome.aborted).toBe(true);
    expect(outcome.error).toBeUndefined();
    expect(receivedMsgIds).toEqual(["101", "102"]);
    expect(cursor).toBe("cur-3");
  });

  it("defers early Path A during initial Path B catch-up, then delivers NotifyRelay directly in RELAY_WAIT with ACK & 500 recovery", async () => {
    const mockWs = new MockWebSocket();
    let cursor = "cur-0";
    const receivedMsgIds: string[] = [];
    const controller = new AbortController();

    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      token: "bot-tok",
      accountId: "acc-1",
      wsIdleKeepaliveMs: 60_000,
      webSocketFactory: () => mockWs,
    });

    const sessionPromise = transport.runSessionOnce(
      {
        getCursor: () => cursor,
        onBatch: async (resp) => {
          for (const m of resp.msgs ?? []) {
            if (m.message_id !== undefined) receivedMsgIds.push(String(m.message_id));
          }
          if (resp.get_updates_buf) cursor = resp.get_updates_buf;
          if (receivedMsgIds.length >= 2) {
            controller.abort();
          }
        },
        onStaleToken: async () => {},
      },
      controller.signal,
    );

    mockWs.emitOpen();
    // Path B #1 is now in flight with inFlightSeq === 1.
    expect(mockWs.sent).toHaveLength(1);
    expect(JSON.parse(mockWs.sent[0]).seq).toBe(1);

    // Early NotifyRelay frame arrives BEFORE initial Path B #1 completes (with colliding seq=1).
    // Must NOT advance cursor or invoke onBatch out-of-order ahead of Path B #1 catch-up!
    mockWs.emitMessage({
      cmd: 123,
      seq: 1,
      scene: "notify",
      encoding: "base64",
      http: { statusCode: 200, header: {} },
      content: Buffer.from(
        JSON.stringify({
          ret: 0,
          msgs: [{ message_id: 999 }],
          get_updates_buf: "cur-early-notify",
          has_more: false,
        }),
        "utf-8",
      ).toString("base64"),
    });
    expect(receivedMsgIds).toEqual([]);
    expect(cursor).toBe("cur-0");
    expect(transport.getState()).toBe("PATH_B_SYNC");

    // Path B #1 response arrives -> triggers coalesced follow-up Path B #2 because of deferred notify.
    mockWs.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({
        ret: 0,
        msgs: [],
        get_updates_buf: "cur-pathb-1",
        has_more: false,
      }),
    });
    await vi.waitFor(() => expect(mockWs.sent).toHaveLength(2));

    // Complete Path B #2 -> enters RELAY_WAIT.
    mockWs.emitMessage({
      cmd: 0,
      seq: 2,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({
        ret: 0,
        msgs: [],
        get_updates_buf: "cur-pathb-2",
        has_more: false,
      }),
    });
    await vi.waitFor(() => expect(transport.getState()).toBe("RELAY_WAIT"));

    // Now in RELAY_WAIT: NotifyRelay delivers msg 201 directly (0 extra RTT) and sends Path B #3 ACK.
    mockWs.emitMessage({
      cmd: 123,
      seq: 2,
      scene: "notify",
      encoding: "base64",
      http: { statusCode: 200, header: {} },
      content: Buffer.from(
        JSON.stringify({
          ret: 0,
          msgs: [{ message_id: 201 }],
          get_updates_buf: "cur-notify-201",
          has_more: false,
        }),
        "utf-8",
      ).toString("base64"),
    });
    await vi.waitFor(() => expect(receivedMsgIds).toEqual(["201"]));
    await vi.waitFor(() => expect(mockWs.sent).toHaveLength(3));

    // Complete Path B #3 ACK -> back to RELAY_WAIT.
    mockWs.emitMessage({
      cmd: 0,
      seq: 3,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({
        ret: 0,
        msgs: [],
        get_updates_buf: "cur-ack-3",
        has_more: false,
      }),
    });
    await vi.waitFor(() => expect(transport.getState()).toBe("RELAY_WAIT"));

    // Transient NotifyRelay HTTP 500 must NOT kill the WS; it triggers a Path B recovery pull (#4).
    mockWs.emitMessage({
      cmd: 123,
      seq: 3,
      scene: "notify",
      encoding: "base64",
      http: { statusCode: 500, header: {} },
      content: Buffer.from("upstream transient error", "utf-8").toString("base64"),
    });
    await vi.waitFor(() => expect(mockWs.sent).toHaveLength(4));

    // Path B #4 recovery succeeds and delivers msg 202.
    mockWs.emitMessage({
      cmd: 0,
      seq: 4,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({
        ret: 0,
        msgs: [{ message_id: 202 }],
        get_updates_buf: "cur-2",
        has_more: false,
      }),
    });

    const outcome = await sessionPromise;
    expect(outcome.aborted).toBe(true);
    expect(outcome.error).toBeUndefined();
    expect(receivedMsgIds).toEqual(["201", "202"]);
    expect(cursor).toBe("cur-2");
  });

  it("ignores stale unmatched Path B seq and unrelated notify cmd frames", async () => {
    const mockWs = new MockWebSocket();
    const batches: GetUpdatesResp[] = [];
    const controller = new AbortController();

    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      token: "bot-tok",
      accountId: "acc-1",
      wsRequestTimeoutMs: 5_000,
      webSocketFactory: () => mockWs,
    });

    const sessionPromise = transport.runSessionOnce(
      {
        getCursor: () => "c0",
        onBatch: async (resp) => {
          batches.push(resp);
          controller.abort();
        },
        onStaleToken: async () => {},
      },
      controller.signal,
    );

    mockWs.emitOpen();
    expect(JSON.parse(mockWs.sent[0]).seq).toBe(1);

    // Unmatched stale seq=99 must be ignored (must NOT clear inFlightSeq=1 or invoke onBatch)
    mockWs.emitMessage({
      cmd: 0,
      seq: 99,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [{ message_id: 999 }], get_updates_buf: "stale" }),
    });
    // Unrelated notify cmd=999 must be ignored
    mockWs.emitMessage({
      cmd: 999,
      seq: 1,
      scene: "notify",
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [{ message_id: 888 }] }),
    });
    expect(batches).toHaveLength(0);
    expect(transport.getState()).toBe("PATH_B_SYNC");

    // Now legitimate seq=1 response arrives
    mockWs.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [{ message_id: 1 }], get_updates_buf: "c1" }),
    });

    const outcome = await sessionPromise;
    expect(outcome.aborted).toBe(true);
    expect(outcome.receivedValidResponse).toBe(true);
    expect(batches).toHaveLength(1);
    expect(String(batches[0]?.msgs?.[0]?.message_id)).toBe("1");
  });

  it("does not falsely time out an already-received Path B frame queued behind a slow Path A onBatch", async () => {
    const mockWs = new MockWebSocket();
    const controller = new AbortController();
    let releasePathA!: () => void;
    let batchCount = 0;

    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      token: "bot-tok",
      accountId: "acc-1",
      wsRequestTimeoutMs: 40,
      webSocketFactory: () => mockWs,
    });

    const sessionPromise = transport.runSessionOnce(
      {
        getCursor: () => "c0",
        onBatch: async () => {
          batchCount += 1;
          if (batchCount === 2) {
            await new Promise<void>((r) => {
              releasePathA = r;
            });
          } else if (batchCount === 3) {
            controller.abort();
          }
        },
        onStaleToken: async () => {},
      },
      controller.signal,
    );

    mockWs.emitOpen();
    // Complete initial Path B #1 so session enters RELAY_WAIT
    mockWs.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [], get_updates_buf: "c1", has_more: false }),
    });
    await vi.waitFor(() => expect(transport.getState()).toBe("RELAY_WAIT"));

    // Path A arrives in RELAY_WAIT and blocks in onBatch
    mockWs.emitMessage({
      cmd: 123,
      seq: 5,
      scene: "notify",
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [{ message_id: 10 }], get_updates_buf: "c10" }),
    });
    await vi.waitFor(() => expect(typeof releasePathA).toBe("function"));

    // Release Path A -> sends Path B #2 ACK; immediately respond on wire and verify clean completion
    releasePathA();
    await vi.waitFor(() => expect(mockWs.sent).toHaveLength(2), { interval: 5 });
    mockWs.emitMessage({
      cmd: 0,
      seq: 2,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [], get_updates_buf: "c10" }),
    });

    const outcome = await sessionPromise;
    expect(outcome.aborted).toBe(true);
    expect(outcome.error).toBeUndefined();
    expect(batchCount).toBe(3);
  });

  it("handles HTTP 200 JSON null cleanly as protocol_error and closes WS even if onDisconnected throws", async () => {
    const mockWs = new MockWebSocket();
    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      token: "bot-tok",
      accountId: "acc-1",
      webSocketFactory: () => mockWs,
    });

    const sessionPromise = transport.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
      onDisconnected: () => {
        throw new Error("callback boom");
      },
    });

    mockWs.emitOpen();
    mockWs.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: "null",
    });

    const outcome = await sessionPromise;
    expect(outcome.error?.reason).toBe("protocol_error");
    expect(mockWs.closed).toBe(true);
  });

  it("reports server_disabled when NotifyRelay returns HTTP 503", async () => {
    const mockWs = new MockWebSocket();
    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      token: "bot-tok",
      accountId: "acc-1",
      webSocketFactory: () => mockWs,
    });

    const sessionPromise = transport.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });

    mockWs.emitOpen();
    mockWs.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [], get_updates_buf: "c1", has_more: false }),
    });
    await vi.waitFor(() => expect(transport.getState()).toBe("RELAY_WAIT"));

    mockWs.emitMessage({
      cmd: 123,
      seq: 7,
      scene: "notify",
      encoding: "base64",
      http: { statusCode: 503, header: {} },
      content: Buffer.from("service unavailable", "utf-8").toString("base64"),
    });

    const outcome = await sessionPromise;
    expect(outcome.error?.reason).toBe("server_disabled");
    expect(outcome.error?.code).toBe(503);
  });

  it("external close/abort genuinely waits for suspended onBatch to finish before resolving", async () => {
    const mockWs = new MockWebSocket();
    let releaseBatch!: () => void;
    let batchFinished = false;
    let sessionResolved = false;

    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      token: "bot-tok",
      accountId: "acc-1",
      webSocketFactory: () => mockWs,
    });

    const sessionPromise = transport
      .runSessionOnce({
        getCursor: () => "",
        onBatch: async () => {
          await new Promise<void>((r) => {
            releaseBatch = r;
          });
          batchFinished = true;
        },
        onStaleToken: async () => {},
      })
      .then((res) => {
        sessionResolved = true;
        return res;
      });

    mockWs.emitOpen();
    mockWs.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [{ message_id: 1 }], get_updates_buf: "c1" }),
    });
    await vi.waitFor(() => expect(typeof releaseBatch).toBe("function"));

    // Socket closes externally while onBatch is still suspended!
    mockWs.emitClose(1006, "network drop");
    await new Promise((r) => setTimeout(r, 30));
    expect(batchFinished).toBe(false);
    expect(sessionResolved).toBe(false);

    releaseBatch();
    const outcome = await sessionPromise;
    expect(batchFinished).toBe(true);
    expect(sessionResolved).toBe(true);
    expect(outcome.error?.reason).toBe("connection_closed");
  });

  it("stops infinite has_more loop when cursor makes no progress across consecutive pages", async () => {
    const mockWs = new MockWebSocket();
    const controller = new AbortController();
    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      token: "bot-tok",
      accountId: "acc-1",
      wsIdleKeepaliveMs: 60_000,
      webSocketFactory: () => mockWs,
    });

    const sessionPromise = transport.runSessionOnce(
      {
        getCursor: () => "stuck-cursor",
        onBatch: async () => {},
        onStaleToken: async () => {},
      },
      controller.signal,
    );

    mockWs.emitOpen();
    for (let seq = 1; seq <= 3; seq++) {
      await vi.waitFor(() => expect(mockWs.sent).toHaveLength(seq));
      mockWs.emitMessage({
        cmd: 0,
        seq,
        http: { statusCode: 200, header: {} },
        content: JSON.stringify({
          ret: 0,
          msgs: [],
          get_updates_buf: "stuck-cursor",
          has_more: true,
        }),
      });
    }

    // After 3 no-progress pages, transport must stop sending Path B and enter RELAY_WAIT.
    await vi.waitFor(() => expect(transport.getState()).toBe("RELAY_WAIT"));
    expect(mockWs.sent).toHaveLength(3);

    controller.abort();
    const outcome = await sessionPromise;
    expect(outcome.aborted).toBe(true);
  });

  it("selectMonotonicCursor resets cursor on token rotation, preserves monotonicity on same token, and rejects corrupt cursors", () => {
    // Helper: encode GetUpdatesBuf { bytes sync_buf = 1; string token = 2; } with SyncBuf { uint64 seq = 1; }
    const encodeVarint = (n: bigint): number[] => {
      const out: number[] = [];
      let v = n;
      while (v >= 0x80n) {
        out.push(Number((v & 0x7fn) | 0x80n));
        v >>= 7n;
      }
      out.push(Number(v));
      return out;
    };
    const makeCursor = (seq: bigint, token?: string): string => {
      const syncBuf = Buffer.from([0x08, ...encodeVarint(seq)]);
      const parts: Buffer[] = [
        Buffer.from([0x0a, ...encodeVarint(BigInt(syncBuf.length))]),
        syncBuf,
      ];
      if (token !== undefined) {
        const tokBytes = Buffer.from(token, "utf-8");
        parts.push(Buffer.from([0x12, ...encodeVarint(BigInt(tokBytes.length))]), tokBytes);
      }
      return Buffer.concat(parts).toString("base64");
    };

    const oldTokSeq100 = makeCursor(100n, "tok-old");
    const oldTokSeq50 = makeCursor(50n, "tok-old");
    const newTokSeq70 = makeCursor(70n, "tok-new");
    const bigSeq = makeCursor(0xffffffffffffffffn, "tok-old");

    expect(extractCursorSeq(bigSeq)).toBe(0xffffffffffffffffn);
    // Same token: reject regression
    expect(selectMonotonicCursor(oldTokSeq100, oldTokSeq50)).toBe(oldTokSeq100);
    // Same token: accept advance
    expect(selectMonotonicCursor(oldTokSeq50, oldTokSeq100)).toBe(oldTokSeq100);
    // Token rotation (re-login): accept new baseline even if seq < previous token's seq
    expect(selectMonotonicCursor(oldTokSeq100, newTokSeq70)).toBe(newTokSeq70);
    // Corrupt non-protobuf cursor must NOT overwrite valid protobuf cursor
    expect(selectMonotonicCursor(oldTokSeq100, "not-base64!!!")).toBe(oldTokSeq100);
    // Corrupt cursor with valid token field but missing sync_buf must NOT overwrite valid cursor
    const tokOnlyBytes = Buffer.from("tok-old", "utf-8");
    const tokenOnlySame = Buffer.concat([
      Buffer.from([0x12, tokOnlyBytes.length]),
      tokOnlyBytes,
    ]).toString("base64");
    expect(selectMonotonicCursor(oldTokSeq100, tokenOnlySame)).toBe(oldTokSeq100);
    // Legacy cursor without token rotates cleanly to tokenized cursor with valid seq
    const noTokSeq100 = makeCursor(100n);
    expect(selectMonotonicCursor(noTokSeq100, newTokSeq70)).toBe(newTokSeq70);

    // Plain-text Bearer token & JSON get_updates_buf redaction
    expect(redactBody("auth failed: Bearer secret-bot-token-12345 on upstream")).toBe(
      "auth failed: Bearer <redacted> on upstream",
    );
  });

  it("does not fire idle keepalive timer concurrently while a slow Path A onBatch is running", async () => {
    const mockWs = new MockWebSocket();
    const controller = new AbortController();
    let cursor = "c0";
    let releasePathA!: () => void;

    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      token: "bot-tok",
      accountId: "acc-idle",
      wsIdleKeepaliveMs: 80,
      webSocketFactory: () => mockWs,
    });

    const sessionPromise = transport.runSessionOnce(
      {
        getCursor: () => cursor,
        onBatch: async (resp) => {
          if (resp.msgs && resp.msgs.length > 0) {
            await new Promise<void>((r) => {
              releasePathA = r;
            });
          }
          if (resp.get_updates_buf) cursor = resp.get_updates_buf;
        },
        onStaleToken: async () => {},
      },
      controller.signal,
    );

    mockWs.emitOpen();
    mockWs.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [], get_updates_buf: "c1", has_more: false }),
    });
    await vi.waitFor(() => expect(transport.getState()).toBe("RELAY_WAIT"), { interval: 5 });

    // Path A push arrives and blocks in onBatch longer than wsIdleKeepaliveMs (80ms).
    mockWs.emitMessage({
      cmd: 123,
      seq: 1,
      scene: "notify",
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [{ message_id: 55 }], get_updates_buf: "c2" }),
    });
    await vi.waitFor(() => expect(typeof releasePathA).toBe("function"), { interval: 5 });

    // Wait ~2x wsIdleKeepaliveMs while onBatch is suspended: NO concurrent Path B may be sent!
    await new Promise((r) => setTimeout(r, 150));
    expect(mockWs.sent).toHaveLength(1);

    // Release onBatch -> Path B ACK is sent with updated cursor "c2".
    releasePathA();
    await vi.waitFor(() => expect(mockWs.sent).toHaveLength(2), { interval: 5 });
    expect(JSON.parse(JSON.parse(mockWs.sent[1]!).content).get_updates_buf).toBe("c2");

    controller.abort();
    const outcome = await sessionPromise;
    expect(outcome.aborted).toBe(true);
  });

  it("recovers from stale notify relay nonce (HTTP 403 and ret=-403) via Path B pull without closing WS", async () => {
    const sockets: MockWebSocket[] = [];
    const transport = new WebSocketRelayTransport({
      baseUrl: "https://api.example.com",
      token: "bot-token",
      accountId: "acc-403",
      wsIdleKeepaliveMs: 60_000,
      webSocketFactory: () => {
        const ws = new MockWebSocket();
        sockets.push(ws);
        return ws;
      },
    });

    let cursor = "c0";
    const batches: GetUpdatesResp[] = [];
    const ac = new AbortController();
    const sessionPromise = transport.runSessionOnce(
      {
        getCursor: () => cursor,
        onBatch: async (resp) => {
          batches.push(resp);
          if (resp.get_updates_buf) cursor = resp.get_updates_buf;
        },
        onStaleToken: async () => {},
      },
      ac.signal,
    );

    const ws = sockets[0]!;
    ws.emitOpen();
    expect(ws.sent).toHaveLength(1);
    const req1 = JSON.parse(ws.sent[0]!);
    // Complete initial Path B sync -> enters RELAY_WAIT
    ws.emitMessage({
      cmd: 0,
      seq: req1.seq,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [], get_updates_buf: "c1" }),
    });
    await new Promise((r) => setTimeout(r, 10));
    expect(ws.closed).toBe(false);

    // 1. Path A returns HTTP 403 -> must trigger Path B recovery pull without closing WS
    ws.emitMessage({
      cmd: 123,
      seq: 1,
      scene: "notify",
      http: { statusCode: 403, header: {} },
      content: "",
    });
    await new Promise((r) => setTimeout(r, 10));
    expect(ws.closed).toBe(false);
    expect(ws.sent).toHaveLength(2);
    const req2 = JSON.parse(ws.sent[1]!);
    ws.emitMessage({
      cmd: 0,
      seq: req2.seq,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [{ message_id: 11 }], get_updates_buf: "c2" }),
    });
    await new Promise((r) => setTimeout(r, 10));
    expect(ws.closed).toBe(false);

    // 2. Path A returns HTTP 200 with ret=-403 -> must also trigger Path B recovery pull without closing WS
    ws.emitMessage({
      cmd: 123,
      seq: 2,
      scene: "notify",
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: -403 }),
    });
    await new Promise((r) => setTimeout(r, 10));
    expect(ws.closed).toBe(false);
    expect(ws.sent).toHaveLength(3);
    const req3 = JSON.parse(ws.sent[2]!);
    ws.emitMessage({
      cmd: 0,
      seq: req3.seq,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [{ message_id: 12 }], get_updates_buf: "c3" }),
    });
    await new Promise((r) => setTimeout(r, 10));
    expect(ws.closed).toBe(false);
    expect(batches.map((b) => b.get_updates_buf)).toEqual(["c1", "c2", "c3"]);

    ac.abort();
    const outcome = await sessionPromise;
    expect(outcome.aborted).toBe(true);
    expect(outcome.receivedValidResponse).toBe(true);
  });

  it("does not fire idle keepalive timer when Path A frame queues behind a slow Path B onBatch", async () => {
    const mockWs = new MockWebSocket();
    const controller = new AbortController();
    let releasePathB!: () => void;
    let releasePathA!: () => void;
    let cursor = "c0";
    let batchNum = 0;

    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      token: "bot-tok",
      accountId: "acc-queued-idle",
      wsIdleKeepaliveMs: 60,
      webSocketFactory: () => mockWs,
    });

    const sessionPromise = transport.runSessionOnce(
      {
        getCursor: () => cursor,
        onBatch: async (resp) => {
          batchNum += 1;
          if (batchNum === 1) {
            await new Promise<void>((r) => {
              releasePathB = r;
            });
          } else if (batchNum === 2) {
            await new Promise<void>((r) => {
              releasePathA = r;
            });
          }
          if (resp.get_updates_buf) cursor = resp.get_updates_buf;
        },
        onStaleToken: async () => {},
      },
      controller.signal,
    );

    mockWs.emitOpen();
    mockWs.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [], get_updates_buf: "c0" }),
    });
    await vi.waitFor(() => expect(typeof releasePathB).toBe("function"), { interval: 5 });

    // Path A frame arrives and queues behind suspended Path B onBatch.
    mockWs.emitMessage({
      cmd: 123,
      seq: 1,
      scene: "notify",
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [{ message_id: 2 }], get_updates_buf: "c2" }),
    });

    // Release Path B -> queued Path A starts immediately; state must NOT arm idleTimer during Path A onBatch.
    releasePathB();
    await vi.waitFor(() => expect(typeof releasePathA).toBe("function"), { interval: 5 });

    // Wait > 2x wsIdleKeepaliveMs while queued Path A onBatch is suspended -> no concurrent Path B!
    await new Promise((r) => setTimeout(r, 140));
    expect(mockWs.sent).toHaveLength(1);

    releasePathA();
    await vi.waitFor(() => expect(mockWs.sent).toHaveLength(2), { interval: 5 });
    expect(JSON.parse(JSON.parse(mockWs.sent[1]!).content).get_updates_buf).toBe("c2");

    controller.abort();
    const outcome = await sessionPromise;
    expect(outcome.aborted).toBe(true);
  });

  it("handles pre-aborted signal, factory errors, handshake timeout, request timeout, send error, onError, HTTP/API errors, and onBatch failure", async () => {
    // 1. Pre-aborted signal
    const preAborted = new AbortController();
    preAborted.abort();
    const t0 = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-err",
      webSocketFactory: () => new MockWebSocket(),
    });
    expect(
      await t0.runSessionOnce(
        { getCursor: () => "", onBatch: async () => {}, onStaleToken: async () => {} },
        preAborted.signal,
      ),
    ).toMatchObject({ aborted: true, connected: false });

    // 2. webSocketFactory throws
    const tFactoryErr = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-err",
      webSocketFactory: () => {
        throw new Error("ctor boom");
      },
    });
    const factoryOutcome = await tFactoryErr.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });
    expect(factoryOutcome.error?.reason).toBe("handshake_failed");

    // 3. Handshake timeout
    const wsTimeout = new MockWebSocket();
    const tHandshakeTimeout = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-err",
      wsConnectTimeoutMs: 20,
      webSocketFactory: () => wsTimeout,
    });
    const handshakeOutcome = await tHandshakeTimeout.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });
    expect(handshakeOutcome.error?.reason).toBe("handshake_failed");

    // 4. Path B request timeout
    const wsReqTimeout = new MockWebSocket();
    const tReqTimeout = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-err",
      wsRequestTimeoutMs: 20,
      webSocketFactory: () => wsReqTimeout,
    });
    const reqTimeoutPromise = tReqTimeout.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });
    wsReqTimeout.emitOpen();
    expect((await reqTimeoutPromise).error?.reason).toBe("request_timeout");

    // 5. ws.send throws
    const wsSendErr = new MockWebSocket();
    wsSendErr.send = () => {
      throw new Error("broken pipe");
    };
    const tSendErr = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-err",
      webSocketFactory: () => wsSendErr,
    });
    const sendErrPromise = tSendErr.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });
    wsSendErr.emitOpen();
    expect((await sendErrPromise).error?.reason).toBe("connection_closed");

    // 6. onError before open -> handshake_failed; after open -> connection_closed
    const wsErrBefore = new MockWebSocket();
    const tErrBefore = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-err",
      webSocketFactory: () => wsErrBefore,
    });
    const errBeforePromise = tErrBefore.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });
    wsErrBefore.emitError(new Error("ECONNREFUSED"));
    expect((await errBeforePromise).error?.reason).toBe("handshake_failed");

    const wsErrAfter = new MockWebSocket();
    const tErrAfter = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-err",
      webSocketFactory: () => wsErrAfter,
    });
    const errAfterPromise = tErrAfter.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });
    wsErrAfter.emitOpen();
    wsErrAfter.emitError(new Error("socket reset"));
    expect((await errAfterPromise).error?.reason).toBe("connection_closed");

    // 7. Path B HTTP 500 error & API ret=-2 error & onBatch throw
    const wsHttp500 = new MockWebSocket();
    const tHttp500 = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-err",
      webSocketFactory: () => wsHttp500,
    });
    const p500 = tHttp500.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });
    wsHttp500.emitOpen();
    wsHttp500.emitMessage({ cmd: 0, seq: 1, http: { statusCode: 500, header: {} }, content: "" });
    expect((await p500).error?.reason).toBe("http_error");

    const wsApiErr = new MockWebSocket();
    const tApiErr = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-err",
      webSocketFactory: () => wsApiErr,
    });
    const pApiErr = tApiErr.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });
    wsApiErr.emitOpen();
    wsApiErr.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: -2, errmsg: "internal" }),
    });
    expect((await pApiErr).error?.reason).toBe("http_error");

    const wsBatchErr = new MockWebSocket();
    const tBatchErr = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-err",
      webSocketFactory: () => wsBatchErr,
    });
    const pBatchErr = tBatchErr.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {
        throw new Error("disk full");
      },
      onStaleToken: async () => {},
    });
    wsBatchErr.emitOpen();
    wsBatchErr.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [] }),
    });
    expect((await pBatchErr).error?.reason).toBe("connection_closed");
  });

  it("run() reconnects on stale token and exits cleanly on abort, and createUpdatesTransport selects mode", async () => {
    expect(createUpdatesTransport({ baseUrl: "https://a.test", accountId: "a" }).name).toBe(
      "longpolling",
    );
    expect(
      createUpdatesTransport({ baseUrl: "https://a.test", accountId: "a", transportMode: "auto" })
        .name,
    ).toBe("adaptive");
    expect(
      createUpdatesTransport({
        baseUrl: "https://a.test",
        accountId: "a",
        transportMode: "websocket",
      }).name,
    ).toBe("websocket");

    const sockets: MockWebSocket[] = [];
    const ac = new AbortController();
    let staleCount = 0;
    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-loop",
      webSocketFactory: () => {
        const ws = new MockWebSocket();
        sockets.push(ws);
        return ws;
      },
    });

    const loopPromise = transport.run(
      {
        getCursor: () => "",
        onBatch: async () => {},
        onStaleToken: async () => {
          staleCount += 1;
        },
      },
      ac.signal,
    );

    await vi.waitFor(() => expect(sockets).toHaveLength(1), { interval: 5 });
    sockets[0]!.emitOpen();
    sockets[0]!.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ errcode: -14 }),
    });

    await vi.waitFor(() => expect(sockets).toHaveLength(2), { interval: 5 });
    expect(staleCount).toBe(1);
    ac.abort();
    await loopPromise;
  });

  it("covers defaultWebSocketFactory, sleepWithAbort edge cases, errcode -503/-403, and Path A in-flight error coalescing", async () => {
    // sleepWithAbort edge cases
    await expect(sleepWithAbort(0)).resolves.toBeUndefined();
    const alreadyAborted = new AbortController();
    alreadyAborted.abort();
    await expect(sleepWithAbort(100, alreadyAborted.signal)).rejects.toThrow("aborted");

    // defaultWebSocketFactory with global WebSocket (headers init + fallback + unavailable)
    const origWs = globalThis.WebSocket;
    try {
      const created: Array<{ url: string; arg: unknown; binaryType?: string }> = [];
      class FakeGlobalWs extends MockWebSocket {
        binaryType = "blob";
        constructor(url: string, arg: unknown) {
          super();
          created.push({ url, arg });
        }
      }
      (globalThis as unknown as { WebSocket: unknown }).WebSocket = FakeGlobalWs;
      const tGlobal = new WebSocketRelayTransport({
        baseUrl: "https://ilinkai.weixin.qq.com",
        accountId: "acc-global",
        routeTag: "10086",
        wsConnectTimeoutMs: 15,
      });
      const oGlobal = await tGlobal.runSessionOnce({
        getCursor: () => "",
        onBatch: async () => {},
        onStaleToken: async () => {},
      });
      expect(oGlobal.error?.reason).toBe("handshake_failed");
      expect(created[0]?.url).toContain("_cradle_hostname=g10086");

      // Fallback when ctor rejects options object
      class LegacyGlobalWs extends MockWebSocket {
        constructor(_url: string, arg?: unknown) {
          super();
          if (arg && typeof arg === "object" && !Array.isArray(arg)) {
            throw new TypeError("options not supported");
          }
        }
      }
      (globalThis as unknown as { WebSocket: unknown }).WebSocket = LegacyGlobalWs;
      const tLegacy = new WebSocketRelayTransport({
        baseUrl: "https://ilinkai.weixin.qq.com",
        accountId: "acc-legacy",
        routeTag: "10086",
        wsConnectTimeoutMs: 15,
      });
      expect(
        (
          await tLegacy.runSessionOnce({
            getCursor: () => "",
            onBatch: async () => {},
            onStaleToken: async () => {},
          })
        ).error?.reason,
      ).toBe("handshake_failed");

      // Missing global WebSocket
      (globalThis as unknown as { WebSocket: unknown }).WebSocket = undefined;
      const tMissing = new WebSocketRelayTransport({
        baseUrl: "https://ilinkai.weixin.qq.com",
        accountId: "acc-missing",
      });
      expect(
        (
          await tMissing.runSessionOnce({
            getCursor: () => "",
            onBatch: async () => {},
            onStaleToken: async () => {},
          })
        ).error?.reason,
      ).toBe("handshake_failed");
    } finally {
      (globalThis as unknown as { WebSocket: unknown }).WebSocket = origWs;
    }

    // errcode=-503 triggers server_disabled
    const ws503 = new MockWebSocket();
    const t503 = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-503",
      webSocketFactory: () => ws503,
    });
    const p503 = t503.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });
    ws503.emitOpen();
    ws503.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ errcode: -503 }),
    });
    expect((await p503).error?.reason).toBe("server_disabled");

    // Path A HTTP 400 (non-403, non-5xx) terminates with http_error
    const ws400 = new MockWebSocket();
    const t400 = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-400",
      webSocketFactory: () => ws400,
    });
    const p400 = t400.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });
    ws400.emitOpen();
    ws400.emitMessage({
      cmd: 123,
      seq: 1,
      scene: "notify",
      http: { statusCode: 400, header: {} },
      content: "",
    });
    expect((await p400).error?.reason).toBe("http_error");

    // Path A HTTP 500 & errcode=-403 while Path B is in-flight coalesce without closing WS,
    // and Path B invalid JSON body fails with protocol_error
    const wsCoalesce = new MockWebSocket();
    const tCoalesce = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-coalesce",
      webSocketFactory: () => wsCoalesce,
    });
    const pCoalesce = tCoalesce.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });
    wsCoalesce.emitOpen();
    wsCoalesce.emitMessage({
      cmd: 123,
      seq: 1,
      scene: "notify",
      http: { statusCode: 500, header: {} },
      content: "",
    });
    wsCoalesce.emitMessage({
      cmd: 123,
      seq: 2,
      scene: "notify",
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ errcode: -403 }),
    });
    wsCoalesce.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: "{broken-json",
    });
    expect((await pCoalesce).error?.reason).toBe("protocol_error");

    // Non-Error onError event, empty onClose event, malformed outer WS frame, and run() backoff loop
    const wsRaw = new MockWebSocket();
    const tRaw = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-raw",
      webSocketFactory: () => wsRaw,
    });
    const pRaw = tRaw.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });
    wsRaw.emitOpen();
    wsRaw.emitClose(undefined as unknown as number, undefined as unknown as string);
    expect((await pRaw).error?.reason).toBe("connection_closed");

    const wsBadFrame = new MockWebSocket();
    const tBadFrame = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-badframe",
      webSocketFactory: () => wsBadFrame,
    });
    const pBadFrame = tBadFrame.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });
    wsBadFrame.emitOpen();
    for (const fn of (
      wsBadFrame as unknown as { listeners: Map<string, Array<(e: unknown) => void>> }
    ).listeners.get("message") ?? []) {
      fn({ data: "{not-json" });
    }
    expect((await pBadFrame).error?.reason).toBe("protocol_error");

    const wsObjErr = new MockWebSocket();
    const tObjErr = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-objerr",
      webSocketFactory: () => wsObjErr,
    });
    const pObjErr = tObjErr.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });
    wsObjErr.emitError({ message: "custom err" } as unknown as Error);
    expect((await pObjErr).error?.reason).toBe("handshake_failed");
  });

  it("run() resets reconnect backoff after a healthy session and aborts cleanly during reconnect sleep", async () => {
    vi.useFakeTimers();
    try {
      const sockets: MockWebSocket[] = [];
      const ac = new AbortController();
      const transport = new WebSocketRelayTransport({
        baseUrl: "https://ilinkai.weixin.qq.com",
        accountId: "acc-backoff",
        webSocketFactory: () => {
          const ws = new MockWebSocket();
          sockets.push(ws);
          return ws;
        },
      });

      const runPromise = transport.run(
        {
          getCursor: () => "",
          onBatch: async () => {},
          onStaleToken: async () => {},
        },
        ac.signal,
      );

      // Session 1: healthy response then close -> resets backoff to 1000ms
      sockets[0]!.emitOpen();
      sockets[0]!.emitMessage({
        cmd: 0,
        seq: 1,
        http: { statusCode: 200, header: {} },
        content: JSON.stringify({ ret: 0, msgs: [] }),
      });
      await Promise.resolve();
      await Promise.resolve();
      sockets[0]!.emitClose(1006, "drop");

      await vi.advanceTimersByTimeAsync(1_000);
      expect(sockets).toHaveLength(2);

      // Session 2: immediate close -> enters reconnect sleep, aborted mid-sleep
      sockets[1]!.emitClose(1006, "fail");
      await Promise.resolve();
      ac.abort();
      await runPromise;
    } finally {
      vi.useRealTimers();
    }
  });

  it("handles disabled timers (0ms), teardown exceptions, errcode-only API errors, and abort while connecting", async () => {
    const ws = new MockWebSocket();
    ws.removeEventListener = () => {
      throw new Error("remove boom");
    };
    ws.close = () => {
      throw new Error("close boom");
    };
    const ac = new AbortController();
    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-edge",
      wsConnectTimeoutMs: 0,
      wsRequestTimeoutMs: 0,
      wsIdleKeepaliveMs: 0,
      webSocketFactory: () => ws,
    });
    const pAbort = transport.runSessionOnce(
      { getCursor: () => "", onBatch: async () => {}, onStaleToken: async () => {} },
      ac.signal,
    );
    ac.abort();
    expect((await pAbort).aborted).toBe(true);

    // errcode-only API error with timers disabled & binaryType getter-only on global WebSocket
    const origWs = globalThis.WebSocket;
    try {
      const captured: MockWebSocket[] = [];
      class ReadonlyBinaryWs extends MockWebSocket {
        constructor() {
          super();
          Object.defineProperty(this, "binaryType", {
            get: () => "blob",
            set: () => {
              throw new Error("readonly");
            },
          });
          captured.push(this);
        }
      }
      (globalThis as unknown as { WebSocket: unknown }).WebSocket = ReadonlyBinaryWs;
      const tNoHeaders = new WebSocketRelayTransport({
        baseUrl: "https://ilinkai.weixin.qq.com",
        accountId: "acc-no-hdr",
        wsConnectTimeoutMs: 0,
        wsRequestTimeoutMs: 0,
        wsIdleKeepaliveMs: 0,
      });
      const pErr = tNoHeaders.runSessionOnce({
        getCursor: () => "",
        onBatch: async () => {},
        onStaleToken: async () => {},
      });
      captured[0]!.emitOpen();
      captured[0]!.emitMessage({
        cmd: 0,
        seq: 1,
        http: { statusCode: 200, header: {} },
        content: JSON.stringify({ errcode: -99 }),
      });
      expect((await pErr).error?.reason).toBe("http_error");
    } finally {
      (globalThis as unknown as { WebSocket: unknown }).WebSocket = origWs;
    }
  });

  it("immediately sends Path B keepalive after slow onBatch exceeds wsIdleKeepaliveMs, preserves ws://, and extracts ErrorEvent.error", async () => {
    expect(buildWsUrl("ws://127.0.0.1:8080", "/ilink/bot/ws").wsUrl).toBe(
      "ws://127.0.0.1:8080/ilink/bot/ws",
    );

    // Slow onBatch exceeding wsIdleKeepaliveMs must trigger immediate keepalive instead of waiting another full window.
    const mockWs = new MockWebSocket();
    const ac = new AbortController();
    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      token: "bot-tok",
      accountId: "acc-slow-ttl",
      wsIdleKeepaliveMs: 40,
      webSocketFactory: () => mockWs,
    });
    const sessionPromise = transport.runSessionOnce(
      {
        getCursor: () => "c0",
        onBatch: async () => {
          await new Promise((r) => setTimeout(r, 65));
        },
        onStaleToken: async () => {},
      },
      ac.signal,
    );
    mockWs.emitOpen();
    mockWs.emitMessage({
      cmd: 0,
      seq: 1,
      http: { statusCode: 200, header: {} },
      content: JSON.stringify({ ret: 0, msgs: [], get_updates_buf: "c0" }),
    });

    // As soon as the 65ms onBatch finishes (> 40ms wsIdleKeepaliveMs), Path B #2 must be sent immediately.
    await vi.waitFor(() => expect(mockWs.sent).toHaveLength(2), { interval: 5, timeout: 300 });
    ac.abort();
    expect((await sessionPromise).aborted).toBe(true);

    // ErrorEvent with empty string message falls back to ev.error.message.
    const errWs = new MockWebSocket();
    const tErr = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-ev-err",
      webSocketFactory: () => errWs,
    });
    const pErr = tErr.runSessionOnce({
      getCursor: () => "",
      onBatch: async () => {},
      onStaleToken: async () => {},
    });
    errWs.emitError({ message: "", error: new Error("ECONNREFUSED 127.0.0.1") });
    const errOutcome = await pErr;
    expect(errOutcome.error?.reason).toBe("handshake_failed");
    expect(errOutcome.error?.message).toContain("ECONNREFUSED");
  });

  it("uses 45s default idle keepalive interval to stay within the 60s server presence window", () => {
    expect(DEFAULT_WS_IDLE_KEEPALIVE_MS).toBe(45_000);
    expect(DEFAULT_WS_IDLE_KEEPALIVE_MS).toBeLessThan(60_000);
  });

  it("silently drops the first and repeated -409 without disrupting Path B or reconnecting", async () => {
    vi.useFakeTimers();
    const ac = new AbortController();
    const ws = new MockWebSocket();
    const factory = vi.fn(() => ws);
    const transport = new WebSocketRelayTransport({
      baseUrl: "https://ilinkai.weixin.qq.com",
      accountId: "acc-409",
      webSocketFactory: factory,
    });
    let cursor = "cur-106";
    const onBatch = vi.fn(async (resp: GetUpdatesResp) => {
      if (resp.get_updates_buf) cursor = resp.get_updates_buf;
    });
    const onDisconnected = vi.fn();
    const run = transport.run(
      { getCursor: () => cursor, onBatch, onDisconnected, onStaleToken: async () => {} },
      ac.signal,
    );
    const reply = async (seq: number, body: GetUpdatesResp, push = false) => {
      ws.emitMessage({
        cmd: push ? 123 : 0,
        ...(push ? { scene: "notify" } : {}),
        seq,
        http: { statusCode: 200 },
        content: JSON.stringify(body),
      });
      await vi.advanceTimersByTimeAsync(0);
    };
    const sentCursors = () => ws.sent.map((raw) => JSON.parse(JSON.parse(raw).content).get_updates_buf);
    const wake = () => ws.emitMessage({ cmd: 123, seq: 0, scene: "notify", http: { statusCode: 0 } });
    try {
      ws.emitOpen();
      await reply(999, { ret: -409 });
      await reply(0, { ret: -409 }, true);
      expect(transport.getState()).toBe("PATH_B_SYNC");
      wake();
      await reply(1, { ret: -409, get_updates_buf: "", has_more: true });
      expect(transport.getState()).toBe("RELAY_WAIT");
      await vi.advanceTimersByTimeAsync(DEFAULT_WS_IDLE_KEEPALIVE_MS - 1);
      expect(sentCursors()).toEqual(["cur-106"]);
      await vi.advanceTimersByTimeAsync(1);
      expect(sentCursors()).toEqual(["cur-106", "cur-106"]);

      await reply(2, { errcode: -409 });
      expect(transport.getState()).toBe("RELAY_WAIT");
      expect(onBatch).not.toHaveBeenCalled();
      expect(ws.sent).toHaveLength(2);
      wake();
      await vi.advanceTimersByTimeAsync(0);
      expect(sentCursors()).toEqual(["cur-106", "cur-106", "cur-106"]);
      await reply(3, { ret: 0, msgs: [{ message_id: 107 }], get_updates_buf: "cur-107" });
      expect(sentCursors().at(-1)).toBe("cur-107");
      await reply(4, { ret: 0, msgs: [] });
      expect(transport.getState()).toBe("RELAY_WAIT");
      expect(ws.closed).toBe(false);
      expect(factory).toHaveBeenCalledTimes(1);
      expect(onDisconnected).not.toHaveBeenCalled();
    } finally {
      ac.abort();
      await run;
      vi.useRealTimers();
    }
  });
});
