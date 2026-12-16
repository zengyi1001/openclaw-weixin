import { describe, expect, it, vi } from "vitest";

import type { GetUpdatesResp } from "../api/types.js";
import { redactBody } from "../util/redact.js";

import type { WebSocketLike } from "./types.js";
import { extractCursorSeq, selectMonotonicCursor } from "./ws-frame-codec.js";
import { WebSocketRelayTransport, buildWsUrl } from "./ws-relay-transport.js";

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
  it("builds wss/ws URLs from http/https baseUrl", () => {
    expect(buildWsUrl("https://ilinkai.weixin.qq.com", "/ilink/bot/ws")).toEqual({
      wsUrl: "wss://ilinkai.weixin.qq.com/ilink/bot/ws",
      host: "ilinkai.weixin.qq.com",
    });
    expect(buildWsUrl("http://127.0.0.1:8080", "ilink/bot/ws")).toEqual({
      wsUrl: "ws://127.0.0.1:8080/ilink/bot/ws",
      host: "127.0.0.1:8080",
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
          if (batches.length === 3) {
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

    // Batch 2: has_more = false -> enters RELAY_WAIT (no extra Path B sent)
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

    await vi.waitFor(() => expect(transport.getState()).toBe("RELAY_WAIT"));
    expect(mockWs.sent).toHaveLength(2);

    // Batch 3: Server-pushed Path A frame (scene=notify)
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
    expect(batches).toHaveLength(3);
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

    // Plain-text Bearer token & JSON get_updates_buf redaction
    expect(redactBody("auth failed: Bearer secret-bot-token-12345 on upstream")).toBe(
      "auth failed: Bearer <redacted> on upstream",
    );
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
});
