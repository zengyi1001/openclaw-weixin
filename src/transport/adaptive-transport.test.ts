import { describe, expect, it, vi } from "vitest";

import { AdaptiveTransport } from "./adaptive-transport.js";
import type { LongPollingTransport } from "./long-polling-transport.js";
import { WsTransportError } from "./types.js";
import type { WebSocketRelayTransport, WsSessionOutcome } from "./ws-relay-transport.js";

describe("AdaptiveTransport", () => {
  it("trips circuit breaker after 3 consecutive handshake failures and falls back to LongPolling", async () => {
    const switches: Array<{ next: string; reason: string }> = [];
    const controller = new AbortController();
    let wsCalls = 0;

    const fakeWs = {
      name: "websocket" as const,
      runSessionOnce: vi.fn(async (): Promise<WsSessionOutcome> => {
        wsCalls += 1;
        return {
          connected: false,
          staleToken: false,
          aborted: false,
          error: new WsTransportError("handshake_failed", "403 blocked by proxy"),
        };
      }),
    } as unknown as WebSocketRelayTransport;

    const fakeLp = {
      name: "longpolling" as const,
      run: vi.fn(async (_cb, signal?: AbortSignal) => {
        // Stop test once we verify fallback entered LongPolling
        controller.abort();
        expect(signal?.aborted).toBe(true);
      }),
    } as unknown as LongPollingTransport;

    const adaptive = new AdaptiveTransport(
      { baseUrl: "https://example.com", accountId: "acc-1" },
      { maxHandshakeFailures: 3, wsRetryDelayMs: 1, initialCooldownMs: 1000 },
      { wsTransport: fakeWs, lpTransport: fakeLp },
    );

    await adaptive.run(
      {
        getCursor: () => "cur",
        onBatch: async () => {},
        onStaleToken: async () => {},
        onTransportSwitch: (next, reason) => switches.push({ next, reason }),
      },
      controller.signal,
    );

    expect(wsCalls).toBe(3);
    expect(fakeLp.run).toHaveBeenCalledTimes(1);
    expect(switches).toEqual([
      { next: "websocket", reason: "initial" },
      { next: "longpolling", reason: "handshake_failures_3" },
    ]);
  });

  it("trips circuit breaker immediately on server_disabled (-503) and probes WS after cooldown", async () => {
    const switches: Array<{ next: string; reason: string }> = [];
    const controller = new AbortController();
    let wsCalls = 0;

    const fakeWs = {
      name: "websocket" as const,
      runSessionOnce: vi.fn(async (): Promise<WsSessionOutcome> => {
        wsCalls += 1;
        if (wsCalls === 1) {
          return {
            connected: true,
            staleToken: false,
            aborted: false,
            error: new WsTransportError("server_disabled", "disabled"),
          };
        }
        // Half-open probe reached! Abort to conclude test.
        controller.abort();
        return { connected: false, staleToken: false, aborted: true };
      }),
    } as unknown as WebSocketRelayTransport;

    const fakeLp = {
      name: "longpolling" as const,
      run: vi.fn(async (_cb, signal?: AbortSignal) => {
        await new Promise<void>((resolve) => {
          if (signal?.aborted) {
            resolve();
            return;
          }
          signal?.addEventListener("abort", () => resolve(), { once: true });
        });
      }),
    } as unknown as LongPollingTransport;

    const adaptive = new AdaptiveTransport(
      { baseUrl: "https://example.com", accountId: "acc-1" },
      { initialCooldownMs: 25, wsRetryDelayMs: 1 },
      { wsTransport: fakeWs, lpTransport: fakeLp },
    );

    await adaptive.run(
      {
        getCursor: () => "cur",
        onBatch: async () => {},
        onStaleToken: async () => {},
        onTransportSwitch: (next, reason) => switches.push({ next, reason }),
      },
      controller.signal,
    );

    expect(wsCalls).toBe(2);
    expect(switches).toEqual([
      { next: "websocket", reason: "initial" },
      { next: "longpolling", reason: "server_disabled" },
      { next: "websocket", reason: "half_open_probe" },
    ]);
  });

  it("does not trip circuit breaker on stale token (-14)", async () => {
    const controller = new AbortController();
    let staleCount = 0;

    const fakeWs = {
      name: "websocket" as const,
      runSessionOnce: vi.fn(async (): Promise<WsSessionOutcome> => {
        if (staleCount >= 4) {
          controller.abort();
          return { connected: false, staleToken: false, aborted: true };
        }
        return { connected: true, staleToken: true, aborted: false };
      }),
    } as unknown as WebSocketRelayTransport;

    const fakeLp = {
      name: "longpolling" as const,
      run: vi.fn(async () => {}),
    } as unknown as LongPollingTransport;

    const adaptive = new AdaptiveTransport(
      { baseUrl: "https://example.com", accountId: "acc-1" },
      { maxHandshakeFailures: 3, maxOscillationDisconnects: 3 },
      { wsTransport: fakeWs, lpTransport: fakeLp },
    );

    await adaptive.run(
      {
        getCursor: () => "",
        onBatch: async () => {},
        onStaleToken: async () => {
          staleCount += 1;
        },
      },
      controller.signal,
    );

    expect(staleCount).toBe(4);
    expect(fakeLp.run).not.toHaveBeenCalled();
  });
});
