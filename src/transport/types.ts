import type { GetUpdatesResp } from "../api/types.js";

export type TransportMode = "auto" | "websocket" | "longpolling";

export type ActiveTransportName = "websocket" | "longpolling";

export function isInvalidSyncCursor(resp: GetUpdatesResp): boolean {
  return resp.ret === -409 || resp.errcode === -409;
}

export interface UpdatesTransportCallbacks {
  /** Return the latest persisted `get_updates_buf` cursor. */
  getCursor: () => string;
  /** Process a successful batch of updates (messages + cursor). */
  onBatch: (resp: GetUpdatesResp) => Promise<void>;
  /** Called on transport-level liveness signals (poll success, WS frame received). */
  onHeartbeat?: () => void;
  /** Called when the transport observes an API error or network/connection loss. */
  onDisconnected?: () => void;
  /** Called when server returns stale-token error (-14). Must resolve after pause completes. */
  onStaleToken: () => Promise<void>;
  /** Optional hook invoked when active transport switches (e.g. ws <-> longpolling). */
  onTransportSwitch?: (next: ActiveTransportName, reason: string) => void;
}

export interface UpdatesTransport {
  readonly name: ActiveTransportName | "adaptive";
  run(callbacks: UpdatesTransportCallbacks, signal?: AbortSignal): Promise<void>;
}

/**
 * Minimal WebSocket interface compatible with Node.js 22+ native `WebSocket`
 * as well as lightweight test mocks.
 */
export interface WebSocketLike {
  readonly readyState: number;
  send(data: string | Uint8Array): void;
  close(code?: number, reason?: string): void;
  addEventListener(type: "open", listener: () => void): void;
  addEventListener(type: "message", listener: (ev: { data: unknown }) => void): void;
  addEventListener(type: "error", listener: (ev: unknown) => void): void;
  addEventListener(type: "close", listener: (ev: { code?: number; reason?: string }) => void): void;
  removeEventListener(type: string, listener: (...args: any[]) => void): void;
}

export interface WebSocketConnectOptions {
  headers?: Record<string, string>;
}

export type WebSocketFactory = (
  url: string,
  protocols?: string | string[],
  options?: WebSocketConnectOptions,
) => WebSocketLike;

export interface UpdatesTransportOptions {
  baseUrl: string;
  token?: string;
  accountId: string;
  transportMode?: TransportMode;
  /** Optional SKRouteTag for dynamic test environment routing (sent on WS handshake + HTTP headers). */
  routeTag?: string;
  longPollTimeoutMs?: number;
  /** When true, send `Connection: close` on long-poll requests (used during adaptive WS fallback). */
  closeLongPollConnection?: boolean;
  /** WebSocket upgrade path on the Proxy host. Default: "/ilink/bot/ws". */
  wsPath?: string;
  /** Inner HTTP POST path sent inside WS frames. Default: "/ilink/bot/getupdates". */
  wsGetUpdatesPath?: string;
  /** WebSocket handshake timeout in ms. Default: 10_000. */
  wsConnectTimeoutMs?: number;
  /** Max time to wait for a Path B sync response before treating link as dead. Default: 30_000. */
  wsRequestTimeoutMs?: number;
  /**
   * Idle keepalive Path B interval in ms to keep the WebSocket relay session alive
   * and refresh server-side online presence (recommended <= 45_000ms). Default: 45_000.
   */
  wsIdleKeepaliveMs?: number;
  /** Optional custom WebSocket constructor (defaults to globalThis.WebSocket). */
  webSocketFactory?: WebSocketFactory;
  log?: (msg: string) => void;
  errLog?: (msg: string) => void;
}

export type WsFailureReason =
  | "handshake_failed"
  | "server_disabled"
  | "http_error"
  | "request_timeout"
  | "connection_closed"
  | "protocol_error";

export class WsTransportError extends Error {
  readonly reason: WsFailureReason;
  readonly code?: number;

  constructor(reason: WsFailureReason, message: string, code?: number) {
    super(message);
    this.name = "WsTransportError";
    this.reason = reason;
    this.code = code;
  }
}

export function sleepWithAbort(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new Error("aborted"));
      return;
    }
    const t = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(t);
      reject(new Error("aborted"));
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}
