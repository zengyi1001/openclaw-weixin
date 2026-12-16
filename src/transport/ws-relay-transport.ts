import { buildBaseInfo, buildRequestHeaders } from "../api/api.js";
import { STALE_TOKEN_ERRCODE } from "../api/session-guard.js";
import { loadConfigRouteTag } from "../auth/accounts.js";
import { logger } from "../util/logger.js";
import type { Logger } from "../util/logger.js";

import { sleepWithAbort, WsTransportError } from "./types.js";
import type {
  UpdatesTransport,
  UpdatesTransportCallbacks,
  UpdatesTransportOptions,
  WebSocketConnectOptions,
  WebSocketFactory,
  WebSocketLike,
} from "./types.js";
import {
  WXWS_HTTP_SUBPROTOCOL,
  decodeWxwsHttpResponse,
  encodeWxwsHttpRequest,
  isNotifyWakeupFrame,
  parseWsGetUpdatesBody,
} from "./ws-frame-codec.js";

const DEFAULT_WS_PATH = "/ilink/bot/ws";
const DEFAULT_WS_GETUPDATES_PATH = "/ilink/bot/getupdates";
const DEFAULT_WS_CONNECT_TIMEOUT_MS = 10_000;
const DEFAULT_WS_REQUEST_TIMEOUT_MS = 30_000;
const DEFAULT_WS_IDLE_KEEPALIVE_MS = 120_000;
const WS_SERVER_DISABLED_RET = -503;

const INITIAL_RECONNECT_DELAY_MS = 1_000;
const MAX_RECONNECT_DELAY_MS = 30_000;

export type WsRelayState = "IDLE" | "CONNECTING" | "PATH_B_SYNC" | "RELAY_WAIT";

export interface WsSessionOutcome {
  connected: boolean;
  staleToken: boolean;
  aborted: boolean;
  error?: WsTransportError;
}

export function buildWsUrl(baseUrl: string, wsPath: string): { wsUrl: string; host: string } {
  const parsed = new URL(baseUrl);
  const protocol = parsed.protocol === "http:" ? "ws:" : "wss:";
  const normalizedPath = wsPath.startsWith("/") ? wsPath : `/${wsPath}`;
  return {
    wsUrl: `${protocol}//${parsed.host}${normalizedPath}`,
    host: parsed.host,
  };
}

function defaultWebSocketFactory(
  url: string,
  protocols?: string | string[],
  options?: WebSocketConnectOptions,
): WebSocketLike {
  const WsCtor = globalThis.WebSocket;
  if (typeof WsCtor !== "function") {
    throw new WsTransportError(
      "handshake_failed",
      "Global WebSocket implementation is not available in this Node.js runtime",
    );
  }
  const hasCustomHeaders = Boolean(options?.headers && Object.keys(options.headers).length > 0);
  if (hasCustomHeaders) {
    try {
      // Node.js 22+ (undici) supports `{ protocols, headers }` as the second argument.
      const init: Record<string, unknown> = { headers: options!.headers };
      if (protocols !== undefined) {
        init.protocols = protocols;
      }
      return new (WsCtor as unknown as new (
        u: string,
        opts: Record<string, unknown>,
      ) => WebSocketLike)(url, init);
    } catch {
      // Fallback for WebSocket implementations that only accept protocols string/string[].
    }
  }
  return (protocols !== undefined
    ? new WsCtor(url, protocols)
    : new WsCtor(url)) as unknown as WebSocketLike;
}

export class WebSocketRelayTransport implements UpdatesTransport {
  readonly name = "websocket" as const;

  private readonly opts: UpdatesTransportOptions;
  private readonly aLog: Logger;
  private readonly wsFactory: WebSocketFactory;
  private state: WsRelayState = "IDLE";
  private nextSeq = 1;

  constructor(opts: UpdatesTransportOptions) {
    this.opts = opts;
    this.aLog = logger.withAccount(opts.accountId);
    this.wsFactory = opts.webSocketFactory ?? defaultWebSocketFactory;
  }

  getState(): WsRelayState {
    return this.state;
  }

  /**
   * Run a single WebSocket lifecycle: connect -> Path B initial sync -> Relay Wait loop.
   * Resolves with a structured outcome when the connection terminates or is aborted.
   */
  async runSessionOnce(
    callbacks: UpdatesTransportCallbacks,
    signal?: AbortSignal,
  ): Promise<WsSessionOutcome> {
    if (signal?.aborted) {
      this.state = "IDLE";
      return { connected: false, staleToken: false, aborted: true };
    }

    const wsPath = this.opts.wsPath ?? DEFAULT_WS_PATH;
    const wsGetUpdatesPath = this.opts.wsGetUpdatesPath ?? DEFAULT_WS_GETUPDATES_PATH;
    const connectTimeoutMs = this.opts.wsConnectTimeoutMs ?? DEFAULT_WS_CONNECT_TIMEOUT_MS;
    const requestTimeoutMs = this.opts.wsRequestTimeoutMs ?? DEFAULT_WS_REQUEST_TIMEOUT_MS;
    const idleKeepaliveMs = this.opts.wsIdleKeepaliveMs ?? DEFAULT_WS_IDLE_KEEPALIVE_MS;

    const { wsUrl, host } = buildWsUrl(this.opts.baseUrl, wsPath);
    const routeTag = this.opts.routeTag ?? loadConfigRouteTag(this.opts.accountId);
    const handshakeHeaders: Record<string, string> | undefined = routeTag
      ? { SKRouteTag: routeTag }
      : undefined;
    this.state = "CONNECTING";
    this.aLog.info(`WebSocketRelayTransport: connecting to ${wsUrl}`);

    let ws: WebSocketLike;
    try {
      ws = this.wsFactory(
        wsUrl,
        [WXWS_HTTP_SUBPROTOCOL],
        handshakeHeaders ? { headers: handshakeHeaders } : undefined,
      );
    } catch (err) {
      this.state = "IDLE";
      const wsErr =
        err instanceof WsTransportError
          ? err
          : new WsTransportError(
              "handshake_failed",
              `WebSocket construction failed: ${String(err)}`,
            );
      return { connected: false, staleToken: false, aborted: false, error: wsErr };
    }

    return new Promise<WsSessionOutcome>((resolve) => {
      let settled = false;
      let connected = false;
      let staleToken = false;
      let inFlightSeq: number | undefined;
      let pendingNotifyPull = false;
      let connectTimer: ReturnType<typeof setTimeout> | undefined;
      let requestTimer: ReturnType<typeof setTimeout> | undefined;
      let idleTimer: ReturnType<typeof setTimeout> | undefined;
      let processingChain = Promise.resolve();

      const clearAllTimers = () => {
        if (connectTimer !== undefined) {
          clearTimeout(connectTimer);
          connectTimer = undefined;
        }
        if (requestTimer !== undefined) {
          clearTimeout(requestTimer);
          requestTimer = undefined;
        }
        if (idleTimer !== undefined) {
          clearTimeout(idleTimer);
          idleTimer = undefined;
        }
      };

      const finish = (outcome: WsSessionOutcome) => {
        if (settled) return;
        settled = true;
        clearAllTimers();
        signal?.removeEventListener("abort", onAbort);
        if (!outcome.aborted) {
          callbacks.onDisconnected?.();
        }
        this.state = "IDLE";
        try {
          ws.close();
        } catch {
          // ignore close errors during teardown
        }
        resolve(outcome);
      };

      const resetIdleTimer = () => {
        if (idleTimer !== undefined) {
          clearTimeout(idleTimer);
        }
        if (idleKeepaliveMs <= 0 || settled) return;
        idleTimer = setTimeout(() => {
          if (settled || this.state !== "RELAY_WAIT") return;
          this.aLog.debug(
            `WebSocketRelayTransport: idle ${idleKeepaliveMs}ms, sending Path B keepalive`,
          );
          sendPathBRequest();
        }, idleKeepaliveMs);
      };

      const startRequestTimer = () => {
        if (requestTimer !== undefined) {
          clearTimeout(requestTimer);
        }
        if (requestTimeoutMs <= 0 || settled) return;
        requestTimer = setTimeout(() => {
          if (settled) return;
          this.aLog.error(
            `WebSocketRelayTransport: Path B request timeout after ${requestTimeoutMs}ms`,
          );
          finish({
            connected,
            staleToken: false,
            aborted: false,
            error: new WsTransportError(
              "request_timeout",
              `WebSocket Path B response timeout after ${requestTimeoutMs}ms`,
            ),
          });
        }, requestTimeoutMs);
      };

      const clearRequestTimer = () => {
        if (requestTimer !== undefined) {
          clearTimeout(requestTimer);
          requestTimer = undefined;
        }
      };

      const sendPathBRequest = () => {
        if (settled) return;
        this.state = "PATH_B_SYNC";
        const seq = this.nextSeq++;
        inFlightSeq = seq;
        pendingNotifyPull = false;
        const headers: Record<string, string> = {
          ...buildRequestHeaders({ token: this.opts.token }),
          ...(routeTag ? { SKRouteTag: routeTag } : {}),
          Host: host,
          "X-WX-Transport-Mode": "ws",
        };
        const body = JSON.stringify({
          get_updates_buf: callbacks.getCursor(),
          base_info: buildBaseInfo(),
        });
        const frame = encodeWxwsHttpRequest({
          seq,
          method: "POST",
          path: wsGetUpdatesPath,
          headers,
          body,
        });
        try {
          ws.send(frame);
          startRequestTimer();
        } catch (err) {
          inFlightSeq = undefined;
          finish({
            connected,
            staleToken: false,
            aborted: false,
            error: new WsTransportError(
              "connection_closed",
              `WebSocket send failed: ${String(err)}`,
            ),
          });
        }
      };

      const onAbort = () => {
        this.aLog.info(`WebSocketRelayTransport: aborted by external signal`);
        finish({ connected, staleToken: false, aborted: true });
      };

      signal?.addEventListener("abort", onAbort, { once: true });

      connectTimer = setTimeout(() => {
        if (settled || connected) return;
        this.aLog.error(`WebSocketRelayTransport: connect timeout after ${connectTimeoutMs}ms`);
        finish({
          connected: false,
          staleToken: false,
          aborted: false,
          error: new WsTransportError(
            "connect_timeout",
            `WebSocket handshake timeout after ${connectTimeoutMs}ms`,
          ),
        });
      }, connectTimeoutMs);

      ws.addEventListener("open", () => {
        if (settled) return;
        if (connectTimer !== undefined) {
          clearTimeout(connectTimer);
          connectTimer = undefined;
        }
        connected = true;
        this.aLog.info(`WebSocketRelayTransport: connected, starting initial Path B sync`);
        sendPathBRequest();
      });

      ws.addEventListener("message", (ev) => {
        if (settled) return;
        processingChain = processingChain.then(async () => {
          if (settled) return;

          let decoded;
          try {
            decoded = decodeWxwsHttpResponse(ev.data);
          } catch (err) {
            clearRequestTimer();
            finish({
              connected,
              staleToken: false,
              aborted: false,
              error: new WsTransportError("protocol_error", String(err)),
            });
            return;
          }

          // AE Proxy DirectNotify(cmd=123) push arrives as scene="notify", seq=0, statusCode=0.
          // Immediately trigger a Path B pull over the same open WebSocket (or coalesce if one is in flight).
          if (isNotifyWakeupFrame(decoded)) {
            callbacks.onHeartbeat?.();
            if (inFlightSeq !== undefined) {
              pendingNotifyPull = true;
              this.aLog.debug(
                `WebSocketRelayTransport: notify wakeup cmd=${decoded.cmd} received while Path B in flight, queued follow-up pull`,
              );
            } else {
              this.aLog.debug(
                `WebSocketRelayTransport: notify wakeup cmd=${decoded.cmd} received in RELAY_WAIT, sending immediate Path B pull`,
              );
              sendPathBRequest();
            }
            return;
          }

          // Under websocket notify relay, scene="notify" frames carry server-assigned data_seq
          // which lives in a separate sequence space from client Path B seqs — never clear inFlightSeq.
          if (!decoded.isNotifyPush) {
            inFlightSeq = undefined;
            clearRequestTimer();
          }

          if (decoded.statusCode < 200 || decoded.statusCode >= 300) {
            if (decoded.isNotifyPush) {
              callbacks.onHeartbeat?.();
              if (decoded.statusCode === 503) {
                this.aLog.warn(
                  `WebSocketRelayTransport: notify relay returned HTTP 503 (cmd=${decoded.cmd} seq=${decoded.seq})`,
                );
                finish({
                  connected,
                  staleToken: false,
                  aborted: false,
                  error: new WsTransportError(
                    "server_disabled",
                    `WebSocket notify relay HTTP 503`,
                    503,
                  ),
                });
                return;
              }
              if (decoded.statusCode >= 500) {
                this.aLog.warn(
                  `WebSocketRelayTransport: transient notify relay HTTP ${decoded.statusCode} (cmd=${decoded.cmd} seq=${decoded.seq}), triggering Path B recovery pull`,
                );
                if (inFlightSeq !== undefined) {
                  pendingNotifyPull = true;
                } else {
                  sendPathBRequest();
                }
                return;
              }
            }
            finish({
              connected,
              staleToken: false,
              aborted: false,
              error: new WsTransportError(
                "http_error",
                `WebSocket inner HTTP error status=${decoded.statusCode}`,
                decoded.statusCode,
              ),
            });
            return;
          }

          let resp;
          try {
            resp = parseWsGetUpdatesBody(decoded.body);
          } catch (err) {
            finish({
              connected,
              staleToken: false,
              aborted: false,
              error: new WsTransportError(
                "protocol_error",
                `Invalid GetUpdatesResp JSON: ${String(err)}`,
              ),
            });
            return;
          }

          const isStaleToken =
            resp.errcode === STALE_TOKEN_ERRCODE || resp.ret === STALE_TOKEN_ERRCODE;
          if (isStaleToken) {
            staleToken = true;
            this.aLog.error(`WebSocketRelayTransport: received stale token (-14), closing WS`);
            finish({ connected, staleToken: true, aborted: false });
            return;
          }

          if (resp.ret === WS_SERVER_DISABLED_RET) {
            this.aLog.warn(`WebSocketRelayTransport: server disabled WS sync relay (-503)`);
            finish({
              connected,
              staleToken: false,
              aborted: false,
              error: new WsTransportError(
                "server_disabled",
                "Server disabled WebSocket Sync Relay via hotconfig (-503)",
                WS_SERVER_DISABLED_RET,
              ),
            });
            return;
          }

          const isApiError =
            (resp.ret !== undefined && resp.ret !== 0) ||
            (resp.errcode !== undefined && resp.errcode !== 0);
          if (isApiError) {
            finish({
              connected,
              staleToken: false,
              aborted: false,
              error: new WsTransportError(
                "http_error",
                `WebSocket getUpdates API error ret=${resp.ret} errcode=${resp.errcode} errmsg=${resp.errmsg ?? ""}`,
                resp.ret ?? resp.errcode,
              ),
            });
            return;
          }

          callbacks.onHeartbeat?.();
          try {
            await callbacks.onBatch(resp);
          } catch (err) {
            this.aLog.error(`WebSocketRelayTransport: onBatch handler error: ${String(err)}`);
            finish({
              connected,
              staleToken: false,
              aborted: false,
              error: new WsTransportError("connection_closed", `onBatch error: ${String(err)}`),
            });
            return;
          }

          if (settled || signal?.aborted) return;

          if (resp.has_more || pendingNotifyPull) {
            if (inFlightSeq !== undefined) {
              pendingNotifyPull = true;
            } else {
              const reason = resp.has_more ? "has_more=true" : "queued notify wakeup";
              this.aLog.debug(
                `WebSocketRelayTransport: ${reason}, sending immediate catch-up Path B`,
              );
              sendPathBRequest();
            }
          } else if (inFlightSeq === undefined) {
            this.state = "RELAY_WAIT";
            resetIdleTimer();
          }
        });
      });

      ws.addEventListener("error", (ev) => {
        if (settled) return;
        const reason = connected ? "connection_closed" : "handshake_failed";
        const detail =
          ev instanceof Error ? ev.message : String((ev as { message?: unknown })?.message ?? ev);
        this.aLog.error(`WebSocketRelayTransport: error (${reason}): ${detail}`);
        finish({
          connected,
          staleToken,
          aborted: Boolean(signal?.aborted),
          error: new WsTransportError(reason, `WebSocket error: ${detail}`),
        });
      });

      ws.addEventListener("close", (ev) => {
        if (settled) return;
        const reason = connected ? "connection_closed" : "handshake_failed";
        this.aLog.info(
          `WebSocketRelayTransport: closed code=${ev.code ?? 0} reason=${ev.reason ?? ""}`,
        );
        finish({
          connected,
          staleToken,
          aborted: Boolean(signal?.aborted),
          error: new WsTransportError(
            reason,
            `WebSocket closed code=${ev.code ?? 0} reason=${ev.reason ?? ""}`,
            ev.code,
          ),
        });
      });
    });
  }

  /**
   * Run continuously in strict WebSocket mode with exponential backoff reconnect.
   */
  async run(callbacks: UpdatesTransportCallbacks, signal?: AbortSignal): Promise<void> {
    let backoffMs = INITIAL_RECONNECT_DELAY_MS;

    while (!signal?.aborted) {
      const outcome = await this.runSessionOnce(callbacks, signal);
      if (outcome.aborted || signal?.aborted) {
        return;
      }
      if (outcome.staleToken) {
        backoffMs = INITIAL_RECONNECT_DELAY_MS;
        await callbacks.onStaleToken();
        continue;
      }
      if (outcome.connected) {
        backoffMs = INITIAL_RECONNECT_DELAY_MS;
      }
      try {
        await sleepWithAbort(backoffMs, signal);
      } catch {
        return;
      }
      backoffMs = Math.min(backoffMs * 2, MAX_RECONNECT_DELAY_MS);
    }
  }
}
