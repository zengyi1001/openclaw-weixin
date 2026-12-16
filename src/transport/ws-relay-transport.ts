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
  WXWS_NOTIFY_WAKEUP_CMD,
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
  /** True only after at least one valid business HTTP 200 response was received on this session. */
  receivedValidResponse?: boolean;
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

  private allocateSeq(): number {
    const seq = this.nextSeq;
    this.nextSeq = seq >= 0xffffffff ? 1 : seq + 1;
    return seq;
  }

  /**
   * Run a single WebSocket lifecycle: connect -> Path B initial sync -> Relay Wait loop.
   * Resolves with a structured outcome when the connection terminates or is aborted,
   * after draining any already-started batch processing.
   */
  async runSessionOnce(
    callbacks: UpdatesTransportCallbacks,
    signal?: AbortSignal,
  ): Promise<WsSessionOutcome> {
    if (signal?.aborted) {
      this.state = "IDLE";
      return {
        connected: false,
        receivedValidResponse: false,
        staleToken: false,
        aborted: true,
      };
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
      return {
        connected: false,
        receivedValidResponse: false,
        staleToken: false,
        aborted: false,
        error: wsErr,
      };
    }

    return new Promise<WsSessionOutcome>((resolve) => {
      let settled = false;
      let connected = false;
      let receivedValidResponse = false;
      let staleToken = false;
      let awaitingWireSeq: number | undefined;
      let inFlightSeq: number | undefined;
      let pendingNotifyPull = false;
      let connectTimer: ReturnType<typeof setTimeout> | undefined;
      let requestTimer: ReturnType<typeof setTimeout> | undefined;
      let idleTimer: ReturnType<typeof setTimeout> | undefined;
      let processingChain = Promise.resolve();
      let insideProcessingChain = false;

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

      const detachWsListeners = () => {
        try {
          ws.removeEventListener("open", onOpen);
          ws.removeEventListener("message", onMessage);
          ws.removeEventListener("error", onError);
          ws.removeEventListener("close", onClose);
        } catch {
          // ignore listener teardown errors on custom WebSocket implementations
        }
      };

      const finish = (outcome: WsSessionOutcome) => {
        if (settled) return;
        settled = true;
        clearAllTimers();
        signal?.removeEventListener("abort", onAbort);
        detachWsListeners();
        this.state = "IDLE";
        try {
          ws.close();
        } catch {
          // ignore close errors during teardown
        }
        if (!outcome.aborted) {
          try {
            callbacks.onDisconnected?.();
          } catch (err) {
            this.aLog.error(
              `WebSocketRelayTransport: onDisconnected callback error: ${String(err)}`,
            );
          }
        }
        const finalOutcome: WsSessionOutcome = {
          ...outcome,
          receivedValidResponse: outcome.receivedValidResponse ?? receivedValidResponse,
        };
        if (insideProcessingChain) {
          resolve(finalOutcome);
        } else {
          // Drain any already-started onBatch work before returning to caller/scheduler.
          void processingChain.then(
            () => resolve(finalOutcome),
            () => resolve(finalOutcome),
          );
        }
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
        const seq = this.allocateSeq();
        awaitingWireSeq = seq;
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
          awaitingWireSeq = undefined;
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

      if (connectTimeoutMs > 0) {
        connectTimer = setTimeout(() => {
          if (settled || connected) return;
          this.aLog.error(`WebSocketRelayTransport: handshake timeout after ${connectTimeoutMs}ms`);
          finish({
            connected: false,
            staleToken: false,
            aborted: false,
            error: new WsTransportError(
              "handshake_failed",
              `WebSocket handshake timeout after ${connectTimeoutMs}ms`,
            ),
          });
        }, connectTimeoutMs);
      }

      const onOpen = () => {
        if (settled) return;
        if (connectTimer !== undefined) {
          clearTimeout(connectTimer);
          connectTimer = undefined;
        }
        connected = true;
        this.aLog.info(`WebSocketRelayTransport: connected, starting initial Path B sync`);
        sendPathBRequest();
      };

      const onMessage = (ev: { data: unknown }) => {
        if (settled) return;

        // Decode & correlate frame synchronously on wire arrival so a slow onBatch
        // in processingChain never causes an already-received Path B response to time out.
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

        if (decoded.isNotifyPush) {
          // Strict cmd filtering per websocket notify relay spec: ignore unrelated notify cmds.
          if (decoded.cmd !== WXWS_NOTIFY_WAKEUP_CMD) {
            this.aLog.debug(
              `WebSocketRelayTransport: ignoring unrelated notify frame cmd=${decoded.cmd} seq=${decoded.seq}`,
            );
            return;
          }
        } else {
          // Strict Path B request/response correlation on wire arrival: ignore stale/unmatched
          // seqs without clearing the active awaitingWireSeq or its network request timer.
          if (awaitingWireSeq === undefined || decoded.seq !== awaitingWireSeq) {
            this.aLog.warn(
              `WebSocketRelayTransport: ignoring unmatched Path B response seq=${decoded.seq} expected=${String(awaitingWireSeq)}`,
            );
            return;
          }
          // Wire response matched active Path B request: disarm network timeout immediately,
          // while keeping inFlightSeq set until processingChain finishes handling this response
          // so any earlier queued wakeup coalesces instead of sending with a stale cursor.
          awaitingWireSeq = undefined;
          clearRequestTimer();
        }

        processingChain = processingChain
          .then(async () => {
            if (settled) return;
            insideProcessingChain = true;
            try {
              if (!decoded.isNotifyPush && inFlightSeq === decoded.seq) {
                inFlightSeq = undefined;
              }
              // AE Proxy DirectNotify(cmd=123, statusCode=0) wakeup frame.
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

              if (decoded.statusCode < 200 || decoded.statusCode >= 300) {
                if (decoded.statusCode === 503) {
                  this.aLog.warn(
                    `WebSocketRelayTransport: server returned HTTP 503 (notify=${decoded.isNotifyPush} cmd=${decoded.cmd} seq=${decoded.seq})`,
                  );
                  finish({
                    connected,
                    staleToken: false,
                    aborted: false,
                    error: new WsTransportError("server_disabled", `WebSocket inner HTTP 503`, 503),
                  });
                  return;
                }
                if (decoded.isNotifyPush) {
                  callbacks.onHeartbeat?.();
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

              receivedValidResponse = true;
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

              // Trigger follow-up Path B when:
              // 1. has_more=true (drain backlog),
              // 2. a notify wakeup was coalesced while Path B was in flight, or
              // 3. NotifyRelay Path A delivered messages (ACK client-persisted cursor to server KV & check for more).
              const pathADeliveredMsgs = decoded.isNotifyPush && (resp.msgs?.length ?? 0) > 0;
              if (resp.has_more || pendingNotifyPull || pathADeliveredMsgs) {
                if (inFlightSeq !== undefined) {
                  pendingNotifyPull = true;
                } else {
                  const reason = resp.has_more
                    ? "has_more=true"
                    : pathADeliveredMsgs
                      ? "notify_relay_ack"
                      : "queued notify wakeup";
                  this.aLog.debug(
                    `WebSocketRelayTransport: ${reason}, sending immediate catch-up Path B`,
                  );
                  sendPathBRequest();
                }
              } else if (inFlightSeq === undefined) {
                this.state = "RELAY_WAIT";
                resetIdleTimer();
              }
            } catch (err) {
              this.aLog.error(
                `WebSocketRelayTransport: unexpected message handler error: ${String(err)}`,
              );
              finish({
                connected,
                staleToken: false,
                aborted: false,
                error: new WsTransportError(
                  "protocol_error",
                  `Unexpected handler error: ${String(err)}`,
                ),
              });
            } finally {
              insideProcessingChain = false;
            }
          })
          .catch(() => {
            // Terminal catch guarantees processingChain never produces unhandled rejections.
          });
      };

      const onError = (ev: unknown) => {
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
      };

      const onClose = (ev: { code?: number; reason?: string }) => {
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
      };

      ws.addEventListener("open", onOpen);
      ws.addEventListener("message", onMessage);
      ws.addEventListener("error", onError);
      ws.addEventListener("close", onClose);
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
      if (outcome.receivedValidResponse) {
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
