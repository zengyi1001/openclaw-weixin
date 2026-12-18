import { buildBaseInfo, buildRequestHeaders } from "../api/api.js";
import { STALE_TOKEN_ERRCODE } from "../api/session-guard.js";
import { loadConfigRouteTag } from "../auth/accounts.js";
import { appendCradleHostname, cradleHostname } from "../auth/route-tag.js";
import { logger } from "../util/logger.js";
import type { Logger } from "../util/logger.js";
import { redactBody, redactUrl } from "../util/redact.js";

import { isInvalidSyncCursor, sleepWithAbort, WsTransportError } from "./types.js";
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
/**
 * Default idle keepalive Path B interval (45s).
 * Keeps the WebSocket relay session active and refreshes server-side bot online presence
 * well within the 60s inactivity window.
 */
export const DEFAULT_WS_IDLE_KEEPALIVE_MS = 45_000;
const WS_SERVER_DISABLED_RET = -503;
const WS_INVALID_RELAY_NONCE_RET = -403;
const MAX_CONSECUTIVE_NO_PROGRESS_HAS_MORE = 3;

const INITIAL_RECONNECT_DELAY_MS = 1_000;
const MAX_RECONNECT_DELAY_MS = 30_000;

export type WsRelayState = "IDLE" | "CONNECTING" | "PATH_B_SYNC" | "RELAY_WAIT";

export interface WsSessionOutcome {
  connected: boolean;
  /** True only after at least one matched Path B HTTP 200 response completed onBatch cleanly. */
  receivedValidResponse?: boolean;
  staleToken: boolean;
  aborted: boolean;
  error?: WsTransportError;
}

export function buildWsUrl(
  baseUrl: string,
  wsPath: string,
  routeTag?: string,
): { wsUrl: string; host: string } {
  const parsed = new URL(baseUrl);
  parsed.protocol = parsed.protocol === "http:" || parsed.protocol === "ws:" ? "ws:" : "wss:";
  parsed.pathname = wsPath.startsWith("/") ? wsPath : `/${wsPath}`;
  parsed.search = "";
  parsed.hash = "";
  appendCradleHostname(parsed, routeTag);
  return {
    wsUrl: parsed.toString(),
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
  let ws: WebSocketLike | undefined;
  if (hasCustomHeaders) {
    try {
      // Node.js 22+ (undici) supports `{ protocols, headers }` as the second argument.
      const init: Record<string, unknown> = { headers: options!.headers };
      if (protocols !== undefined) {
        init.protocols = protocols;
      }
      ws = new (WsCtor as unknown as new (
        u: string,
        opts: Record<string, unknown>,
      ) => WebSocketLike)(url, init);
    } catch {
      // Fallback for WebSocket implementations that only accept protocols string/string[].
    }
  }
  if (!ws) {
    ws = (protocols !== undefined
      ? new WsCtor(url, protocols)
      : new WsCtor(url)) as unknown as WebSocketLike;
  }
  try {
    (ws as unknown as { binaryType?: string }).binaryType = "arraybuffer";
  } catch {
    // ignore if custom WebSocket implementation does not expose writable binaryType
  }
  return ws;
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
   * strictly after draining any already-started batch processing.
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

    const routeTag = this.opts.routeTag ?? loadConfigRouteTag(this.opts.accountId);
    const { wsUrl, host } = buildWsUrl(this.opts.baseUrl, wsPath, routeTag);
    const cradle = cradleHostname(routeTag);
    const innerQuery = cradle ? `_cradle_hostname=${encodeURIComponent(cradle)}` : undefined;
    const handshakeHeaders: Record<string, string> | undefined = routeTag
      ? { SKRouteTag: routeTag }
      : undefined;
    this.state = "CONNECTING";
    this.aLog.info(`WebSocketRelayTransport: connecting to ${redactUrl(wsUrl)}`);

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
      let queuedFrames = 0;
      let consecutiveNoProgressHasMore = 0;
      let lastRouteRefreshAtMs = Date.now();
      let connectTimer: ReturnType<typeof setTimeout> | undefined;
      let requestTimer: ReturnType<typeof setTimeout> | undefined;
      let idleTimer: ReturnType<typeof setTimeout> | undefined;
      let processingChain = Promise.resolve();

      const clearIdleTimer = () => {
        if (idleTimer !== undefined) {
          clearTimeout(idleTimer);
          idleTimer = undefined;
        }
      };

      const clearAllTimers = () => {
        if (connectTimer !== undefined) {
          clearTimeout(connectTimer);
          connectTimer = undefined;
        }
        if (requestTimer !== undefined) {
          clearTimeout(requestTimer);
          requestTimer = undefined;
        }
        clearIdleTimer();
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

      // `fromProcessingChain` MUST be true ONLY when called directly from inside the
      // current processingChain task (to avoid self-deadlock). All external triggers
      // (abort, close, error, timers) pass false so runSessionOnce strictly awaits any
      // in-flight callbacks.onBatch() completion before returning.
      const finish = (outcome: WsSessionOutcome, fromProcessingChain = false) => {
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
        const buildFinalOutcome = (): WsSessionOutcome => ({
          ...outcome,
          receivedValidResponse: outcome.receivedValidResponse ?? receivedValidResponse,
        });
        if (fromProcessingChain) {
          resolve(buildFinalOutcome());
        } else {
          void processingChain.then(
            () => resolve(buildFinalOutcome()),
            () => resolve(buildFinalOutcome()),
          );
        }
      };

      const resetIdleTimer = (delayMs = idleKeepaliveMs) => {
        if (idleTimer !== undefined) {
          clearTimeout(idleTimer);
        }
        if (idleKeepaliveMs <= 0 || settled) return;
        const effectiveDelayMs = Math.max(0, delayMs);
        idleTimer = setTimeout(() => {
          if (settled || this.state !== "RELAY_WAIT") return;
          this.aLog.debug(
            `WebSocketRelayTransport: idle ${effectiveDelayMs}ms, sending Path B keepalive`,
          );
          sendPathBRequest();
        }, effectiveDelayMs);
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
          finish(
            {
              connected,
              staleToken: false,
              aborted: false,
              error: new WsTransportError(
                "request_timeout",
                `WebSocket Path B response timeout after ${requestTimeoutMs}ms`,
              ),
            },
            false,
          );
        }, requestTimeoutMs);
      };

      const clearRequestTimer = () => {
        if (requestTimer !== undefined) {
          clearTimeout(requestTimer);
          requestTimer = undefined;
        }
      };

      const sendPathBRequest = (fromProcessingChain = false) => {
        if (settled) return;
        clearIdleTimer();
        this.state = "PATH_B_SYNC";
        const seq = this.allocateSeq();
        awaitingWireSeq = seq;
        inFlightSeq = seq;
        pendingNotifyPull = false;
        const headers: Record<string, string> = {
          ...buildRequestHeaders({
            token: this.opts.token,
            routeTag,
            accountId: this.opts.accountId,
          }),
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
          ...(innerQuery ? { query: innerQuery } : {}),
          headers,
          body,
        });
        try {
          ws.send(frame);
          startRequestTimer();
        } catch (err) {
          awaitingWireSeq = undefined;
          inFlightSeq = undefined;
          finish(
            {
              connected,
              staleToken: false,
              aborted: false,
              error: new WsTransportError(
                "connection_closed",
                `WebSocket send failed: ${String(err)}`,
              ),
            },
            fromProcessingChain,
          );
        }
      };

      const onAbort = () => {
        this.aLog.info(`WebSocketRelayTransport: aborted by external signal`);
        finish({ connected, staleToken: false, aborted: true }, false);
      };
      signal?.addEventListener("abort", onAbort, { once: true });

      if (connectTimeoutMs > 0) {
        connectTimer = setTimeout(() => {
          if (settled || connected) return;
          this.aLog.error(`WebSocketRelayTransport: handshake timeout after ${connectTimeoutMs}ms`);
          finish(
            {
              connected: false,
              staleToken: false,
              aborted: false,
              error: new WsTransportError(
                "handshake_failed",
                `WebSocket handshake timeout after ${connectTimeoutMs}ms`,
              ),
            },
            false,
          );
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
        sendPathBRequest(false);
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
          finish(
            {
              connected,
              staleToken: false,
              aborted: false,
              error: new WsTransportError("protocol_error", String(err)),
            },
            false,
          );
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

        // Disarm idle keepalive timer as soon as a valid frame enters processingChain so
        // it never fires concurrently while a slow Path A onBatch is executing.
        const frameReceivedAtMs = Date.now();
        clearIdleTimer();
        queuedFrames += 1;

        processingChain = processingChain
          .then(async () => {
            try {
              if (settled) return;
              clearIdleTimer();
              if (!decoded.isNotifyPush && inFlightSeq === decoded.seq) {
                inFlightSeq = undefined;
              }
              // WebSocket gateway DirectNotify(cmd=123, statusCode=0) wakeup frame.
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
                  sendPathBRequest(true);
                }
                return;
              }

              if (decoded.statusCode < 200 || decoded.statusCode >= 300) {
                if (decoded.statusCode === 503) {
                  this.aLog.warn(
                    `WebSocketRelayTransport: server returned HTTP 503 (notify=${decoded.isNotifyPush} cmd=${decoded.cmd} seq=${decoded.seq})`,
                  );
                  finish(
                    {
                      connected,
                      staleToken: false,
                      aborted: false,
                      error: new WsTransportError(
                        "server_disabled",
                        `WebSocket inner HTTP 503`,
                        503,
                      ),
                    },
                    true,
                  );
                  return;
                }
                if (decoded.isNotifyPush) {
                  if (decoded.statusCode >= 500 || decoded.statusCode === 403) {
                    this.aLog.warn(
                      `WebSocketRelayTransport: transient notify relay HTTP ${decoded.statusCode} (cmd=${decoded.cmd} seq=${decoded.seq}), triggering Path B recovery pull`,
                    );
                    if (inFlightSeq !== undefined) {
                      pendingNotifyPull = true;
                    } else {
                      sendPathBRequest(true);
                    }
                    return;
                  }
                }
                finish(
                  {
                    connected,
                    staleToken: false,
                    aborted: false,
                    error: new WsTransportError(
                      "http_error",
                      `WebSocket inner HTTP error status=${decoded.statusCode}`,
                      decoded.statusCode,
                    ),
                  },
                  true,
                );
                return;
              }

              let resp;
              try {
                resp = parseWsGetUpdatesBody(decoded.body);
              } catch (err) {
                finish(
                  {
                    connected,
                    staleToken: false,
                    aborted: false,
                    error: new WsTransportError(
                      "protocol_error",
                      `Invalid GetUpdatesResp JSON: ${String(err)}`,
                    ),
                  },
                  true,
                );
                return;
              }

              const isStaleToken =
                resp.errcode === STALE_TOKEN_ERRCODE || resp.ret === STALE_TOKEN_ERRCODE;
              if (isStaleToken) {
                staleToken = true;
                this.aLog.error(`WebSocketRelayTransport: received stale token (-14), closing WS`);
                finish({ connected, staleToken: true, aborted: false }, true);
                return;
              }

              const isServerDisabled =
                resp.ret === WS_SERVER_DISABLED_RET || resp.errcode === WS_SERVER_DISABLED_RET;
              if (isServerDisabled) {
                this.aLog.warn(`WebSocketRelayTransport: server disabled WS sync relay (-503)`);
                finish(
                  {
                    connected,
                    staleToken: false,
                    aborted: false,
                    error: new WsTransportError(
                      "server_disabled",
                      "Server disabled WebSocket Sync Relay (-503)",
                      WS_SERVER_DISABLED_RET,
                    ),
                  },
                  true,
                );
                return;
              }

              const isInvalidRelayNonce =
                resp.ret === WS_INVALID_RELAY_NONCE_RET ||
                resp.errcode === WS_INVALID_RELAY_NONCE_RET;
              if (decoded.isNotifyPush && isInvalidRelayNonce) {
                this.aLog.warn(
                  `WebSocketRelayTransport: stale notify relay nonce (-403) on Path A, triggering Path B recovery pull`,
                );
                if (inFlightSeq !== undefined) {
                  pendingNotifyPull = true;
                } else {
                  sendPathBRequest(true);
                }
                return;
              }

              if (isInvalidSyncCursor(resp)) {
                // Keep the cursor and socket. A push must not interrupt an active Path B.
                if (inFlightSeq === undefined) {
                  pendingNotifyPull = false;
                  this.state = "RELAY_WAIT";
                  resetIdleTimer();
                }
                return;
              }

              const isApiError =
                (resp.ret !== undefined && resp.ret !== 0) ||
                (resp.errcode !== undefined && resp.errcode !== 0);
              if (isApiError) {
                finish(
                  {
                    connected,
                    staleToken: false,
                    aborted: false,
                    error: new WsTransportError(
                      "http_error",
                      `WebSocket getUpdates API error ret=${resp.ret} errcode=${resp.errcode} errmsg=${redactBody(resp.errmsg ?? "")}`,
                      resp.ret ?? resp.errcode,
                    ),
                  },
                  true,
                );
                return;
              }

              // Safety gate against LP->WS switch gaps and Path A/B reordering:
              // If a Path A notify relay push arrives BEFORE initial Path B catch-up completes
              // or while another Path B request is still in flight, treat it strictly as a wakeup
              // so contiguous Path B catch-up finishes before advancing the persistent cursor.
              if (
                decoded.isNotifyPush &&
                (!receivedValidResponse ||
                  inFlightSeq !== undefined ||
                  awaitingWireSeq !== undefined)
              ) {
                callbacks.onHeartbeat?.();
                pendingNotifyPull = true;
                this.aLog.debug(
                  `WebSocketRelayTransport: deferring early/concurrent Path A push (receivedValidResponse=${receivedValidResponse}, inFlight=${String(inFlightSeq)}) to Path B catch-up`,
                );
                return;
              }

              callbacks.onHeartbeat?.();
              lastRouteRefreshAtMs = frameReceivedAtMs;
              const cursorBefore = callbacks.getCursor();
              try {
                await callbacks.onBatch(resp);
              } catch (err) {
                this.aLog.error(`WebSocketRelayTransport: onBatch handler error: ${String(err)}`);
                finish(
                  {
                    connected,
                    staleToken: false,
                    aborted: false,
                    error: new WsTransportError(
                      "connection_closed",
                      `onBatch error: ${String(err)}`,
                    ),
                  },
                  true,
                );
                return;
              }
              const cursorAfter = callbacks.getCursor();

              // Only mark session healthy after a matched Path B response completed onBatch cleanly.
              if (!decoded.isNotifyPush) {
                receivedValidResponse = true;
              }

              if (settled || signal?.aborted) return;

              // Guard against infinite has_more tight loops if cursor makes no progress.
              let shouldContinueHasMore = Boolean(resp.has_more);
              if (shouldContinueHasMore) {
                if (cursorAfter === cursorBefore) {
                  consecutiveNoProgressHasMore += 1;
                  if (consecutiveNoProgressHasMore >= MAX_CONSECUTIVE_NO_PROGRESS_HAS_MORE) {
                    this.aLog.warn(
                      `WebSocketRelayTransport: stopping has_more loop after ${consecutiveNoProgressHasMore} consecutive no-progress pages`,
                    );
                    shouldContinueHasMore = false;
                  }
                } else {
                  consecutiveNoProgressHasMore = 0;
                }
              } else {
                consecutiveNoProgressHasMore = 0;
              }

              // Trigger follow-up Path B when:
              // 1. has_more=true (drain backlog, with no-progress guard),
              // 2. a notify wakeup was coalesced while Path B was in flight, or
              // 3. Messages were delivered:
              //    - Path A: always ACK client-persisted cursor to server KV & check for more;
              //    - Path B: ACK when cursor advanced so server KV commits immediately instead
              //      of waiting for idleKeepaliveMs and causing the next Path A to re-deliver.
              const hasMsgs = (resp.msgs?.length ?? 0) > 0;
              const needsAckPull =
                hasMsgs && (decoded.isNotifyPush || cursorAfter !== cursorBefore);
              if (shouldContinueHasMore || pendingNotifyPull || needsAckPull) {
                if (inFlightSeq !== undefined) {
                  pendingNotifyPull = true;
                } else {
                  const reason = shouldContinueHasMore
                    ? "has_more=true"
                    : needsAckPull
                      ? decoded.isNotifyPush
                        ? "notify_relay_ack"
                        : "path_b_ack"
                      : "queued notify wakeup";
                  this.aLog.debug(
                    `WebSocketRelayTransport: ${reason}, sending immediate catch-up Path B`,
                  );
                  sendPathBRequest(true);
                }
              } else if (inFlightSeq === undefined && queuedFrames <= 1) {
                if (idleKeepaliveMs > 0) {
                  const elapsedMs = Date.now() - lastRouteRefreshAtMs;
                  if (elapsedMs >= idleKeepaliveMs) {
                    this.aLog.debug(
                      `WebSocketRelayTransport: route refresh window elapsed during batch processing (${elapsedMs}ms >= ${idleKeepaliveMs}ms), sending immediate Path B keepalive`,
                    );
                    sendPathBRequest(true);
                  } else {
                    this.state = "RELAY_WAIT";
                    resetIdleTimer(idleKeepaliveMs - elapsedMs);
                  }
                } else {
                  this.state = "RELAY_WAIT";
                }
              }
            } catch (err) {
              this.aLog.error(
                `WebSocketRelayTransport: unexpected message handler error: ${String(err)}`,
              );
              finish(
                {
                  connected,
                  staleToken: false,
                  aborted: false,
                  error: new WsTransportError(
                    "protocol_error",
                    `Unexpected handler error: ${String(err)}`,
                  ),
                },
                true,
              );
            } finally {
              queuedFrames = Math.max(0, queuedFrames - 1);
            }
          })
          .catch(() => {
            // Terminal catch guarantees processingChain never produces unhandled rejections.
          });
      };

      const onError = (ev: unknown) => {
        if (settled) return;
        const reason = connected ? "connection_closed" : "handshake_failed";
        const rawDetail =
          ev instanceof Error
            ? ev.message
            : (ev as { message?: unknown })?.message ||
              (ev as { error?: { message?: unknown } })?.error?.message ||
              (ev as { error?: unknown })?.error ||
              ev;
        const detail = redactBody(String(rawDetail));
        this.aLog.error(`WebSocketRelayTransport: error (${reason}): ${detail}`);
        finish(
          {
            connected,
            staleToken,
            aborted: Boolean(signal?.aborted),
            error: new WsTransportError(reason, `WebSocket error: ${detail}`),
          },
          false,
        );
      };

      const onClose = (ev: { code?: number; reason?: string }) => {
        if (settled) return;
        const reason = connected ? "connection_closed" : "handshake_failed";
        this.aLog.info(
          `WebSocketRelayTransport: closed code=${ev.code ?? 0} reason=${ev.reason ?? ""}`,
        );
        finish(
          {
            connected,
            staleToken,
            aborted: Boolean(signal?.aborted),
            error: new WsTransportError(
              reason,
              `WebSocket closed code=${ev.code ?? 0} reason=${ev.reason ?? ""}`,
              ev.code,
            ),
          },
          false,
        );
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
