import { logger } from "../util/logger.js";
import type { Logger } from "../util/logger.js";

import { LongPollingTransport } from "./long-polling-transport.js";
import { sleepWithAbort } from "./types.js";
import type {
  UpdatesTransport,
  UpdatesTransportCallbacks,
  UpdatesTransportOptions,
} from "./types.js";
import { WebSocketRelayTransport } from "./ws-relay-transport.js";

export interface AdaptiveTransportConfig {
  /** Consecutive WS handshake failures before tripping circuit breaker. Default: 3. */
  maxHandshakeFailures?: number;
  /** Sliding window (ms) for counting post-connect abnormal disconnects. Default: 5 minutes. */
  oscillationWindowMs?: number;
  /** Post-connect disconnects within window before tripping breaker. Default: 3. */
  maxOscillationDisconnects?: number;
  /** Initial fallback duration (ms) in LongPolling before half-open WS probe. Default: 15 minutes. */
  initialCooldownMs?: number;
  /** Max fallback cooldown (ms) on repeated half-open probe failures. Default: 60 minutes. */
  maxCooldownMs?: number;
  /** Reconnect delay (ms) between WS attempts before tripping breaker. Default: 1_500. */
  wsRetryDelayMs?: number;
  /** Optional clock provider for deterministic testing. */
  now?: () => number;
}

const DEFAULT_MAX_HANDSHAKE_FAILURES = 3;
const DEFAULT_OSCILLATION_WINDOW_MS = 5 * 60_000;
const DEFAULT_MAX_OSCILLATION_DISCONNECTS = 3;
const DEFAULT_INITIAL_COOLDOWN_MS = 15 * 60_000;
const DEFAULT_MAX_COOLDOWN_MS = 60 * 60_000;
const DEFAULT_WS_RETRY_DELAY_MS = 1_500;

/**
 * Adaptive transport scheduler (`transportMode = "auto"`):
 * - Prefers WebSocket Sync Relay.
 * - Automatically trips a circuit breaker and falls back seamlessly to LongPolling
 *   (preserving the exact same `get_updates_buf` cursor) when:
 *     1. WS handshake fails `maxHandshakeFailures` times consecutively (e.g. corporate proxy/firewall),
 *     2. WS disconnects abnormally `maxOscillationDisconnects` times within `oscillationWindowMs`, or
 *     3. Server signals transport disabled (`-503`).
 * - After `cooldownMs` in LongPolling, probes WS (half-open); on failure doubles cooldown up to `maxCooldownMs`.
 * - Stale token (`-14`) pauses the session without tripping the WS circuit breaker.
 */
export class AdaptiveTransport implements UpdatesTransport {
  readonly name = "adaptive" as const;

  private readonly wsTransport: WebSocketRelayTransport;
  private readonly lpTransport: LongPollingTransport;
  private readonly cfg: Required<AdaptiveTransportConfig>;
  private readonly aLog: Logger;

  constructor(
    opts: UpdatesTransportOptions,
    cfg: AdaptiveTransportConfig = {},
    deps?: {
      wsTransport?: WebSocketRelayTransport;
      lpTransport?: LongPollingTransport;
    },
  ) {
    this.wsTransport = deps?.wsTransport ?? new WebSocketRelayTransport(opts);
    // Close long-poll keep-alive sockets only during adaptive fallback so a subsequent
    // WebSocket probe never reuses a pooled socket that the gateway marked for long-polling.
    this.lpTransport =
      deps?.lpTransport ?? new LongPollingTransport({ ...opts, closeLongPollConnection: true });
    this.aLog = logger.withAccount(opts.accountId);
    this.cfg = {
      maxHandshakeFailures: cfg.maxHandshakeFailures ?? DEFAULT_MAX_HANDSHAKE_FAILURES,
      oscillationWindowMs: cfg.oscillationWindowMs ?? DEFAULT_OSCILLATION_WINDOW_MS,
      maxOscillationDisconnects:
        cfg.maxOscillationDisconnects ?? DEFAULT_MAX_OSCILLATION_DISCONNECTS,
      initialCooldownMs: cfg.initialCooldownMs ?? DEFAULT_INITIAL_COOLDOWN_MS,
      maxCooldownMs: cfg.maxCooldownMs ?? DEFAULT_MAX_COOLDOWN_MS,
      wsRetryDelayMs: cfg.wsRetryDelayMs ?? DEFAULT_WS_RETRY_DELAY_MS,
      now: cfg.now ?? (() => Date.now()),
    };
  }

  async run(callbacks: UpdatesTransportCallbacks, signal?: AbortSignal): Promise<void> {
    let consecutiveHandshakeFailures = 0;
    let disconnectTimestamps: number[] = [];
    let currentCooldownMs = this.cfg.initialCooldownMs;
    let isHalfOpenProbe = false;

    callbacks.onTransportSwitch?.("websocket", "initial");

    while (!signal?.aborted) {
      const outcome = await this.wsTransport.runSessionOnce(callbacks, signal);
      if (outcome.aborted || signal?.aborted) {
        return;
      }

      if (outcome.staleToken) {
        // Stale token (-14) is an auth issue, not a transport failure.
        consecutiveHandshakeFailures = 0;
        await callbacks.onStaleToken();
        continue;
      }

      const now = this.cfg.now();
      let tripReason: string | undefined;

      const sessionHealthy = outcome.receivedValidResponse ?? outcome.connected;

      if (outcome.error?.reason === "server_disabled") {
        if (sessionHealthy && !isHalfOpenProbe) {
          consecutiveHandshakeFailures = 0;
          currentCooldownMs = this.cfg.initialCooldownMs;
        }
        tripReason = "server_disabled";
      } else if (!sessionHealthy) {
        consecutiveHandshakeFailures += 1;
        if (isHalfOpenProbe) {
          tripReason = "half_open_probe_failed";
        } else if (consecutiveHandshakeFailures >= this.cfg.maxHandshakeFailures) {
          tripReason = `handshake_failures_${consecutiveHandshakeFailures}`;
        }
      } else {
        // Session had completed at least one valid business exchange, then dropped abnormally.
        consecutiveHandshakeFailures = 0;
        isHalfOpenProbe = false;
        currentCooldownMs = this.cfg.initialCooldownMs;

        disconnectTimestamps = disconnectTimestamps.filter(
          (ts) => now - ts <= this.cfg.oscillationWindowMs,
        );
        disconnectTimestamps.push(now);
        if (disconnectTimestamps.length >= this.cfg.maxOscillationDisconnects) {
          tripReason = `oscillation_${disconnectTimestamps.length}_disconnects`;
        }
      }

      if (tripReason) {
        const cooldownMs = currentCooldownMs;
        this.aLog.warn(
          `AdaptiveTransport: tripping WS circuit breaker (${tripReason}), falling back to longpolling for ${cooldownMs}ms`,
        );
        callbacks.onTransportSwitch?.("longpolling", tripReason);

        await this.runLongPollingForDuration(callbacks, cooldownMs, signal);
        if (signal?.aborted) {
          return;
        }

        // Next iteration is a half-open probe; double cooldown if it fails immediately.
        consecutiveHandshakeFailures = 0;
        disconnectTimestamps = [];
        isHalfOpenProbe = true;
        currentCooldownMs = Math.min(currentCooldownMs * 2, this.cfg.maxCooldownMs);
        this.aLog.info(`AdaptiveTransport: cooldown elapsed, probing websocket (half-open)`);
        callbacks.onTransportSwitch?.("websocket", "half_open_probe");
        continue;
      }

      try {
        await sleepWithAbort(this.cfg.wsRetryDelayMs, signal);
      } catch {
        return;
      }
    }
  }

  private async runLongPollingForDuration(
    callbacks: UpdatesTransportCallbacks,
    durationMs: number,
    externalSignal?: AbortSignal,
  ): Promise<void> {
    if (externalSignal?.aborted) {
      return;
    }
    const fallbackController = new AbortController();
    const onExternalAbort = () => fallbackController.abort();
    externalSignal?.addEventListener("abort", onExternalAbort, { once: true });

    let cooldownExpired = false;
    const timer = setTimeout(() => {
      cooldownExpired = true;
      fallbackController.abort();
    }, durationMs);

    try {
      await this.lpTransport.run(callbacks, fallbackController.signal);
    } catch (err) {
      // Cooldown timer aborting LP (e.g. during retry/backoff sleep) is expected and must transition to WS probe.
      if (!cooldownExpired && !externalSignal?.aborted) {
        throw err;
      }
    } finally {
      clearTimeout(timer);
      externalSignal?.removeEventListener("abort", onExternalAbort);
    }
  }
}
