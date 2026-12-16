import type { ChannelAccountSnapshot } from "openclaw/plugin-sdk/channel-contract";
import type { PluginRuntime } from "openclaw/plugin-sdk/core";

import { WeixinConfigManager } from "../api/config-cache.js";
import { pauseSession, getRemainingPauseMs } from "../api/session-guard.js";
import type { WeixinMessage } from "../api/types.js";
import { processOneMessage } from "../messaging/process-message.js";
import { flushWeixinErrorNotices } from "../messaging/error-notice.js";
import { getSyncBufFilePath } from "../storage/sync-buf.js";
import { InboundJournal, InboundJournalError } from "../storage/inbound-journal.js";
import { getInboundSources } from "../messaging/inbound-sources.js";
import {
  createUpdatesTransport,
  selectMonotonicCursor,
  sleepWithAbort,
} from "../transport/index.js";
import type { TransportMode, WebSocketFactory } from "../transport/index.js";
import { logger } from "../util/logger.js";
import type { Logger } from "../util/logger.js";

import { createInboundBatcher, resolveInboundBatchWindowMs } from "./inbound-batcher.js";

const DEFAULT_LONG_POLL_TIMEOUT_MS = 35_000;
const MAX_SEEN_MESSAGE_IDS = 2_000;

export type MonitorWeixinOpts = {
  baseUrl: string;
  cdnBaseUrl: string;
  token?: string;
  accountId: string;
  config: import("openclaw/plugin-sdk/core").OpenClawConfig;
  runtime?: { log?: (msg: string) => void; error?: (msg: string) => void };
  /**
   * Gateway-injected channel runtime surface (reply/routing/session/media/commands/...).
   * Required for inbound message processing; provided by `ChannelGatewayContext.channelRuntime`.
   */
  channelRuntime: PluginRuntime["channel"];
  abortSignal?: AbortSignal;
  longPollTimeoutMs?: number;
  /** Transport mode: "longpolling" (default), "websocket", or "auto" (WS with automatic LP fallback). */
  transportMode?: TransportMode;
  /** Optional custom WebSocket factory (primarily for tests). */
  webSocketFactory?: WebSocketFactory;
  /** Gateway status callback — called on each successful poll and inbound message. */
  setStatus?: (next: ChannelAccountSnapshot) => void;
};

/**
 * Resolve configured transport mode for an account from OpenClawConfig.
 * Defaults to "longpolling" to preserve existing rollout safety.
 */
export function resolveTransportMode(
  config: import("openclaw/plugin-sdk/core").OpenClawConfig,
  accountId: string,
  explicitMode?: TransportMode,
): TransportMode {
  if (explicitMode) return explicitMode;
  const channels = (config as Record<string, unknown>)?.channels as
    | Record<string, unknown>
    | undefined;
  const section = channels?.["openclaw-weixin"] as Record<string, unknown> | undefined;
  const accounts = section?.accounts as Record<string, Record<string, unknown>> | undefined;
  const acctMode = accounts?.[accountId]?.transportMode;
  if (acctMode === "auto" || acctMode === "websocket" || acctMode === "longpolling") {
    return acctMode;
  }
  const topMode = section?.transportMode;
  if (topMode === "auto" || topMode === "websocket" || topMode === "longpolling") {
    return topMode;
  }
  return "longpolling";
}

/**
 * Bounded insertion-order deduplication set for inbound `message_id`s.
 * Ensures at-least-once transport replays (reconnects, WS<->LP switches) do not
 * duplicate user-visible message handling.
 */
export class MessageIdDedupeSet {
  private readonly seen = new Set<string>();
  private readonly maxSize: number;

  constructor(maxSize = MAX_SEEN_MESSAGE_IDS) {
    this.maxSize = maxSize;
  }

  /** Returns true if `id` is already recorded without mutating the set. */
  has(id: string | number | undefined): boolean {
    if (id === undefined || id === null || id === "") return false;
    return this.seen.has(String(id));
  }

  /** Records `id` into the bounded deduplication set. */
  add(id: string | number | undefined): void {
    if (id === undefined || id === null || id === "") return;
    const key = String(id);
    if (this.seen.has(key)) return;
    this.seen.add(key);
    if (this.seen.size > this.maxSize) {
      const oldest = this.seen.values().next().value;
      if (oldest !== undefined) {
        this.seen.delete(oldest);
      }
    }
  }

  /** Returns true if `id` was already seen; otherwise records it and returns false. */
  hasOrAdd(id: string | number | undefined): boolean {
    if (this.has(id)) return true;
    this.add(id);
    return false;
  }
}

/**
 * Long-poll loop: getUpdates -> normalize -> recordInboundSession -> dispatchReplyFromConfig.
 * Runs until abort.
 */
export async function monitorWeixinProvider(opts: MonitorWeixinOpts): Promise<void> {
  const {
    baseUrl,
    cdnBaseUrl,
    token,
    accountId,
    config,
    channelRuntime,
    longPollTimeoutMs,
    setStatus,
  } = opts;
  const lifetime = new AbortController();
  const abortSignal = opts.abortSignal
    ? AbortSignal.any([opts.abortSignal, lifetime.signal])
    : lifetime.signal;
  const log = opts.runtime?.log ?? (() => {});
  const errLog = opts.runtime?.error ?? ((m: string) => log(m));
  const aLog: Logger = logger.withAccount(accountId);

  if (!channelRuntime) {
    const msg =
      "channelRuntime missing on monitor opts; gateway must inject ChannelGatewayContext.channelRuntime";
    aLog.error(msg);
    throw new Error(msg);
  }

  const transportMode = resolveTransportMode(config, accountId, opts.transportMode);

  log(`weixin monitor started (${baseUrl}, account=${accountId}, transport=${transportMode})`);
  aLog.info(
    `Monitor started: baseUrl=${baseUrl} transport=${transportMode} timeoutMs=${longPollTimeoutMs ?? DEFAULT_LONG_POLL_TIMEOUT_MS}`,
  );

  const syncFilePath = getSyncBufFilePath(accountId);
  aLog.debug(`syncFilePath: ${syncFilePath}`);

  const journal = new InboundJournal(syncFilePath);
  const previousGetUpdatesBuf = journal.cursor;
  let getUpdatesBuf = previousGetUpdatesBuf;
  if (journal.interruptedCount) {
    errLog(
      `weixin: ${journal.interruptedCount} interrupted inbound message(s) retained; automatic replay disabled`,
    );
  }

  if (previousGetUpdatesBuf) {
    log(`[weixin] resuming from previous sync buf (${getUpdatesBuf.length} bytes)`);
    aLog.debug(`Using previous get_updates_buf (${getUpdatesBuf.length} bytes)`);
  } else {
    log(`[weixin] no previous sync buf, starting fresh`);
    aLog.info(`No previous get_updates_buf found, starting fresh`);
  }

  const configManager = new WeixinConfigManager({ baseUrl, token, abortSignal }, log);
  const dedupeSet = new MessageIdDedupeSet();

  let fatalError: InboundJournalError | undefined;
  const stopForPersistenceError = (error: InboundJournalError): void => {
    fatalError ??= error;
    lifetime.abort(error);
  };
  const processInbound = async (full: WeixinMessage): Promise<void> => {
    let sources = [...getInboundSources(full)];
    let admitted = false;
    try {
      abortSignal.throwIfAborted();
      const cachedConfig = await configManager.getForUser(
        full.from_user_id ?? "",
        full.context_token,
      );
      abortSignal.throwIfAborted();
      await processOneMessage(full, {
        accountId,
        config,
        channelRuntime,
        baseUrl,
        cdnBaseUrl,
        token,
        typingTicket: cachedConfig.typingTicket,
        log,
        errLog,
        abortSignal,
        onPreparationFailure: (source) => {
          try {
            journal.finish([source]);
            sources = sources.filter((message) => message !== source);
          } catch (error) {
            if (error instanceof InboundJournalError) stopForPersistenceError(error);
            throw error;
          }
        },
        beforeExecute: () => {
          abortSignal.throwIfAborted();
          if (!admitted) {
            try {
              journal.start(sources);
              admitted = true;
            } catch (error) {
              if (error instanceof InboundJournalError) stopForPersistenceError(error);
              throw error;
            }
          }
        },
      });
      if (abortSignal.aborted) {
        if (admitted) journal.interrupt(sources);
      } else if (sources.length) journal.finish(sources);
    } catch (error) {
      if (error instanceof InboundJournalError) {
        stopForPersistenceError(error);
      } else {
        try {
          if (abortSignal.aborted) {
            if (admitted) journal.interrupt(sources);
          } else if (sources.length) journal.finish(sources);
        } catch (persistError) {
          if (persistError instanceof InboundJournalError) stopForPersistenceError(persistError);
          else throw persistError;
        }
      }
      throw error;
    }
  };

  // Opt-in inbound batching (messages.inbound.byChannel["openclaw-weixin"] / debounceMs).
  // When disabled, messages are processed one by one exactly as before.
  const imageWindowMs = resolveInboundBatchWindowMs(config);
  const batcher =
    imageWindowMs > 0
      ? createInboundBatcher({
          imageWindowMs,
          process: processInbound,
          onError: (err) =>
            aLog.error(`processOneMessage failed: ${String(err)} stack=${(err as Error)?.stack}`),
          onMerged: ({ from, count, media }) =>
            aLog.info(`inbound batching: merged ${count} messages (media=${media}) from=${from}`),
        })
      : undefined;
  if (batcher) aLog.info(`inbound batching enabled: imageWindow=${imageWindowMs}ms`);

  // Recover notices through existing channel activity without delaying new input.
  let noticeRecovery = flushWeixinErrorNotices({ config, accountId, abortSignal, errLog });
  const stopBatcher = () => {
    void batcher?.stop();
  };
  abortSignal.addEventListener("abort", stopBatcher, { once: true });
  const deliver = async (list: WeixinMessage[]): Promise<void> => {
    for (const full of list) {
      if (abortSignal.aborted) break;
      const now = Date.now();
      setStatus?.({ accountId, lastEventAt: now, lastInboundAt: now });
      try {
        if (batcher) batcher.push(full);
        else await processInbound(full);
      } catch (error) {
        if (!abortSignal.aborted) errLog(`weixin inbound processing failed: ${String(error)}`);
      }
    }
  };
  const transport = createUpdatesTransport({
    baseUrl,
    token,
    accountId,
    transportMode,
    longPollTimeoutMs: longPollTimeoutMs ?? DEFAULT_LONG_POLL_TIMEOUT_MS,
    webSocketFactory: opts.webSocketFactory,
    log,
    errLog,
  });

  try {
    const pending = journal.pending();
    for (const msg of pending) {
      dedupeSet.add(msg.message_id);
    }
    await deliver(pending);
    await transport.run(
      {
        getCursor: () => getUpdatesBuf,
        onHeartbeat: () => {
          const pollTime = Date.now();
          setStatus?.({
            accountId,
            connected: true,
            lastConnectedAt: pollTime,
            lastEventAt: pollTime,
            lastError: null,
          });
        },
        onDisconnected: () => {
          setStatus?.({ accountId, connected: false });
        },
        onStaleToken: async () => {
          pauseSession(accountId);
          const pauseMs = getRemainingPauseMs(accountId);
          aLog.error(
            `getUpdates: token for ${accountId} is stale, pausing all requests for ${Math.ceil(pauseMs / 60_000)} min`,
          );
          try {
            await sleepWithAbort(pauseMs, abortSignal);
          } catch {
            // aborted during stale-token pause
          }
        },
        onTransportSwitch: (next, reason) => {
          log(`[weixin] transport switched -> ${next} (${reason})`);
          aLog.info(`Transport switched -> ${next} (reason=${reason})`);
        },
        onBatch: async (resp) => {
          if (abortSignal.aborted) return;
          noticeRecovery = flushWeixinErrorNotices({ config, accountId, abortSignal, errLog });
          const pollTime = Date.now();
          setStatus?.({
            accountId,
            connected: true,
            lastConnectedAt: pollTime,
            lastEventAt: pollTime,
            lastError: null,
          });
          const rawMsgs = resp.msgs ?? [];
          const freshMsgs: WeixinMessage[] = [];
          for (const msg of rawMsgs) {
            if (dedupeSet.has(msg.message_id)) {
              aLog.debug(`Skipping duplicate message_id=${String(msg.message_id)}`);
              continue;
            }
            freshMsgs.push(msg);
          }
          const nextCursor = selectMonotonicCursor(getUpdatesBuf, resp.get_updates_buf);
          try {
            const list = journal.accept(freshMsgs, nextCursor);
            for (const msg of list) {
              dedupeSet.add(msg.message_id);
            }
            getUpdatesBuf = journal.cursor;
            await deliver(list);
          } catch (err) {
            if (err instanceof InboundJournalError) {
              stopForPersistenceError(err);
              return;
            }
            throw err;
          }
        },
      },
      abortSignal,
    );
  } catch (error) {
    if (!abortSignal.aborted) throw error;
  } finally {
    lifetime.abort();
    await batcher?.stop();
    abortSignal.removeEventListener("abort", stopBatcher);
    await noticeRecovery;
    setStatus?.({ accountId, connected: false });
  }
  if (fatalError) throw fatalError;
  aLog.info(`Monitor ended`);
}
