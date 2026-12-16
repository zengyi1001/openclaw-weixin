import { classifyFetchError, getUpdates } from "../api/api.js";
import { STALE_TOKEN_ERRCODE } from "../api/session-guard.js";
import { logger } from "../util/logger.js";
import type { Logger } from "../util/logger.js";
import { redactBody } from "../util/redact.js";

import { sleepWithAbort } from "./types.js";
import type {
  UpdatesTransport,
  UpdatesTransportCallbacks,
  UpdatesTransportOptions,
} from "./types.js";

const DEFAULT_LONG_POLL_TIMEOUT_MS = 35_000;
const MAX_CONSECUTIVE_FAILURES = 3;
const BACKOFF_DELAY_MS = 30_000;
const RETRY_DELAY_MS = 2_000;

export class LongPollingTransport implements UpdatesTransport {
  readonly name = "longpolling" as const;

  private readonly opts: UpdatesTransportOptions;
  private readonly aLog: Logger;

  constructor(opts: UpdatesTransportOptions) {
    this.opts = opts;
    this.aLog = logger.withAccount(opts.accountId);
  }

  async run(callbacks: UpdatesTransportCallbacks, signal?: AbortSignal): Promise<void> {
    const log = this.opts.log ?? (() => {});
    const errLog = this.opts.errLog ?? ((m: string) => log(m));

    let nextTimeoutMs = this.opts.longPollTimeoutMs ?? DEFAULT_LONG_POLL_TIMEOUT_MS;
    let consecutiveFailures = 0;

    const sleepOrStop = async (ms: number): Promise<boolean> => {
      try {
        await sleepWithAbort(ms, signal);
        return true;
      } catch {
        if (signal?.aborted) {
          this.aLog.info(`LongPollingTransport stopped during backoff (aborted)`);
          return false;
        }
        return false;
      }
    };

    while (!signal?.aborted) {
      let pollCompleted = false;
      try {
        const cursor = callbacks.getCursor();
        this.aLog.debug(
          `getUpdates: get_updates_buf_len=${cursor.length}, timeoutMs=${nextTimeoutMs}`,
        );
        const resp = await getUpdates({
          baseUrl: this.opts.baseUrl,
          token: this.opts.token,
          accountId: this.opts.accountId,
          routeTag: this.opts.routeTag,
          get_updates_buf: cursor,
          timeoutMs: nextTimeoutMs,
          abortSignal: signal,
          closeConnection: this.opts.closeLongPollConnection,
        });
        pollCompleted = true;
        if (signal?.aborted) {
          return;
        }
        this.aLog.debug(
          `getUpdates response: ret=${resp.ret}, msgs=${resp.msgs?.length ?? 0}, get_updates_buf_length=${resp.get_updates_buf?.length ?? 0}`,
        );

        if (resp.longpolling_timeout_ms != null && resp.longpolling_timeout_ms > 0) {
          nextTimeoutMs = resp.longpolling_timeout_ms;
          this.aLog.debug(`Updated next poll timeout: ${nextTimeoutMs}ms`);
        }

        const isApiError =
          (resp.ret !== undefined && resp.ret !== 0) ||
          (resp.errcode !== undefined && resp.errcode !== 0);
        if (isApiError) {
          callbacks.onDisconnected?.();
          const isStaleToken =
            resp.errcode === STALE_TOKEN_ERRCODE || resp.ret === STALE_TOKEN_ERRCODE;
          if (isStaleToken) {
            consecutiveFailures = 0;
            await callbacks.onStaleToken();
            continue;
          }

          consecutiveFailures += 1;
          const safeErrmsg = redactBody(resp.errmsg ?? "");
          errLog(
            `weixin getUpdates failed: ret=${resp.ret} errcode=${resp.errcode} errmsg=${safeErrmsg} (${consecutiveFailures}/${MAX_CONSECUTIVE_FAILURES})`,
          );
          this.aLog.error(
            `getUpdates failed: ret=${resp.ret} errcode=${resp.errcode} errmsg=${safeErrmsg} response=${redactBody(JSON.stringify(resp))}`,
          );
          if (consecutiveFailures >= MAX_CONSECUTIVE_FAILURES) {
            errLog(
              `weixin getUpdates: ${MAX_CONSECUTIVE_FAILURES} consecutive failures, backing off 30s`,
            );
            this.aLog.error(
              `getUpdates: ${MAX_CONSECUTIVE_FAILURES} consecutive failures, backing off 30s`,
            );
            consecutiveFailures = 0;
            if (!(await sleepOrStop(BACKOFF_DELAY_MS))) return;
          } else {
            if (!(await sleepOrStop(RETRY_DELAY_MS))) return;
          }
          continue;
        }

        consecutiveFailures = 0;
        callbacks.onHeartbeat?.();
        await callbacks.onBatch(resp);
      } catch (err) {
        if (signal?.aborted) {
          this.aLog.info(`LongPollingTransport stopped (aborted)`);
          return;
        }
        if (!pollCompleted) {
          callbacks.onDisconnected?.();
        }
        consecutiveFailures += 1;
        const classified = classifyFetchError(err);
        errLog(
          `weixin getUpdates error (${consecutiveFailures}/${MAX_CONSECUTIVE_FAILURES}): ${redactBody(String(err))} type=${classified.type} description=${classified.description}${classified.code ? ` code=${classified.code}` : ""}`,
        );
        this.aLog.error(
          `getUpdates error: ${redactBody(String(err))}, type=${classified.type} code=${classified.code ?? "none"}`,
        );
        if (consecutiveFailures >= MAX_CONSECUTIVE_FAILURES) {
          errLog(
            `weixin getUpdates: ${MAX_CONSECUTIVE_FAILURES} consecutive failures, backing off 30s`,
          );
          this.aLog.error(
            `getUpdates: ${MAX_CONSECUTIVE_FAILURES} consecutive failures, backing off 30s`,
          );
          consecutiveFailures = 0;
          if (!(await sleepOrStop(BACKOFF_DELAY_MS))) return;
        } else {
          if (!(await sleepOrStop(RETRY_DELAY_MS))) return;
        }
      }
    }
  }
}
