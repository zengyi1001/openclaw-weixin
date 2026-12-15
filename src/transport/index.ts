import { AdaptiveTransport } from "./adaptive-transport.js";
import type { AdaptiveTransportConfig } from "./adaptive-transport.js";
import { LongPollingTransport } from "./long-polling-transport.js";
import type { UpdatesTransport, UpdatesTransportOptions } from "./types.js";
import { WebSocketRelayTransport } from "./ws-relay-transport.js";

export * from "./types.js";
export * from "./ws-frame-codec.js";
export * from "./long-polling-transport.js";
export * from "./ws-relay-transport.js";
export * from "./adaptive-transport.js";

export function createUpdatesTransport(
  opts: UpdatesTransportOptions,
  adaptiveCfg?: AdaptiveTransportConfig,
): UpdatesTransport {
  const mode = opts.transportMode ?? "longpolling";
  if (mode === "websocket") {
    return new WebSocketRelayTransport(opts);
  }
  if (mode === "auto") {
    return new AdaptiveTransport(opts, adaptiveCfg);
  }
  return new LongPollingTransport(opts);
}
