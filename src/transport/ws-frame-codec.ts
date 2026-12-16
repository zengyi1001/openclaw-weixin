import { parseWeixinApiJson } from "../api/api.js";
import type { GetUpdatesResp } from "../api/types.js";

/**
 * WeChat AE Proxy `wxws_http` subprotocol codec.
 *
 * Wire format for the `wxws_http` WebSocket subprotocol:
 *
 * Client -> Proxy (JSON text frame):
 * {
 *   "seq": 1,
 *   "http": {
 *     "method": "POST",
 *     "path": "/ilink/bot/ws/getupdates",
 *     "query": "",
 *     "header": { "Host": "...", "Authorization": "Bearer ...", ... }
 *   },
 *   "content": "{\"get_updates_buf\":\"...\"}"
 * }
 *
 * Proxy -> Client (JSON text frame):
 * {
 *   "cmd": 0,
 *   "seq": 1,
 *   "http": { "statusCode": 200, "header": { ... } },
 *   "encoding": "base64", // optional
 *   "scene": "notify",    // optional (present on server-pushed Path A frames)
 *   "content": "..."
 * }
 */

export const WXWS_HTTP_SUBPROTOCOL = "wxws_http";
/** AE Proxy DirectNotify cmd used to wake up a WebSocket getupdates session. */
export const WXWS_NOTIFY_WAKEUP_CMD = 123;

export interface WxwsHttpRequestFrame {
  seq: number;
  method: "GET" | "POST";
  path: string;
  query?: string;
  headers: Record<string, string>;
  body: string;
}

export interface DecodedWxwsHttpResponse {
  cmd: number;
  seq: number;
  statusCode: number;
  headers: Record<string, string>;
  body: string;
  scene?: string;
  isNotifyPush: boolean;
}

export function encodeWxwsHttpRequest(req: WxwsHttpRequestFrame): string {
  const payload = {
    seq: req.seq,
    http: {
      method: req.method,
      path: req.path,
      ...(req.query ? { query: req.query } : {}),
      header: req.headers,
    },
    content: req.body,
  };
  return JSON.stringify(payload);
}

function frameDataToString(rawFrame: unknown): string {
  if (typeof rawFrame === "string") {
    return rawFrame;
  }
  if (rawFrame instanceof Uint8Array) {
    return Buffer.from(rawFrame).toString("utf-8");
  }
  if (rawFrame instanceof ArrayBuffer) {
    return Buffer.from(rawFrame).toString("utf-8");
  }
  if (ArrayBuffer.isView(rawFrame)) {
    return Buffer.from(rawFrame.buffer, rawFrame.byteOffset, rawFrame.byteLength).toString("utf-8");
  }
  throw new Error(`Unsupported WebSocket frame data type: ${typeof rawFrame}`);
}

export function decodeWxwsHttpResponse(rawFrame: unknown): DecodedWxwsHttpResponse {
  const text = frameDataToString(rawFrame);
  let parsed: Record<string, unknown>;
  try {
    parsed = JSON.parse(text) as Record<string, unknown>;
  } catch (err) {
    throw new Error(`Invalid wxws_http JSON frame: ${String(err)}`);
  }

  const httpObj = (parsed.http ?? {}) as Record<string, unknown>;
  const statusCode = typeof httpObj.statusCode === "number" ? httpObj.statusCode : 0;
  const rawHeaders = (httpObj.header ?? {}) as Record<string, unknown>;
  const headers: Record<string, string> = {};
  for (const [k, v] of Object.entries(rawHeaders)) {
    if (typeof v === "string") {
      headers[k.toLowerCase()] = v;
    } else if (v != null) {
      headers[k.toLowerCase()] = String(v);
    }
  }

  const rawContent = typeof parsed.content === "string" ? parsed.content : "";
  const encoding = typeof parsed.encoding === "string" ? parsed.encoding.toLowerCase() : "";
  const body =
    encoding === "base64" && rawContent
      ? Buffer.from(rawContent, "base64").toString("utf-8")
      : rawContent;

  const scene = typeof parsed.scene === "string" ? parsed.scene : undefined;
  const cmd = typeof parsed.cmd === "number" ? parsed.cmd : 0;
  const seq = typeof parsed.seq === "number" ? parsed.seq : 0;

  return {
    cmd,
    seq,
    statusCode,
    headers,
    body,
    scene,
    isNotifyPush: scene === "notify" || seq === 0,
  };
}

export function isNotifyWakeupFrame(decoded: DecodedWxwsHttpResponse): boolean {
  // Legacy DirectNotify(cmd=123) wakeup frames carry http.statusCode === 0.
  // Under websocket notify relay, Proxy executes the CGI HTTP request and returns
  // the real HTTP statusCode (200 / 4xx / 5xx) in http.statusCode with scene="notify".
  return decoded.isNotifyPush && decoded.statusCode === 0;
}

export function parseWsGetUpdatesBody(body: string): GetUpdatesResp {
  if (!body.trim()) {
    return { ret: 0, msgs: [] };
  }
  return parseWeixinApiJson<GetUpdatesResp>(body);
}
