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
 *     "path": "/ilink/bot/getupdates",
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
/** AE Proxy DirectNotify / NotifyRelay cmd for WebSocket getupdates sessions. */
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
    const raw = JSON.parse(text);
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
      throw new Error("Expected JSON object frame");
    }
    parsed = raw as Record<string, unknown>;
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
  return decoded.isNotifyPush && decoded.statusCode === 0 && decoded.cmd === WXWS_NOTIFY_WAKEUP_CMD;
}

export function parseWsGetUpdatesBody(body: string): GetUpdatesResp {
  if (!body.trim()) {
    return { ret: 0, msgs: [] };
  }
  const parsed = parseWeixinApiJson<unknown>(body);
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error("Expected GetUpdatesResp JSON object");
  }
  return parsed as GetUpdatesResp;
}

// ---------------------------------------------------------------------------
// Monotonic cursor sequence extraction (protobuf wire decoder for GetUpdatesBuf)
//
// GetUpdatesBuf { optional bytes sync_buf = 1; optional string token = 2; }
// SyncBuf       { optional uint64 seq = 1; ... }
// ---------------------------------------------------------------------------

function readVarint(buf: Uint8Array, offset: number): { value: bigint; next: number } | undefined {
  let result = 0n;
  let shift = 0n;
  let i = offset;
  while (i < buf.length && shift < 64n) {
    const byte = buf[i++]!;
    result |= BigInt(byte & 0x7f) << shift;
    if ((byte & 0x80) === 0) {
      return { value: result, next: i };
    }
    shift += 7n;
  }
  return undefined;
}

function skipWireValue(buf: Uint8Array, wireType: number, offset: number): number | undefined {
  if (wireType === 0) {
    return readVarint(buf, offset)?.next;
  }
  if (wireType === 1) {
    return offset + 8 <= buf.length ? offset + 8 : undefined;
  }
  if (wireType === 2) {
    const len = readVarint(buf, offset);
    if (!len) return undefined;
    const end = len.next + Number(len.value);
    return end <= buf.length ? end : undefined;
  }
  if (wireType === 5) {
    return offset + 4 <= buf.length ? offset + 4 : undefined;
  }
  return undefined;
}

function extractFieldBytes(buf: Uint8Array, targetField: number): Uint8Array | undefined {
  let offset = 0;
  while (offset < buf.length) {
    const tag = readVarint(buf, offset);
    if (!tag) return undefined;
    const fieldNumber = Number(tag.value >> 3n);
    const wireType = Number(tag.value & 7n);
    if (fieldNumber === targetField && wireType === 2) {
      const len = readVarint(buf, tag.next);
      if (!len) return undefined;
      const end = len.next + Number(len.value);
      if (end > buf.length) return undefined;
      return buf.subarray(len.next, end);
    }
    const next = skipWireValue(buf, wireType, tag.next);
    if (next === undefined) return undefined;
    offset = next;
  }
  return undefined;
}

function extractFieldVarint(buf: Uint8Array, targetField: number): bigint | undefined {
  let offset = 0;
  while (offset < buf.length) {
    const tag = readVarint(buf, offset);
    if (!tag) return undefined;
    const fieldNumber = Number(tag.value >> 3n);
    const wireType = Number(tag.value & 7n);
    if (fieldNumber === targetField && wireType === 0) {
      return readVarint(buf, tag.next)?.value;
    }
    const next = skipWireValue(buf, wireType, tag.next);
    if (next === undefined) return undefined;
    offset = next;
  }
  return undefined;
}

/**
 * Extract the monotonic `SyncBuf.seq` embedded inside a base64 `get_updates_buf` cursor.
 * Returns `undefined` for empty, opaque, or non-protobuf cursors.
 */
export function extractCursorSeq(getUpdatesBuf: string | undefined): bigint | undefined {
  if (!getUpdatesBuf) return undefined;
  const raw = Buffer.from(getUpdatesBuf, "base64");
  if (raw.length === 0) return undefined;
  const syncBufBytes = extractFieldBytes(raw, 1);
  if (!syncBufBytes || syncBufBytes.length === 0) return undefined;
  return extractFieldVarint(syncBufBytes, 1);
}

/**
 * Select the monotonic cursor between `currentCursor` and `incomingCursor`.
 * Prevents out-of-order Path A / Path B responses from regressing a newer cursor backwards.
 */
export function selectMonotonicCursor(
  currentCursor: string,
  incomingCursor: string | undefined,
): string {
  if (!incomingCursor) return currentCursor;
  if (!currentCursor) return incomingCursor;
  const curSeq = extractCursorSeq(currentCursor);
  const incSeq = extractCursorSeq(incomingCursor);
  if (curSeq !== undefined && incSeq !== undefined && incSeq < curSeq) {
    return currentCursor;
  }
  return incomingCursor;
}
