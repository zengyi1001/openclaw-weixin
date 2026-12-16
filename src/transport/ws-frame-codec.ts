import { parseWeixinApiJson } from "../api/api.js";
import type { GetUpdatesResp } from "../api/types.js";

/**
 * WebSocket gateway `wxws_http` subprotocol codec.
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
/** WebSocket gateway DirectNotify / NotifyRelay cmd for getupdates sessions. */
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

  // Business NotifyRelay pushes MUST carry scene === "notify".
  // Only legacy DirectNotify wakeup frames (statusCode === 0, cmd === 123, seq === 0) may omit scene.
  const isLegacyWakeup = seq === 0 && statusCode === 0 && cmd === WXWS_NOTIFY_WAKEUP_CMD;

  return {
    cmd,
    seq,
    statusCode,
    headers,
    body,
    scene,
    isNotifyPush: scene === "notify" || isLegacyWakeup,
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
// Monotonic cursor sequence & token extraction (strict protobuf wire decoder)
//
// GetUpdatesBuf { optional bytes sync_buf = 1; optional string token = 2; }
// SyncBuf       { optional uint64 seq = 1; ... }
// ---------------------------------------------------------------------------

const STRICT_BASE64_RE = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;

function readVarint64(
  buf: Uint8Array,
  offset: number,
): { value: bigint; next: number } | undefined {
  let result = 0n;
  let shift = 0n;
  let i = offset;
  let bytesRead = 0;
  while (i < buf.length && bytesRead < 10) {
    const byte = buf[i++]!;
    bytesRead += 1;
    // 10th byte of a valid uint64 varint can only carry bit 63 (0x00 or 0x01) with continuation bit 0.
    if (bytesRead === 10 && byte > 0x01) {
      return undefined;
    }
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
    return readVarint64(buf, offset)?.next;
  }
  if (wireType === 1) {
    return offset + 8 <= buf.length ? offset + 8 : undefined;
  }
  if (wireType === 2) {
    const len = readVarint64(buf, offset);
    if (!len || len.value > BigInt(buf.length - len.next)) return undefined;
    return len.next + Number(len.value);
  }
  if (wireType === 5) {
    return offset + 4 <= buf.length ? offset + 4 : undefined;
  }
  return undefined;
}

// Per protobuf wire spec, repeated occurrences of singular fields take the LAST value,
// and the entire buffer must parse cleanly to the end.
function extractLastFieldBytes(buf: Uint8Array, targetField: number): Uint8Array | undefined {
  let offset = 0;
  let found: Uint8Array | undefined;
  while (offset < buf.length) {
    const tag = readVarint64(buf, offset);
    if (!tag || tag.value === 0n) return undefined;
    const fieldNumber = Number(tag.value >> 3n);
    const wireType = Number(tag.value & 7n);
    if (fieldNumber === targetField && wireType === 2) {
      const len = readVarint64(buf, tag.next);
      if (!len || len.value > BigInt(buf.length - len.next)) return undefined;
      const end = len.next + Number(len.value);
      found = buf.subarray(len.next, end);
      offset = end;
      continue;
    }
    const next = skipWireValue(buf, wireType, tag.next);
    if (next === undefined) return undefined;
    offset = next;
  }
  return found;
}

function extractLastFieldVarint(buf: Uint8Array, targetField: number): bigint | undefined {
  let offset = 0;
  let found: bigint | undefined;
  while (offset < buf.length) {
    const tag = readVarint64(buf, offset);
    if (!tag || tag.value === 0n) return undefined;
    const fieldNumber = Number(tag.value >> 3n);
    const wireType = Number(tag.value & 7n);
    if (fieldNumber === targetField && wireType === 0) {
      const val = readVarint64(buf, tag.next);
      if (!val) return undefined;
      found = val.value;
      offset = val.next;
      continue;
    }
    const next = skipWireValue(buf, wireType, tag.next);
    if (next === undefined) return undefined;
    offset = next;
  }
  return found;
}

export interface CursorMeta {
  seq?: bigint;
  token?: string;
}

/**
 * Decode `SyncBuf.seq` and `GetUpdatesBuf.token` from a base64 `get_updates_buf` cursor.
 * Returns `undefined` when the string is empty, not valid base64, or not valid protobuf.
 */
export function extractCursorMeta(getUpdatesBuf: string | undefined): CursorMeta | undefined {
  if (!getUpdatesBuf || !STRICT_BASE64_RE.test(getUpdatesBuf)) return undefined;
  const raw = Buffer.from(getUpdatesBuf, "base64");
  if (raw.length === 0) return undefined;

  const syncBufBytes = extractLastFieldBytes(raw, 1);
  const tokenBytes = extractLastFieldBytes(raw, 2);
  if (syncBufBytes === undefined && tokenBytes === undefined) {
    return undefined;
  }

  let seq: bigint | undefined;
  if (syncBufBytes && syncBufBytes.length > 0) {
    seq = extractLastFieldVarint(syncBufBytes, 1);
  }
  const token =
    tokenBytes && tokenBytes.length > 0 ? Buffer.from(tokenBytes).toString("utf-8") : undefined;
  if (seq === undefined && token === undefined) {
    return undefined;
  }
  return { seq, token };
}

/**
 * Extract the monotonic `SyncBuf.seq` embedded inside a base64 `get_updates_buf` cursor.
 * Returns `undefined` for empty, opaque, or non-protobuf cursors.
 */
export function extractCursorSeq(getUpdatesBuf: string | undefined): bigint | undefined {
  return extractCursorMeta(getUpdatesBuf)?.seq;
}

/**
 * Select the monotonic cursor between `currentCursor` and `incomingCursor`.
 * - Prevents out-of-order Path A / Path B responses from regressing a newer cursor backwards
 *   within the same credential generation.
 * - Allows cursor reset when the embedded credential token rotates (e.g. same-account re-login).
 * - Never lets a malformed/unparseable incoming cursor overwrite a valid protobuf cursor.
 */
export function selectMonotonicCursor(
  currentCursor: string,
  incomingCursor: string | undefined,
): string {
  if (!incomingCursor) return currentCursor;
  if (!currentCursor) return incomingCursor;

  const curMeta = extractCursorMeta(currentCursor);
  const incMeta = extractCursorMeta(incomingCursor);

  // Protect a valid protobuf cursor from being overwritten by a corrupt/incomplete payload
  // (including one with valid token bytes but missing or corrupt sync_buf).
  if (curMeta?.seq !== undefined && incMeta?.seq === undefined) {
    return currentCursor;
  }

  // Token rotation (same account re-logged in with a fresh bot token, or legacy cursor without token)
  // starts a new cursor baseline.
  if (incMeta?.token && curMeta?.token !== incMeta.token) {
    return incomingCursor;
  }

  if (curMeta?.seq !== undefined && incMeta?.seq !== undefined && incMeta.seq < curMeta.seq) {
    return currentCursor;
  }
  return incomingCursor;
}
