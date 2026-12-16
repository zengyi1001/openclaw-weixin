import { describe, expect, it } from "vitest";

import {
  WXWS_HTTP_SUBPROTOCOL,
  WXWS_NOTIFY_WAKEUP_CMD,
  decodeWxwsHttpResponse,
  encodeWxwsHttpRequest,
  extractCursorSeq,
  isNotifyWakeupFrame,
  parseWsGetUpdatesBody,
  selectMonotonicCursor,
} from "./ws-frame-codec.js";
import { redactBody } from "../util/redact.js";

describe("ws-frame-codec (wxws_http)", () => {
  it("encodes Client -> Proxy HTTP POST request frame for wxws_http subprotocol", () => {
    expect(WXWS_HTTP_SUBPROTOCOL).toBe("wxws_http");

    const encoded = encodeWxwsHttpRequest({
      seq: 7,
      method: "POST",
      path: "/ilink/bot/getupdates",
      headers: {
        Host: "ilinkai.weixin.qq.com",
        Authorization: "Bearer tok-123",
        "Content-Type": "application/json",
      },
      body: '{"get_updates_buf":"abc"}',
    });

    const parsed = JSON.parse(encoded);
    expect(parsed).toEqual({
      seq: 7,
      http: {
        method: "POST",
        path: "/ilink/bot/getupdates",
        header: {
          Host: "ilinkai.weixin.qq.com",
          Authorization: "Bearer tok-123",
          "Content-Type": "application/json",
        },
      },
      content: '{"get_updates_buf":"abc"}',
    });
  });

  it("decodes Proxy -> Client plain JSON response frame", () => {
    const raw = JSON.stringify({
      cmd: 0,
      seq: 7,
      http: {
        statusCode: 200,
        header: {
          "Content-Type": "application/json",
          Sync_Relay_Buffer: "YmFzZTY0",
        },
      },
      content: '{"ret":0,"msgs":[],"get_updates_buf":"cur1"}',
    });

    const decoded = decodeWxwsHttpResponse(raw);
    expect(decoded.statusCode).toBe(200);
    expect(decoded.seq).toBe(7);
    expect(decoded.isNotifyPush).toBe(false);
    expect(decoded.headers["sync_relay_buffer"]).toBe("YmFzZTY0");
    expect(decoded.body).toBe('{"ret":0,"msgs":[],"get_updates_buf":"cur1"}');
  });

  it("decodes base64-encoded notify push frame (Path A)", () => {
    const innerBody =
      '{"ret":0,"msgs":[{"message_id":9007199254740993123}],"get_updates_buf":"cur2"}';
    const raw = JSON.stringify({
      cmd: 123,
      seq: 0,
      scene: "notify",
      encoding: "base64",
      http: { statusCode: 200, header: {} },
      content: Buffer.from(innerBody, "utf-8").toString("base64"),
    });

    const decoded = decodeWxwsHttpResponse(raw);
    expect(decoded.isNotifyPush).toBe(true);
    expect(isNotifyWakeupFrame(decoded)).toBe(false);
    expect(decoded.scene).toBe("notify");
    expect(decoded.body).toBe(innerBody);

    const resp = parseWsGetUpdatesBody(decoded.body);
    expect(resp.ret).toBe(0);
    expect(resp.get_updates_buf).toBe("cur2");
    // 64-bit integer precision preserved as string when > 15 digits
    expect(String(resp.msgs?.[0]?.message_id)).toBe("9007199254740993123");
  });

  it("identifies gateway DirectNotify(cmd=123, statusCode=0) wakeup push frame", () => {
    const raw = JSON.stringify({
      cmd: WXWS_NOTIFY_WAKEUP_CMD,
      seq: 0,
      scene: "notify",
      encoding: "base64",
      http: { statusCode: 0, header: {} },
      content: "YQ==",
    });

    const decoded = decodeWxwsHttpResponse(raw);
    expect(decoded.isNotifyPush).toBe(true);
    expect(decoded.cmd).toBe(123);
    expect(decoded.statusCode).toBe(0);
    expect(decoded.body).toBe("a");
    expect(isNotifyWakeupFrame(decoded)).toBe(true);
  });

  it("does not misclassify NotifyRelay HTTP 500 error frame (cmd=123, statusCode=500) as wakeup", () => {
    const raw = JSON.stringify({
      cmd: WXWS_NOTIFY_WAKEUP_CMD,
      seq: 555,
      scene: "notify",
      encoding: "base64",
      http: { statusCode: 500, header: {} },
      content: Buffer.from("internal error", "utf-8").toString("base64"),
    });

    const decoded = decodeWxwsHttpResponse(raw);
    expect(decoded.isNotifyPush).toBe(true);
    expect(decoded.cmd).toBe(123);
    expect(decoded.seq).toBe(555);
    expect(decoded.statusCode).toBe(500);
    expect(isNotifyWakeupFrame(decoded)).toBe(false);
  });

  it("throws on malformed JSON frame", () => {
    expect(() => decodeWxwsHttpResponse("{not-json")).toThrow(/Invalid wxws_http JSON frame/);
    expect(() => decodeWxwsHttpResponse("null")).toThrow(/Invalid wxws_http JSON frame/);
  });

  it("rejects non-object GetUpdatesResp JSON bodies such as null", () => {
    expect(() => parseWsGetUpdatesBody("null")).toThrow(/Expected GetUpdatesResp JSON object/);
    expect(() => parseWsGetUpdatesBody("[]")).toThrow(/Expected GetUpdatesResp JSON object/);
  });

  it("enforces strict cmd=123 for wakeup frames", () => {
    const decoded = decodeWxwsHttpResponse(
      JSON.stringify({
        cmd: 999,
        seq: 0,
        scene: "notify",
        http: { statusCode: 0, header: {} },
        content: "",
      }),
    );
    expect(isNotifyWakeupFrame(decoded)).toBe(false);
  });

  it("extracts SyncBuf.seq from GetUpdatesBuf and prevents cursor regression", () => {
    // Helper to encode GetUpdatesBuf { field 1: SyncBuf { field 1: seq }, field 2: token }
    const makeBuf = (seq: number, token = "tok"): string => {
      const syncBuf = Buffer.from([0x08, seq]);
      const tokBuf = Buffer.from(token, "utf-8");
      return Buffer.concat([
        Buffer.from([0x0a, syncBuf.length]),
        syncBuf,
        Buffer.from([0x12, tokBuf.length]),
        tokBuf,
      ]).toString("base64");
    };
    const c20 = makeBuf(20);
    const c40 = makeBuf(40);
    expect(extractCursorSeq(c20)).toBe(20n);
    expect(extractCursorSeq(c40)).toBe(40n);
    expect(selectMonotonicCursor(c20, c40)).toBe(c40);
    // Out-of-order stale cursor must NEVER regress a newer cursor backwards
    expect(selectMonotonicCursor(c40, c20)).toBe(c40);
    expect(selectMonotonicCursor(c40, "")).toBe(c40);
  });

  it("redacts get_updates_buf in logged JSON bodies", () => {
    const logged = redactBody(
      '{"ret":0,"get_updates_buf":"secret-base64-containing-token","msgs":[]}',
    );
    expect(logged).toContain('"get_updates_buf":"<redacted>"');
    expect(logged).not.toContain("secret-base64-containing-token");
  });

  it("decodes Uint8Array, ArrayBuffer, and DataView frames, handles empty body, and rejects unsupported types", () => {
    const json = JSON.stringify({
      cmd: 0,
      seq: 3,
      http: { statusCode: 200, header: { "X-Num": 42 } },
      content: "",
    });
    const bytes = new TextEncoder().encode(json);
    expect(decodeWxwsHttpResponse(bytes).headers["x-num"]).toBe("42");
    expect(decodeWxwsHttpResponse(bytes.buffer).seq).toBe(3);
    expect(decodeWxwsHttpResponse(new DataView(bytes.buffer)).statusCode).toBe(200);
    expect(parseWsGetUpdatesBody("   ")).toEqual({ ret: 0, msgs: [] });
    expect(() => decodeWxwsHttpResponse(12345)).toThrow(/Unsupported WebSocket frame data type/);
  });

  it("handles protobuf wire types (fixed64/fixed32/varint) and rejects malformed/overflowing varints", () => {
    // SyncBuf with unknown fixed64 (field 2, wire 1), fixed32 (field 3, wire 5), then seq=9 (field 1, wire 0)
    const syncBuf = Buffer.concat([
      Buffer.from([0x11, 1, 2, 3, 4, 5, 6, 7, 8]),
      Buffer.from([0x1d, 1, 2, 3, 4]),
      Buffer.from([0x08, 9]),
    ]);
    const wrapped = Buffer.concat([Buffer.from([0x0a, syncBuf.length]), syncBuf]).toString(
      "base64",
    );
    expect(extractCursorSeq(wrapped)).toBe(9n);

    // 10th byte > 0x01 overflows uint64 -> returns undefined
    const overflowSync = Buffer.from([
      0x08, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02,
    ]);
    const overflowWrapped = Buffer.concat([
      Buffer.from([0x0a, overflowSync.length]),
      overflowSync,
    ]).toString("base64");
    expect(extractCursorSeq(overflowWrapped)).toBeUndefined();
    expect(extractCursorSeq("")).toBeUndefined();
    expect(extractCursorSeq("not!valid!base64")).toBeUndefined();

    // Unsupported wire type (3 = start group), truncated length-delimited field, and unknown-only fields
    expect(extractCursorSeq(Buffer.from([0x0b]).toString("base64"))).toBeUndefined();
    expect(extractCursorSeq(Buffer.from([0x0a, 0x05, 0x01]).toString("base64"))).toBeUndefined();
    expect(extractCursorSeq(Buffer.from([0x18, 0x01]).toString("base64"))).toBeUndefined();
    expect(selectMonotonicCursor("", "incoming")).toBe("incoming");
    expect(selectMonotonicCursor("current", undefined)).toBe("current");
  });

  it("handles optional query on encodeWxwsHttpRequest and omits nullish headers on decode", () => {
    const encoded = encodeWxwsHttpRequest({
      seq: 2,
      method: "GET",
      path: "/ilink/bot/getupdates",
      query: "a=1",
      headers: { Host: "example.com" },
      body: "",
    });
    expect(JSON.parse(encoded).http.query).toBe("a=1");

    const decoded = decodeWxwsHttpResponse(
      JSON.stringify({
        http: { header: { "X-Null": null, "X-Str": "ok" } },
      }),
    );
    expect(decoded.headers).toEqual({ "x-str": "ok" });
    expect(decoded.statusCode).toBe(0);
    expect(decoded.seq).toBe(0);
  });
});
