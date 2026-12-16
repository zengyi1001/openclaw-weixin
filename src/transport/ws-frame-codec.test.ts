import { describe, expect, it } from "vitest";

import {
  WXWS_HTTP_SUBPROTOCOL,
  WXWS_NOTIFY_WAKEUP_CMD,
  decodeWxwsHttpResponse,
  encodeWxwsHttpRequest,
  isNotifyWakeupFrame,
  parseWsGetUpdatesBody,
} from "./ws-frame-codec.js";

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

  it("identifies AE Proxy DirectNotify(cmd=123, statusCode=0) wakeup push frame", () => {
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
  });
});
