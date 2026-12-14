import { describe, expect, it } from "vitest";
import {
  HOST_DOWN,
  HOST_UP,
  b64url,
  encodeHello,
  encodeIncoming,
  encodePwaPut,
  encodeReady,
  encodeReject,
  hex,
  hidB64,
  hidId,
  hidMac,
  ipBytes,
  parseHello,
  parsePwaPut,
  parseReject,
  peerId,
  rejectCloseCode,
  relayKey,
  unb64url,
  unhex,
  verifyHid,
} from "../src/proto";
import { vectors } from "./helpers";

type Fields = Record<string, string | number | boolean>;
const v8 = (name: string) => {
  const v = vectors.V8.find((x) => x.name === name);
  if (!v) throw new Error(`V8 ${name} missing`);
  return { bytes: unhex(v.bytes), f: v.fields as Fields };
};

describe("V6 relay ids", () => {
  for (const [i, v] of vectors.V6.entries()) {
    it(`entry ${i} (${v.origin})`, async () => {
      const key = await relayKey(unhex(v.relay_secret), v.origin);
      expect(hex(key)).toBe(v.relay_key);
      expect(b64url(key)).toBe(v.relay_key_b64);
      const id = await hidId(key);
      expect(hex(id)).toBe(v.hid_id);
      expect(hex(await hidMac(v.op_token, id))).toBe(v.hid_mac);
      expect(await hidB64(v.op_token, key)).toBe(v.hid_b64);
      expect(hex(unb64url(v.hid_b64)!)).toBe(v.hid);
      expect(hex((await verifyHid(v.op_token, v.hid_b64))!)).toBe(v.hid_id);
    });
  }

  it("rejects a hid with one flipped MAC bit, a wrong token or a bad shape", async () => {
    const v = vectors.V6[0];
    const raw = unb64url(v.hid_b64)!;
    raw[23] ^= 1;
    expect(await verifyHid(v.op_token, b64url(raw))).toBeNull();
    expect(await verifyHid(`${v.op_token.slice(0, -1)}A`, v.hid_b64)).toBeNull();
    expect(await verifyHid(v.op_token, v.hid_b64.slice(1))).toBeNull();
    expect(await verifyHid(v.op_token, `${v.hid_b64.slice(1)}=`)).toBeNull();
  });
});

describe("V8 relay frames", () => {
  it("HELLO", () => {
    const { bytes, f } = v8("HELLO");
    const h = parseHello(bytes)!;
    expect(hex(h.bootId)).toBe(f.boot_id);
    expect(hex(h.pwaSha)).toBe(f.pwa_sha256);
    expect(encodeHello(h)).toEqual(bytes);
    expect(parseHello(bytes.slice(1))).toBeNull();
  });

  it("READY", () => {
    expect(encodeReady(true)).toEqual(v8("READY_need_pwa").bytes);
    expect(encodeReady(false)).toEqual(v8("READY").bytes);
  });

  it("INCOMING, with the peer id derived from relay_local_key and the IP", async () => {
    const { bytes, f } = v8("INCOMING");
    const peer = await peerId(unhex(f.relay_local_key as string), unhex(f.peer_ip as string));
    expect(hex(peer)).toBe(f.peer);
    expect(b64url(unhex(f.conn_id as string))).toBe(f.conn_id_b64);
    expect(encodeIncoming(unhex(f.conn_id as string), peer, unhex(f.ch as string))).toEqual(bytes);
  });

  it("REJECT and its phone close code", () => {
    const { bytes, f } = v8("REJECT");
    const r = parseReject(bytes)!;
    expect(hex(r.connId)).toBe(f.conn_id);
    expect(r.reason).toBe(f.reason);
    expect(rejectCloseCode(r.reason)).toBe(f.close_code);
    expect(encodeReject(r)).toEqual(bytes);
  });

  it("PWA_PUT", () => {
    const { bytes, f } = v8("PWA_PUT");
    const p = parsePwaPut(bytes)!;
    expect(hex(p.pwaSha)).toBe(f.pwa_sha256);
    expect(p.csp).toBe(f.csp);
    expect(hex(p.gzip)).toBe(f.gzip);
    expect(encodePwaPut(p)).toEqual(bytes);
    expect(parsePwaPut(bytes.slice(0, 40))).toBeNull();
  });

  it("HOST_DOWN and HOST_UP", () => {
    expect(HOST_DOWN).toEqual(v8("HOST_DOWN").bytes);
    expect(HOST_UP).toEqual(v8("HOST_UP").bytes);
  });
});

describe("helpers", () => {
  it("parses IPs into the bytes the peer id hashes", () => {
    expect(hex(ipBytes("203.0.113.7"))).toBe("cb007107");
    expect(hex(ipBytes("2001:db8::1"))).toBe("20010db8000000000000000000000001");
    expect(hex(ipBytes("::ffff:203.0.113.7"))).toBe("00000000000000000000ffffcb007107");
    expect(hex(ipBytes("::"))).toBe("0".repeat(32));
    expect(ipBytes("not-an-ip")).toEqual(new TextEncoder().encode("not-an-ip"));
  });

  it("base64url is strict", () => {
    expect(unb64url("AA")).toEqual(Uint8Array.of(0));
    expect(unb64url("AB")).toBeNull();
    expect(unb64url("A")).toBeNull();
    expect(unb64url("A+")).toBeNull();
  });
});
