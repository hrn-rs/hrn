// Relay v2 wire format and identity (spec sections 5.1, 5.3, 4.7).

export const HID_ID_LEN = 16;
export const HID_MAC_LEN = 8;
export const HID_B64_LEN = 32;
export const CONN_ID_LEN = 16;
export const CONN_ID_B64_LEN = 22;
export const PEER_LEN = 8;
export const BOOT_ID_LEN = 16;
export const SHA_LEN = 32;
export const CH_LEN = 1235;
export const CH_TYPE = 0x01;

export const PHONE_FRAME_MAX = 65_600;
export const CONTROL_FRAME_MAX = 524_288;

export const MAX_WAITING = 16;
export const MAX_PENDING = 8;
export const MAX_BRIDGED = 64;
export const MAX_PHONES_PER_IP = 8;
export const MAX_PHONE_SOCKETS = MAX_BRIDGED + MAX_PENDING + MAX_WAITING + 16;

export const STRIKES_PER_WINDOW = 5;
export const STRIKE_WINDOW_MS = 60_000;
export const STRIKE_BAN_MS = 600_000;
export const STRIKE_LRU = 4096;

export const OPEN_DEADLINE_MS = 5_000;
export const PENDING_DEADLINE_MS = 10_000;

export const OP_HELLO = 0x01;
export const OP_PWA_PUT = 0x02;
export const OP_REJECT = 0x03;
export const OP_READY = 0x81;
export const OP_INCOMING = 0x82;
export const OP_HOST_DOWN = 0xf1;
export const OP_HOST_UP = 0xf2;

export const HELLO_LEN = 1 + BOOT_ID_LEN + SHA_LEN;
export const REJECT_LEN = 1 + CONN_ID_LEN + 1;

export const CLOSE = {
  NORMAL: 1000,
  PROTOCOL: 4400,
  AUTH: 4401,
  REJECTED: 4403,
  UNKNOWN: 4404,
  TIMEOUT: 4408,
  REPLACED: 4409,
  PARTNER_GONE: 4410,
  TOO_LARGE: 4413,
  VERSION: 4426,
  LIMIT: 4429,
  HOST_RESTARTED: 4502,
  OVERFLOW: 4507,
} as const;

const REJECT_CLOSE: Record<number, number> = {
  1: CLOSE.REJECTED,
  2: CLOSE.PROTOCOL,
  3: CLOSE.LIMIT,
  4: CLOSE.VERSION,
  5: CLOSE.REPLACED,
};

/** Phone close code for a host REJECT reason; unknown reasons read as UNKNOWN_KEY. */
export function rejectCloseCode(reason: number): number {
  return REJECT_CLOSE[reason] ?? CLOSE.REJECTED;
}

/** BUSY and DUPLICATE are the host's own load, so a well-behaved phone retrying them is no strike. */
export function rejectStrikes(reason: number): boolean {
  return reason !== 3 && reason !== 5;
}

/** Bridge partner close: 1000 stays 1000, everything else is 4410. */
export function partnerCloseCode(code: number): number {
  return code === CLOSE.NORMAL ? CLOSE.NORMAL : CLOSE.PARTNER_GONE;
}

const LABEL_RELAY_KEY = "hrn/v1 relay key";
const LABEL_HID = "hrn/v1 hid";
const LABEL_HID_MAC = "hrn/v1 hid mac";
const LABEL_LOCAL_KEY = "hrn/v1 relay local key";

const enc = new TextEncoder();

export function concat(...parts: Uint8Array[]): Uint8Array {
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
  let off = 0;
  for (const p of parts) {
    out.set(p, off);
    off += p.length;
  }
  return out;
}

export function hex(b: Uint8Array): string {
  let s = "";
  for (const x of b) s += x.toString(16).padStart(2, "0");
  return s;
}

export function unhex(s: string): Uint8Array {
  const out = new Uint8Array(s.length / 2);
  for (let i = 0; i < out.length; i++) out[i] = parseInt(s.slice(i * 2, i * 2 + 2), 16);
  return out;
}

const B64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

export function b64url(b: Uint8Array): string {
  let s = "";
  for (let i = 0; i < b.length; i += 3) {
    const n = (b[i] << 16) | ((b[i + 1] ?? 0) << 8) | (b[i + 2] ?? 0);
    const chars = i + 2 < b.length ? 4 : i + 1 < b.length ? 3 : 2;
    for (let j = 0; j < chars; j++) s += B64[(n >> (18 - 6 * j)) & 63];
  }
  return s;
}

/** Strict unpadded base64url: returns null on any non-canonical input. */
export function unb64url(s: string): Uint8Array | null {
  if (s.length % 4 === 1) return null;
  const out = new Uint8Array(Math.floor((s.length * 3) / 4));
  let bits = 0;
  let acc = 0;
  let o = 0;
  for (const c of s) {
    const v = B64.indexOf(c);
    if (v < 0) return null;
    acc = (acc << 6) | v;
    bits += 6;
    if (bits >= 8) {
      bits -= 8;
      out[o++] = (acc >> bits) & 0xff;
    }
  }
  if (bits > 0 && (acc & ((1 << bits) - 1)) !== 0) return null;
  return out;
}

export function ctEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  let d = 0;
  for (let i = 0; i < a.length; i++) d |= a[i] ^ b[i];
  return d === 0;
}

export async function hmac(key: Uint8Array, ...msg: Uint8Array[]): Promise<Uint8Array> {
  const k = await crypto.subtle.importKey("raw", key, { name: "HMAC", hash: "SHA-256" }, false, [
    "sign",
  ]);
  return new Uint8Array(await crypto.subtle.sign("HMAC", k, concat(...msg)));
}

export async function sha256(...msg: Uint8Array[]): Promise<Uint8Array> {
  return new Uint8Array(await crypto.subtle.digest("SHA-256", concat(...msg)));
}

/** `HMAC(relay_secret, "hrn/v1 relay key" || lowercase origin)`; the daemon side, kept for V6 parity. */
export function relayKey(relaySecret: Uint8Array, origin: string): Promise<Uint8Array> {
  return hmac(relaySecret, enc.encode(LABEL_RELAY_KEY), enc.encode(origin.toLowerCase()));
}

export async function hidId(relayKeyBytes: Uint8Array): Promise<Uint8Array> {
  return (await sha256(enc.encode(LABEL_HID), relayKeyBytes)).slice(0, HID_ID_LEN);
}

/** The op_token's ASCII bytes are the HMAC key. */
export async function hidMac(opToken: string, id: Uint8Array): Promise<Uint8Array> {
  return (await hmac(enc.encode(opToken), enc.encode(LABEL_HID_MAC), id)).slice(0, HID_MAC_LEN);
}

export async function hidB64(opToken: string, relayKeyBytes: Uint8Array): Promise<string> {
  const id = await hidId(relayKeyBytes);
  return b64url(concat(id, await hidMac(opToken, id)));
}

/** Stateless admission: the hid_id when the path hid carries a valid MAC, else null. */
export async function verifyHid(opToken: string, hidPath: string): Promise<Uint8Array | null> {
  if (hidPath.length !== HID_B64_LEN) return null;
  const raw = unb64url(hidPath);
  if (!raw || raw.length !== HID_ID_LEN + HID_MAC_LEN) return null;
  const id = raw.slice(0, HID_ID_LEN);
  const want = await hidMac(opToken, id);
  return ctEqual(want, raw.slice(HID_ID_LEN)) ? id : null;
}

export async function relayKeyMatches(id: Uint8Array, relayKeyBytes: Uint8Array): Promise<boolean> {
  return ctEqual(await hidId(relayKeyBytes), id);
}

/** `relay_local_key` for the INCOMING peer id. The Worker has no other per-relay secret, so it derives one from the token. */
export function localKey(opToken: string): Promise<Uint8Array> {
  return hmac(enc.encode(opToken), enc.encode(LABEL_LOCAL_KEY));
}

export async function peerId(local: Uint8Array, ip: Uint8Array): Promise<Uint8Array> {
  return (await hmac(local, ip)).slice(0, PEER_LEN);
}

/** IPv4 -> 4 bytes, IPv6 -> 16 bytes, anything else -> its UTF-8 bytes. */
export function ipBytes(ip: string): Uint8Array {
  const v4 = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(ip);
  if (v4) {
    const parts = v4.slice(1).map(Number);
    if (parts.every((p) => p <= 255)) return Uint8Array.from(parts);
  }
  const v6 = parseIpv6(ip);
  return v6 ?? enc.encode(ip);
}

/**
 * The bytes a client is keyed by for peer ids and rate limits. IPv6 keeps its /64, since one
 * subscriber usually holds a whole /64; IPv4-mapped IPv6 reads as plain IPv4.
 */
export function clientKey(ip: string): Uint8Array {
  const b = ipBytes(ip);
  if (b.length !== 16) return b;
  if (b.subarray(0, 10).every((x) => x === 0) && b[10] === 0xff && b[11] === 0xff) return b.slice(12);
  const out = new Uint8Array(16);
  out.set(b.subarray(0, 8));
  return out;
}

/** `clientKey` as text, for the RL binding. */
export function clientLabel(ip: string): string {
  const k = clientKey(ip);
  if (k.length === 4) return k.join(".");
  if (k.length === 16) return `${hex(k.subarray(0, 8))}::/64`;
  return ip;
}

function parseIpv6(ip: string): Uint8Array | null {
  if (!ip.includes(":")) return null;
  let s = ip;
  const v4 = /:(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(s);
  if (v4) {
    const p = v4.slice(1).map(Number);
    if (p.some((x) => x > 255)) return null;
    const w = (a: number, b: number) => ((a << 8) | b).toString(16);
    s = `${s.slice(0, v4.index)}:${w(p[0], p[1])}:${w(p[2], p[3])}`;
  }
  const halves = s.split("::");
  if (halves.length > 2) return null;
  const words = (h: string) => (h === "" ? [] : h.split(":"));
  const head = words(halves[0]);
  const rest = halves.length === 2 ? words(halves[1]) : [];
  const total = head.length + rest.length;
  if (halves.length === 1 ? total !== 8 : total > 7) return null;
  const groups: number[] = [];
  for (const w of [...head, ...Array<string>(8 - total).fill("0"), ...rest]) {
    if (!/^[0-9a-fA-F]{1,4}$/.test(w)) return null;
    groups.push(parseInt(w, 16));
  }
  const out = new Uint8Array(16);
  groups.forEach((g, i) => {
    out[i * 2] = g >> 8;
    out[i * 2 + 1] = g & 0xff;
  });
  return out;
}

export interface Hello {
  bootId: Uint8Array;
  pwaSha: Uint8Array;
}

export function parseHello(b: Uint8Array): Hello | null {
  if (b.length !== HELLO_LEN || b[0] !== OP_HELLO) return null;
  return { bootId: b.slice(1, 1 + BOOT_ID_LEN), pwaSha: b.slice(1 + BOOT_ID_LEN) };
}

export function encodeHello(h: Hello): Uint8Array {
  return concat(Uint8Array.of(OP_HELLO), h.bootId, h.pwaSha);
}

export function encodeReady(needPwa: boolean): Uint8Array {
  return Uint8Array.of(OP_READY, needPwa ? 1 : 0);
}

export function encodeIncoming(connId: Uint8Array, peer: Uint8Array, ch: Uint8Array): Uint8Array {
  return concat(Uint8Array.of(OP_INCOMING), connId, peer, ch);
}

export interface Reject {
  connId: Uint8Array;
  reason: number;
}

export function parseReject(b: Uint8Array): Reject | null {
  if (b.length !== REJECT_LEN || b[0] !== OP_REJECT) return null;
  return { connId: b.slice(1, 1 + CONN_ID_LEN), reason: b[1 + CONN_ID_LEN] };
}

export function encodeReject(r: Reject): Uint8Array {
  return concat(Uint8Array.of(OP_REJECT), r.connId, Uint8Array.of(r.reason));
}

export interface PwaPut {
  pwaSha: Uint8Array;
  csp: string;
  gzip: Uint8Array;
}

export function parsePwaPut(b: Uint8Array): PwaPut | null {
  const head = 1 + SHA_LEN + 2;
  if (b.length < head || b[0] !== OP_PWA_PUT) return null;
  const cspLen = (b[1 + SHA_LEN] << 8) | b[2 + SHA_LEN];
  if (head + cspLen > b.length) return null;
  let csp: string;
  try {
    csp = new TextDecoder("utf-8", { fatal: true, ignoreBOM: false }).decode(b.subarray(head, head + cspLen));
  } catch {
    return null;
  }
  return { pwaSha: b.slice(1, 1 + SHA_LEN), csp, gzip: b.slice(head + cspLen) };
}

export function encodePwaPut(p: PwaPut): Uint8Array {
  const csp = enc.encode(p.csp);
  return concat(Uint8Array.of(OP_PWA_PUT), p.pwaSha, Uint8Array.of(csp.length >> 8, csp.length & 0xff), csp, p.gzip);
}

export const HOST_DOWN = Uint8Array.of(OP_HOST_DOWN);
export const HOST_UP = Uint8Array.of(OP_HOST_UP);
