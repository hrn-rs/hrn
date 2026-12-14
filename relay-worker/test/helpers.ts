import { SELF } from "cloudflare:test";
import { expect } from "vitest";
import vectors from "../../crates/edge/e2ee/tests/vectors/pq-e2ee-v1.json";
import { b64url, encodeHello, hidB64, unhex } from "../src/proto";

export { vectors };

export const TOKEN = vectors.V6[0].op_token;
export const ORIGIN = "https://relay.example.net";
export const CH = unhex(vectors.V8.find((v) => v.name === "INCOMING")!.fields.ch as string);

export type Msg = string | ArrayBuffer;

export class Sock {
  readonly ws: WebSocket;
  private queue: Msg[] = [];
  private waiters: ((m: Msg) => void)[] = [];
  closed: Promise<{ code: number; reason: string }>;
  isClosed = false;

  constructor(ws: WebSocket) {
    this.ws = ws;
    ws.binaryType = "arraybuffer";
    ws.accept();
    ws.addEventListener("message", (e) => {
      const w = this.waiters.shift();
      if (w) w(e.data as Msg);
      else this.queue.push(e.data as Msg);
    });
    this.closed = new Promise((resolve) => {
      ws.addEventListener("close", (e) => {
        this.isClosed = true;
        resolve({ code: e.code, reason: e.reason });
      });
    });
  }

  next(ms = 2000): Promise<Msg> {
    const m = this.queue.shift();
    if (m !== undefined) return Promise.resolve(m);
    return new Promise((resolve, reject) => {
      const t = setTimeout(() => reject(new Error("no message")), ms);
      this.waiters.push((x) => {
        clearTimeout(t);
        resolve(x);
      });
    });
  }

  async nextBytes(ms?: number): Promise<Uint8Array> {
    const m = await this.next(ms);
    expect(typeof m).not.toBe("string");
    return new Uint8Array(m as ArrayBuffer);
  }

  /** Resolves true when nothing arrives within `ms`. */
  async silent(ms = 100): Promise<boolean> {
    if (this.queue.length) return false;
    await new Promise((r) => setTimeout(r, ms));
    return this.queue.length === 0;
  }

  async closeCode(ms = 2000): Promise<number> {
    const t = new Promise<never>((_, reject) => setTimeout(() => reject(new Error("not closed")), ms));
    return (await Promise.race([this.closed, t])).code;
  }

  send(m: Msg | Uint8Array): void {
    this.ws.send(m);
  }
}

export interface RoomId {
  hid: string;
  key: string;
}

export async function newRoom(): Promise<RoomId> {
  const key = crypto.getRandomValues(new Uint8Array(32));
  return { hid: await hidB64(TOKEN, key), key: b64url(key) };
}

export function fetchRelay(path: string, init: RequestInit = {}): Promise<Response> {
  return SELF.fetch(`${ORIGIN}${path}`, init);
}

export async function upgrade(path: string, headers: Record<string, string> = {}): Promise<Response> {
  return fetchRelay(path, { headers: { upgrade: "websocket", ...headers } });
}

export async function open(path: string, headers: Record<string, string> = {}): Promise<Sock> {
  const res = await upgrade(path, headers);
  expect(res.status).toBe(101);
  return new Sock(res.webSocket!);
}

export function ownerHeaders(room: RoomId, token = TOKEN): Record<string, string> {
  return { authorization: `Bearer ${token}`, "x-hrn-relay-key": room.key };
}

export function phone(room: RoomId, ip = "203.0.113.7"): Promise<Sock> {
  return open(`/h/${room.hid}/ws/c`, { "cf-connecting-ip": ip });
}

export function bootId(n: number): Uint8Array {
  return new Uint8Array(16).fill(n);
}

export const PWA_SHA_NONE = new Uint8Array(32);

/** Opens a control socket and completes HELLO; returns the socket and READY's need_pwa. */
export async function host(
  room: RoomId,
  boot: Uint8Array = bootId(1),
  pwaSha: Uint8Array = PWA_SHA_NONE,
): Promise<{ sock: Sock; needPwa: boolean }> {
  const sock = await open(`/h/${room.hid}/ws/host`, ownerHeaders(room));
  sock.send(encodeHello({ bootId: boot, pwaSha }));
  const ready = await sock.nextBytes();
  expect(ready.length).toBe(2);
  expect(ready[0]).toBe(0x81);
  return { sock, needPwa: ready[1] === 1 };
}

export function pipe(room: RoomId, cid: string): Promise<Sock> {
  return open(`/h/${room.hid}/ws/pipe/${cid}`, ownerHeaders(room));
}

/** Sends a CH from `p` and returns the INCOMING the host sees, split into fields. */
export async function admit(p: Sock, h: Sock): Promise<{ cid: string; peer: Uint8Array; ch: Uint8Array }> {
  p.send(CH);
  const inc = await h.nextBytes();
  expect(inc[0]).toBe(0x82);
  expect(inc.length).toBe(1 + 16 + 8 + 1235);
  return { cid: b64url(inc.slice(1, 17)), peer: inc.slice(17, 25), ch: inc.slice(25) };
}

/** Full admission and bridge; returns the pipe socket after SH reached the phone. */
export async function bridge(room: RoomId, p: Sock, h: Sock): Promise<Sock> {
  const { cid } = await admit(p, h);
  const pp = await pipe(room, cid);
  const sh = new Uint8Array(1153).fill(2);
  pp.send(sh);
  expect(await p.nextBytes()).toEqual(sh);
  return pp;
}
