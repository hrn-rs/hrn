// One room per hid (spec 6.2). Every bit of state that matters is a socket tag, a socket attachment
// or the pwa row, so the object can hibernate at any point. Reject strikes live in memory only and
// are lost on hibernation, which needs 10 s without traffic, so they hold while a peer is busy.
// The only alarm is a cleanup for phones stuck in open or pending; an idle room has none.

import { DurableObject } from "cloudflare:workers";
import type { Env } from "./index";
import {
  CH_LEN,
  CH_TYPE,
  CLOSE,
  CONN_ID_LEN,
  CONTROL_FRAME_MAX,
  HOST_DOWN,
  HOST_UP,
  MAX_BRIDGED,
  MAX_PENDING,
  MAX_PHONE_SOCKETS,
  MAX_PHONES_PER_IP,
  MAX_WAITING,
  OPEN_DEADLINE_MS,
  OP_HELLO,
  OP_PWA_PUT,
  OP_REJECT,
  PENDING_DEADLINE_MS,
  PHONE_FRAME_MAX,
  STRIKE_BAN_MS,
  STRIKE_LRU,
  STRIKE_WINDOW_MS,
  STRIKES_PER_WINDOW,
  b64url,
  encodeIncoming,
  encodeReady,
  hex,
  parseHello,
  parsePwaPut,
  parseReject,
  partnerCloseCode,
  rejectCloseCode,
  rejectStrikes,
  sha256,
  unb64url,
  unhex,
} from "./proto";

type PhoneState = "open" | "waiting" | "pending" | "bridged";

interface PhoneAtt {
  r: "c";
  st: PhoneState;
  cid: string;
  peer: string;
  ts: number;
  boot: string | null;
}

interface HostAtt {
  r: "h";
  boot: string | null;
}

interface PipeAtt {
  r: "p";
  cid: string;
  boot: string | null;
}

type Att = PhoneAtt | HostAtt | PipeAtt;

const att = (ws: WebSocket) => ws.deserializeAttachment() as Att;

function close(ws: WebSocket, code: number, reason = ""): void {
  try {
    ws.close(code, reason);
  } catch {
    // already closed
  }
}

interface Strike {
  n: number;
  since: number;
  until: number;
}

function deadline(a: PhoneAtt): number | null {
  if (a.st === "open") return a.ts + OPEN_DEADLINE_MS;
  if (a.st === "pending") return a.ts + PENDING_DEADLINE_MS;
  return null;
}

function tooMany(): Response {
  return new Response("too many connections", { status: 429 });
}

function size(msg: string | ArrayBuffer): number {
  return typeof msg === "string" ? new TextEncoder().encode(msg).length : msg.byteLength;
}

export class Room extends DurableObject<Env> {
  private readonly strikes = new Map<string, Strike>();

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS pwa(sha TEXT PRIMARY KEY, csp TEXT, gz BLOB)");
  }

  async fetch(req: Request): Promise<Response> {
    const [, kind, arg] = new URL(req.url).pathname.split("/");
    switch (kind) {
      case "pwa":
        return this.servePwa();
      case "host":
        return this.acceptHost();
      case "pipe":
        return this.acceptPipe(arg);
      case "phone":
        return this.acceptPhone(arg);
      default:
        return new Response("not found", { status: 404 });
    }
  }

  // Raw gzip plus metadata; the front builds the page response and caches it.
  private servePwa(): Response {
    const row = this.ctx.storage.sql
      .exec<{ sha: string; csp: string; gz: ArrayBuffer }>("SELECT sha, csp, gz FROM pwa LIMIT 1")
      .toArray()[0];
    if (!row) {
      return new Response("the computer has not connected to this relay yet", {
        status: 503,
        headers: { "content-type": "text/plain; charset=utf-8", "cache-control": "no-store" },
      });
    }
    return new Response(row.gz, {
      headers: {
        "content-type": "application/octet-stream",
        "cache-control": "no-store",
        "x-pwa-sha": row.sha,
        "x-pwa-csp": row.csp,
      },
    });
  }

  private upgrade(tags: string[], a: Att): Response {
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server, tags);
    server.serializeAttachment(a);
    return new Response(null, { status: 101, webSocket: client });
  }

  private open(tag: string): WebSocket[] {
    return this.ctx.getWebSockets(tag).filter((ws) => ws.readyState === WebSocket.OPEN);
  }

  private phones(st: PhoneState): WebSocket[] {
    return this.open("c").filter((ws) => (att(ws) as PhoneAtt).st === st);
  }

  private readyHost(): { ws: WebSocket; boot: string } | null {
    for (const ws of this.open("host")) {
      const a = att(ws) as HostAtt;
      if (a.boot) return { ws, boot: a.boot };
    }
    return null;
  }

  private acceptHost(): Response {
    for (const old of this.open("host")) close(old, CLOSE.REPLACED, "replaced");
    return this.upgrade(["host"], { r: "h", boot: null });
  }

  private async acceptPhone(peer: string): Promise<Response> {
    if (this.banned(peer)) return tooMany();
    if (this.open("c").length >= MAX_PHONE_SOCKETS) return tooMany();
    if (this.open(`ip:${peer}`).length >= MAX_PHONES_PER_IP) return tooMany();
    const cid = b64url(crypto.getRandomValues(new Uint8Array(CONN_ID_LEN)));
    const res = this.upgrade(["c", `c:${cid}`, `ip:${peer}`], {
      r: "c",
      st: "open",
      cid,
      peer,
      ts: Date.now(),
      boot: null,
    });
    await this.syncAlarm();
    return res;
  }

  private banned(peer: string): boolean {
    const s = this.strikes.get(peer);
    return s !== undefined && s.until > Date.now();
  }

  private strike(peer: string): void {
    const now = Date.now();
    let s = this.strikes.get(peer);
    this.strikes.delete(peer);
    if (!s || now - s.since > STRIKE_WINDOW_MS) s = { n: 0, since: now, until: s?.until ?? 0 };
    s.n += 1;
    if (s.n >= STRIKES_PER_WINDOW) {
      s.until = now + STRIKE_BAN_MS;
      s.n = 0;
      s.since = now;
    }
    this.strikes.set(peer, s);
    if (this.strikes.size > STRIKE_LRU) this.strikes.delete(this.strikes.keys().next().value as string);
  }

  private nextDeadline(): number | null {
    let next: number | null = null;
    for (const ws of this.open("c")) {
      const d = deadline(att(ws) as PhoneAtt);
      if (d !== null && (next === null || d < next)) next = d;
    }
    return next;
  }

  private async syncAlarm(): Promise<void> {
    const next = this.nextDeadline();
    const cur = await this.ctx.storage.getAlarm();
    if (next === null) {
      if (cur !== null) await this.ctx.storage.deleteAlarm();
    } else if (cur === null || cur > next) {
      await this.ctx.storage.setAlarm(next);
    }
  }

  async alarm(): Promise<void> {
    const now = Date.now();
    for (const ws of this.open("c")) {
      const d = deadline(att(ws) as PhoneAtt);
      if (d !== null && d <= now) close(ws, CLOSE.TIMEOUT, "timeout");
    }
    await this.syncAlarm();
  }

  private async acceptPipe(cid: string): Promise<Response> {
    const phone = this.open(`c:${cid}`)[0];
    const pa = phone ? (att(phone) as PhoneAtt) : null;
    const ok = pa?.st === "pending" && this.open("p").length < MAX_BRIDGED;
    const [client, server] = Object.values(new WebSocketPair());
    if (!ok || !phone || !pa) {
      server.accept();
      server.close(pa?.st === "pending" ? CLOSE.LIMIT : CLOSE.UNKNOWN, "no pending phone");
      return new Response(null, { status: 101, webSocket: client });
    }
    this.ctx.acceptWebSocket(server, ["p", `p:${cid}`]);
    server.serializeAttachment({ r: "p", cid, boot: pa.boot } satisfies PipeAtt);
    phone.serializeAttachment({ ...pa, st: "bridged" } satisfies PhoneAtt);
    await this.syncAlarm();
    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws: WebSocket, msg: string | ArrayBuffer): Promise<void> {
    const a = att(ws);
    if (size(msg) > (a.r === "h" ? CONTROL_FRAME_MAX : PHONE_FRAME_MAX)) {
      this.closeWithPartner(ws, a, CLOSE.TOO_LARGE, "frame too large");
      return;
    }
    switch (a.r) {
      case "c":
        return this.onPhone(ws, a, msg);
      case "p":
        return this.onPipe(ws, a, msg);
      case "h":
        return this.onHost(ws, a, msg);
    }
  }

  private async onPhone(ws: WebSocket, a: PhoneAtt, msg: string | ArrayBuffer): Promise<void> {
    if (a.st === "bridged") {
      const pipe = this.open(`p:${a.cid}`)[0];
      if (pipe) pipe.send(msg);
      else close(ws, CLOSE.PARTNER_GONE, "partner gone");
      return;
    }
    const isCh =
      typeof msg !== "string" && msg.byteLength === CH_LEN && new Uint8Array(msg)[0] === CH_TYPE;
    if (!isCh || a.st === "pending") {
      close(ws, CLOSE.PROTOCOL, "protocol");
      await this.syncAlarm();
      return;
    }
    const host = this.readyHost();
    if (!host) {
      if (a.st !== "waiting" && this.phones("waiting").length >= MAX_WAITING) close(ws, CLOSE.LIMIT, "room full");
      else {
        ws.serializeAttachment({ ...a, st: "waiting" } satisfies PhoneAtt);
        ws.send(HOST_DOWN);
      }
      await this.syncAlarm();
      return;
    }
    if (this.open("p").length >= MAX_BRIDGED) {
      close(ws, CLOSE.LIMIT, "room full");
      await this.syncAlarm();
      return;
    }
    const pending = this.phones("pending");
    if (pending.length >= MAX_PENDING) {
      const oldest = pending.reduce((o, p) =>
        (att(p) as PhoneAtt).ts < (att(o) as PhoneAtt).ts ? p : o,
      );
      close(oldest, CLOSE.LIMIT, "evicted");
    }
    ws.serializeAttachment({ ...a, st: "pending", ts: Date.now(), boot: host.boot } satisfies PhoneAtt);
    host.ws.send(encodeIncoming(unb64url(a.cid) as Uint8Array, unhex(a.peer), new Uint8Array(msg as ArrayBuffer)));
    await this.syncAlarm();
  }

  private onPipe(ws: WebSocket, a: PipeAtt, msg: string | ArrayBuffer): void {
    const phone = this.open(`c:${a.cid}`)[0];
    if (phone) phone.send(msg);
    else close(ws, CLOSE.PARTNER_GONE, "partner gone");
  }

  private async onHost(ws: WebSocket, a: HostAtt, msg: string | ArrayBuffer): Promise<void> {
    if (typeof msg === "string") {
      close(ws, CLOSE.PROTOCOL, "protocol");
      return;
    }
    const b = new Uint8Array(msg);
    if (!a.boot) {
      const hello = b[0] === OP_HELLO ? parseHello(b) : null;
      if (!hello) {
        close(ws, CLOSE.PROTOCOL, "hello expected");
        return;
      }
      const boot = hex(hello.bootId);
      ws.serializeAttachment({ r: "h", boot } satisfies HostAtt);
      this.dropStale(boot);
      const sha = hex(hello.pwaSha);
      const have = this.ctx.storage.sql.exec("SELECT 1 FROM pwa WHERE sha = ?", sha).toArray().length;
      ws.send(encodeReady(have === 0));
      for (const phone of this.phones("waiting")) phone.send(HOST_UP);
      return;
    }
    switch (b[0]) {
      case OP_PWA_PUT: {
        const put = parsePwaPut(b);
        if (!put || hex(await sha256(put.gzip)) !== hex(put.pwaSha)) {
          close(ws, CLOSE.PROTOCOL, "bad pwa");
          return;
        }
        const sql = this.ctx.storage.sql;
        this.ctx.storage.transactionSync(() => {
          sql.exec("DELETE FROM pwa");
          sql.exec("INSERT INTO pwa (sha, csp, gz) VALUES (?, ?, ?)", hex(put.pwaSha), put.csp, put.gzip);
        });
        return;
      }
      case OP_REJECT: {
        const rej = parseReject(b);
        if (!rej) {
          close(ws, CLOSE.PROTOCOL, "bad reject");
          return;
        }
        const phone = this.open(`c:${b64url(rej.connId)}`)[0];
        const pa = phone ? (att(phone) as PhoneAtt) : null;
        if (phone && pa?.st === "pending") {
          close(phone, rejectCloseCode(rej.reason), "rejected");
          if (rejectStrikes(rej.reason)) this.strike(pa.peer);
          await this.syncAlarm();
        }
        return;
      }
      default:
        close(ws, CLOSE.PROTOCOL, "protocol");
    }
  }

  // A different boot_id means the daemon restarted: its pipes, and the phones it never answered, are dead.
  private dropStale(boot: string): void {
    for (const pipe of this.open("p")) {
      const pa = att(pipe) as PipeAtt;
      if (pa.boot === boot) continue;
      close(pipe, CLOSE.HOST_RESTARTED, "host restarted");
      for (const phone of this.open(`c:${pa.cid}`)) close(phone, CLOSE.HOST_RESTARTED, "host restarted");
    }
    for (const phone of this.phones("pending")) {
      if ((att(phone) as PhoneAtt).boot !== boot) close(phone, CLOSE.HOST_RESTARTED, "host restarted");
    }
  }

  private closeWithPartner(ws: WebSocket, a: Att, code: number, reason: string): void {
    close(ws, code, reason);
    const partner = this.partner(a);
    if (partner) close(partner, code, reason);
  }

  private partner(a: Att): WebSocket | undefined {
    if (a.r === "c" && a.st === "bridged") return this.open(`p:${a.cid}`)[0];
    if (a.r === "p") return this.open(`c:${a.cid}`)[0];
    return undefined;
  }

  async webSocketClose(ws: WebSocket, code: number): Promise<void> {
    const a = att(ws);
    const partner = this.partner(a);
    if (partner) close(partner, partnerCloseCode(code), "partner closed");
    close(ws, partnerCloseCode(code));
    if (a.r === "c" && deadline(a) !== null) await this.syncAlarm();
  }

  async webSocketError(ws: WebSocket): Promise<void> {
    const partner = this.partner(att(ws));
    if (partner) close(partner, CLOSE.PARTNER_GONE, "partner error");
  }
}
