import { env, evictDurableObject, runDurableObjectAlarm, runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import type { Env } from "../src/index";
import { encodePwaPut, encodeReject, hex, ipBytes, localKey, peerId, sha256, unb64url } from "../src/proto";
import type { Room } from "../src/room";
import {
  admit,
  bootId,
  bridge,
  CH,
  fetchRelay,
  host,
  newRoom,
  open,
  ownerHeaders,
  phone,
  pipe,
  type RoomId,
  type Sock,
  TOKEN,
  upgrade,
} from "./helpers";

const ROOM = (env as unknown as Env).ROOM;
const stub = (room: RoomId) => ROOM.get(ROOM.idFromName(room.hid));

describe("admission", () => {
  it("HOST_DOWN while no host, HOST_UP on HELLO, then INCOMING with conn_id, peer and the CH", async () => {
    const room = await newRoom();
    const p = await phone(room, "203.0.113.7");
    p.send(CH);
    expect(await p.nextBytes()).toEqual(Uint8Array.of(0xf1));

    const h = await host(room);
    expect(h.needPwa).toBe(true);
    expect(await p.nextBytes()).toEqual(Uint8Array.of(0xf2));

    const inc = await admit(p, h.sock);
    expect(inc.ch).toEqual(CH);
    expect(inc.cid).toMatch(/^[A-Za-z0-9_-]{22}$/);
    const want = await peerId(await localKey(TOKEN), ipBytes("203.0.113.7"));
    expect(hex(inc.peer)).toBe(hex(want));
  });

  it("a phone that has no host only waits; a host socket without HELLO is not a host", async () => {
    const room = await newRoom();
    const raw = await open(`/h/${room.hid}/ws/host`, ownerHeaders(room));
    const p = await phone(room);
    p.send(CH);
    expect(await p.nextBytes()).toEqual(Uint8Array.of(0xf1));
    expect(await raw.silent()).toBe(true);
  });

  it("bridges pipe and phone 1:1, in order, with no batching or parsing", async () => {
    const room = await newRoom();
    const h = await host(room);
    const p = await phone(room);
    const pp = await bridge(room, p, h.sock);
    const frames = [new Uint8Array(33).fill(3), new Uint8Array(65_600).fill(7), new Uint8Array(1)];
    for (const f of frames) p.send(f);
    for (const f of frames) expect(await pp.nextBytes()).toEqual(f);
    const down = Array.from({ length: 50 }, (_, i) => new Uint8Array(17 + i).fill(i));
    for (const f of down) pp.send(f);
    for (const f of down) expect(await p.nextBytes()).toEqual(f);
    pp.send("text after the bridge");
    expect(await p.next()).toBe("text after the bridge");
    expect(await h.sock.silent()).toBe(true);
  });

  it("maps every REJECT reason to its phone close code", async () => {
    const room = await newRoom();
    const h = await host(room);
    const table: [number, number][] = [
      [1, 4403],
      [2, 4400],
      [3, 4429],
      [4, 4426],
      [5, 4409],
      [99, 4403],
    ];
    for (const [reason, code] of table) {
      const p = await phone(room);
      const { cid } = await admit(p, h.sock);
      h.sock.send(encodeReject({ connId: unb64url(cid)!, reason }));
      expect(await p.closeCode(), `reason ${reason}`).toBe(code);
    }
  });

  it("ignores a REJECT for an unknown or already bridged conn_id", async () => {
    const room = await newRoom();
    const h = await host(room);
    const p = await phone(room);
    const { cid } = await admit(p, h.sock);
    const pp = await pipe(room, cid);
    h.sock.send(encodeReject({ connId: unb64url(cid)!, reason: 1 }));
    h.sock.send(encodeReject({ connId: new Uint8Array(16), reason: 1 }));
    pp.send(Uint8Array.of(9));
    expect(await p.nextBytes()).toEqual(Uint8Array.of(9));
    expect(p.isClosed).toBe(false);
  });

  it("closes a pipe for an unknown or no longer pending conn_id with 4404", async () => {
    const room = await newRoom();
    const h = await host(room);
    expect(await (await pipe(room, "AAAAAAAAAAAAAAAAAAAAAA")).closeCode()).toBe(4404);
    const p = await phone(room);
    const { cid } = await admit(p, h.sock);
    await pipe(room, cid);
    expect(await (await pipe(room, cid)).closeCode()).toBe(4404);
  });
});

describe("phone protocol", () => {
  it("closes 4400 on any frame other than one CH before the bridge", async () => {
    const room = await newRoom();
    const h = await host(room);
    const bad: (Uint8Array | string)[] = [
      new Uint8Array(1234).fill(1),
      new Uint8Array(1236).fill(1),
      new Uint8Array(1235).fill(2),
      "hello",
    ];
    for (const frame of bad) {
      const p = await phone(room);
      p.send(frame);
      expect(await p.closeCode()).toBe(4400);
    }
    const p = await phone(room);
    await admit(p, h.sock);
    p.send(CH);
    expect(await p.closeCode()).toBe(4400);
  });

  it("answers text ping with pong through the auto-response", async () => {
    const room = await newRoom();
    const p = await phone(room);
    p.send("ping");
    expect(await p.next()).toBe("pong");
    const ts = await runInDurableObject(stub(room), (_room, state) =>
      state.getWebSocketAutoResponseTimestamp(state.getWebSockets("c")[0]),
    );
    expect(ts).toBeInstanceOf(Date);
    p.send(CH);
    expect(await p.nextBytes()).toEqual(Uint8Array.of(0xf1));
  });

  it("closes an oversized frame with 4413 and takes the partner down too", async () => {
    const room = await newRoom();
    const h = await host(room);
    const p = await phone(room);
    const pp = await bridge(room, p, h.sock);
    p.send(new Uint8Array(65_601));
    expect(await p.closeCode()).toBe(4413);
    expect(await pp.closeCode()).toBe(4413);
  });
});

describe("bridge teardown", () => {
  it("phone close 1000 closes the pipe with 1000", async () => {
    const room = await newRoom();
    const h = await host(room);
    const p = await phone(room);
    const pp = await bridge(room, p, h.sock);
    p.ws.close(1000, "bye");
    expect(await pp.closeCode()).toBe(1000);
  });

  it("an abnormal close on either side reaches the other as 4410", async () => {
    const room = await newRoom();
    const h = await host(room);
    const p1 = await phone(room);
    const pp1 = await bridge(room, p1, h.sock);
    pp1.ws.close(4001, "gone");
    expect(await p1.closeCode()).toBe(4410);

    const p2 = await phone(room);
    const pp2 = await bridge(room, p2, h.sock);
    p2.ws.close(4507, "overflow");
    expect(await pp2.closeCode()).toBe(4410);
  });
});

describe("limits", () => {
  it("evicts the oldest of 8 pending phones with 4429", async () => {
    const room = await newRoom();
    const h = await host(room);
    const phones = [];
    for (let i = 0; i < 8; i++) {
      const p = await phone(room, `198.51.100.${i}`);
      await admit(p, h.sock);
      phones.push(p);
    }
    const ninth = await phone(room, "198.51.100.200");
    await admit(ninth, h.sock);
    expect(await phones[0].closeCode()).toBe(4429);
    for (const p of phones.slice(1)) expect(p.isClosed).toBe(false);
    expect(ninth.isClosed).toBe(false);
  });

  it("caps waiting phones at 16", async () => {
    const room = await newRoom();
    for (let i = 0; i < 16; i++) {
      const p = await phone(room, `192.0.2.${i}`);
      p.send(CH);
      expect(await p.nextBytes()).toEqual(Uint8Array.of(0xf1));
    }
    const late = await phone(room, "192.0.2.99");
    late.send(CH);
    expect(await late.closeCode()).toBe(4429);
  });

  it("allows 8 concurrent phone sockets per IPv6 /64, then HTTP 429", async () => {
    const room = await newRoom();
    for (let i = 0; i < 8; i++) await phone(room, `2001:db8::${i + 1}`);
    for (const ip of ["2001:db8::7", "2001:db8::ffff:1", "2001:db8:0:0:8000::1"]) {
      const res = await upgrade(`/h/${room.hid}/ws/c`, { "cf-connecting-ip": ip });
      expect(res.status, ip).toBe(429);
    }
    await phone(room, "2001:db8:0:1::8");
  });

  it("caps open phone sockets per room at bridged + pending + waiting + 16, then HTTP 429", async () => {
    const room = await newRoom();
    const total = 64 + 8 + 16 + 16;
    for (let i = 0; i < total; i++) await phone(room, `10.1.${i >> 8}.${i & 255}`);
    const res = await upgrade(`/h/${room.hid}/ws/c`, { "cf-connecting-ip": "10.2.0.1" });
    expect(res.status).toBe(429);
  }, 30_000);

  it("caps bridged pairs at 64", async () => {
    const room = await newRoom();
    const h = await host(room);
    for (let i = 0; i < 64; i++) await bridge(room, await phone(room, `10.0.${i >> 4}.${i}`), h.sock);
    const late = await phone(room, "10.9.9.9");
    late.send(CH);
    expect(await late.closeCode()).toBe(4429);
  }, 30_000);
});

describe("host lifecycle", () => {
  it("a new control socket replaces the old one with 4409; the same boot_id keeps bridges", async () => {
    const room = await newRoom();
    const h1 = await host(room, bootId(1));
    const p = await phone(room);
    const pp = await bridge(room, p, h1.sock);
    const h2 = await host(room, bootId(1));
    expect(await h1.sock.closeCode()).toBe(4409);
    p.send(Uint8Array.of(1, 2, 3));
    expect(await pp.nextBytes()).toEqual(Uint8Array.of(1, 2, 3));
    const p2 = await phone(room);
    await admit(p2, h2.sock);
  });

  it("a new boot_id closes stale pipes, their phones and unanswered pending phones with 4502", async () => {
    const room = await newRoom();
    const h1 = await host(room, bootId(1));
    const bridged = await phone(room);
    const pp = await bridge(room, bridged, h1.sock);
    const pending = await phone(room);
    await admit(pending, h1.sock);
    const waitingAfter = await phone(room);

    const h2 = await host(room, bootId(2));
    expect(await h1.sock.closeCode()).toBe(4409);
    expect(await pp.closeCode()).toBe(4502);
    expect(await bridged.closeCode()).toBe(4502);
    expect(await pending.closeCode()).toBe(4502);
    await admit(waitingAfter, h2.sock);
  });

  it("closes a control socket whose first frame is not HELLO, and on unknown ops", async () => {
    const room = await newRoom();
    const s = await open(`/h/${room.hid}/ws/host`, ownerHeaders(room));
    s.send(Uint8Array.of(0x03));
    expect(await s.closeCode()).toBe(4400);
    const h = await host(room);
    h.sock.send(Uint8Array.of(0x7f));
    expect(await h.sock.closeCode()).toBe(4400);
    const h2 = await host(room);
    h2.sock.send("ping?");
    expect(await h2.sock.closeCode()).toBe(4400);
  });
});

describe("PWA upload and serving", () => {
  it("asks for the PWA once, serves the uploaded bytes and CSP, and keeps only the current one", async () => {
    const room = await newRoom();
    expect((await fetchRelay(`/h/${room.hid}/`)).status).toBe(503);

    const html = "<!doctype html><title>hrn</title><p>relay copy</p>";
    const gz = new Uint8Array(
      await new Response(new Blob([html]).stream().pipeThrough(new CompressionStream("gzip"))).arrayBuffer(),
    );
    const sha = await sha256(gz);
    const csp = "default-src 'none'; script-src 'sha256-AAAA'";
    const h = await host(room, bootId(1), sha);
    expect(h.needPwa).toBe(true);
    h.sock.send(encodePwaPut({ pwaSha: sha, csp, gzip: gz }));

    let res = await fetchRelay(`/h/${room.hid}/`);
    for (let i = 0; i < 20 && res.status !== 200; i++) res = await fetchRelay(`/h/${room.hid}/`);
    expect(res.status).toBe(200);
    expect(res.headers.get("content-security-policy")).toBe(csp);
    expect(res.headers.get("content-type")).toBe("text/html; charset=utf-8");
    expect(res.headers.get("vary")).toBe("Accept-Encoding");
    expect(await res.text()).toBe(html);
    expect(await (await fetchRelay(`/h/${room.hid}/index.html`)).text()).toBe(html);

    const again = await host(room, bootId(1), sha);
    expect(again.needPwa).toBe(false);
    const newer = await host(room, bootId(1), new Uint8Array(32).fill(9));
    expect(newer.needPwa).toBe(true);

    const rows = await runInDurableObject(stub(room), (_r, state) =>
      state.storage.sql.exec("SELECT sha FROM pwa").toArray(),
    );
    expect(rows).toEqual([{ sha: hex(sha) }]);
  });

  it("refuses a PWA_PUT whose bytes do not match its hash", async () => {
    const room = await newRoom();
    const h = await host(room);
    h.sock.send(encodePwaPut({ pwaSha: new Uint8Array(32), csp: "x", gzip: Uint8Array.of(1, 2) }));
    expect(await h.sock.closeCode()).toBe(4400);
  });

  it("closes a control frame above 512 KiB with 4413", async () => {
    const room = await newRoom();
    const h = await host(room);
    h.sock.send(new Uint8Array(524_289).fill(2));
    expect(await h.sock.closeCode()).toBe(4413);
  });
});

describe("hibernation safety", () => {
  it("keeps no instance state but strikes, no alarm while idle and no timers", async () => {
    const room = await newRoom();
    const p = await phone(room);
    p.send(CH);
    expect(await p.nextBytes()).toEqual(Uint8Array.of(0xf1));
    await runInDurableObject(stub(room), async (instance: Room, state) => {
      const own = Object.getOwnPropertyNames(instance).filter((k) => !["ctx", "env"].includes(k));
      expect(own).toEqual(["strikes"]);
      expect(await state.storage.getAlarm()).toBeNull();
    });
    const src = (await import("../src/room.ts?raw")).default;
    expect(src).not.toMatch(/setTimeout|setInterval|new Set|static /);
  });

  it("survives eviction between every step of admission and bridging", async () => {
    const room = await newRoom();
    const s = stub(room);
    const p = await phone(room);
    p.send(CH);
    expect(await p.nextBytes()).toEqual(Uint8Array.of(0xf1));
    await evictDurableObject(s);

    p.send("ping");
    expect(await p.next()).toBe("pong");
    const h = await host(room, bootId(4));
    expect(await p.nextBytes()).toEqual(Uint8Array.of(0xf2));
    await evictDurableObject(s);

    const { cid } = await admit(p, h.sock);
    await evictDurableObject(s);

    const pp = await pipe(room, cid);
    await evictDurableObject(s);
    pp.send(Uint8Array.of(0x02, 1));
    expect(await p.nextBytes()).toEqual(Uint8Array.of(0x02, 1));
    await evictDurableObject(s);

    p.send(Uint8Array.of(0x03, 2));
    expect(await pp.nextBytes()).toEqual(Uint8Array.of(0x03, 2));
    await evictDurableObject(s);

    const late = await phone(room);
    await evictDurableObject(s);
    await admit(late, h.sock);
    p.ws.close(1000);
    expect(await pp.closeCode()).toBe(1000);
  });
});

async function alarmAt(room: RoomId): Promise<number | null> {
  return runInDurableObject(stub(room), (_r, state) => state.storage.getAlarm());
}

/** Moves every phone attachment's `ts` back by `ms`, as if that much time had passed. */
async function age(room: RoomId, ms: number): Promise<void> {
  await runInDurableObject(stub(room), (_r, state) => {
    for (const ws of state.getWebSockets("c")) {
      const a = ws.deserializeAttachment() as { ts: number };
      ws.serializeAttachment({ ...a, ts: a.ts - ms });
    }
  });
}

describe("stale socket cleanup alarm", () => {
  it("arms one alarm for an open phone and clears it once the phone is waiting", async () => {
    const room = await newRoom();
    const p = await phone(room);
    const at = await alarmAt(room);
    expect(at).not.toBeNull();
    expect(at! - Date.now()).toBeLessThanOrEqual(5_000);
    const q = await phone(room, "198.51.100.9");
    expect(await alarmAt(room)).toBe(at);
    p.send(CH);
    expect(await p.nextBytes()).toEqual(Uint8Array.of(0xf1));
    expect(await alarmAt(room)).not.toBeNull();
    q.send(CH);
    expect(await q.nextBytes()).toEqual(Uint8Array.of(0xf1));
    expect(await alarmAt(room)).toBeNull();
  });

  it("closes open and pending phones past their deadline with 4408, then disarms", async () => {
    const room = await newRoom();
    const h = await host(room);
    const bridged = await phone(room, "192.0.2.1");
    const pp = await bridge(room, bridged, h.sock);
    const silent = await phone(room, "192.0.2.2");
    const pending = await phone(room, "192.0.2.3");
    await admit(pending, h.sock);
    expect(await alarmAt(room)).not.toBeNull();

    await age(room, 60_000);
    expect(await runDurableObjectAlarm(stub(room))).toBe(true);
    expect(await silent.closeCode()).toBe(4408);
    expect(await pending.closeCode()).toBe(4408);
    expect(bridged.isClosed).toBe(false);
    pp.send(Uint8Array.of(7));
    expect(await bridged.nextBytes()).toEqual(Uint8Array.of(7));
    expect(await alarmAt(room)).toBeNull();
  });

  it("leaves fresh phones alone and re-arms for them", async () => {
    const room = await newRoom();
    const p = await phone(room);
    expect(await runDurableObjectAlarm(stub(room))).toBe(true);
    expect(p.isClosed).toBe(false);
    expect(await alarmAt(room)).not.toBeNull();
  });

  it("disarms once the last pending phone is bridged", async () => {
    const room = await newRoom();
    const h = await host(room);
    await bridge(room, await phone(room), h.sock);
    expect(await alarmAt(room)).toBeNull();
  });
});

describe("reject strikes", () => {
  async function rejectFrom(room: RoomId, h: Sock, ip: string, reason: number): Promise<void> {
    const p = await phone(room, ip);
    const { cid } = await admit(p, h);
    h.send(encodeReject({ connId: unb64url(cid)!, reason }));
    await p.closeCode();
  }

  it("bans a peer for 10 minutes after 5 rejected CHs in a minute", async () => {
    const room = await newRoom();
    const h = await host(room);
    for (let i = 0; i < 4; i++) await rejectFrom(room, h.sock, "203.0.113.50", 1);
    await phone(room, "203.0.113.50");
    await rejectFrom(room, h.sock, "203.0.113.50", 2);
    const res = await upgrade(`/h/${room.hid}/ws/c`, { "cf-connecting-ip": "203.0.113.50" });
    expect(res.status).toBe(429);
    await phone(room, "203.0.113.51");

    await runInDurableObject(stub(room), (instance: Room) => {
      const strikes = (instance as unknown as { strikes: Map<string, { until: number }> }).strikes;
      const [s] = [...strikes.values()];
      expect(s.until - Date.now()).toBeGreaterThan(590_000);
      s.until = Date.now() - 1;
    });
    await phone(room, "203.0.113.50");
  }, 20_000);

  it("bans the whole IPv6 /64", async () => {
    const room = await newRoom();
    const h = await host(room);
    for (let i = 0; i < 5; i++) await rejectFrom(room, h.sock, `2001:db8:5::${i + 1}`, 1);
    const res = await upgrade(`/h/${room.hid}/ws/c`, { "cf-connecting-ip": "2001:db8:5::99" });
    expect(res.status).toBe(429);
  }, 20_000);

  it("does not count BUSY or DUPLICATE", async () => {
    const room = await newRoom();
    const h = await host(room);
    for (let i = 0; i < 6; i++) await rejectFrom(room, h.sock, "203.0.113.60", i % 2 ? 3 : 5);
    await phone(room, "203.0.113.60");
  }, 20_000);
});
