import { env, listDurableObjectIds, runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import worker, { type Env } from "../src/index";
import { b64url, clientKey, clientLabel, encodePwaPut, hex, sha256, unb64url } from "../src/proto";
import { admit, bootId, fetchRelay, host, newRoom, ownerHeaders, phone, TOKEN, upgrade, vectors } from "./helpers";

const ROOM = (env as unknown as Env).ROOM;

async function roomCount(): Promise<number> {
  return (await listDurableObjectIds(ROOM)).length;
}

describe("stateless front", () => {
  it("serves /healthz without a DO", async () => {
    const before = await roomCount();
    const res = await fetchRelay("/healthz");
    expect(res.status).toBe(200);
    expect(await res.text()).toBe("ok");
    expect(await roomCount()).toBe(before);
  });

  it("rejects a bad hid MAC with 404 before touching a DO", async () => {
    const before = await roomCount();
    const raw = unb64url(vectors.V6[0].hid_b64)!;
    raw[20] ^= 0x80;
    const forged = b64url(raw);
    for (const path of [
      `/h/${forged}/`,
      `/h/${forged}/manifest.json`,
      `/h/${forged}/ws/c`,
      `/h/${forged}/ws/host`,
      `/h/${forged}/ws/pipe/AAAAAAAAAAAAAAAAAAAAAA`,
      `/h/${"A".repeat(31)}/ws/c`,
      `/h/${"A".repeat(33)}/ws/c`,
      `/h/${"*".repeat(32)}/ws/c`,
      "/h/",
      "/r/legacy",
      "/",
    ]) {
      const res = await upgrade(path, ownerHeaders({ hid: forged, key: vectors.V6[0].relay_key_b64 }));
      expect(res.status, path).toBe(404);
    }
    expect(await roomCount()).toBe(before);
  });

  it("refuses host and pipe sockets without the token and the matching relay key", async () => {
    const room = await newRoom();
    const other = await newRoom();
    const before = await roomCount();
    const cases: Record<string, string>[] = [
      {},
      { authorization: `Bearer ${TOKEN}` },
      { "x-hrn-relay-key": room.key },
      ownerHeaders(room, `${TOKEN.slice(0, -1)}x`),
      ownerHeaders(room, `${TOKEN}x`),
      { authorization: TOKEN, "x-hrn-relay-key": room.key },
      ownerHeaders(other),
      { authorization: `Bearer ${TOKEN}`, "x-hrn-relay-key": `${room.key}=` },
    ];
    for (const headers of cases) {
      for (const path of [`/h/${room.hid}/ws/host`, `/h/${room.hid}/ws/pipe/AAAAAAAAAAAAAAAAAAAAAA`]) {
        const res = await upgrade(path, headers);
        expect(res.status, `${path} ${JSON.stringify(headers)}`).toBe(401);
      }
    }
    expect(await roomCount()).toBe(before);
  });

  it("checks shapes before the DO", async () => {
    const room = await newRoom();
    const before = await roomCount();
    expect((await upgrade(`/h/${room.hid}/ws/pipe/short`, ownerHeaders(room))).status).toBe(404);
    expect((await upgrade(`/h/${room.hid}/ws/nope`)).status).toBe(404);
    expect((await fetchRelay(`/h/${room.hid}/ws/c`)).status).toBe(426);
    expect((await fetchRelay(`/h/${room.hid}/sw.js`)).status).toBe(404);
    expect((await fetchRelay(`/h/${room.hid}/`, { method: "POST" })).status).toBe(405);
    const redirect = await fetchRelay(`/h/${room.hid}`, { redirect: "manual" });
    expect(redirect.status).toBe(301);
    expect(redirect.headers.get("location")).toBe(`/h/${room.hid}/`);
    expect(await roomCount()).toBe(before);
  });

  it("serves a path-relative manifest without a DO", async () => {
    const room = await newRoom();
    const before = await roomCount();
    const res = await fetchRelay(`/h/${room.hid}/manifest.json`);
    expect(res.status).toBe(200);
    const m = (await res.json()) as { id: string; start_url: string; scope: string; icons: { src: string }[] };
    expect([m.id, m.start_url, m.scope]).toEqual(["./", "./", "./"]);
    expect(m.icons.every((i) => !i.src.startsWith("/"))).toBe(true);
    expect(await roomCount()).toBe(before);
  });

  it("applies the RL binding per IP on phone upgrades only", async () => {
    const room = await newRoom();
    const keys: string[] = [];
    const rl = {
      limit: async ({ key }: { key: string }) => {
        keys.push(key);
        return { success: false };
      },
    } as unknown as RateLimit;
    const before = await roomCount();
    const call = (path: string, headers: Record<string, string>) =>
      worker.fetch(
        new Request(`https://relay.example.net${path}`, { headers: { upgrade: "websocket", ...headers } }),
        { ...(env as unknown as Env), RL: rl },
      );
    const res = await call(`/h/${room.hid}/ws/c`, { "cf-connecting-ip": "198.51.100.4" });
    expect(res.status).toBe(429);
    expect(keys).toEqual(["198.51.100.4"]);
    expect(await roomCount()).toBe(before);

    const ok = await call(`/h/${room.hid}/ws/host`, ownerHeaders(room));
    expect(ok.status).toBe(101);
    expect(keys.length).toBe(1);
    ok.webSocket!.accept();
    ok.webSocket!.close(1000);
  });

  it("rate-limits /pwa per IP under its own key, before any DO", async () => {
    const room = await newRoom();
    const keys: string[] = [];
    const rl = {
      limit: async ({ key }: { key: string }) => {
        keys.push(key);
        return { success: false };
      },
    } as unknown as RateLimit;
    const before = await roomCount();
    for (const path of [`/h/${room.hid}/`, `/h/${room.hid}/index.html`]) {
      const res = await worker.fetch(
        new Request(`https://relay.example.net${path}`, { headers: { "cf-connecting-ip": "2001:db8:1:2:3::4" } }),
        { ...(env as unknown as Env), RL: rl },
      );
      expect(res.status).toBe(429);
    }
    expect(keys).toEqual(["pwa:20010db800010002::/64", "pwa:20010db800010002::/64"]);
    expect(await roomCount()).toBe(before);
  });

  it("keys phone upgrades by IPv6 /64 for RL", async () => {
    const room = await newRoom();
    const keys: string[] = [];
    const rl = {
      limit: async ({ key }: { key: string }) => {
        keys.push(key);
        return { success: false };
      },
    } as unknown as RateLimit;
    for (const ip of ["2001:db8:1:2::1", "2001:db8:1:2:ffff::9", "::ffff:198.51.100.4"]) {
      const res = await worker.fetch(
        new Request(`https://relay.example.net/h/${room.hid}/ws/c`, {
          headers: { upgrade: "websocket", "cf-connecting-ip": ip },
        }),
        { ...(env as unknown as Env), RL: rl },
      );
      expect(res.status).toBe(429);
    }
    expect(keys).toEqual(["20010db800010002::/64", "20010db800010002::/64", "198.51.100.4"]);
  });

  it("masks IPv6 to /64 and unwraps IPv4-mapped addresses", () => {
    expect(hex(clientKey("2001:db8:1:2:aaaa:bbbb:cccc:dddd"))).toBe("20010db8000100020000000000000000");
    expect(hex(clientKey("::ffff:203.0.113.7"))).toBe("cb007107");
    expect(hex(clientKey("203.0.113.7"))).toBe("cb007107");
    expect(clientLabel("2001:db8::1")).toBe("20010db800000000::/64");
    expect(clientLabel("not-an-ip")).toBe("not-an-ip");
  });

  it("gives phones in one /64 the same peer id and other /64s a different one", async () => {
    const room = await newRoom();
    const h = await host(room);
    const peerOf = async (ip: string) => hex((await admit(await phone(room, ip), h.sock)).peer);
    const a = await peerOf("2001:db8:7:7::1");
    expect(await peerOf("2001:db8:7:7:abcd::2")).toBe(a);
    expect(await peerOf("2001:db8:7:8::1")).not.toBe(a);
  });

  it("serves /pwa from caches.default keyed by hid and ETag, with 304 on a matching If-None-Match", async () => {
    const room = await newRoom();
    const html = "<!doctype html><title>hrn</title><p>cached</p>";
    const gz = new Uint8Array(
      await new Response(new Blob([html]).stream().pipeThrough(new CompressionStream("gzip"))).arrayBuffer(),
    );
    const sha = await sha256(gz);
    const csp = "default-src 'none'";
    const h = await host(room, bootId(1), sha);
    h.sock.send(encodePwaPut({ pwaSha: sha, csp, gzip: gz }));
    let res = await fetchRelay(`/h/${room.hid}/`);
    for (let i = 0; i < 20 && res.status !== 200; i++) res = await fetchRelay(`/h/${room.hid}/`);
    expect(res.status).toBe(200);
    expect(await res.text()).toBe(html);
    const etag = `"${hex(sha)}"`;
    expect(res.headers.get("etag")).toBe(etag);

    const id = ROOM.idFromName(room.hid);
    await runInDurableObject(ROOM.get(id), (_r, state) => {
      state.storage.sql.exec("DELETE FROM pwa");
    });

    const cached = await fetchRelay(`/h/${room.hid}/`);
    expect(cached.status).toBe(200);
    expect(cached.headers.get("content-security-policy")).toBe(csp);
    expect(cached.headers.get("content-type")).toBe("text/html; charset=utf-8");
    expect(cached.headers.get("cache-control")).toBe("no-store");
    expect(cached.headers.get("etag")).toBe(etag);
    expect(await cached.text()).toBe(html);

    const head = await fetchRelay(`/h/${room.hid}/`, { method: "HEAD" });
    expect(head.status).toBe(200);
    const fresh = await fetchRelay(`/h/${room.hid}/`, { headers: { "if-none-match": etag } });
    expect(fresh.status).toBe(304);
    expect(await fresh.text()).toBe("");

    const other = await newRoom();
    expect((await fetchRelay(`/h/${other.hid}/`)).status).toBe(503);
  });

  it("does not cache the 503 before the computer uploads a PWA", async () => {
    const room = await newRoom();
    expect((await fetchRelay(`/h/${room.hid}/`)).status).toBe(503);
    const html = "<p>late</p>";
    const gz = new Uint8Array(
      await new Response(new Blob([html]).stream().pipeThrough(new CompressionStream("gzip"))).arrayBuffer(),
    );
    const sha = await sha256(gz);
    const h = await host(room, bootId(1), sha);
    h.sock.send(encodePwaPut({ pwaSha: sha, csp: "default-src 'none'", gzip: gz }));
    let res = await fetchRelay(`/h/${room.hid}/`);
    for (let i = 0; i < 20 && res.status !== 200; i++) res = await fetchRelay(`/h/${room.hid}/`);
    expect(await res.text()).toBe(html);
  });

  it("reports a missing token on /healthz and 404s every room", async () => {
    const bare = { ...(env as unknown as Env), HRN_RELAY_TOKEN: undefined };
    expect((await worker.fetch(new Request("https://x/healthz"), bare)).status).toBe(503);
    const res = await worker.fetch(new Request(`https://x/h/${vectors.V6[0].hid_b64}/`), bare);
    expect(res.status).toBe(404);
  });
});
