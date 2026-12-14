import { env, listDurableObjectIds } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import worker, { type Env } from "../src/index";
import { b64url, unb64url } from "../src/proto";
import { fetchRelay, newRoom, ownerHeaders, TOKEN, upgrade, vectors } from "./helpers";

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

  it("reports a missing token on /healthz and 404s every room", async () => {
    const bare = { ...(env as unknown as Env), HRN_RELAY_TOKEN: undefined };
    expect((await worker.fetch(new Request("https://x/healthz"), bare)).status).toBe(503);
    const res = await worker.fetch(new Request(`https://x/h/${vectors.V6[0].hid_b64}/`), bare);
    expect(res.status).toBe(404);
  });
});
