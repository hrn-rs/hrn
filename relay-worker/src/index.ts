// Stateless front (spec 6.1): every check that needs no state runs here, before a DO is touched.

import {
  CONN_ID_B64_LEN,
  ctEqual,
  hex,
  ipBytes,
  localKey,
  peerId,
  relayKeyMatches,
  unb64url,
  verifyHid,
} from "./proto";

import type { Room } from "./room";

export { Room } from "./room";

export interface Env {
  ROOM: DurableObjectNamespace<Room>;
  HRN_RELAY_TOKEN?: string;
  RL?: RateLimit;
}

const enc = new TextEncoder();

const MANIFEST_JSON = JSON.stringify({
  id: "./",
  name: "hrn remote",
  short_name: "hrn",
  start_url: "./",
  scope: "./",
  display: "standalone",
  orientation: "portrait",
  background_color: "#0a0b11",
  theme_color: "#0a0b11",
  icons: [
    { src: "icons/icon-192.png", sizes: "192x192", type: "image/png", purpose: "any" },
    { src: "icons/icon-512.png", sizes: "512x512", type: "image/png", purpose: "any" },
    { src: "icons/maskable-512.png", sizes: "512x512", type: "image/png", purpose: "maskable" },
  ],
});

function text(status: number, body: string): Response {
  return new Response(body, {
    status,
    headers: { "content-type": "text/plain; charset=utf-8", "cache-control": "no-store" },
  });
}

const notFound = () => text(404, "not found");

async function ownerAuth(req: Request, token: string, id: Uint8Array): Promise<boolean> {
  const auth = enc.encode(req.headers.get("authorization") ?? "");
  const tokenOk = ctEqual(auth, enc.encode(`Bearer ${token}`));
  const key = unb64url(req.headers.get("x-hrn-relay-key") ?? "");
  const keyOk = key !== null && key.length === 32 && (await relayKeyMatches(id, key));
  return tokenOk && keyOk;
}

function toRoom(env: Env, hid: string, req: Request, path: string): Promise<Response> {
  const stub = env.ROOM.get(env.ROOM.idFromName(hid));
  return stub.fetch(new Request(`https://room${path}`, { method: req.method, headers: req.headers }));
}

export default {
  async fetch(req: Request, env: Env): Promise<Response> {
    const url = new URL(req.url);
    const token = env.HRN_RELAY_TOKEN;
    if (url.pathname === "/healthz") {
      return token ? text(200, "ok") : text(503, "HRN_RELAY_TOKEN is not set");
    }
    const parts = url.pathname.split("/");
    if (parts[1] !== "h" || parts.length < 3 || !token) return notFound();
    const hid = parts[2];
    const id = await verifyHid(token, hid);
    if (!id) return notFound();
    if (req.method !== "GET" && req.method !== "HEAD") return text(405, "method not allowed");

    const rest = parts.slice(3);
    if (rest.length === 0) {
      return new Response(null, { status: 301, headers: { location: `/h/${hid}/` } });
    }
    const route = rest.join("/");
    if (route === "" || route === "index.html") return toRoom(env, hid, req, "/pwa");
    if (route === "manifest.json") {
      return new Response(MANIFEST_JSON, {
        headers: {
          "content-type": "application/manifest+json; charset=utf-8",
          "cache-control": "no-store",
          "x-content-type-options": "nosniff",
        },
      });
    }

    const ws = rest[0] === "ws";
    if (!ws) return notFound();
    const isPipe = rest.length === 3 && rest[1] === "pipe";
    const isHost = rest.length === 2 && rest[1] === "host";
    const isPhone = rest.length === 2 && rest[1] === "c";
    if (!isPipe && !isHost && !isPhone) return notFound();
    if (req.headers.get("upgrade")?.toLowerCase() !== "websocket") {
      return text(426, "websocket upgrade required");
    }

    if (isHost || isPipe) {
      if (isPipe) {
        const cid = rest[2];
        const raw = cid.length === CONN_ID_B64_LEN ? unb64url(cid) : null;
        if (!raw) return notFound();
      }
      if (!(await ownerAuth(req, token, id))) return text(401, "unauthorized");
      return toRoom(env, hid, req, isHost ? "/host" : `/pipe/${rest[2]}`);
    }

    const ip = req.headers.get("cf-connecting-ip") ?? "127.0.0.1";
    if (env.RL) {
      const { success } = await env.RL.limit({ key: ip });
      if (!success) return text(429, "rate limited");
    }
    const peer = await peerId(await localKey(token), ipBytes(ip));
    return toRoom(env, hid, req, `/phone/${hex(peer)}`);
  },
} satisfies ExportedHandler<Env>;
