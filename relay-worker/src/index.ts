// Stateless front (spec 6.1): every check that needs no state runs here, before a DO is touched.

import {
  CONN_ID_B64_LEN,
  clientKey,
  clientLabel,
  ctEqual,
  hex,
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

const PWA_POINTER_TTL_S = 10;
const PWA_BODY_TTL_S = 86_400;
// Same origin as the request: the Cache API ignores keys outside the zone. No route answers these paths.
const cacheUrl = (req: Request, hid: string, part: string) => `${new URL(req.url).origin}/h/${hid}/.pwa/${part}`;

function clientIp(req: Request): string {
  return req.headers.get("cf-connecting-ip") ?? "127.0.0.1";
}

async function limited(env: Env, key: string): Promise<boolean> {
  if (!env.RL) return false;
  const { success } = await env.RL.limit({ key });
  return !success;
}

function pwaPage(req: Request, sha: string, csp: string, gz: ArrayBuffer): Response {
  const etag = `"${sha}"`;
  const fresh = req.headers.get("if-none-match") === etag;
  const body = fresh || req.method === "HEAD" ? null : gz;
  return new Response(body, {
    status: fresh ? 304 : 200,
    encodeBody: "manual",
    headers: {
      "content-type": "text/html; charset=utf-8",
      "content-encoding": "gzip",
      "content-security-policy": csp,
      vary: "Accept-Encoding",
      "cache-control": "no-store",
      "x-content-type-options": "nosniff",
      etag,
    },
  });
}

// caches.default is per colo: a pointer hid -> sha with a short TTL, and the immutable body under hid + sha.
async function servePwa(req: Request, env: Env, hid: string, ctx?: ExecutionContext): Promise<Response> {
  const cache = caches.default;
  const ptr = await cache.match(cacheUrl(req, hid, "current"));
  if (ptr) {
    const hit = await cache.match(cacheUrl(req, hid, await ptr.text()));
    if (hit) {
      const sha = hit.headers.get("x-pwa-sha") ?? "";
      return pwaPage(req, sha, hit.headers.get("x-pwa-csp") ?? "", await hit.arrayBuffer());
    }
  }
  const res = await toRoom(env, hid, new Request(req.url), "/pwa");
  const sha = res.headers.get("x-pwa-sha");
  if (res.status !== 200 || !sha) return res;
  const csp = res.headers.get("x-pwa-csp") ?? "";
  const gz = await res.arrayBuffer();
  const meta = { "x-pwa-sha": sha, "x-pwa-csp": csp, "content-type": "application/octet-stream" };
  const store = Promise.all([
    cache.put(
      cacheUrl(req, hid, sha),
      new Response(gz, { headers: { ...meta, "cache-control": `public, max-age=${PWA_BODY_TTL_S}` } }),
    ),
    cache.put(
      cacheUrl(req, hid, "current"),
      new Response(sha, { headers: { "cache-control": `public, max-age=${PWA_POINTER_TTL_S}` } }),
    ),
  ]);
  if (ctx) ctx.waitUntil(store);
  else await store;
  return pwaPage(req, sha, csp, gz);
}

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
  async fetch(req: Request, env: Env, ctx?: ExecutionContext): Promise<Response> {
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
    if (route === "" || route === "index.html") {
      if (await limited(env, `pwa:${clientLabel(clientIp(req))}`)) return text(429, "rate limited");
      return servePwa(req, env, hid, ctx);
    }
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

    const ip = clientIp(req);
    if (await limited(env, clientLabel(ip))) return text(429, "rate limited");
    const peer = await peerId(await localKey(token), clientKey(ip));
    return toRoom(env, hid, req, `/phone/${hex(peer)}`);
  },
} satisfies ExportedHandler<Env>;
