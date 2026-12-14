# hrn relay on Cloudflare (Worker + Durable Object)

The Relay v2 protocol of `hrn-relay`, run as a Cloudflare Worker with one SQLite-backed Durable Object per paired computer. The relay is blind: it checks the room id and the owner token, hands the phone's ClientHello to your computer, and then forwards bytes 1:1. It never sees keys or plaintext.

The daemon talks to it exactly as it talks to a self-hosted `hrn-relay`.

## Deploy

You need Node 22+ and a Cloudflare account (the Free plan works).

```sh
cd relay-worker
npm ci
npx wrangler login
node -e "console.log(require('crypto').randomBytes(32).toString('base64url'))"
npx wrangler secret put HRN_RELAY_TOKEN     # paste the 43-character token from the line above
npm run deploy
```

`npm run deploy` is the one command you repeat after an update. Wrangler prints the URL, for example `https://hrn-relay.<account>.workers.dev`. In hrn-desk, open Settings -> Remote -> Anywhere, paste that URL and the same token. `hrn-relay token` prints a token too, if you have it installed.

Check it with `curl https://hrn-relay.<account>.workers.dev/healthz`, which answers `ok` once the token is set.

### Optional: per-IP rate limit

Uncomment the `[[ratelimits]]` block in `wrangler.toml` to cap phone connections, and separately page loads, at 20 per minute per IP (IPv6 per /64). It needs Wrangler 4.36 or later, and Cloudflare does not say whether the Free plan includes it: if `npm run deploy` refuses the binding, leave it commented. The per-room limits below apply either way.

## What it costs

Nothing runs while nobody uses it. The phone's text `"ping"` is answered by the platform's auto-response and the daemon uses protocol pings, so neither wakes the Durable Object. There are no timers, and an idle room has no alarm: one cleanup alarm exists only while a phone sits in `open` (5 s to send its CH) or `pending` (10 s for the computer to answer), and it is gone once none does. An open phone with the computer off sits in `waiting` and costs nothing.

On a custom domain the page at `/h/<hid>/` is cached per data center (the body by its hash, the pointer to the current hash for 10 s), so repeated page loads do not reach the Durable Object. `workers.dev` has no cache, so there every page load is one Durable Object request.

Streaming bills per message (20 incoming messages count as one request). The daemon batches response data into at most 20 records per second per stream, so 8 hours of continuous agent output use about 28 800 of the Free plan's 100 000 daily Durable Object requests.

One risk is not covered by any of this: Cloudflare bills Worker requests even when the Worker rejects them, so someone who floods your Worker URL can use up the Free plan's daily request quota. A custom domain with a WAF rate-limiting rule, a Paid plan, or the self-hosted `hrn-relay` avoids that.

## Endpoints

| Path | Who | Notes |
|---|---|---|
| `GET /healthz` | anyone | `ok`, or 503 while `HRN_RELAY_TOKEN` is unset |
| `GET /h/<hid>/` | phone | the PWA your computer uploaded, with its CSP |
| `GET /h/<hid>/manifest.json` | phone | path-relative manifest |
| `GET /h/<hid>/ws/c` | phone | WebSocket |
| `GET /h/<hid>/ws/host` | daemon | WebSocket; `Authorization: Bearer <token>`, `X-Hrn-Relay-Key` |
| `GET /h/<hid>/ws/pipe/<conn_id>` | daemon | WebSocket, same headers |

A `<hid>` whose MAC does not verify against the token gets 404 from the Worker itself, so random paths never reach a Durable Object.

Per room: 16 waiting phones, 8 pending (the oldest is closed with 4429), 64 bridged pairs, 104 phone sockets in all, 8 sockets per IP (IPv6 per /64), a 10-minute ban after 5 rejected handshakes in a minute from one IP, 65 600-byte frames on phone and pipe sockets, 512 KiB on the control socket.

## Develop

```sh
npm ci
npm test            # vitest + @cloudflare/vitest-pool-workers, runs in workerd locally
npm run typecheck
npm run dev         # wrangler dev; put HRN_RELAY_TOKEN=... in .dev.vars first
```

The tests load the shared relay vectors V6 and V8 from `crates/edge/e2ee/tests/vectors/pq-e2ee-v1.json`, so the Worker and the Rust crate agree byte for byte.
