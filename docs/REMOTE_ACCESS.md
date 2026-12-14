# Phone access

Watch and drive your `hrn` tabs from a phone: read transcripts live, answer approvals and asks, send prompts, open a terminal. Two clients connect the same way:

- [hrn-mobile](https://github.com/hrn-rs/hrn-mobile), the native app for Android and iPhone;
- the PWA that the daemon serves itself. Open it in the phone's browser and add it to the Home Screen.

Every phone connection, whichever network it crosses, runs the same encrypted channel between the phone and the daemon (`pq-e2ee-v1`: X25519 + ML-KEM-768 key exchange, AES-256-GCM records). Phones pair once by scanning a QR code, and you confirm each one on the computer.

## Turn it on

In hrn-desk: **Settings -> Remote**. Turn on **Allow phones**, tick the networks to reach this computer from, then **Show pairing code**.

Without hrn-desk, set `[remote]` in `~/.harness/config.toml` and restart the daemon (`hrn mux stop`, then `hrn`):

```toml
[remote]
enabled = true
bind = "tailscale"            # loopback | tailscale | lan | all | <ip>
routes = { lan = false, tailscale = true, relay = false }
```

Then pair from a terminal on that computer:

```bash
hrn remote pair               # --view for a read-only phone
```

It prints the QR, waits for the phone, and asks `Allow "iPhone - Safari" (code 482 913)? [y/N]`. It needs a terminal, because a new phone is never let in without that answer.

## Pairing

1. Scan the QR with the hrn app, or with the phone camera for the PWA. The code works once and expires after 5 minutes.
2. The phone and the computer both show a 6-digit code. If they match, press **Allow - the codes match**. If they differ, press **Deny**: someone else is in the middle.
3. The phone reconnects with the key it just received and only then says it is paired.

On an iPhone, the PWA first asks you to add it to the Home Screen, open it from there and paste the link (**Copy link** on the computer). Safari tabs lose their storage after 7 days without use, and the Home Screen app does not.

If two phones try the same code, both are refused and the code is burned. Make a new one.

## Same Wi-Fi

```toml
[remote]
enabled = true
bind = "lan"                  # or "all" to listen on every interface
routes = { lan = true, tailscale = false, relay = false }
```

The phone connects to `http://<computer's LAN IP>:<port>`. Windows may ask once whether to allow `hrn` on private networks. The QR then encodes something like `http://192.168.1.20:48787/#...`.

Use this at home. On shared Wi-Fi (office, cafe, hotel), use the hrn app: the PWA's page arrives over plain `http://`, so someone on the same network who can rewrite traffic can also rewrite the page (see [Security model](#security-model)).

## Tailscale

Install Tailscale on the computer and the phone, signed in to the same tailnet. `bind = "tailscale"` is the default:

```toml
[remote]
enabled = true
bind = "tailscale"
routes = { lan = false, tailscale = true, relay = false }
```

The phone reaches `http://100.x.y.z:<port>` over the tailnet, which is already encrypted and reachable only by your devices. It works from anywhere the phone has Tailscale on.

## Anywhere: your own relay

A relay is a small server with a public HTTPS address. The daemon keeps one connection open to it, and phones connect to it from any network. The relay only passes encrypted bytes along. There is no default public relay: you run your own, or deploy the Cloudflare Worker below.

On a server you control (Linux, a public DNS name, ports 80 and 443 open):

```bash
cargo install --git https://github.com/hrn-rs/hrn --locked hrn-relay
hrn-relay token > ~/relay.token && chmod 600 ~/relay.token
hrn-relay --token-file ~/relay.token --listen 127.0.0.1:8787 --trust-proxy
```

Put Caddy in front for TLS (`/etc/caddy/Caddyfile`):

```
relay.example.net {
    reverse_proxy 127.0.0.1:8787
}
```

`--trust-proxy` makes the relay take phone IPs from `X-Forwarded-For` sent by a loopback peer; without it every phone would share Caddy's IP and its rate limits. A proxy on another machine needs `--trusted-proxy-cidr 10.0.0.0/24` (repeatable); headers from any other peer are ignored. IPv6 phones are limited per /64. Check it with `curl https://relay.example.net/healthz`.

With a token the old unauthenticated share and room routes (`/s`, `/r/`) answer 404. `--enable-v1-public` keeps them, capped at a quarter of `--max-connections` so they cannot crowd out phones.

Then in hrn-desk: **Settings -> Remote -> Anywhere -> Use my server**, paste `https://relay.example.net` and the token from `~/relay.token`, **Save**. The status line turns to **connected**.

Without hrn-desk, set it through the daemon's loopback API (`addr` and `token` come from `run.json`, see [DAEMON_HTTP_API.md](DAEMON_HTTP_API.md#discovery)):

```bash
RUN=~/.local/share/harness/run.json
ADDR=$(jq -r .addr "$RUN"); TOKEN=$(jq -r .token "$RUN")
curl -s -H "Authorization: Bearer $TOKEN" "http://$ADDR/v1/remote" \
  | jq '.config + {relay_url: "https://relay.example.net", relay_token: "<token>",
                   routes: {lan: false, tailscale: true, relay: true}}' \
  | curl -s -X PUT -H "Authorization: Bearer $TOKEN" -H "content-type: application/json" \
      --data-binary @- "http://$ADDR/v1/remote/config"
```

The token is stored sealed with the device keys and never shown again.

## Anywhere: Cloudflare Worker

The same relay protocol runs as a Cloudflare Worker with one Durable Object per computer. The Free plan is enough for one person: an idle connection costs nothing, and 8 hours of continuous streaming use about a third of the daily quota. Needs Node 22+ and a Cloudflare account.

```bash
git clone https://github.com/hrn-rs/hrn && cd hrn/relay-worker
npm ci
npx wrangler login
node -e "console.log(require('crypto').randomBytes(32).toString('base64url'))"
npx wrangler secret put HRN_RELAY_TOKEN     # paste the 43-character token from the line above
npm run deploy
```

Wrangler prints the URL, for example `https://hrn-relay.<account>.workers.dev`. In hrn-desk: **Anywhere -> Use my Cloudflare account**, paste that URL and the same token. `npm run deploy` is the one command to repeat after an update. Details and the optional per-IP rate limit: [relay-worker/README.md](../relay-worker/README.md).

## Security model

**What every route gets.** The phone and the daemon run the key exchange themselves, so Wi-Fi, Tailscale and the relay all carry the same encrypted records. Someone recording the traffic sees sizes and timing, never content. Keys are new for every connection, so a key stolen later does not decrypt recorded sessions.

**The hrn app is end-to-end through the relay.** Its crypto code ships inside the app. A relay, or whoever runs it, can see your phone's IP address, when you connect and how much data flows, but cannot read or change anything. Nothing in the encrypted bytes links one connection to the next.

**A PWA served by a relay is only as trusted as that relay.** The PWA is a web page, and the page's code comes from whoever serves it. The daemon uploads its own PWA to the relay by hash, so an honest relay serves exactly the daemon's page. A relay operator who wanted to could serve a modified page that leaks your key. That is why there is no shared public relay: the relay is your own server or your own Cloudflare account, and the desk makes no relay claim for PWA phones. The same applies to the PWA over plain `http://` on a LAN: passive listeners get nothing, but an active attacker on that network could rewrite the page. Use the hrn app on networks you do not trust.

**The operator token** is the relay's password. With it, a daemon can register on the relay and let phones in. It does not decrypt anything and does not let anyone pair a phone. Without it, the relay refuses unknown paths before doing any work. If it leaks, make a new one (`hrn-relay token`, or `wrangler secret put HRN_RELAY_TOKEN`) and paste the new one into the desk.

**Pairing needs you.** A QR code works once, for 5 minutes, and still needs Allow on the computer with matching codes. Someone who photographs the QR still has to get past that prompt. The code is fixed in two steps (the phone commits to its half before it sees the computer's), so a man in the middle cannot pick a matching code and wins at most one time in a million per try, and every try burns the QR. What remains is a user who taps Allow without comparing.

**Keys at rest.** On the computer, device keys live in one sealed file: DPAPI on Windows (useless when copied to another account or machine), mode `0600` on Linux and macOS. The hrn app keeps its key in the iPhone Keychain (this device only) or in Keystore-backed storage on Android. The PWA keeps it in the browser's storage for that site, behind the phone's lock screen.

**Removing a phone.** **Remove** next to a phone deletes its key and drops its open connections at once; the phone shows "This computer removed this phone". **Remove all and reset** does that for every phone and also changes the relay identity, so old QR links and relay addresses stop working. That is the button for a stolen laptop or phone.

**Older phone apps.** App builds from before this channel used a bearer token over plain HTTP. They are refused by default on every listener except loopback; the desk toggle **Allow older phone apps (less secure on shared Wi-Fi)** brings them back, with their weaker security, for as long as it is on.

**Not covered.** Traffic sizes and timing are visible, there is no padding. Cloudflare bills Worker requests even when the Worker rejects them, so someone who floods your Worker URL can exhaust the Free plan's daily request quota for the day; a custom domain with a WAF rate limit, a paid plan, or the self-hosted relay avoids that.

The protocol and every API route: [DAEMON_HTTP_API.md](DAEMON_HTTP_API.md#phone-remote-admin-token).
