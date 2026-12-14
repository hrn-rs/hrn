// pq-e2ee-v1 phone client: handshake, records, pairing, tunnel client and route racer.
// Classic-script safe: it defines one global, HrnE2ee, and needs the `noble` global from
// noble.min.js. The PWA inlines both into its single <script>; kat.test.mjs evaluates the same
// bytes with node:vm.

var HrnE2ee = (() => {
  'use strict';

  const { ml_kem768, x25519, sha256: sha256raw, hmac: hmacraw, gcm } = noble;

  const te = new TextEncoder();
  const td = new TextDecoder();

  const PROTO = te.encode('hrn-pq-e2ee-v1');
  const VERSION = 0x01;
  const MODE_PAIRED = 0x00;
  const MODE_PAIRING = 0x01;
  const CH_LEN = 1235;
  const SH_LEN = 1153;
  const CF_LEN = 33;
  const SH_TH1_LEN = 1121;
  const EK_LEN = 1184;
  const EK_POLY_LEN = 1152;
  const CT_LEN = 1088;
  const TYPE_CH = 0x01;
  const TYPE_SH = 0x02;
  const TYPE_CF = 0x03;

  const L = (s) => te.encode(s);
  const LABEL = {
    pair: L('hrn/v1 pair'),
    pairPsk: L('hrn/v1 pair psk'),
    tag: L('hrn/v1 tag'),
    finH: L('hrn/v1 fin h'),
    finC: L('hrn/v1 fin c'),
    c2h: L('hrn/v1 c2h'),
    h2c: L('hrn/v1 h2c'),
    sas: L('hrn/v1 sas'),
    commit: L('hrn/v1 commit'),
  };

  class E2eeError extends Error {
    constructor(code, msg) {
      super(msg ? `${code}: ${msg}` : code);
      this.code = code;
    }
  }
  const fail = (code, msg) => {
    throw new E2eeError(code, msg);
  };

  // ---- bytes ----

  function concat(...parts) {
    let n = 0;
    for (const p of parts) n += p.length;
    const out = new Uint8Array(n);
    let o = 0;
    for (const p of parts) {
      out.set(p, o);
      o += p.length;
    }
    return out;
  }

  function hex(b) {
    let s = '';
    for (const x of b) s += x.toString(16).padStart(2, '0');
    return s;
  }

  function unhex(s) {
    if (s.length % 2 || /[^0-9a-f]/i.test(s)) fail('ARG', 'hex');
    const out = new Uint8Array(s.length / 2);
    for (let i = 0; i < out.length; i++) out[i] = parseInt(s.substr(i * 2, 2), 16);
    return out;
  }

  function ctEqual(a, b) {
    if (a.length !== b.length) return false;
    let d = 0;
    for (let i = 0; i < a.length; i++) d |= a[i] ^ b[i];
    return d === 0;
  }

  const utf8 = (s) => te.encode(s);
  const fromUtf8 = (b) => td.decode(b);

  function randomBytes(n) {
    const b = new Uint8Array(n);
    crypto.getRandomValues(b);
    return b;
  }

  const B64 = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_';
  const B64REV = new Map([...B64].map((c, i) => [c, i]));

  /** Unpadded base64url. */
  function b64encode(b) {
    let s = '';
    let i = 0;
    for (; i + 2 < b.length; i += 3) {
      const v = (b[i] << 16) | (b[i + 1] << 8) | b[i + 2];
      s += B64[v >> 18] + B64[(v >> 12) & 63] + B64[(v >> 6) & 63] + B64[v & 63];
    }
    if (b.length - i === 1) {
      const v = b[i] << 16;
      s += B64[v >> 18] + B64[(v >> 12) & 63];
    } else if (b.length - i === 2) {
      const v = (b[i] << 16) | (b[i + 1] << 8);
      s += B64[v >> 18] + B64[(v >> 12) & 63] + B64[(v >> 6) & 63];
    }
    return s;
  }

  /** Strict unpadded base64url: no padding, no other alphabet, zero trailing bits. */
  function b64decode(s) {
    if (s.length % 4 === 1) fail('PARSE', 'b64 length');
    const out = new Uint8Array(Math.floor((s.length * 3) / 4));
    let acc = 0;
    let bits = 0;
    let o = 0;
    for (const c of s) {
      const v = B64REV.get(c);
      if (v === undefined) fail('PARSE', 'b64 char');
      acc = ((acc << 6) | v) & 0xffffff;
      bits += 6;
      if (bits >= 8) {
        bits -= 8;
        out[o++] = (acc >> bits) & 0xff;
      }
    }
    if (acc & ((1 << bits) - 1)) fail('PARSE', 'b64 trailing bits');
    return out;
  }

  const u32be = (n) => new Uint8Array([n >>> 24, (n >>> 16) & 0xff, (n >>> 8) & 0xff, n & 0xff]);
  const readU32 = (b, o) => ((b[o] << 24) | (b[o + 1] << 16) | (b[o + 2] << 8) | b[o + 3]) >>> 0;

  // ---- KDF (section 3.3) ----

  const sha256 = (...parts) => sha256raw(concat(...parts));
  const hmac = (key, ...parts) => hmacraw(sha256raw, key, concat(...parts));
  const extract = (salt, ...ikm) => hmac(salt, ...ikm);
  /** HKDF-Expand for L = 32: the single block HMAC(prk, info || 0x01). */
  const expand = (prk, ...info) => hmac(prk, ...info, new Uint8Array([1]));

  const pairPsk = (pairSecret) => expand(extract(LABEL.pair, pairSecret), LABEL.pairPsk);
  const prk0Of = (psk) => extract(sha256(PROTO), psk);
  const kTagOf = (prk0) => expand(prk0, LABEL.tag);

  function chTag(kTag, header, ec, ek) {
    return hmac(kTag, header, ec, sha256(ek)).slice(0, 16);
  }

  function x25519Shared(priv, pub) {
    let ss;
    try {
      ss = x25519.getSharedSecret(priv, pub);
    } catch {
      fail('HS_BAD_KEY');
    }
    if (ss.every((b) => b === 0)) fail('HS_BAD_KEY');
    return ss;
  }

  /** FIPS 203 7.2 modulus check on the 1152-byte polynomial part of ek. */
  function ekCheck(ek) {
    let bad = 0;
    for (let i = 0; i < EK_POLY_LEN; i += 3) {
      const a = ek[i] | ((ek[i + 1] & 0x0f) << 8);
      const b = (ek[i + 1] >> 4) | (ek[i + 2] << 4);
      bad |= (a >= 3329) | (b >= 3329);
    }
    return bad === 0;
  }

  function middle(mode, prk0, ssK, ssX, ch, shHead) {
    const th1 = sha256(PROTO, ch, shHead);
    const prk1 = extract(prk0, ssK, ssX, th1);
    const finH = hmac(expand(prk1, LABEL.finH), th1);
    const th2 = sha256(th1, finH);
    return {
      mode,
      th1,
      th2,
      finH,
      kFinC: () => expand(prk1, LABEL.finC),
      finish(finC) {
        const th3 = sha256(th2, finC);
        const keys = {
          mode,
          th1,
          th2,
          th3,
          kC2h: expand(prk1, LABEL.c2h, th3),
          kH2c: expand(prk1, LABEL.h2c, th3),
          kSas: mode === MODE_PAIRING ? expand(prk1, LABEL.sas, th3) : null,
        };
        prk1.fill(0);
        return keys;
      },
    };
  }

  // ---- handshake (sections 3.2, 3.3) ----

  /**
   * Client side. `secret` is the 32-byte psk_dev (MODE_PAIRED) or the 16-byte QR pair secret
   * (MODE_PAIRING). `rand` = {e_c, d, z}, 32 bytes each; omitted means fresh OS randomness.
   */
  class ClientHs {
    constructor(mode, secret, rand) {
      if (mode === MODE_PAIRED ? secret.length !== 32 : mode !== MODE_PAIRING || secret.length !== 16) {
        fail('ARG', 'secret');
      }
      rand = rand || { e_c: randomBytes(32), d: randomBytes(32), z: randomBytes(32) };
      const psk = mode === MODE_PAIRED ? secret : pairPsk(secret);
      this.mode = mode;
      this.prk0 = prk0Of(psk);
      const kTag = kTagOf(this.prk0);
      const kp = ml_kem768.keygen(concat(rand.d, rand.z));
      this.dk = kp.secretKey;
      this.ec = Uint8Array.from(rand.e_c);
      const header = new Uint8Array([TYPE_CH, VERSION, mode]);
      const ecPub = x25519.getPublicKey(this.ec);
      this.ch = concat(header, chTag(kTag, header, ecPub, kp.publicKey), ecPub, kp.publicKey);
    }

    /** Returns {cf, keys}; throws E2eeError PARSE | HS_BAD_KEY | HS_AUTH. */
    finish(sh) {
      if (sh.length !== SH_LEN || sh[0] !== TYPE_SH) fail('PARSE', 'SH');
      if (!this.dk) fail('ARG', 'finished');
      const eh = sh.subarray(1, 33);
      const ct = sh.subarray(33, 33 + CT_LEN);
      let ssK, ssX, mid;
      try {
        ssK = ml_kem768.decapsulate(ct, this.dk);
        ssX = x25519Shared(this.ec, eh);
        mid = middle(this.mode, this.prk0, ssK, ssX, this.ch, sh.subarray(0, SH_TH1_LEN));
      } finally {
        this.wipe();
        ssK?.fill(0);
        ssX?.fill(0);
      }
      if (!ctEqual(mid.finH, sh.subarray(SH_TH1_LEN))) fail('HS_AUTH');
      const finC = hmac(mid.kFinC(), mid.th2);
      return { cf: concat(new Uint8Array([TYPE_CF]), finC), keys: mid.finish(finC) };
    }

    wipe() {
      if (this.dk) this.dk.fill(0);
      this.ec.fill(0);
      this.prk0?.fill(0);
      this.dk = null;
      this.prk0 = null;
    }
  }

  /** Parses a CH. Throws PARSE | VERSION. */
  function parseCh(b) {
    if (b.length !== CH_LEN || b[0] !== TYPE_CH) fail('PARSE', 'CH');
    if (b[1] !== VERSION) fail('VERSION');
    if (b[2] !== MODE_PAIRED && b[2] !== MODE_PAIRING) fail('PARSE', 'mode');
    return {
      bytes: b,
      mode: b[2],
      header: b.subarray(0, 3),
      tag: b.subarray(3, 19),
      ec: b.subarray(19, 51),
      ek: b.subarray(51),
    };
  }

  /** Host key for one candidate psk (or pair secret in MODE_PAIRING). */
  function hostKey(mode, secret) {
    const prk0 = prk0Of(mode === MODE_PAIRED ? secret : pairPsk(secret));
    return { mode, prk0, kTag: kTagOf(prk0) };
  }

  function hostTagOk(ch, key) {
    const t = chTag(key.kTag, ch.header, ch.ec, ch.ek);
    return ctEqual(t, ch.tag) && key.mode === ch.mode;
  }

  /**
   * Host side, used by the tests and the Node fake host. `rand` = {e_h, m}.
   * Returns {sh, finish(cf) -> keys}; throws UNKNOWN_KEY | BAD_KEY | HS_BAD_KEY, finish PARSE | HS_AUTH.
   */
  function hostRespond(ch, key, rand) {
    if (!hostTagOk(ch, key)) fail('UNKNOWN_KEY');
    if (!ekCheck(ch.ek)) fail('BAD_KEY');
    const ssX = x25519Shared(rand.e_h, ch.ec);
    let enc;
    try {
      enc = ml_kem768.encapsulate(ch.ek, rand.m);
    } catch {
      fail('BAD_KEY');
    }
    const head = concat(new Uint8Array([TYPE_SH]), x25519.getPublicKey(rand.e_h), enc.cipherText);
    const mid = middle(ch.mode, key.prk0, enc.sharedSecret, ssX, ch.bytes, head);
    return {
      sh: concat(head, mid.finH),
      finish(cf) {
        if (cf.length !== CF_LEN || cf[0] !== TYPE_CF) fail('PARSE', 'CF');
        const finC = cf.subarray(1);
        if (!ctEqual(hmac(mid.kFinC(), mid.th2), finC)) fail('HS_AUTH');
        return mid.finish(Uint8Array.from(finC));
      },
    };
  }

  // ---- records (section 3.6) ----

  const DIR_C2H = 0x01;
  const DIR_H2C = 0x02;
  const MAX_PAYLOAD = 65531;
  const OVERHEAD = 5 + 16;
  const MAX_FRAME = MAX_PAYLOAD + OVERHEAD;
  const CTR_LIMIT = 2 ** 32;

  const K = {
    REQ: 0x10,
    REQ_BODY: 0x11,
    REQ_END: 0x12,
    RES_HEAD: 0x20,
    RES_DATA: 0x21,
    RES_END: 0x22,
    RES_ERR: 0x23,
    CANCEL: 0x30,
    WINDOW: 0x31,
    PING: 0x40,
    PONG: 0x41,
    SESSION: 0x50,
    ROUTES: 0x51,
    HELLO: 0x52,
    PAIR_NONCE: 0x53,
    PAIR_REVEAL: 0x54,
    PAIR_STATE: 0x55,
    GRANT: 0x56,
    DENIED: 0x57,
    CLOSE: 0x60,
    REVOKED: 0x61,
  };

  // [c2h allowed, h2c allowed, streams: 'odd' | 'zero' | 'any']
  const RULES = new Map([
    ...[K.REQ, K.REQ_BODY, K.REQ_END, K.CANCEL].map((k) => [k, [true, false, 'odd']]),
    ...[K.RES_HEAD, K.RES_DATA, K.RES_END, K.RES_ERR].map((k) => [k, [false, true, 'odd']]),
    [K.WINDOW, [true, true, 'any']],
    ...[K.PING, K.PONG, K.CLOSE].map((k) => [k, [true, true, 'zero']]),
    ...[K.SESSION, K.ROUTES, K.PAIR_NONCE, K.PAIR_STATE, K.GRANT, K.DENIED, K.REVOKED].map((k) => [
      k,
      [false, true, 'zero'],
    ]),
    ...[K.HELLO, K.PAIR_REVEAL].map((k) => [k, [true, false, 'zero']]),
  ]);

  function kindAllowed(dir, kind, stream) {
    const r = RULES.get(kind);
    if (!r) return false;
    const dirOk = dir === DIR_C2H ? r[0] : r[1];
    const streamOk = r[2] === 'any' || (r[2] === 'odd' ? stream % 2 === 1 : stream === 0);
    return dirOk && streamOk;
  }

  function nonce(dir, ctr) {
    const n = new Uint8Array(12);
    n[0] = dir;
    new DataView(n.buffer).setBigUint64(4, BigInt(ctr));
    return n;
  }

  function counterOk(ctr, kind) {
    return ctr < CTR_LIMIT || (ctr === CTR_LIMIT && kind === K.CLOSE);
  }

  /** Seals one record at an explicit counter. Throws TOO_LARGE | ROTATE. */
  function sealAt(key, dir, ctr, kind, stream, payload) {
    if (payload.length > MAX_PAYLOAD) fail('TOO_LARGE');
    if (!counterOk(ctr, kind)) fail('ROTATE');
    const pt = concat(new Uint8Array([kind]), u32be(stream), payload);
    return gcm(key, nonce(dir, ctr)).encrypt(pt);
  }

  /** Opens one record at an explicit counter. Throws TOO_LARGE | REC_AUTH | ROTATE | PROTOCOL. */
  function openAt(key, dir, ctr, frame) {
    if (frame.length > MAX_FRAME) fail('TOO_LARGE');
    if (frame.length < OVERHEAD) fail('REC_AUTH');
    if (ctr > CTR_LIMIT) fail('ROTATE');
    let pt;
    try {
      pt = gcm(key, nonce(dir, ctr)).decrypt(frame);
    } catch {
      fail('REC_AUTH');
    }
    const kind = pt[0];
    const stream = readU32(pt, 1);
    if (!counterOk(ctr, kind) || !kindAllowed(dir, kind, stream)) fail('PROTOCOL');
    return { kind, stream, payload: pt.subarray(5) };
  }

  class Sealer {
    constructor(key, dir) {
      this.key = Uint8Array.from(key);
      this.dir = dir;
      this.ctr = 0;
    }
    mustRotate() {
      return this.ctr >= CTR_LIMIT;
    }
    seal(kind, stream, payload = new Uint8Array(0)) {
      if (!this.key) fail('CLOSED');
      const f = sealAt(this.key, this.dir, this.ctr, kind, stream, payload);
      this.ctr++;
      return f;
    }
    wipe() {
      this.key?.fill(0);
      this.key = null;
    }
  }

  class Opener {
    constructor(key, dir) {
      this.key = Uint8Array.from(key);
      this.dir = dir;
      this.ctr = 0;
    }
    open(frame) {
      if (!this.key) fail('CLOSED');
      const r = openAt(this.key, this.dir, this.ctr, frame);
      this.ctr++;
      return r;
    }
    wipe() {
      this.key?.fill(0);
      this.key = null;
    }
  }

  const clientRecords = (keys) => [new Sealer(keys.kC2h, DIR_C2H), new Opener(keys.kH2c, DIR_H2C)];
  const hostRecords = (keys) => [new Sealer(keys.kH2c, DIR_H2C), new Opener(keys.kC2h, DIR_C2H)];

  // ---- pairing helpers (sections 3.4, 3.5) ----

  function fragment(pairSecret) {
    if (pairSecret.length !== 16) fail('ARG');
    return b64encode(concat(new Uint8Array([0x01]), pairSecret));
  }

  function parseFragment(frag) {
    if (frag.length !== 23) fail('PARSE', 'fragment');
    const raw = b64decode(frag);
    if (raw[0] !== 0x01) fail('VERSION');
    return raw.slice(1);
  }

  const pairUrl = (route, pairSecret) => `${route}#${fragment(pairSecret)}`;

  /** Returns {route, pairSecret}; route ends with '/'. */
  function parsePairUrl(url) {
    const i = url.indexOf('#');
    if (i < 0) fail('PARSE');
    const route = url.slice(0, i);
    if (!(route.startsWith('https://') || route.startsWith('http://')) || !route.endsWith('/')) {
      fail('PARSE', 'route');
    }
    return { route, pairSecret: parseFragment(url.slice(i + 1)) };
  }

  const commitOf = (nC) => sha256(LABEL.commit, nC);
  const verifyCommit = (commit, nC) => ctEqual(commitOf(nC), commit);

  function sas(kSas, nC, nH) {
    return readU32(hmac(kSas, nC, nH), 0) % 1000000;
  }

  function formatSas(code) {
    const s = String(code % 1000000).padStart(6, '0');
    return `${s.slice(0, 3)} ${s.slice(3)}`;
  }

  // ---- tunnel client (sections 3.2, 3.6, 4.1, 5.5) ----

  const STREAM_WINDOW = 262144;
  const CHUNK = 16384;
  const MAX_STREAMS = 16;
  const RELAY_HOST_DOWN = 0xf1;
  const RELAY_HOST_UP = 0xf2;

  /** Close codes from 4.7 that the client maps to reject reasons. */
  const CLOSE_REASON = {
    4403: 'UNKNOWN_KEY',
    4400: 'PROTOCOL',
    4429: 'BUSY',
    4426: 'VERSION',
    4409: 'DUPLICATE',
    4410: 'GONE',
    4408: 'TIMEOUT',
    4502: 'HOST_RESTARTED',
    4507: 'OVERFLOW',
  };

  function toBytes(data) {
    if (data instanceof Uint8Array) return data;
    if (data instanceof ArrayBuffer) return new Uint8Array(data);
    if (ArrayBuffer.isView(data)) return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
    return null;
  }

  function deferred() {
    let resolve;
    let reject;
    const promise = new Promise((a, b) => {
      resolve = a;
      reject = b;
    });
    return { promise, resolve, reject };
  }

  /** Async queue of stream events with a pull-side hook for flow-control credit. */
  class Inbox {
    constructor(onTake) {
      this.items = [];
      this.waiters = [];
      this.done = null;
      this.onTake = onTake;
    }
    push(item) {
      const w = this.waiters.shift();
      if (w) {
        this.onTake(item);
        w.resolve({ value: item, done: false });
      } else this.items.push(item);
    }
    end(err) {
      if (this.done) return;
      this.done = { err };
      for (const w of this.waiters.splice(0)) err ? w.reject(err) : w.resolve({ done: true });
    }
    next() {
      if (this.items.length) {
        const item = this.items.shift();
        this.onTake(item);
        return Promise.resolve({ value: item, done: false });
      }
      if (this.done) {
        return this.done.err ? Promise.reject(this.done.err) : Promise.resolve({ done: true });
      }
      const d = deferred();
      this.waiters.push(d);
      return d.promise;
    }
    [Symbol.asyncIterator]() {
      return this;
    }
  }

  class Stream {
    constructor(tunnel, id) {
      this.tunnel = tunnel;
      this.id = id;
      this.sendCredit = STREAM_WINDOW;
      this.creditWaiters = [];
      this.closed = false;
      this.inbox = new Inbox((ev) => {
        if (ev.type === 'data' && ev.data.length && !this.closed && !tunnel.closed) {
          tunnel._send(K.WINDOW, id, u32be(ev.data.length));
        }
      });
    }

    async _waitCredit() {
      while (this.sendCredit <= 0 && !this.closed) {
        const d = deferred();
        this.creditWaiters.push(d);
        await d.promise;
      }
      if (this.closed) throw new E2eeError('cancelled');
    }

    _credit(n) {
      this.sendCredit += n;
      for (const w of this.creditWaiters.splice(0)) w.resolve();
    }

    /** Sends request body bytes (or `op || data` on a PTY stream), honouring flow control. */
    async write(bytes) {
      bytes = toBytes(typeof bytes === 'string' ? utf8(bytes) : bytes);
      for (let o = 0; o < bytes.length; ) {
        await this._waitCredit();
        const n = Math.min(CHUNK, this.sendCredit, bytes.length - o);
        this.sendCredit -= n;
        this.tunnel._send(K.REQ_BODY, this.id, bytes.subarray(o, o + n));
        o += n;
      }
    }

    end() {
      if (!this.closed) this.tunnel._send(K.REQ_END, this.id);
    }

    cancel() {
      if (this.closed) return;
      this.tunnel._send(K.CANCEL, this.id);
      this._close(new E2eeError('cancelled'));
    }

    _close(err) {
      if (this.closed) return;
      this.closed = true;
      this.tunnel.streams.delete(this.id);
      for (const w of this.creditWaiters.splice(0)) w.resolve();
      this.inbox.end(err);
      this.tunnel._streamFreed();
    }

    /** Events: {type:'head', status, headers} | {type:'data', data} | {type:'error', code, msg}. */
    events() {
      return this.inbox;
    }
  }

  /** Response over a tunnel stream; body is read once with text(), json(), bytes() or chunks(). */
  class TunnelResponse {
    constructor(stream, head) {
      this.stream = stream;
      this.status = head.status;
      this.headers = head.headers;
      this.ok = head.status >= 200 && head.status < 300;
    }
    async *chunks() {
      for await (const ev of this.stream.events()) {
        if (ev.type === 'data') yield ev.data;
        else if (ev.type === 'error') throw new E2eeError(ev.code, ev.msg);
      }
    }
    async bytes() {
      const parts = [];
      for await (const c of this.chunks()) parts.push(c);
      return concat(...parts);
    }
    async text() {
      return fromUtf8(await this.bytes());
    }
    async json() {
      return JSON.parse(await this.text());
    }
    cancel() {
      this.stream.cancel();
    }
  }

  /**
   * One established pq-e2ee-v1 session over a WebSocket-like pipe
   * ({binaryType, send, close, onmessage, onclose}).
   *
   * Callbacks in `opts`: onControl(kind, json) for stream-0 records (SESSION, ROUTES, PAIR_*,
   * GRANT, DENIED, REVOKED), onClose({code, reason}) once when the session ends.
   */
  class Tunnel {
    constructor(ws, keys, opts = {}) {
      this.ws = ws;
      this.keys = keys;
      this.mode = keys.mode;
      [this.sealer, this.opener] = clientRecords(keys);
      this.opts = opts;
      this.streams = new Map();
      this.nextId = 1;
      this.slotWaiters = [];
      this.pings = new Map();
      this.pingSeq = 0;
      this.closed = false;
      this.controlWaiters = [];
      this.session = null;
      this.routes = null;
    }

    _attach() {
      this.ws.onmessage = (ev) => this._onMessage(ev.data);
      this.ws.onclose = (ev) => this._end({ code: CLOSE_REASON[ev.code] || 'CLOSED', ws: ev.code });
    }

    _onMessage(data) {
      if (this.closed) return;
      if (typeof data === 'string') {
        this.opts.onText?.(data);
        return;
      }
      let rec;
      try {
        rec = this.opener.open(toBytes(data));
      } catch (e) {
        this._fatal(e.code === 'PROTOCOL' ? 'PROTOCOL' : 'REC_AUTH');
        return;
      }
      if (this.mode === MODE_PAIRED && rec.kind >= K.HELLO && rec.kind <= K.DENIED) {
        this._fatal('PROTOCOL');
        return;
      }
      try {
        if (rec.stream === 0) this._onControl(rec);
        else this._onStream(rec);
      } catch {
        this._fatal('PROTOCOL');
      }
    }

    _onControl(rec) {
      const { kind, payload } = rec;
      if (kind === K.WINDOW) return;
      if (kind === K.PING) {
        this._send(K.PONG, 0, payload);
        return;
      }
      if (kind === K.PONG) {
        const key = hex(payload);
        const d = this.pings.get(key);
        if (d) {
          this.pings.delete(key);
          d.resolve();
        }
        return;
      }
      if (kind === K.REVOKED) {
        this.opts.onControl?.(kind, null);
        this._end({ code: 'REVOKED' });
        this.ws.close(1000);
        return;
      }
      let json = null;
      try {
        json = payload.length ? JSON.parse(fromUtf8(payload)) : null;
      } catch {
        this._fatal('PROTOCOL');
        return;
      }
      if (kind === K.CLOSE) {
        this._end({ code: json?.code || 'CLOSE' });
        this.ws.close(1000);
        return;
      }
      if (kind === K.SESSION) this.session = json;
      if (kind === K.ROUTES) this.routes = json;
      this.opts.onControl?.(kind, json);
      const waiters = this.controlWaiters;
      this.controlWaiters = [];
      for (const w of waiters) {
        if (w.kinds.includes(kind)) w.d.resolve({ kind, json });
        else this.controlWaiters.push(w);
      }
    }

    _onStream(rec) {
      const s = this.streams.get(rec.stream);
      if (rec.kind === K.WINDOW) {
        if (s && rec.payload.length === 4) s._credit(readU32(rec.payload, 0));
        return;
      }
      if (!s) return;
      switch (rec.kind) {
        case K.RES_HEAD: {
          const h = JSON.parse(fromUtf8(rec.payload));
          s.inbox.push({ type: 'head', status: h.s, headers: h.h || {} });
          break;
        }
        case K.RES_DATA:
          s.inbox.push({ type: 'data', data: rec.payload });
          break;
        case K.RES_END:
          s._close();
          break;
        case K.RES_ERR: {
          let e = {};
          try {
            e = JSON.parse(fromUtf8(rec.payload));
          } catch {}
          s.inbox.push({ type: 'error', code: e.code || 'internal', msg: e.msg || '' });
          s._close();
          break;
        }
      }
    }

    _send(kind, stream, payload = new Uint8Array(0)) {
      if (this.closed) throw new E2eeError('CLOSED');
      if (this.sealer.mustRotate()) {
        this.ws.send(this.sealer.seal(K.CLOSE, 0, utf8('{"code":"ROTATE"}')));
        this._end({ code: 'ROTATE' });
        this.ws.close(1000);
        throw new E2eeError('ROTATE');
      }
      this.ws.send(this.sealer.seal(kind, stream, payload));
    }

    /** Sends a stream-0 control record with a JSON body (HELLO, PAIR_REVEAL). */
    sendControl(kind, json) {
      this._send(kind, 0, utf8(JSON.stringify(json)));
    }

    /** Resolves with the next stream-0 record of one of `kinds`. */
    waitControl(kinds, timeoutMs = 0) {
      const d = deferred();
      const w = { kinds, d };
      this.controlWaiters.push(w);
      if (timeoutMs) {
        const t = setTimeout(() => {
          this.controlWaiters = this.controlWaiters.filter((x) => x !== w);
          d.reject(new E2eeError('TIMEOUT'));
        }, timeoutMs);
        d.promise.finally(() => clearTimeout(t)).catch(() => {});
      }
      return d.promise;
    }

    async _slot() {
      while (this.streams.size >= MAX_STREAMS) {
        if (this.closed) throw new E2eeError('CLOSED');
        const d = deferred();
        this.slotWaiters.push(d);
        await d.promise;
      }
      if (this.closed) throw new E2eeError('CLOSED');
    }

    _streamFreed() {
      const w = this.slotWaiters.shift();
      if (w) w.resolve();
    }

    /** Opens a client stream with a REQ head; `head` = {m, p, h?, up?}. */
    async open(head) {
      await this._slot();
      const id = this.nextId;
      this.nextId += 2;
      const s = new Stream(this, id);
      this.streams.set(id, s);
      this._send(K.REQ, id, utf8(JSON.stringify(head)));
      return s;
    }

    /**
     * fetch-shaped request through the tunnel. `body`: string | Uint8Array | undefined.
     * Resolves at RES_HEAD with a TunnelResponse; rejects with E2eeError on RES_ERR.
     */
    async request(method, path, { headers = {}, body, signal } = {}) {
      const s = await this.open({ m: method, p: path, h: headers });
      signal?.addEventListener('abort', () => s.cancel(), { once: true });
      try {
        if (body !== undefined && body !== null) await s.write(body);
        s.end();
        const { value, done } = await s.events().next();
        if (done) throw new E2eeError('internal', 'stream ended before RES_HEAD');
        if (value.type === 'error') throw new E2eeError(value.code, value.msg);
        return new TunnelResponse(s, value);
      } catch (e) {
        s.cancel();
        throw e;
      }
    }

    /** PTY stream: resolves after RES_HEAD 101; write(op || data) and read events(). */
    async openPty(path) {
      const s = await this.open({ m: 'GET', p: path, up: 'pty' });
      const { value, done } = await s.events().next();
      if (done || value.type !== 'head' || value.status !== 101) {
        s.cancel();
        throw new E2eeError(value?.code || 'bad_request', value?.msg || `status ${value?.status}`);
      }
      return s;
    }

    /** End-to-end PING (5.5): resolves on the matching PONG, rejects after `timeoutMs`. */
    ping(timeoutMs = 5000) {
      const echo = new Uint8Array(8);
      new DataView(echo.buffer).setBigUint64(0, BigInt(++this.pingSeq));
      const d = deferred();
      this.pings.set(hex(echo), d);
      const t = setTimeout(() => {
        this.pings.delete(hex(echo));
        d.reject(new E2eeError('TIMEOUT'));
      }, timeoutMs);
      this._send(K.PING, 0, echo);
      return d.promise.finally(() => clearTimeout(t));
    }

    /**
     * Pairing flow after a MODE_PAIRING handshake (3.4). `hello` = {label, platform};
     * onCode(sasNumber, sasText) runs once the code is known. Resolves with the GRANT json,
     * rejects with E2eeError('DENIED', reason) or PAIR_FAIL / TIMEOUT.
     */
    async pair(hello, onCode, { nC = randomBytes(16), timeoutMs = 10000 } = {}) {
      if (this.mode !== MODE_PAIRING) fail('ARG', 'not a pairing session');
      if (!this.session) await this.waitControl([K.SESSION], timeoutMs);
      const nonceP = this.waitControl([K.PAIR_NONCE, K.DENIED], timeoutMs);
      this.sendControl(K.HELLO, { ...hello, commit: b64encode(commitOf(nC)) });
      const nonceRec = await nonceP;
      if (nonceRec.kind === K.DENIED) throw new E2eeError('DENIED', nonceRec.json?.reason);
      const nH = b64decode(nonceRec.json.n_h);
      if (nH.length !== 16) fail('PROTOCOL', 'n_h');
      const grantP = this.waitControl([K.GRANT, K.DENIED]);
      this.sendControl(K.PAIR_REVEAL, { n_c: b64encode(nC) });
      const code = sas(this.keys.kSas, nC, nH);
      onCode?.(code, formatSas(code));
      const end = await grantP;
      if (end.kind === K.DENIED) throw new E2eeError('DENIED', end.json?.reason);
      return end.json;
    }

    _fatal(code) {
      if (this.closed) return;
      try {
        this.ws.send(this.sealer.seal(K.CLOSE, 0, utf8(JSON.stringify({ code }))));
      } catch {}
      this._end({ code });
      this.ws.close(4400);
    }

    _end(info) {
      if (this.closed) return;
      this.closed = true;
      const err = new E2eeError(info.code);
      for (const s of [...this.streams.values()]) s._close(err);
      for (const w of this.slotWaiters.splice(0)) w.resolve();
      for (const d of this.pings.values()) d.reject(err);
      this.pings.clear();
      for (const w of this.controlWaiters.splice(0)) w.d.reject(err);
      this.sealer.wipe();
      this.opener.wipe();
      for (const k of ['kC2h', 'kH2c', 'kSas']) this.keys[k]?.fill(0);
      this.opts.onClose?.(info);
    }

    close() {
      if (this.closed) return;
      try {
        this.ws.send(this.sealer.seal(K.CLOSE, 0, utf8('{"code":"SHUTDOWN"}')));
      } catch {}
      this._end({ code: 'SHUTDOWN' });
      this.ws.close(1000);
    }
  }

  /**
   * Runs the handshake on an open WebSocket-like pipe and resolves with a Tunnel.
   * Handles relay HOST_DOWN/HOST_UP (0xF1/0xF2): waits on HOST_DOWN, re-sends a fresh CH on HOST_UP.
   * opts: timeoutMs (8000), rand (test seeds, first CH only), onWaiting(bool), plus Tunnel opts.
   * Rejects with E2eeError: TIMEOUT, CLOSED, a CLOSE_REASON code, PARSE, HS_BAD_KEY, HS_AUTH.
   */
  function connect(ws, mode, secret, opts = {}) {
    ws.binaryType = 'arraybuffer';
    const timeoutMs = opts.timeoutMs ?? 8000;
    return new Promise((resolve, reject) => {
      let hs = new ClientHs(mode, secret, opts.rand);
      let timer = null;
      let done = false;
      const arm = () => {
        clearTimeout(timer);
        timer = setTimeout(() => finish(new E2eeError('TIMEOUT')), timeoutMs);
      };
      const finish = (err, tunnel) => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        hs?.wipe();
        if (err) {
          ws.onmessage = null;
          ws.onclose = null;
          try {
            ws.close(err.code === 'TIMEOUT' ? 4408 : 1000);
          } catch {}
          reject(err);
        } else resolve(tunnel);
      };
      ws.onclose = (ev) => finish(new E2eeError(CLOSE_REASON[ev.code] || 'CLOSED', `ws ${ev.code}`));
      ws.onmessage = (ev) => {
        if (done || typeof ev.data === 'string') return;
        const b = toBytes(ev.data);
        if (b.length === 1 && b[0] === RELAY_HOST_DOWN) {
          clearTimeout(timer);
          opts.onWaiting?.(true);
          return;
        }
        if (b.length === 1 && b[0] === RELAY_HOST_UP) {
          opts.onWaiting?.(false);
          hs.wipe();
          hs = new ClientHs(mode, secret);
          ws.send(hs.ch);
          arm();
          return;
        }
        try {
          const { cf, keys } = hs.finish(b);
          hs = null;
          const tunnel = new Tunnel(ws, keys, opts);
          ws.send(cf);
          tunnel._attach();
          finish(null, tunnel);
        } catch (e) {
          finish(e instanceof E2eeError ? e : new E2eeError('PARSE', String(e)));
        }
      };
      ws.send(hs.ch);
      arm();
    });
  }

  // ---- route racer (section 7.2) ----

  const ROUTE_ORDER = ['tailscale', 'lan', 'relay'];

  /**
   * Orders the route book: last winner first, then tailscale, lan, relay. On an https: page,
   * ws: routes are dropped (mixed content).
   */
  function orderRoutes(routes, lastWinnerUrl, pageProtocol = 'http:') {
    const usable = routes.filter((r) => pageProtocol !== 'https:' || r.url.startsWith('wss:'));
    const rank = (r) =>
      r.url === lastWinnerUrl ? -1 : ROUTE_ORDER.indexOf(r.k) < 0 ? ROUTE_ORDER.length : ROUTE_ORDER.indexOf(r.k);
    return usable
      .map((r, i) => [r, i])
      .sort((a, b) => rank(a[0]) - rank(b[0]) || a[1] - b[1])
      .map(([r]) => r);
  }

  /**
   * Races WebSocket opens: at most 2 in flight, the next one 300 ms after the previous, connect
   * timeout 1.5 s (8 s for relay). Resolves {ws, route} for the first OPEN and closes the rest
   * before any CH is sent; rejects E2eeError('UNREACHABLE') when every route fails.
   * `openSocket(url)` defaults to `new WebSocket(url)`.
   */
  function raceRoutes(ordered, { openSocket = (u) => new WebSocket(u), staggerMs = 300 } = {}) {
    return new Promise((resolve, reject) => {
      const live = new Set();
      let next = 0;
      let won = false;
      let stagger = null;
      const timeoutOf = (r) => (r.k === 'relay' ? 8000 : 1500);

      const launch = () => {
        clearTimeout(stagger);
        if (won) return;
        while (live.size < 2 && next < ordered.length) {
          start(ordered[next++]);
          if (live.size < 2 && next < ordered.length) {
            stagger = setTimeout(launch, staggerMs);
            return;
          }
        }
        if (!live.size && next >= ordered.length) reject(new E2eeError('UNREACHABLE'));
      };

      const start = (route) => {
        let ws;
        try {
          ws = openSocket(route.url);
        } catch {
          return;
        }
        ws.binaryType = 'arraybuffer';
        const entry = { ws, route };
        live.add(entry);
        const t = setTimeout(() => drop(entry, true), timeoutOf(route));
        entry.t = t;
        ws.onopen = () => {
          if (won) return;
          won = true;
          clearTimeout(t);
          clearTimeout(stagger);
          live.delete(entry);
          for (const o of live) drop(o, false);
          ws.onopen = ws.onerror = ws.onclose = null;
          resolve({ ws, route });
        };
        ws.onerror = ws.onclose = () => drop(entry, true);
      };

      const drop = (entry, relaunch) => {
        if (!live.has(entry)) return;
        live.delete(entry);
        clearTimeout(entry.t);
        entry.ws.onopen = entry.ws.onerror = entry.ws.onclose = null;
        try {
          entry.ws.close();
        } catch {}
        if (relaunch && !won) launch();
      };

      launch();
    });
  }

  const BACKOFF_S = [1, 2, 4, 8, 15, 30];

  /** Backoff delay in ms for the n-th consecutive failed race (0-based), with +-20% jitter. */
  function backoffMs(n, rnd = Math.random) {
    const base = BACKOFF_S[Math.min(n, BACKOFF_S.length - 1)] * 1000;
    return Math.round(base * (0.8 + 0.4 * rnd()));
  }

  return {
    PROTO,
    VERSION,
    MODE_PAIRED,
    MODE_PAIRING,
    CH_LEN,
    SH_LEN,
    CF_LEN,
    E2eeError,
    concat,
    hex,
    unhex,
    ctEqual,
    utf8,
    fromUtf8,
    randomBytes,
    b64encode,
    b64decode,
    sha256,
    hmac,
    extract,
    expand,
    pairPsk,
    prk0Of,
    kTagOf,
    ekCheck,
    ClientHs,
    parseCh,
    hostKey,
    hostTagOk,
    hostRespond,
    DIR_C2H,
    DIR_H2C,
    MAX_PAYLOAD,
    MAX_FRAME,
    CTR_LIMIT,
    K,
    kindAllowed,
    sealAt,
    openAt,
    Sealer,
    Opener,
    clientRecords,
    hostRecords,
    fragment,
    parseFragment,
    pairUrl,
    parsePairUrl,
    commitOf,
    verifyCommit,
    sas,
    formatSas,
    CLOSE_REASON,
    Tunnel,
    connect,
    orderRoutes,
    raceRoutes,
    backoffMs,
  };
})();
