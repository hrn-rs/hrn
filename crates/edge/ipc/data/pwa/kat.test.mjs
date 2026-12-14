// node --test crates/edge/ipc/data/pwa/kat.test.mjs
// Replays V1-V5 and V7 of crates/edge/e2ee/tests/vectors/pq-e2ee-v1.json through e2ee.js + noble.min.js,
// then drives the tunnel client against an in-memory host built from the same code.

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import vm from 'node:vm';

const here = dirname(fileURLToPath(import.meta.url));
const nobleSrc = readFileSync(join(here, 'noble.min.js'));
// One classic script, as the PWA inlines it: noble.min.js, then e2ee.js.
vm.runInThisContext(`${nobleSrc.toString('latin1')}\n${readFileSync(join(here, 'e2ee.js'), 'utf8')}`, {
  filename: 'pwa-inline.js',
});
const E = globalThis.HrnE2ee;
const { hex, unhex } = E;

const fixture = JSON.parse(
  readFileSync(join(here, '../../../e2ee/tests/vectors/pq-e2ee-v1.json'), 'utf8'),
);

const code = (fn) => {
  try {
    fn();
  } catch (e) {
    if (e instanceof E.E2eeError) return e.code;
    throw e;
  }
  return null;
};
const crand = (r) => ({ e_c: unhex(r.e_c), d: unhex(r.d), z: unhex(r.z) });
const hrand = (r) => ({ e_h: unhex(r.e_h), m: unhex(r.m) });
const dirOf = (d) => (d === 'c2h' ? E.DIR_C2H : E.DIR_H2C);

test('noble.min.js matches NOBLE.lock', () => {
  const lock = readFileSync(join(here, 'NOBLE.lock'), 'utf8');
  const want = lock.match(/^sha256 ([0-9a-f]{64})$/m)[1];
  assert.equal(createHash('sha256').update(nobleSrc).digest('hex'), want);
  assert.equal(Number(lock.match(/^bytes (\d+)$/m)[1]), nobleSrc.length);
});

test('suite', () => {
  assert.equal(fixture.suite, 'hrn-pq-e2ee-v1');
  assert.equal(new TextDecoder().decode(E.PROTO), fixture.suite);
});

test('V1 KDF chain', () => {
  assert.equal(fixture.V1.length, 2);
  for (const v of fixture.V1) {
    let psk = unhex(v.psk);
    if (v.name === 'pairing') {
      psk = E.pairPsk(unhex(v.pair_secret));
      assert.equal(hex(psk), v.psk);
    }
    const prk0 = E.prk0Of(psk);
    assert.equal(hex(prk0), v.prk0, v.name);
    assert.equal(hex(E.kTagOf(prk0)), v.k_tag, v.name);
  }
});

function replayHandshake(v) {
  const paired = v.mode === 0;
  const secret = unhex(paired ? v.psk : v.pair_secret);
  const mode = paired ? E.MODE_PAIRED : E.MODE_PAIRING;
  const client = new E.ClientHs(mode, secret, crand(v.rand));
  assert.equal(hex(client.ch), v.ch);

  const host = E.hostRespond(E.parseCh(unhex(v.ch)), E.hostKey(mode, secret), hrand(v.rand));
  assert.equal(hex(host.sh), v.sh);

  const { cf, keys } = client.finish(unhex(v.sh));
  assert.equal(hex(cf), v.cf);
  for (const [name, got] of [
    ['th1', keys.th1],
    ['th2', keys.th2],
    ['th3', keys.th3],
    ['k_c2h', keys.kC2h],
    ['k_h2c', keys.kH2c],
  ]) {
    assert.equal(hex(got), v[name], name);
  }
  const hk = host.finish(unhex(v.cf));
  assert.equal(hex(hk.th3), v.th3);
  assert.equal(hex(hk.kH2c), v.k_h2c);
  assert.equal(keys.mode, mode);
  return { keys, hk };
}

test('V2 paired handshake', () => {
  assert.equal(fixture.V2.length, 1);
  const { keys } = replayHandshake(fixture.V2[0]);
  assert.equal(keys.kSas, null);
});

test('V3 pairing handshake, commit and SAS', () => {
  const v = fixture.V3[0];
  const { keys, hk } = replayHandshake(v);
  assert.equal(hex(keys.kSas), v.k_sas);
  assert.equal(hex(hk.kSas), v.k_sas);
  const nC = unhex(v.n_c);
  const nH = unhex(v.n_h);
  const commit = E.commitOf(nC);
  assert.equal(hex(commit), v.commit);
  assert.equal(E.b64encode(commit), v.commit_b64);
  assert.deepEqual(E.b64decode(v.commit_b64), commit);
  assert.ok(E.verifyCommit(commit, nC));
  assert.ok(!E.verifyCommit(commit, nH));
  const n = E.sas(keys.kSas, nC, nH);
  assert.equal(n, v.sas);
  assert.equal(E.formatSas(n), v.sas_text);
});

test('V4 records', () => {
  assert.equal(fixture.V4.length, 15);
  for (const v of fixture.V4) {
    const key = unhex(v.key);
    const dir = dirOf(v.dir);
    const payload = unhex(v.payload);
    const frame = E.sealAt(key, dir, v.ctr, v.kind, v.stream, payload);
    assert.equal(hex(frame), v.frame, `${v.dir} ${v.kind} ${v.ctr}`);
    const rec = E.openAt(key, dir, v.ctr, frame);
    assert.deepEqual([rec.kind, rec.stream, hex(rec.payload)], [v.kind, v.stream, v.payload]);
    const other = dir === E.DIR_C2H ? E.DIR_H2C : E.DIR_C2H;
    assert.equal(
      code(() => E.openAt(key, other, v.ctr, frame)),
      'REC_AUTH',
    );
  }
  const { keys } = replayHandshake(fixture.V2[0]);
  const [sealer] = E.clientRecords(keys);
  const first = fixture.V4.find((v) => v.dir === 'c2h' && v.ctr === 0 && v.kind === E.K.REQ);
  assert.equal(hex(sealer.seal(E.K.REQ, 1, unhex(first.payload))), first.frame);
});

function v5Result(v) {
  const psk = unhex(v.psk ?? '');
  switch (v.check) {
    case 'host_ch':
      return code(() => {
        const ch = E.parseCh(unhex(v.input));
        const key = E.hostKey(E.MODE_PAIRED, psk);
        if (!E.hostTagOk(ch, key)) throw new E.E2eeError('UNKNOWN_KEY');
        E.hostRespond(ch, key, hrand(v.rand));
      });
    case 'client_sh':
      return code(() => new E.ClientHs(E.MODE_PAIRED, psk, crand(v.rand)).finish(unhex(v.input)));
    case 'host_cf': {
      const h = E.hostRespond(E.parseCh(unhex(v.ch)), E.hostKey(E.MODE_PAIRED, psk), hrand(v.rand));
      return code(() => h.finish(unhex(v.input)));
    }
    case 'record_open': {
      const o = new E.Opener(unhex(v.key), dirOf(v.dir));
      return code(() => v.frames.forEach((f) => o.open(unhex(f))));
    }
    default:
      throw new Error(`unknown check ${v.check}`);
  }
}

test('V5 negative', () => {
  assert.equal(fixture.V5.length, 11);
  for (const v of fixture.V5) {
    assert.equal(v5Result(v), v.expect, v.name);
  }
});

test('V5 ek check is explicit', () => {
  for (const name of ['ek_coefficient_ge_q', 'ek_last_coefficient_eq_q']) {
    const v = fixture.V5.find((x) => x.name === name);
    assert.equal(E.ekCheck(E.parseCh(unhex(v.input)).ek), false, name);
  }
  assert.equal(E.ekCheck(E.parseCh(unhex(fixture.V2[0].ch)).ek), true);
});

const CAP_M = [14, 26, 42, 62, 84, 106, 122, 152, 180, 213];
const qrVersionM = (len) => CAP_M.findIndex((c) => len <= c) + 1;

test('V7 pair links', () => {
  assert.equal(fixture.V7.length, 3);
  for (const v of fixture.V7) {
    const secret = unhex(v.pair_secret);
    assert.equal(E.fragment(secret), v.fragment, v.name);
    const url = E.pairUrl(v.route, secret);
    assert.equal(url, v.url, v.name);
    assert.equal(url.length, v.chars, v.name);
    assert.equal(qrVersionM(url.length), v.qr_version, v.name);
    assert.equal(v.qr_ec, 'M');
    const link = E.parsePairUrl(url);
    assert.equal(link.route, v.route);
    assert.equal(hex(link.pairSecret), v.pair_secret);
  }
  const good = fixture.V7[2].url;
  assert.equal(code(() => E.parsePairUrl(good.replace('#', ''))), 'PARSE');
  assert.equal(code(() => E.parsePairUrl(good.replace('/#', '#'))), 'PARSE');
  assert.equal(code(() => E.parsePairUrl(good.replace('#A', '#B'))), 'VERSION');
  assert.equal(code(() => E.parsePairUrl(`${good}A`)), 'PARSE');
  assert.equal(code(() => E.parsePairUrl(good.replace('http://', 'ftp://'))), 'PARSE');
});

test('base64url is strict', () => {
  for (let n = 0; n < 40; n++) {
    const b = Uint8Array.from({ length: n }, (_, i) => (i * 37 + n) & 0xff);
    const s = E.b64encode(b);
    assert.equal(s, Buffer.from(b).toString('base64url'));
    assert.deepEqual(E.b64decode(s), b);
  }
  assert.equal(code(() => E.b64decode('AB=')), 'PARSE');
  assert.equal(code(() => E.b64decode('AB+/')), 'PARSE');
  assert.equal(code(() => E.b64decode('AB')), 'PARSE');
  assert.equal(code(() => E.b64decode('A')), 'PARSE');
});

test('record counter cap', () => {
  const key = new Uint8Array(32).fill(7);
  const limit = E.CTR_LIMIT;
  assert.equal(code(() => E.sealAt(key, E.DIR_C2H, limit, E.K.REQ, 1, new Uint8Array())), 'ROTATE');
  const close = E.sealAt(key, E.DIR_C2H, limit, E.K.CLOSE, 0, new Uint8Array());
  assert.equal(E.openAt(key, E.DIR_C2H, limit, close).kind, E.K.CLOSE);
  assert.equal(code(() => E.openAt(key, E.DIR_C2H, limit + 1, close)), 'ROTATE');
  assert.equal(
    code(() => E.sealAt(key, E.DIR_C2H, 0, E.K.REQ, 1, new Uint8Array(E.MAX_PAYLOAD + 1))),
    'TOO_LARGE',
  );
  const wrongDir = E.sealAt(key, E.DIR_C2H, 0, E.K.RES_DATA, 1, new Uint8Array());
  assert.equal(code(() => E.openAt(key, E.DIR_C2H, 0, wrongDir)), 'PROTOCOL');
  const evenStream = E.sealAt(key, E.DIR_C2H, 0, E.K.REQ, 2, new Uint8Array());
  assert.equal(code(() => E.openAt(key, E.DIR_C2H, 0, evenStream)), 'PROTOCOL');
});

// ---- tunnel client against an in-memory host ----

const tick = () => new Promise((r) => setImmediate(r));

/** Two linked WebSocket-like ends; delivery is async like a real socket. */
function pipePair() {
  const mk = () => ({ binaryType: 'blob', onmessage: null, onclose: null, closed: false });
  const a = mk();
  const b = mk();
  const wire = (from, to) => {
    from.send = (data) => {
      if (from.closed) throw new Error('send on closed socket');
      const copy = typeof data === 'string' ? data : Uint8Array.from(data).buffer;
      setImmediate(() => !to.gone && to.onmessage?.({ data: copy }));
    };
    from.close = (codeNum = 1000) => {
      if (from.closed) return;
      from.closed = true;
      to.closed = true;
      setImmediate(() => {
        from.gone = to.gone = true;
        from.onclose?.({ code: codeNum });
        to.onclose?.({ code: codeNum });
      });
    };
  };
  wire(a, b);
  wire(b, a);
  return [a, b];
}

/**
 * Host: echo service on any path (RES_HEAD 200, body echoed in 16 KiB RES_DATA), WINDOW credit
 * returned for request bodies, pairing per 3.4 when the CH is in pairing mode.
 */
function fakeHost(ws, { psk, pairSecret, onSas, deny, pairedPsk = new Uint8Array(32).fill(0x42) }) {
  const keys = [];
  if (psk) keys.push(E.hostKey(E.MODE_PAIRED, psk));
  if (pairSecret) keys.push(E.hostKey(E.MODE_PAIRING, pairSecret));
  let hs = null;
  let sealer = null;
  let opener = null;
  let mode = null;
  let hello = null;
  let nH = null;
  const streams = new Map();
  const sendRec = (kind, stream, payload) => ws.send(sealer.seal(kind, stream, payload));
  const sendJson = (kind, json) => sendRec(kind, 0, E.utf8(JSON.stringify(json)));
  const state = { reqs: [], windowsSent: 0, closeCode: null };

  ws.onmessage = ({ data }) => {
    const b = new Uint8Array(data);
    if (!hs) {
      const ch = E.parseCh(b);
      const key = keys.find((k) => E.hostTagOk(ch, k));
      if (!key) return ws.close(4403);
      mode = ch.mode;
      hs = E.hostRespond(ch, key, { e_h: E.randomBytes(32), m: E.randomBytes(32) });
      ws.send(hs.sh);
      return;
    }
    if (!sealer) {
      const k = hs.finish(b);
      [sealer, opener] = E.hostRecords(k);
      state.keys = k;
      sendJson(E.K.SESSION, { v: 1, pairing: mode === E.MODE_PAIRING, host_name: 'test-host' });
      if (mode === E.MODE_PAIRED) sendJson(E.K.ROUTES, { v: 1, routes: [] });
      return;
    }
    const rec = opener.open(b);
    if (rec.stream === 0) return onControl(rec);
    let s = streams.get(rec.stream);
    switch (rec.kind) {
      case E.K.REQ:
        s = { head: JSON.parse(E.fromUtf8(rec.payload)), body: [] };
        streams.set(rec.stream, s);
        state.reqs.push(s.head);
        if (s.head.up === 'pty') sendRec(E.K.RES_HEAD, rec.stream, E.utf8('{"s":101}'));
        break;
      case E.K.REQ_BODY:
        if (s.head.up === 'pty') {
          sendRec(E.K.RES_DATA, rec.stream, rec.payload);
          break;
        }
        s.body.push(rec.payload);
        sendRec(E.K.WINDOW, rec.stream, new Uint8Array([0, 0, rec.payload.length >> 8, rec.payload.length & 0xff]));
        state.windowsSent++;
        break;
      case E.K.REQ_END: {
        if (s.head.p === '/missing') {
          sendRec(E.K.RES_ERR, rec.stream, E.utf8('{"code":"not_found","msg":"nope"}'));
          streams.delete(rec.stream);
          break;
        }
        const body = E.concat(...s.body);
        sendRec(E.K.RES_HEAD, rec.stream, E.utf8('{"s":200,"h":{"content-type":"application/octet-stream"}}'));
        for (let o = 0; o < body.length; o += 16384) {
          sendRec(E.K.RES_DATA, rec.stream, body.subarray(o, o + 16384));
        }
        sendRec(E.K.RES_END, rec.stream, new Uint8Array());
        streams.delete(rec.stream);
        break;
      }
      case E.K.CANCEL:
        streams.delete(rec.stream);
        break;
    }
  };

  function onControl(rec) {
    const json = rec.payload.length && rec.kind !== E.K.PING ? JSON.parse(E.fromUtf8(rec.payload)) : null;
    if (rec.kind === E.K.PING) return sendRec(E.K.PONG, 0, rec.payload);
    if (rec.kind === E.K.CLOSE) {
      state.closeCode = json.code;
      return;
    }
    if (rec.kind === E.K.HELLO) {
      hello = json;
      nH = E.randomBytes(16);
      return sendJson(E.K.PAIR_NONCE, { n_h: E.b64encode(nH) });
    }
    if (rec.kind === E.K.PAIR_REVEAL) {
      const nC = E.b64decode(json.n_c);
      if (!E.verifyCommit(E.b64decode(hello.commit), nC)) {
        sendJson(E.K.CLOSE, { code: 'PAIR_FAIL' });
        return ws.close(1000);
      }
      const n = E.sas(state.keys.kSas, nC, nH);
      onSas?.(n, hello);
      sendJson(E.K.PAIR_STATE, { state: 'confirm' });
      if (deny) return sendJson(E.K.DENIED, { reason: 'denied' });
      sendJson(E.K.GRANT, { dev_id: 'dev_test', psk: E.b64encode(pairedPsk), role: 'control' });
    }
  }

  state.revoke = () => {
    sendRec(E.K.REVOKED, 0, new Uint8Array());
  };
  return state;
}

test('tunnel: paired handshake, requests, flow control, errors, PTY, ping', async () => {
  const psk = E.randomBytes(32);
  const [phone, host] = pipePair();
  const hostState = fakeHost(host, { psk });
  const controls = [];
  const t = await E.connect(phone, E.MODE_PAIRED, psk, {
    onControl: (k, j) => controls.push([k, j]),
  });
  assert.equal(phone.binaryType, 'arraybuffer');
  await tick();
  await tick();
  assert.equal(t.session.host_name, 'test-host');
  assert.deepEqual(t.routes, { v: 1, routes: [] });
  assert.deepEqual(
    controls.map(([k]) => k),
    [E.K.SESSION, E.K.ROUTES],
  );

  const r = await t.request('POST', '/api/echo', { headers: { 'content-type': 'text/plain' }, body: 'hello' });
  assert.equal(r.status, 200);
  assert.equal(await r.text(), 'hello');
  assert.deepEqual(hostState.reqs[0], { m: 'POST', p: '/api/echo', h: { 'content-type': 'text/plain' } });

  // 600 KB is more than the 256 KiB window: the body only finishes if WINDOW credit flows back.
  const big = Uint8Array.from({ length: 600000 }, (_, i) => (i * 131 + (i >> 9)) & 0xff);
  const [rb, rs] = await Promise.all([
    t.request('POST', '/big', { body: big }).then((x) => x.bytes()),
    t.request('GET', '/small').then((x) => x.text()),
  ]);
  assert.equal(rs, '');
  assert.equal(hex(E.sha256(rb)), hex(E.sha256(big)));
  assert.ok(hostState.windowsSent >= Math.ceil(big.length / 16384));

  await assert.rejects(t.request('GET', '/missing'), (e) => e.code === 'not_found');

  const pty = await t.openPty('/ws/pty/p1');
  await pty.write(new Uint8Array([1, 0x6c, 0x73]));
  const ev = await pty.events().next();
  assert.deepEqual([...ev.value.data], [1, 0x6c, 0x73]);
  pty.cancel();

  await t.ping(2000);
  assert.equal(t.streams.size, 0);

  const closed = new Promise((res) => (t.opts.onClose = res));
  t.close();
  assert.equal((await closed).code, 'SHUTDOWN');
  await tick();
  assert.equal(hostState.closeCode, 'SHUTDOWN');
});

test('tunnel: stream ids are odd and at most 16 are open', async () => {
  const psk = E.randomBytes(32);
  const [phone, host] = pipePair();
  fakeHost(host, { psk });
  const t = await E.connect(phone, E.MODE_PAIRED, psk);
  const opened = [];
  for (let i = 0; i < 16; i++) opened.push(await t.open({ m: 'GET', p: `/s${i}` }));
  assert.deepEqual(
    opened.map((s) => s.id),
    Array.from({ length: 16 }, (_, i) => 2 * i + 1),
  );
  let seventeenth = null;
  const p = t.open({ m: 'GET', p: '/s16' }).then((s) => (seventeenth = s));
  await tick();
  assert.equal(seventeenth, null);
  opened[0].cancel();
  await p;
  assert.equal(seventeenth.id, 33);
  t.close();
});

test('tunnel: pairing shows the same code on both sides, then GRANT', async () => {
  const pairSecret = E.randomBytes(16);
  const [phone, host] = pipePair();
  let hostCode = null;
  let hostHello = null;
  fakeHost(host, {
    pairSecret,
    onSas: (n, h) => {
      hostCode = n;
      hostHello = h;
    },
  });
  const t = await E.connect(phone, E.MODE_PAIRING, pairSecret);
  let phoneCode = null;
  const grant = await t.pair({ label: 'Phone - Test', platform: 'android-pwa' }, (n, text) => {
    phoneCode = n;
    assert.match(text, /^\d{3} \d{3}$/);
  });
  assert.equal(phoneCode, hostCode);
  assert.equal(hostHello.label, 'Phone - Test');
  assert.equal(grant.dev_id, 'dev_test');
  assert.equal(E.b64decode(grant.psk).length, 32);
  t.close();

  // The granted psk works for a paired re-handshake.
  const [phone2, host2] = pipePair();
  fakeHost(host2, { psk: E.b64decode(grant.psk) });
  const t2 = await E.connect(phone2, E.MODE_PAIRED, E.b64decode(grant.psk));
  await t2.ping(2000);
  t2.close();
});

test('tunnel: pairing denied and revoke', async () => {
  const pairSecret = E.randomBytes(16);
  const [phone, host] = pipePair();
  fakeHost(host, { pairSecret, deny: true });
  const t = await E.connect(phone, E.MODE_PAIRING, pairSecret);
  await assert.rejects(t.pair({ label: 'x', platform: 'y' }), (e) => e.code === 'DENIED' && /denied/.test(e.message));
  t.close();

  const psk = E.randomBytes(32);
  const [p2, h2] = pipePair();
  const hs = fakeHost(h2, { psk });
  const seen = [];
  const t2 = await E.connect(p2, E.MODE_PAIRED, psk, { onControl: (k) => seen.push(k) });
  const ended = new Promise((res) => (t2.opts.onClose = res));
  await t2.ping(2000);
  const pending = t2.ping(5000);
  hs.revoke();
  assert.equal((await ended).code, 'REVOKED');
  assert.ok(seen.includes(E.K.REVOKED));
  await assert.rejects(pending, (e) => e.code === 'REVOKED');
});

test('key material is wiped after the handshake and when the tunnel ends', async () => {
  const psk = E.randomBytes(32);
  const hs = new E.ClientHs(E.MODE_PAIRED, psk);
  const prk0 = hs.prk0;
  const r = E.hostRespond(E.parseCh(hs.ch), E.hostKey(E.MODE_PAIRED, psk), {
    e_h: E.randomBytes(32),
    m: E.randomBytes(32),
  });
  hs.finish(r.sh);
  assert.equal(hs.prk0, null);
  assert.ok(prk0.every((b) => b === 0));

  const [phone, host] = pipePair();
  fakeHost(host, { psk });
  const t = await E.connect(phone, E.MODE_PAIRED, psk);
  await t.ping(2000);
  const { kC2h, kH2c } = t.keys;
  t.close();
  assert.equal(t.sealer.key, null);
  assert.equal(t.opener.key, null);
  assert.ok([...kC2h, ...kH2c].every((b) => b === 0));
  assert.equal(code(() => t.sealer.seal(E.K.PING, 0)), 'CLOSED');
});

test('tunnel: unknown key, tampered SH, tampered record', async () => {
  const [phone, host] = pipePair();
  fakeHost(host, { psk: E.randomBytes(32) });
  await assert.rejects(E.connect(phone, E.MODE_PAIRED, E.randomBytes(32)), (e) => e.code === 'UNKNOWN_KEY');

  const psk = E.randomBytes(32);
  const [p2, h2] = pipePair();
  h2.onmessage = ({ data }) => {
    const ch = E.parseCh(new Uint8Array(data));
    const r = E.hostRespond(ch, E.hostKey(E.MODE_PAIRED, psk), { e_h: E.randomBytes(32), m: E.randomBytes(32) });
    r.sh[1140] ^= 1;
    h2.send(r.sh);
  };
  await assert.rejects(E.connect(p2, E.MODE_PAIRED, psk), (e) => e.code === 'HS_AUTH');

  const [p3, h3] = pipePair();
  let hostKeys = null;
  h3.onmessage = ({ data }) => {
    const b = new Uint8Array(data);
    if (b[0] === 0x01 && b.length === E.CH_LEN) {
      const r = E.hostRespond(E.parseCh(b), E.hostKey(E.MODE_PAIRED, psk), {
        e_h: E.randomBytes(32),
        m: E.randomBytes(32),
      });
      h3.pending = r;
      h3.send(r.sh);
    } else if (!hostKeys) {
      hostKeys = h3.pending.finish(b);
      const [s] = E.hostRecords(hostKeys);
      const f = s.seal(E.K.SESSION, 0, E.utf8('{}'));
      f[3] ^= 1;
      h3.send(f);
    }
  };
  const t = await E.connect(p3, E.MODE_PAIRED, psk);
  const ended = await new Promise((res) => (t.opts.onClose = res));
  assert.equal(ended.code, 'REC_AUTH');
});

test('connect: relay HOST_DOWN then HOST_UP sends a fresh CH', async () => {
  const psk = E.randomBytes(32);
  const [phone, host] = pipePair();
  const chs = [];
  const waiting = [];
  let real = null;
  host.onmessage = ({ data }) => {
    chs.push(new Uint8Array(data));
    if (chs.length === 1) {
      host.send(new Uint8Array([0xf1]));
      setTimeout(() => {
        real = fakeHost(host, { psk });
        host.send(new Uint8Array([0xf2]));
      }, 20);
    }
  };
  const t = await E.connect(phone, E.MODE_PAIRED, psk, { onWaiting: (w) => waiting.push(w), timeoutMs: 2000 });
  assert.deepEqual(waiting, [true, false]);
  assert.ok(real);
  await t.ping(2000);
  t.close();
});

test('connect: timeout closes with 4408', async () => {
  const [phone, host] = pipePair();
  host.onmessage = () => {};
  let closedWith = null;
  const origClose = phone.close;
  phone.close = (c) => {
    closedWith = c;
    origClose(c);
  };
  await assert.rejects(E.connect(phone, E.MODE_PAIRED, E.randomBytes(32), { timeoutMs: 50 }), (e) => e.code === 'TIMEOUT');
  assert.equal(closedWith, 4408);
});

// ---- route racer ----

function fakeSockets(plan) {
  const made = [];
  const openSocket = (url) => {
    const ws = { url, closed: false, close() { this.closed = true; } };
    made.push(ws);
    const p = plan[url];
    if (p?.open != null) setTimeout(() => !ws.closed && ws.onopen?.(), p.open);
    if (p?.fail != null) setTimeout(() => !ws.closed && ws.onerror?.(), p.fail);
    return ws;
  };
  return { made, openSocket };
}

test('orderRoutes: last winner first, then tailscale, lan, relay; https drops ws:', () => {
  const routes = [
    { k: 'lan', url: 'ws://192.168.1.20:48787/ws/c' },
    { k: 'relay', url: 'wss://relay.example.net/h/x/ws/c' },
    { k: 'tailscale', url: 'ws://100.101.2.3:48787/ws/c' },
  ];
  assert.deepEqual(
    E.orderRoutes(routes, null).map((r) => r.k),
    ['tailscale', 'lan', 'relay'],
  );
  assert.deepEqual(
    E.orderRoutes(routes, routes[1].url).map((r) => r.k),
    ['relay', 'tailscale', 'lan'],
  );
  assert.deepEqual(
    E.orderRoutes(routes, null, 'https:').map((r) => r.k),
    ['relay'],
  );
});

test('raceRoutes: first open wins, at most two in flight, losers closed', async () => {
  const routes = [
    { k: 'tailscale', url: 'ws://ts/ws/c' },
    { k: 'lan', url: 'ws://lan/ws/c' },
    { k: 'relay', url: 'wss://relay/ws/c' },
  ];
  const { made, openSocket } = fakeSockets({
    'ws://ts/ws/c': { open: 200 },
    'ws://lan/ws/c': { open: 10 },
    'wss://relay/ws/c': { open: 1 },
  });
  const { ws, route } = await E.raceRoutes(routes, { openSocket, staggerMs: 20 });
  assert.equal(route.k, 'lan');
  assert.equal(ws.closed, false);
  assert.equal(made.length, 2);
  assert.equal(made[0].closed, true);
});

test('raceRoutes: failures advance, all failed rejects', async () => {
  const routes = [
    { k: 'tailscale', url: 'ws://ts/ws/c' },
    { k: 'lan', url: 'ws://lan/ws/c' },
    { k: 'relay', url: 'wss://relay/ws/c' },
  ];
  const ok = fakeSockets({
    'ws://ts/ws/c': { fail: 1 },
    'ws://lan/ws/c': { fail: 1 },
    'wss://relay/ws/c': { open: 5 },
  });
  const won = await E.raceRoutes(routes, { openSocket: ok.openSocket, staggerMs: 50 });
  assert.equal(won.route.k, 'relay');

  const bad = fakeSockets({
    'ws://ts/ws/c': { fail: 1 },
    'ws://lan/ws/c': { fail: 2 },
    'wss://relay/ws/c': { fail: 3 },
  });
  await assert.rejects(E.raceRoutes(routes, { openSocket: bad.openSocket, staggerMs: 5 }), (e) => e.code === 'UNREACHABLE');
  assert.equal(bad.made.length, 3);
});

test('backoff schedule with jitter', () => {
  assert.deepEqual(
    [0, 1, 2, 3, 4, 5, 9].map((n) => E.backoffMs(n, () => 0.5)),
    [1000, 2000, 4000, 8000, 15000, 30000, 30000],
  );
  assert.equal(E.backoffMs(0, () => 0), 800);
  assert.equal(E.backoffMs(5, () => 1), 36000);
});
