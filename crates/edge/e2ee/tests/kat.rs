//! Known-answer tests V1-V8 (spec section 12).
//!
//! `tests/vectors/pq-e2ee-v1.json` is the fixture the JS and Dart ports replay. Regenerate it
//! only on a deliberate protocol change:
//! `cargo test -p hrn-edge-e2ee --test kat -- --ignored gen_vectors`.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "KAT helpers unwrap fixture fields and edit fixed-size messages in place"
)]

use std::fmt::Write as _;
use std::path::PathBuf;

use hrn_edge_e2ee::record::{self, CTR_LIMIT, kind};
use hrn_edge_e2ee::relay_id;
use hrn_edge_e2ee::relay_wire::{self, ControlFrame, RejectReason};
use hrn_edge_e2ee::suite::{CH_LEN, EK_POLY_LEN};
use hrn_edge_e2ee::{
    ClientHello, ClientHs, ClientRand, ClientSecret, Dir, Error, HostHs, HostKey, HostRand, Mode,
    b64, find_key, kdf, pairing,
};
use serde_json::{Value, json};

fn hex(b: &[u8]) -> String {
    b.iter()
        .fold(String::with_capacity(b.len() * 2), |mut s, x| {
            let _ = write!(s, "{x:02x}");
            s
        })
}

fn unhex(s: &str) -> Vec<u8> {
    assert!(s.len().is_multiple_of(2), "odd hex");
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn arr<const N: usize>(v: &Value) -> [u8; N] {
    unhex(v.as_str().unwrap()).try_into().unwrap()
}

fn bytes(v: &Value) -> Vec<u8> {
    unhex(v.as_str().unwrap())
}

/// Deterministic stand-in for the RNG: `SHA256("hrn kat " || label)`.
fn rnd(label: &str) -> [u8; 32] {
    kdf::sha256(&[b"hrn kat ", label.as_bytes()])
}

fn rnd16(label: &str) -> [u8; 16] {
    rnd(label)[..16].try_into().unwrap()
}

fn crand(prefix: &str) -> ClientRand {
    ClientRand {
        e_c: rnd(&format!("{prefix} e_c")),
        d: rnd(&format!("{prefix} d")),
        z: rnd(&format!("{prefix} z")),
    }
}

fn hrand(prefix: &str) -> HostRand {
    HostRand {
        e_h: rnd(&format!("{prefix} e_h")),
        m: rnd(&format!("{prefix} m")),
    }
}

fn rand_json(c: &ClientRand, h: &HostRand) -> Value {
    json!({"e_c": hex(&c.e_c), "d": hex(&c.d), "z": hex(&c.z), "e_h": hex(&h.e_h), "m": hex(&h.m)})
}

struct Hs {
    ch: Vec<u8>,
    sh: Vec<u8>,
    cf: Vec<u8>,
    keys: hrn_edge_e2ee::SessionKeys,
}

fn run_handshake(secret: &ClientSecret, key: &HostKey, c: &ClientRand, h: &HostRand) -> Hs {
    let (client, ch) = ClientHs::start(secret, c);
    let parsed = ClientHello::parse(&ch).unwrap();
    assert_eq!(find_key(&parsed, [key]), Some(0));
    let (host, sh) = HostHs::respond(&parsed, key, h).unwrap();
    let (cf, ck) = client.finish(&sh).unwrap();
    let hk = host.finish(&cf).unwrap();
    assert_eq!(ck.th3, hk.th3);
    assert_eq!(*ck.k_c2h, *hk.k_c2h);
    assert_eq!(*ck.k_h2c, *hk.k_h2c);
    assert_eq!(ck.k_sas.as_deref(), hk.k_sas.as_deref());
    Hs {
        ch,
        sh,
        cf: cf.to_vec(),
        keys: ck,
    }
}

fn hs_json(hs: &Hs) -> Value {
    json!({
        "ch": hex(&hs.ch),
        "sh": hex(&hs.sh),
        "cf": hex(&hs.cf),
        "th1": hex(&hs.keys.th1),
        "th2": hex(&hs.keys.th2),
        "th3": hex(&hs.keys.th3),
        "k_c2h": hex(hs.keys.k_c2h.as_slice()),
        "k_h2c": hex(hs.keys.k_h2c.as_slice()),
    })
}

fn v1() -> Value {
    let psk = rnd("v1 psk");
    let pk = HostKey::paired(&psk);
    let secret = rnd16("v1 pair_secret");
    let pair_psk = pairing::pair_psk(&secret);
    let sk = HostKey::pairing(&secret);
    json!([
        {"name": "paired", "psk": hex(&psk), "prk0": hex(pk.prk0()), "k_tag": hex(pk.k_tag())},
        {"name": "pairing", "pair_secret": hex(&secret), "psk": hex(pair_psk.as_slice()),
         "prk0": hex(sk.prk0()), "k_tag": hex(sk.k_tag())},
    ])
}

fn v2() -> (Value, Hs) {
    let psk = rnd("v2 psk");
    let (c, h) = (crand("v2"), hrand("v2"));
    let hs = run_handshake(&ClientSecret::Paired(psk), &HostKey::paired(&psk), &c, &h);
    let mut v = hs_json(&hs);
    v["mode"] = json!(0);
    v["psk"] = json!(hex(&psk));
    v["rand"] = rand_json(&c, &h);
    (json!([v]), hs)
}

fn v3() -> Value {
    let secret = rnd16("v3 pair_secret");
    let (c, h) = (crand("v3"), hrand("v3"));
    let hs = run_handshake(
        &ClientSecret::Pairing(secret),
        &HostKey::pairing(&secret),
        &c,
        &h,
    );
    let k_sas = hs.keys.k_sas.as_ref().unwrap();
    let n_c = rnd16("v3 n_c");
    let n_h = rnd16("v3 n_h");
    let commit = pairing::commit(&n_c);
    pairing::verify_commit(&commit, &n_c).unwrap();
    let code = pairing::sas(k_sas, &n_c, &n_h);
    let mut v = hs_json(&hs);
    v["mode"] = json!(1);
    v["pair_secret"] = json!(hex(&secret));
    v["rand"] = rand_json(&c, &h);
    v["k_sas"] = json!(hex(k_sas.as_slice()));
    v["n_c"] = json!(hex(&n_c));
    v["n_h"] = json!(hex(&n_h));
    v["commit"] = json!(hex(&commit));
    v["commit_b64"] = json!(b64::encode(&commit));
    v["sas"] = json!(code);
    v["sas_text"] = json!(pairing::format_sas(code));
    json!([v])
}

fn v4(hs: &Hs) -> Value {
    let c2h: [u8; 32] = *hs.keys.k_c2h;
    let h2c: [u8; 32] = *hs.keys.k_h2c;
    let cases: [(Dir, u8, u32, &[u8]); 5] = [
        (
            Dir::C2h,
            kind::REQ,
            1,
            br#"{"m":"GET","p":"/api/mux/tabs","h":{}}"#,
        ),
        (Dir::H2c, kind::RES_DATA, 1, b"data: {\"seq\":1}\n\n"),
        (Dir::H2c, kind::SESSION, 0, br#"{"v":1,"pairing":false}"#),
        (Dir::C2h, kind::WINDOW, 3, &[0, 4, 0, 0]),
        (Dir::H2c, kind::WINDOW, 3, &[0, 0, 64, 0]),
    ];
    let mut out = Vec::new();
    for (dir, k, stream, payload) in cases {
        let key = if dir == Dir::C2h { c2h } else { h2c };
        for ctr in [0, 1, CTR_LIMIT - 1] {
            let frame = record::seal_at(&key, dir, ctr, k, stream, payload).unwrap();
            assert_eq!(frame.len(), payload.len() + record::OVERHEAD);
            out.push(json!({
                "dir": if dir == Dir::C2h { "c2h" } else { "h2c" },
                "key": hex(&key),
                "ctr": ctr,
                "kind": k,
                "stream": stream,
                "payload": hex(payload),
                "frame": hex(&frame),
            }));
        }
    }
    Value::Array(out)
}

/// Re-tags a CH after editing its body, so it gets past the tag scan.
fn retag(ch: &mut ClientHello, key: &HostKey) {
    ch.tag = kdf::ch_tag(key.k_tag(), &ch.header(), &ch.e_c, ch.ek_c.as_slice());
}

fn v5(v2hs: &Hs) -> Value {
    let psk = rnd("v2 psk");
    let key = HostKey::paired(&psk);
    let base = ClientHello::parse(&v2hs.ch).unwrap();
    let mut cases = Vec::new();

    let mut bad_ek = base.clone();
    // first coefficient of the first triple = 0xFFF >= q
    bad_ek.ek_c[0] = 0xff;
    bad_ek.ek_c[1] |= 0x0f;
    retag(&mut bad_ek, &key);
    cases.push(
        json!({"name": "ek_coefficient_ge_q", "check": "host_ch", "psk": hex(&psk),
        "rand": {"e_h": hex(&rnd("v2 e_h")), "m": hex(&rnd("v2 m"))},
        "input": hex(&bad_ek.encode()), "expect": "BAD_KEY"}),
    );
    let mut bad_ek_last = base.clone();
    // last coefficient of the polynomial part = 0xD01 = q
    bad_ek_last.ek_c[EK_POLY_LEN - 1] = 0xd0;
    bad_ek_last.ek_c[EK_POLY_LEN - 2] = (bad_ek_last.ek_c[EK_POLY_LEN - 2] & 0x0f) | 0x10;
    retag(&mut bad_ek_last, &key);
    cases.push(
        json!({"name": "ek_last_coefficient_eq_q", "check": "host_ch", "psk": hex(&psk),
        "rand": {"e_h": hex(&rnd("v2 e_h")), "m": hex(&rnd("v2 m"))},
        "input": hex(&bad_ek_last.encode()), "expect": "BAD_KEY"}),
    );

    let mut low_c = base.clone();
    low_c.e_c = [0; 32];
    retag(&mut low_c, &key);
    cases.push(
        json!({"name": "low_order_e_c", "check": "host_ch", "psk": hex(&psk),
        "rand": {"e_h": hex(&rnd("v2 e_h")), "m": hex(&rnd("v2 m"))},
        "input": hex(&low_c.encode()), "expect": "HS_BAD_KEY"}),
    );

    let mut low_h = v2hs.sh.clone();
    low_h[1..33].copy_from_slice(&[0; 32]);
    cases.push(
        json!({"name": "low_order_e_h", "check": "client_sh", "psk": hex(&psk),
        "rand": {"e_c": hex(&rnd("v2 e_c")), "d": hex(&rnd("v2 d")), "z": hex(&rnd("v2 z"))},
        "input": hex(&low_h), "expect": "HS_BAD_KEY"}),
    );

    let mut flip = v2hs.ch.clone();
    flip[2] ^= 1;
    cases.push(
        json!({"name": "mode_bit_flipped", "check": "host_ch", "psk": hex(&psk),
        "rand": {"e_h": hex(&rnd("v2 e_h")), "m": hex(&rnd("v2 m"))},
        "input": hex(&flip), "expect": "UNKNOWN_KEY"}),
    );

    let mut ver = v2hs.ch.clone();
    ver[1] = 2;
    cases.push(
        json!({"name": "version_2", "check": "host_ch", "psk": hex(&psk),
        "rand": {"e_h": hex(&rnd("v2 e_h")), "m": hex(&rnd("v2 m"))},
        "input": hex(&ver), "expect": "VERSION"}),
    );

    cases.push(
        json!({"name": "truncated_ch", "check": "host_ch", "psk": hex(&psk),
        "rand": {"e_h": hex(&rnd("v2 e_h")), "m": hex(&rnd("v2 m"))},
        "input": hex(&v2hs.ch[..CH_LEN - 1]), "expect": "PARSE"}),
    );
    cases.push(
        json!({"name": "truncated_sh", "check": "client_sh", "psk": hex(&psk),
        "rand": {"e_c": hex(&rnd("v2 e_c")), "d": hex(&rnd("v2 d")), "z": hex(&rnd("v2 z"))},
        "input": hex(&v2hs.sh[..v2hs.sh.len() - 1]), "expect": "PARSE"}),
    );
    cases.push(
        json!({"name": "truncated_cf", "check": "host_cf", "psk": hex(&psk),
        "rand": {"e_h": hex(&rnd("v2 e_h")), "m": hex(&rnd("v2 m"))},
        "ch": hex(&v2hs.ch), "input": hex(&v2hs.cf[..32]), "expect": "PARSE"}),
    );

    let mut fin = v2hs.sh.clone();
    *fin.last_mut().unwrap() ^= 1;
    cases.push(
        json!({"name": "sh_fin_h_flipped", "check": "client_sh", "psk": hex(&psk),
        "rand": {"e_c": hex(&rnd("v2 e_c")), "d": hex(&rnd("v2 d")), "z": hex(&rnd("v2 z"))},
        "input": hex(&fin), "expect": "HS_AUTH"}),
    );

    let c2h: [u8; 32] = *v2hs.keys.k_c2h;
    let f0 = record::seal_at(&c2h, Dir::C2h, 0, kind::REQ, 1, b"first").unwrap();
    let f1 = record::seal_at(&c2h, Dir::C2h, 1, kind::REQ_END, 1, b"").unwrap();
    cases.push(
        json!({"name": "record_reorder", "check": "record_open", "dir": "c2h",
        "key": hex(&c2h), "frames": [hex(&f1), hex(&f0)], "expect": "REC_AUTH"}),
    );
    Value::Array(cases)
}

fn v6() -> Value {
    let relay_secret = rnd("v6 relay_secret");
    let op_raw = rnd("v6 op_token");
    let op_token = b64::encode(&op_raw);
    assert_eq!(op_token.len(), 43);
    let mut out = Vec::new();
    for origin in [
        "https://relay.example.net",
        "https://Relay.Example.NET:8443",
    ] {
        let relay_key = relay_id::relay_key(&relay_secret, origin);
        let hid_id = relay_id::hid_id(&relay_key);
        let hid = relay_id::hid(op_token.as_bytes(), &relay_key);
        let hid_b64 = relay_id::hid_b64(op_token.as_bytes(), &relay_key);
        assert_eq!(
            relay_id::verify_hid(op_token.as_bytes(), &hid_b64).unwrap(),
            hid_id
        );
        out.push(json!({
            "relay_secret": hex(&relay_secret),
            "origin": origin,
            "relay_key": hex(&relay_key),
            "relay_key_b64": b64::encode(&relay_key),
            "hid_id": hex(&hid_id),
            "op_token": op_token,
            "hid_mac": hex(&relay_id::hid_mac(op_token.as_bytes(), &hid_id)),
            "hid": hex(&hid),
            "hid_b64": hid_b64,
        }));
    }
    Value::Array(out)
}

/// Smallest QR version at EC level M that holds `len` bytes in byte mode (ISO 18004 table 7).
fn qr_version_m(len: usize) -> usize {
    const CAP_M: [usize; 10] = [14, 26, 42, 62, 84, 106, 122, 152, 180, 213];
    CAP_M.iter().position(|&c| len <= c).map_or(0, |i| i + 1)
}

fn v7(v6: &Value) -> Value {
    let secret = rnd16("v7 pair_secret");
    let hid = v6[0]["hid_b64"].as_str().unwrap();
    let routes = [
        (
            "relay",
            format!("https://relay.example.net/h/{hid}/"),
            85,
            6,
        ),
        (
            "relay_workers_dev",
            format!("https://hrn-relay.someacct.workers.dev/h/{hid}/"),
            98,
            6,
        ),
        (
            "direct_lan",
            "http://192.168.100.200:48787/".to_owned(),
            53,
            4,
        ),
    ];
    let mut out = Vec::new();
    for (name, route, chars, qr) in routes {
        let url = pairing::pair_url(&route, &secret);
        assert_eq!(url.len(), chars, "{name}");
        assert_eq!(qr_version_m(url.len()), qr, "{name}");
        let link = pairing::parse_pair_url(&url).unwrap();
        assert_eq!(
            (link.route.as_str(), link.pair_secret),
            (route.as_str(), secret)
        );
        out.push(json!({
            "name": name,
            "route": route,
            "pair_secret": hex(&secret),
            "fragment": pairing::fragment(&secret),
            "url": url,
            "chars": chars,
            "qr_version": qr,
            "qr_ec": "M",
        }));
    }
    Value::Array(out)
}

fn v8(v2hs: &Hs) -> Value {
    let frames = [
        (
            "HELLO",
            ControlFrame::Hello {
                boot_id: rnd16("v8 boot_id"),
                pwa_sha256: rnd("v8 pwa"),
            },
        ),
        ("READY_need_pwa", ControlFrame::Ready { need_pwa: true }),
        ("READY", ControlFrame::Ready { need_pwa: false }),
        (
            "INCOMING",
            ControlFrame::Incoming {
                conn_id: rnd16("v8 conn_id"),
                peer: relay_id::peer_id(&rnd("v8 relay_local_key"), &[203, 0, 113, 7]),
                ch: Box::new(v2hs.ch.clone().try_into().unwrap()),
            },
        ),
        (
            "REJECT",
            ControlFrame::Reject {
                conn_id: rnd16("v8 conn_id"),
                reason: RejectReason::Duplicate,
            },
        ),
        (
            "PWA_PUT",
            ControlFrame::PwaPut {
                pwa_sha256: rnd("v8 pwa"),
                csp: "default-src 'self'; script-src 'sha256-AAAA'".to_owned(),
                gzip: vec![0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03],
            },
        ),
    ];
    let mut out = Vec::new();
    for (name, f) in frames {
        let b = f.encode().unwrap();
        assert_eq!(ControlFrame::decode(&b).unwrap(), f);
        let fields = match &f {
            ControlFrame::Hello {
                boot_id,
                pwa_sha256,
            } => {
                json!({"boot_id": hex(boot_id), "pwa_sha256": hex(pwa_sha256)})
            }
            ControlFrame::Ready { need_pwa } => json!({"need_pwa": need_pwa}),
            ControlFrame::Incoming { conn_id, peer, ch } => json!({
                "conn_id": hex(conn_id), "conn_id_b64": relay_id::conn_id_b64(conn_id),
                "peer": hex(peer), "relay_local_key": hex(&rnd("v8 relay_local_key")),
                "peer_ip": hex(&[203, 0, 113, 7]), "ch": hex(ch.as_slice())}),
            ControlFrame::Reject { conn_id, reason } => json!({"conn_id": hex(conn_id),
                "reason": reason.to_byte(), "close_code": reason.close_code()}),
            ControlFrame::PwaPut {
                pwa_sha256,
                csp,
                gzip,
            } => {
                json!({"pwa_sha256": hex(pwa_sha256), "csp": csp, "gzip": hex(gzip)})
            }
        };
        out.push(json!({"name": name, "fields": fields, "bytes": hex(&b)}));
    }
    out.push(json!({"name": "HOST_DOWN", "fields": {}, "bytes": hex(&[relay_wire::HOST_DOWN])}));
    out.push(json!({"name": "HOST_UP", "fields": {}, "bytes": hex(&[relay_wire::HOST_UP])}));
    Value::Array(out)
}

fn build() -> Value {
    let (v2, v2hs) = v2();
    let v6 = v6();
    json!({
        "suite": "hrn-pq-e2ee-v1",
        "notes": [
            "All byte strings are lowercase hex unless the key ends in _b64 (unpadded base64url) or is a URL.",
            "rnd(label) = SHA256(\"hrn kat \" || label); every injected random input is listed.",
            "rand.e_c and rand.e_h are X25519 private keys; rand.d, rand.z seed ML-KEM-768 KeyGen; rand.m is the Encaps message.",
            "V4 frames are sealed at an explicit counter: nonce = dir || 0x000000 || ctr(u64 BE).",
            "V5 check: host_ch = parse CH, scan the psk, respond; client_sh = start with rand, finish with input; host_cf = respond to ch, finish with input; record_open = open frames in order from ctr 0.",
            "V6 op_token is the 43-char base64url string; its ASCII bytes are the HMAC key.",
        ],
        "V1": v1(),
        "V2": v2,
        "V3": v3(),
        "V4": v4(&v2hs),
        "V5": v5(&v2hs),
        "V6": v6,
        "V7": v7(&v6),
        "V8": v8(&v2hs),
    })
}

fn fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/vectors/pq-e2ee-v1.json")
}

fn load() -> Value {
    let text = std::fs::read_to_string(fixture_path()).expect("fixture missing; run gen_vectors");
    serde_json::from_str(&text).unwrap()
}

#[test]
#[ignore = "writes the committed fixture; run only on a protocol change"]
fn gen_vectors() {
    let mut text = serde_json::to_string_pretty(&build()).unwrap();
    text.push('\n');
    std::fs::create_dir_all(fixture_path().parent().unwrap()).unwrap();
    std::fs::write(fixture_path(), text).unwrap();
}

#[test]
fn fixture_matches_the_code() {
    assert!(
        load() == build(),
        "fixture drifted from the code; the protocol changed?"
    );
}

fn client_rand(v: &Value) -> ClientRand {
    ClientRand {
        e_c: arr(&v["e_c"]),
        d: arr(&v["d"]),
        z: arr(&v["z"]),
    }
}

fn host_rand(v: &Value) -> HostRand {
    HostRand {
        e_h: arr(&v["e_h"]),
        m: arr(&v["m"]),
    }
}

#[test]
fn v1_kdf_chain() {
    let f = load();
    let paired = &f["V1"][0];
    let k = HostKey::paired(&arr(&paired["psk"]));
    assert_eq!(hex(k.prk0()), paired["prk0"]);
    assert_eq!(hex(k.k_tag()), paired["k_tag"]);
    let pairing = &f["V1"][1];
    let secret: [u8; 16] = arr(&pairing["pair_secret"]);
    assert_eq!(hex(pairing::pair_psk(&secret).as_slice()), pairing["psk"]);
    let k = HostKey::pairing(&secret);
    assert_eq!(hex(k.prk0()), pairing["prk0"]);
    assert_eq!(hex(k.k_tag()), pairing["k_tag"]);
}

fn replay_handshake(v: &Value) -> hrn_edge_e2ee::SessionKeys {
    let (secret, key) = if v["mode"] == 0 {
        let psk: [u8; 32] = arr(&v["psk"]);
        (ClientSecret::Paired(psk), HostKey::paired(&psk))
    } else {
        let s: [u8; 16] = arr(&v["pair_secret"]);
        (ClientSecret::Pairing(s), HostKey::pairing(&s))
    };
    let (client, ch) = ClientHs::start(&secret, &client_rand(&v["rand"]));
    assert_eq!(hex(&ch), v["ch"]);
    // host side from the fixture bytes, client side from its own state
    let parsed = ClientHello::parse(&bytes(&v["ch"])).unwrap();
    let (host, sh) = HostHs::respond(&parsed, &key, &host_rand(&v["rand"])).unwrap();
    assert_eq!(hex(&sh), v["sh"]);
    let (cf, keys) = client.finish(&bytes(&v["sh"])).unwrap();
    assert_eq!(hex(&cf), v["cf"]);
    let hk = host.finish(&bytes(&v["cf"])).unwrap();
    for (name, got) in [
        ("th1", hex(&keys.th1)),
        ("th2", hex(&keys.th2)),
        ("th3", hex(&keys.th3)),
        ("k_c2h", hex(keys.k_c2h.as_slice())),
        ("k_h2c", hex(keys.k_h2c.as_slice())),
    ] {
        assert_eq!(got, v[name], "{name}");
    }
    assert_eq!(hk.th3, keys.th3);
    keys
}

#[test]
fn v2_paired_handshake() {
    let f = load();
    let keys = replay_handshake(&f["V2"][0]);
    assert_eq!(keys.mode, Mode::Paired);
    assert!(keys.k_sas.is_none());
}

#[test]
fn v3_pairing_handshake_and_sas() {
    let f = load();
    let v = &f["V3"][0];
    let keys = replay_handshake(v);
    let k_sas = keys.k_sas.unwrap();
    assert_eq!(hex(k_sas.as_slice()), v["k_sas"]);
    let n_c: [u8; 16] = arr(&v["n_c"]);
    let n_h: [u8; 16] = arr(&v["n_h"]);
    let commit = pairing::commit(&n_c);
    assert_eq!(hex(&commit), v["commit"]);
    assert_eq!(b64::encode(&commit), v["commit_b64"]);
    pairing::verify_commit(&commit, &n_c).unwrap();
    assert_eq!(pairing::verify_commit(&commit, &n_h), Err(Error::PairFail));
    let code = pairing::sas(&k_sas, &n_c, &n_h);
    assert_eq!(json!(code), v["sas"]);
    assert_eq!(pairing::format_sas(code), v["sas_text"]);
}

fn dir_of(v: &Value) -> Dir {
    match v.as_str().unwrap() {
        "c2h" => Dir::C2h,
        "h2c" => Dir::H2c,
        other => panic!("bad dir {other}"),
    }
}

#[test]
fn v4_records() {
    let f = load();
    let cases = f["V4"].as_array().unwrap();
    assert_eq!(cases.len(), 15);
    for v in cases {
        let dir = dir_of(&v["dir"]);
        let key: [u8; 32] = arr(&v["key"]);
        let ctr = v["ctr"].as_u64().unwrap();
        let k = u8::try_from(v["kind"].as_u64().unwrap()).unwrap();
        let stream = u32::try_from(v["stream"].as_u64().unwrap()).unwrap();
        let payload = bytes(&v["payload"]);
        let frame = record::seal_at(&key, dir, ctr, k, stream, &payload).unwrap();
        assert_eq!(hex(&frame), v["frame"]);
        let rec = record::open_at(&key, dir, ctr, &frame).unwrap();
        assert_eq!((rec.kind, rec.stream, rec.payload), (k, stream, payload));
        let other = if dir == Dir::C2h { Dir::H2c } else { Dir::C2h };
        assert_eq!(
            record::open_at(&key, other, ctr, &frame).err(),
            Some(Error::RecAuth)
        );
    }
    let f2 = load();
    let keys = replay_handshake(&f2["V2"][0]);
    let (mut sealer, _) = keys.client_records();
    let first = cases
        .iter()
        .find(|v| v["dir"] == "c2h" && v["ctr"] == 0 && v["kind"] == kind::REQ)
        .unwrap();
    assert_eq!(
        hex(&sealer
            .seal(kind::REQ, 1, &bytes(&first["payload"]))
            .unwrap()),
        first["frame"]
    );
}

fn host_ch_result(v: &Value) -> Result<(), Error> {
    let psk: [u8; 32] = arr(&v["psk"]);
    let key = HostKey::paired(&psk);
    let ch = ClientHello::parse(&bytes(&v["input"]))?;
    let i = find_key(&ch, [&key]).ok_or(Error::UnknownKey)?;
    assert_eq!(i, 0);
    HostHs::respond(&ch, &key, &host_rand(&v["rand"])).map(|_| ())
}

#[test]
fn v5_negative() {
    let f = load();
    let cases = f["V5"].as_array().unwrap();
    assert_eq!(cases.len(), 11);
    for v in cases {
        let got = match v["check"].as_str().unwrap() {
            "host_ch" => host_ch_result(v),
            "client_sh" => {
                let psk: [u8; 32] = arr(&v["psk"]);
                let (c, _) = ClientHs::start(&ClientSecret::Paired(psk), &client_rand(&v["rand"]));
                c.finish(&bytes(&v["input"])).map(|_| ())
            }
            "host_cf" => {
                let psk: [u8; 32] = arr(&v["psk"]);
                let key = HostKey::paired(&psk);
                let ch = ClientHello::parse(&bytes(&v["ch"])).unwrap();
                let (h, _) = HostHs::respond(&ch, &key, &host_rand(&v["rand"])).unwrap();
                h.finish(&bytes(&v["input"])).map(|_| ())
            }
            "record_open" => {
                let mut o = hrn_edge_e2ee::Opener::new(&arr(&v["key"]), dir_of(&v["dir"]));
                v["frames"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .try_for_each(|fr| o.open(&bytes(fr)).map(|_| ()))
            }
            other => panic!("unknown check {other}"),
        };
        assert_eq!(
            got.err().map(Error::code),
            Some(v["expect"].as_str().unwrap()),
            "{}",
            v["name"]
        );
    }
}

#[test]
fn v5_ek_check_is_explicit() {
    let f = load();
    let bad = f["V5"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["name"] == "ek_coefficient_ge_q")
        .unwrap();
    let ch = ClientHello::parse(&bytes(&bad["input"])).unwrap();
    assert!(!hrn_edge_e2ee::ek_check(&ch.ek_c));
    let good = ClientHello::parse(&bytes(&f["V2"][0]["ch"])).unwrap();
    assert!(hrn_edge_e2ee::ek_check(&good.ek_c));
}

#[test]
fn v6_relay_ids() {
    let f = load();
    for v in f["V6"].as_array().unwrap() {
        let secret: [u8; 32] = arr(&v["relay_secret"]);
        let origin = v["origin"].as_str().unwrap();
        let op = v["op_token"].as_str().unwrap().as_bytes();
        let relay_key = relay_id::relay_key(&secret, origin);
        assert_eq!(hex(&relay_key), v["relay_key"]);
        assert_eq!(b64::encode(&relay_key), v["relay_key_b64"]);
        let id = relay_id::hid_id(&relay_key);
        assert_eq!(hex(&id), v["hid_id"]);
        assert_eq!(hex(&relay_id::hid_mac(op, &id)), v["hid_mac"]);
        assert_eq!(hex(&relay_id::hid(op, &relay_key)), v["hid"]);
        let path = relay_id::hid_b64(op, &relay_key);
        assert_eq!(path, v["hid_b64"]);
        assert_eq!(relay_id::verify_hid(op, &path).unwrap(), id);
        assert!(relay_id::relay_key_matches(&id, &relay_key));
        assert_eq!(
            relay_id::verify_hid(b"another token", &path).err(),
            Some(Error::UnknownKey)
        );
    }
}

#[test]
fn v7_pair_links() {
    let f = load();
    for v in f["V7"].as_array().unwrap() {
        let secret: [u8; 16] = arr(&v["pair_secret"]);
        let route = v["route"].as_str().unwrap();
        assert_eq!(pairing::fragment(&secret), v["fragment"]);
        let url = pairing::pair_url(route, &secret);
        assert_eq!(url, v["url"]);
        assert_eq!(json!(url.len()), v["chars"]);
        assert_eq!(json!(qr_version_m(url.len())), v["qr_version"]);
        let link = pairing::parse_pair_url(&url).unwrap();
        assert_eq!(link.route, route);
        assert_eq!(link.pair_secret, secret);
    }
}

#[test]
fn v8_relay_frames() {
    let f = load();
    for v in f["V8"].as_array().unwrap() {
        let raw = bytes(&v["bytes"]);
        match v["name"].as_str().unwrap() {
            "HOST_DOWN" => assert_eq!(raw, [relay_wire::HOST_DOWN]),
            "HOST_UP" => assert_eq!(raw, [relay_wire::HOST_UP]),
            name => {
                let frame = ControlFrame::decode(&raw).unwrap();
                assert_eq!(frame.encode().unwrap(), raw, "{name}");
                let fl = &v["fields"];
                match frame {
                    ControlFrame::Hello {
                        boot_id,
                        pwa_sha256,
                    } => {
                        assert_eq!(hex(&boot_id), fl["boot_id"]);
                        assert_eq!(hex(&pwa_sha256), fl["pwa_sha256"]);
                    }
                    ControlFrame::Ready { need_pwa } => assert_eq!(json!(need_pwa), fl["need_pwa"]),
                    ControlFrame::Incoming { conn_id, peer, ch } => {
                        assert_eq!(hex(&conn_id), fl["conn_id"]);
                        assert_eq!(relay_id::conn_id_b64(&conn_id), fl["conn_id_b64"]);
                        let want_peer = relay_id::peer_id(
                            &arr::<32>(&fl["relay_local_key"]),
                            &bytes(&fl["peer_ip"]),
                        );
                        assert_eq!(peer, want_peer);
                        assert_eq!(hex(&peer), fl["peer"]);
                        assert_eq!(hex(ch.as_slice()), fl["ch"]);
                    }
                    ControlFrame::Reject { conn_id, reason } => {
                        assert_eq!(hex(&conn_id), fl["conn_id"]);
                        assert_eq!(json!(reason.to_byte()), fl["reason"]);
                        assert_eq!(json!(reason.close_code()), fl["close_code"]);
                    }
                    ControlFrame::PwaPut {
                        pwa_sha256,
                        csp,
                        gzip,
                    } => {
                        assert_eq!(hex(&pwa_sha256), fl["pwa_sha256"]);
                        assert_eq!(csp, fl["csp"]);
                        assert_eq!(hex(&gzip), fl["gzip"]);
                    }
                }
            }
        }
    }
}

#[test]
fn record_counter_cap_and_rotate() {
    let key = rnd("cap key");
    assert_eq!(
        record::seal_at(&key, Dir::H2c, CTR_LIMIT, kind::RES_DATA, 1, b"").err(),
        Some(Error::Exhausted)
    );
    let close = record::seal_at(
        &key,
        Dir::H2c,
        CTR_LIMIT,
        kind::CLOSE,
        0,
        br#"{"code":"ROTATE"}"#,
    )
    .unwrap();
    assert_eq!(
        record::open_at(&key, Dir::H2c, CTR_LIMIT, &close)
            .unwrap()
            .kind,
        kind::CLOSE
    );
}

#[test]
fn many_records_in_order() {
    let f = load();
    let keys = replay_handshake(&f["V2"][0]);
    let (mut cs, mut co) = keys.client_records();
    let (mut hs, mut ho) = keys.host_records();
    for i in 0u32..200 {
        let p = i.to_be_bytes();
        let r = ho
            .open(&cs.seal(kind::REQ_BODY, 2 * i + 1, &p).unwrap())
            .unwrap();
        assert_eq!(r.payload, p);
        let r = co
            .open(&hs.seal(kind::RES_DATA, 2 * i + 1, &p).unwrap())
            .unwrap();
        assert_eq!(r.payload, p);
    }
    assert_eq!(cs.counter(), 200);
    assert!(!cs.must_rotate());
}
