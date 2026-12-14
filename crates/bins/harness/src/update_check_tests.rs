use super::*;
use crate::config::UpdateConfig;
use crate::update::service::{UpdateApi, UpdateService};
use crate::update::{UpdateChannel, install_release};
use crate::update_archive::hrn_exe_name;
use flate2::Compression;
use flate2::write::GzEncoder;
use hrn_edge_ipc::{StageError, UpdateBackend};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

fn temp_dir(tag: &str) -> PathBuf {
    let n = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("hrn-update-check-{tag}-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

#[derive(Clone, Debug)]
struct Seen {
    method: String,
    path: String,
    headers: HashMap<String, String>,
}

#[derive(Clone)]
struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Reply {
    fn ok(body: impl Into<Vec<u8>>) -> Self {
        Self {
            status: 200,
            headers: Vec::new(),
            body: body.into(),
        }
    }

    fn status(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    fn header(mut self, k: &str, v: &str) -> Self {
        self.headers.push((k.to_owned(), v.to_owned()));
        self
    }
}

type Route = Box<dyn Fn(&Seen) -> Reply + Send + Sync>;

/// Loopback stand-in for api.github.com, github.com and the asset CDN.
struct FakeGitHub {
    base: String,
    seen: Arc<Mutex<Vec<Seen>>>,
    task: tokio::task::JoinHandle<()>,
}

impl FakeGitHub {
    async fn start(route: Route) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base = format!("http://{}", listener.local_addr().expect("addr"));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let route = Arc::new(route);
        let task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let log = Arc::clone(&log);
                let route = Arc::clone(&route);
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        match sock.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                    let head = String::from_utf8_lossy(&buf).into_owned();
                    let mut lines = head.split("\r\n");
                    let mut first = lines.next().unwrap_or("").split(' ');
                    let method = first.next().unwrap_or("").to_owned();
                    let path = first.next().unwrap_or("").to_owned();
                    let headers = lines
                        .filter_map(|l| l.split_once(':'))
                        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_owned()))
                        .collect();
                    let req = Seen {
                        method,
                        path,
                        headers,
                    };
                    let reply = route(&req);
                    log.lock().expect("log").push(req.clone());
                    let body = if req.method == "HEAD" {
                        Vec::new()
                    } else {
                        reply.body
                    };
                    let mut out = format!("HTTP/1.1 {} X\r\n", reply.status);
                    for (k, v) in &reply.headers {
                        let _ = write!(out, "{k}: {v}\r\n");
                    }
                    let _ = write!(
                        out,
                        "Content-Length: {}\r\nConnection: close\r\n\r\n",
                        if req.method == "HEAD" { 0 } else { body.len() }
                    );
                    let _ = sock.write_all(out.as_bytes()).await;
                    let _ = sock.write_all(&body).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        Self { base, seen, task }
    }

    fn endpoints(&self) -> Endpoints {
        Endpoints {
            api: self.base.clone(),
            web: self.base.clone(),
            loopback_prefix: Some(self.base.clone()),
        }
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().expect("seen").clone()
    }
}

impl Drop for FakeGitHub {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn build_tar_gz(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
    for (name, data) in entries {
        let mut hdr = [0u8; 512];
        hdr[..name.len()].copy_from_slice(name.as_bytes());
        hdr[124..136].copy_from_slice(format!("{:011o}\0", data.len()).as_bytes());
        hdr[156] = b'0';
        enc.write_all(&hdr).expect("hdr");
        enc.write_all(data).expect("data");
        enc.write_all(&vec![0u8; (512 - data.len() % 512) % 512])
            .expect("pad");
    }
    enc.write_all(&[0u8; 1024]).expect("eof");
    enc.finish().expect("gz")
}

/// Stored (method 0) zip, the shape `extract_zip` reads.
fn build_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut central = Vec::new();
    for (name, data) in entries {
        let offset = u32::try_from(out.len()).expect("offset");
        let len = u32::try_from(data.len()).expect("len");
        let name_len = u16::try_from(name.len()).expect("name");
        let mut crc = flate2::Crc::new();
        crc.update(data);
        out.extend_from_slice(&0x0403_4b50u32.to_le_bytes());
        out.extend_from_slice(&[20, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        out.extend_from_slice(&crc.sum().to_le_bytes());
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&name_len.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(data);

        central.extend_from_slice(&0x0201_4b50u32.to_le_bytes());
        central.extend_from_slice(&[20, 0, 20, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        central.extend_from_slice(&crc.sum().to_le_bytes());
        central.extend_from_slice(&len.to_le_bytes());
        central.extend_from_slice(&len.to_le_bytes());
        central.extend_from_slice(&name_len.to_le_bytes());
        central.extend_from_slice(&[0u8; 12]);
        central.extend_from_slice(&offset.to_le_bytes());
        central.extend_from_slice(name.as_bytes());
    }
    let cd_offset = u32::try_from(out.len()).expect("cd offset");
    let cd_size = u32::try_from(central.len()).expect("cd size");
    let count = u16::try_from(entries.len()).expect("count");
    out.extend_from_slice(&central);
    out.extend_from_slice(&0x0605_4b50u32.to_le_bytes());
    out.extend_from_slice(&[0, 0, 0, 0]);
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&cd_size.to_le_bytes());
    out.extend_from_slice(&cd_offset.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out
}

/// The v0.1.4 release layout: three platform archives with `hrn`, `hrn-ast`, LICENSE and
/// README.md at the root, plus `SHA256SUMS.txt` in `sha256sum` format.
struct Fixture {
    files: HashMap<String, Vec<u8>>,
    release_json: String,
}

const NEW_HRN: &[u8] = b"HRN 0.1.5 BINARY";
const NEW_AST: &[u8] = b"HRN-AST 0.1.5 BINARY";
const TAG: &str = "v0.1.5";

fn fixture(base: &str, tamper: Option<&str>) -> Fixture {
    let unix = build_tar_gz(&[
        ("hrn", NEW_HRN),
        ("hrn-ast", NEW_AST),
        ("LICENSE", b"MIT"),
        ("README.md", b"# hrn"),
    ]);
    let windows = build_zip(&[
        ("hrn-ast.exe", NEW_AST),
        ("hrn.exe", NEW_HRN),
        ("LICENSE", b"MIT"),
        ("README.md", b"# hrn"),
    ]);
    let mut files = HashMap::new();
    files.insert("hrn-aarch64-apple-darwin.tar.gz".to_owned(), unix.clone());
    files.insert("hrn-x86_64-pc-windows-msvc.zip".to_owned(), windows);
    files.insert("hrn-x86_64-unknown-linux-gnu.tar.gz".to_owned(), unix);
    let mut names: Vec<&String> = files.keys().collect();
    names.sort();
    let mut sums = String::new();
    for name in names {
        let digest = if tamper == Some("mismatch") {
            "0".repeat(64)
        } else {
            hrn_edge_ipc::sha256_hex(&files[name])
        };
        if tamper == Some("missing") && name.contains(current_target_triple_hints().0) {
            continue;
        }
        let _ = writeln!(sums, "{digest}  {name}");
    }
    files.insert("SHA256SUMS.txt".to_owned(), sums.into_bytes());
    let mut assets: Vec<serde_json::Value> = files
        .iter()
        .map(|(name, bytes)| {
            serde_json::json!({
                "name": name,
                "browser_download_url": format!("{base}/hrn-rs/hrn/releases/download/{TAG}/{name}"),
                "size": bytes.len(),
            })
        })
        .collect();
    assets.sort_by_key(|a| a["name"].as_str().unwrap_or("").to_owned());
    let release_json = serde_json::json!({
        "tag_name": TAG,
        "draft": false,
        "prerelease": false,
        "html_url": format!("https://github.com/hrn-rs/hrn/releases/tag/{TAG}"),
        "assets": assets,
    })
    .to_string();
    Fixture {
        files,
        release_json,
    }
}

fn release_route(fx: Fixture) -> Route {
    Box::new(move |req| {
        if req.path == "/repos/hrn-rs/hrn/releases/latest" {
            return Reply::ok(fx.release_json.clone()).header("ETag", "W/\"rel-1\"");
        }
        let prefix = format!("/hrn-rs/hrn/releases/download/{TAG}/");
        match req.path.strip_prefix(&prefix).and_then(|n| fx.files.get(n)) {
            Some(bytes) => Reply::ok(bytes.clone()),
            None => Reply::status(404),
        }
    })
}

async fn fixture_server(tamper: Option<&'static str>) -> FakeGitHub {
    let slot: Arc<Mutex<Option<Fixture>>> = Arc::new(Mutex::new(None));
    let inner = Arc::clone(&slot);
    let fake = FakeGitHub::start(Box::new(move |req| {
        let guard = inner.lock().expect("fixture");
        let Some(fx) = guard.as_ref() else {
            return Reply::status(503);
        };
        let route = release_route(Fixture {
            files: fx.files.clone(),
            release_json: fx.release_json.clone(),
        });
        route(req)
    }))
    .await;
    *slot.lock().expect("fixture") = Some(fixture(&fake.base, tamper));
    fake
}

fn service(fake: &FakeGitHub, data: &Path, exe: Option<PathBuf>) -> Arc<UpdateService> {
    let svc = UpdateService::new(&UpdateConfig::default(), data, exe, None)
        .expect("service")
        .with_endpoints(fake.endpoints(), "0.1.4");
    Arc::new(svc)
}

#[test]
fn install_method_follows_the_binary_path() {
    let cases = [
        (
            r"C:\Users\u\scoop\apps\hrn\current\hrn.exe",
            InstallMethod::Scoop,
        ),
        (
            r"C:\Users\u\AppData\Local\Microsoft\WinGet\Packages\hrn-rs.hrn_x\hrn.exe",
            InstallMethod::Winget,
        ),
        (
            r"C:\Users\u\AppData\Local\Microsoft\WinGet\Links\hrn.exe",
            InstallMethod::Winget,
        ),
        ("/opt/homebrew/bin/hrn", InstallMethod::Homebrew),
        (
            "/usr/local/Cellar/hrn/0.1.4/bin/hrn",
            InstallMethod::Homebrew,
        ),
        (
            "/home/linuxbrew/.linuxbrew/bin/hrn",
            InstallMethod::Homebrew,
        ),
        (r"C:\Users\u\.cargo\bin\hrn.exe", InstallMethod::Cargo),
        ("/home/u/.cargo/bin/hrn", InstallMethod::Cargo),
        (
            r"C:\Users\u\AppData\Local\hrn\bin\hrn.exe",
            InstallMethod::Standalone,
        ),
        ("/home/u/.local/bin/hrn", InstallMethod::Standalone),
        ("/usr/local/bin/hrn", InstallMethod::Standalone),
    ];
    for (path, want) in cases {
        assert_eq!(InstallMethod::detect(Some(Path::new(path))), want, "{path}");
    }
    assert_eq!(InstallMethod::detect(None), InstallMethod::Unknown);
    assert_eq!(
        InstallMethod::Scoop.managed_command(),
        Some("scoop update hrn")
    );
    assert_eq!(
        InstallMethod::Homebrew.managed_command(),
        Some("brew upgrade hrn-rs/tap/hrn")
    );
    assert_eq!(
        InstallMethod::Winget.managed_command(),
        Some("winget upgrade hrn-rs.hrn")
    );
    for m in [
        InstallMethod::Standalone,
        InstallMethod::Cargo,
        InstallMethod::Unknown,
    ] {
        assert_eq!(m.managed_command(), None);
    }
}

#[test]
fn no_update_check_env_and_config_turn_background_checks_off() {
    for (val, off) in [
        (None, false),
        (Some(""), false),
        (Some("0"), false),
        (Some("false"), false),
        (Some("1"), true),
        (Some("yes"), true),
    ] {
        assert_eq!(env_opts_out(val), off, "{val:?}");
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    rt.block_on(async {
        let data = temp_dir("optout");
        let make = |cfg: &UpdateConfig, env: Option<&str>| {
            Arc::new(UpdateService::new(cfg, &data, None, env).expect("service"))
        };
        let on = UpdateConfig::default();
        let off = UpdateConfig {
            auto_check: false,
            ..UpdateConfig::default()
        };
        let api = UpdateApi(make(&on, Some("1")));
        assert!(!api.status().await.expect("status").auto_check);
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        assert!(
            make(&on, Some("1"))
                .spawn_background(stop_rx.clone())
                .is_none()
        );
        assert!(make(&off, None).spawn_background(stop_rx.clone()).is_none());
        let api = UpdateApi(make(&on, Some("0")));
        assert!(api.status().await.expect("status").auto_check);
        let task = make(&on, None).spawn_background(stop_rx).expect("task");
        stop_tx.send(true).expect("stop");
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("background loop stops on shutdown")
            .expect("join");
        let _ = fs::remove_dir_all(&data);
    });
}

#[test]
fn interval_is_clamped_between_12_hours_and_a_week() {
    for (hours, secs) in [(0, 12 * 3600), (24, 24 * 3600), (10_000, 168 * 3600)] {
        let cfg = UpdateConfig {
            check_interval_hours: hours,
            ..UpdateConfig::default()
        };
        assert_eq!(cfg.check_interval_secs(), secs);
    }
}

#[tokio::test]
async fn check_caches_the_etag_and_a_304_keeps_the_answer() {
    let calls = Arc::new(Mutex::new(0u32));
    let counter = Arc::clone(&calls);
    let fake = FakeGitHub::start(Box::new(move |req| {
        *counter.lock().expect("calls") += 1;
        if req.headers.get("if-none-match").map(String::as_str) == Some("W/\"e1\"") {
            return Reply::status(304);
        }
        Reply::ok(
            r#"{"tag_name":"v0.1.5","html_url":"https://github.com/hrn-rs/hrn/releases/tag/v0.1.5","assets":[]}"#,
        )
        .header("ETag", "W/\"e1\"")
    }))
    .await;
    let data = temp_dir("etag");
    let svc = Arc::new(
        UpdateService::new(&UpdateConfig::default(), &data, None, None)
            .expect("service")
            .with_endpoints(fake.endpoints(), "0.1.4")
            .with_throttle(0, Duration::ZERO),
    );
    let api = UpdateApi(Arc::clone(&svc));

    let empty = api.status().await.expect("status");
    assert_eq!(empty.latest, None);
    assert_eq!(empty.checked_at, None);
    assert!(!empty.update_available);

    let first = api.check().await.expect("check");
    assert_eq!(first.latest.as_deref(), Some("0.1.5"));
    assert!(first.update_available);
    assert_eq!(
        first.release_url.as_deref(),
        Some("https://github.com/hrn-rs/hrn/releases/tag/v0.1.5")
    );
    let cache = UpdateCache::load(&data.join(CACHE_FILE));
    assert_eq!(cache.etag.as_deref(), Some("W/\"e1\""));
    assert_eq!(cache.source.as_deref(), Some("hrn-rs/hrn@stable"));

    let second = api.check().await.expect("check 304");
    assert_eq!(second.latest.as_deref(), Some("0.1.5"));
    let seen = fake.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].headers.get("if-none-match"), None);
    assert_eq!(
        seen[1].headers.get("if-none-match").map(String::as_str),
        Some("W/\"e1\"")
    );
    assert!(
        seen[0].headers["user-agent"].starts_with("hrn-update/"),
        "{:?}",
        seen[0].headers
    );
    assert!(!seen[0].headers.contains_key("authorization"));
    let _ = fs::remove_dir_all(&data);
}

#[tokio::test]
async fn rate_limit_falls_back_to_the_releases_latest_redirect() {
    for limited in [403u16, 429] {
        let base = Arc::new(Mutex::new(String::new()));
        let b = Arc::clone(&base);
        let fake = FakeGitHub::start(Box::new(move |req| {
            if req.path.starts_with("/repos/") {
                return Reply::status(limited);
            }
            if req.method == "HEAD" && req.path == "/hrn-rs/hrn/releases/latest" {
                let loc = format!("{}/hrn-rs/hrn/releases/tag/v0.1.6", b.lock().expect("b"));
                return Reply::status(302).header("Location", &loc);
            }
            Reply::status(404)
        }))
        .await;
        fake.base.clone_into(&mut base.lock().expect("base"));
        let data = temp_dir("ratelimit");
        let st = service(&fake, &data, None)
            .check_now()
            .await
            .expect("check");
        assert_eq!(st.latest.as_deref(), Some("0.1.6"), "HTTP {limited}");
        assert_eq!(
            st.release_url.as_deref(),
            Some("https://github.com/hrn-rs/hrn/releases/tag/v0.1.6")
        );
        let methods: Vec<String> = fake.seen().into_iter().map(|s| s.method).collect();
        assert_eq!(methods, ["GET", "HEAD"]);
        let _ = fs::remove_dir_all(&data);
    }
}

#[tokio::test]
async fn rate_limit_fallback_refuses_off_allowlist_and_odd_redirects() {
    for location in [
        "https://evil.example.com/hrn-rs/hrn/releases/tag/v9.9.9",
        "http://github.com/hrn-rs/hrn/releases/tag/v9.9.9",
        "https://github.com/other/repo/releases/tag/v9.9.9",
        "https://github.com/hrn-rs/hrn/releases/tag/v9%0a9",
    ] {
        let fake = FakeGitHub::start(Box::new(move |req| {
            if req.path.starts_with("/repos/") {
                return Reply::status(403);
            }
            Reply::status(302).header("Location", location)
        }))
        .await;
        let mut cache = UpdateCache::default();
        let client = HttpClient::new().expect("client");
        let res = refresh_cache(
            &client,
            &fake.endpoints(),
            "hrn-rs/hrn",
            UpdateChannel::Stable,
            &mut cache,
            1,
        )
        .await;
        assert!(res.is_err(), "{location} must be refused");
        assert_eq!(cache.latest_version, None);
        assert_eq!(cache.checked_at, None);
    }
    assert_eq!(
        tag_from_release_location(
            "https://github.com/hrn-rs/hrn/releases/tag/v0.1.5?x=1",
            "hrn-rs/hrn"
        )
        .expect("tag"),
        "v0.1.5"
    );
}

#[tokio::test]
async fn canary_rate_limit_is_an_error() {
    let fake = FakeGitHub::start(Box::new(|_| Reply::status(403))).await;
    let client = HttpClient::new().expect("client");
    let mut cache = UpdateCache::default();
    let res = refresh_cache(
        &client,
        &fake.endpoints(),
        "hrn-rs/hrn",
        UpdateChannel::Canary,
        &mut cache,
        1,
    )
    .await;
    assert!(res.is_err());
    assert_eq!(fake.seen().len(), 1);
}

#[tokio::test]
async fn stage_writes_a_verified_new_binary_and_leaves_the_running_one() {
    let fake = fixture_server(None).await;
    let root = temp_dir("stage");
    let bin = root.join("bin");
    fs::create_dir_all(&bin).expect("bin dir");
    let exe = bin.join(hrn_exe_name());
    fs::write(&exe, b"RUNNING 0.1.4").expect("exe");
    let svc = service(&fake, &root, Some(exe.clone()));
    let api = UpdateApi(Arc::clone(&svc));

    let st = api.stage().await.expect("stage");
    let staged = st.staged.expect("staged");
    assert_eq!(staged.version, "0.1.5");
    assert_eq!(PathBuf::from(&staged.path), staged_path(&exe));
    assert_eq!(fs::read(&exe).expect("exe"), b"RUNNING 0.1.4");
    assert_eq!(fs::read(staged_path(&exe)).expect("new"), NEW_HRN);
    assert_eq!(
        fs::read(staged_path(&bin.join(hrn_ast_exe_name()))).expect("ast new"),
        NEW_AST
    );
    assert!(!exe.with_extension("old").exists());
    let leftovers: Vec<_> = fs::read_dir(&bin)
        .expect("ls")
        .filter_map(std::result::Result::ok)
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains(".tmp."))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
    if cfg!(windows) {
        assert!(staged.path.ends_with("hrn.exe.new"), "{}", staged.path);
    } else {
        assert!(staged.path.ends_with("hrn.new"), "{}", staged.path);
    }

    let again = api.status().await.expect("status");
    assert_eq!(again.staged.map(|s| s.version).as_deref(), Some("0.1.5"));
    fs::remove_file(staged_path(&exe)).expect("rm new");
    assert_eq!(api.status().await.expect("status").staged, None);
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn hrn_update_installs_the_v014_release_layout() {
    let fake = fixture_server(None).await;
    let root = temp_dir("install");
    let exe = root.join(hrn_exe_name());
    fs::write(&exe, b"RUNNING 0.1.4").expect("exe");
    let client = HttpClient::new().expect("client");
    let body = http_get_verified(
        &client,
        &format!("{}/repos/hrn-rs/hrn/releases/latest", fake.base),
        MAX_META_BYTES,
        Some(&fake.base),
    )
    .await
    .expect("release");
    let release = parse_release_response(&String::from_utf8_lossy(&body), UpdateChannel::Stable)
        .expect("parse");
    install_release(&client, &release, &exe, Some(&fake.base))
        .await
        .expect("install");
    assert_eq!(fs::read(&exe).expect("exe"), NEW_HRN);
    assert_eq!(
        fs::read(root.join(hrn_ast_exe_name())).expect("ast"),
        NEW_AST
    );
    let wanted = format!(
        "/hrn-rs/hrn/releases/download/{TAG}/hrn-{}",
        if cfg!(windows) {
            "x86_64-pc-windows-msvc.zip"
        } else if cfg!(target_os = "macos") {
            "aarch64-apple-darwin.tar.gz"
        } else {
            "x86_64-unknown-linux-gnu.tar.gz"
        }
    );
    let paths: Vec<String> = fake.seen().into_iter().map(|s| s.path).collect();
    assert!(
        paths.iter().any(|p| p.ends_with("/SHA256SUMS.txt")),
        "{paths:?}"
    );
    assert!(paths.contains(&wanted), "{paths:?}");
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn stage_refuses_bad_checksums_and_writes_nothing() {
    for tamper in ["mismatch", "missing"] {
        let fake = fixture_server(Some(tamper)).await;
        let root = temp_dir("badsum");
        let exe = root.join(hrn_exe_name());
        fs::write(&exe, b"RUNNING").expect("exe");
        let err = match service(&fake, &root, Some(exe.clone())).stage_now().await {
            Err(StageError::Failed(err)) => err,
            other => panic!("{tamper}: expected a failure, got {other:?}"),
        };
        let msg = err.to_string();
        assert!(msg.contains("SHA-256"), "{tamper}: {msg}");
        assert!(!staged_path(&exe).exists(), "{tamper}");
        assert_eq!(fs::read(&exe).expect("exe"), b"RUNNING");
        let _ = fs::remove_dir_all(&root);
    }
}

#[tokio::test]
async fn stage_refuses_managed_installs_without_touching_the_network() {
    let fake = FakeGitHub::start(Box::new(|_| Reply::status(500))).await;
    let root = temp_dir("managed");
    let exe = root
        .join("scoop")
        .join("apps")
        .join("hrn")
        .join("current")
        .join(hrn_exe_name());
    let svc = service(&fake, &root, Some(exe.clone()));
    match svc.stage_now().await {
        Err(StageError::Managed { command }) => assert_eq!(command, "scoop update hrn"),
        other => panic!("expected managed refusal, got {other:?}"),
    }
    assert!(fake.seen().is_empty());
    assert!(!staged_path(&exe).exists());
    let st = UpdateApi(svc).status().await.expect("status");
    assert_eq!(st.install_method, "scoop");
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn stage_refuses_when_already_current() {
    let fake = fixture_server(None).await;
    let root = temp_dir("current");
    let exe = root.join(hrn_exe_name());
    let svc = UpdateService::new(&UpdateConfig::default(), &root, Some(exe.clone()), None)
        .expect("service")
        .with_endpoints(fake.endpoints(), "0.1.5");
    match svc.stage_now().await {
        Err(StageError::Failed(HrnError::InvalidState(_))) => {}
        other => panic!("expected already-current refusal, got {other:?}"),
    }
    assert!(!staged_path(&exe).exists());
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn downloads_refuse_http_off_allowlist_and_long_redirect_chains() {
    let base = Arc::new(Mutex::new(String::new()));
    let b = Arc::clone(&base);
    let fake = FakeGitHub::start(Box::new(move |req| {
        let base = b.lock().expect("base").clone();
        match req.path.as_str() {
            "/evil" => Reply::status(302).header("Location", "https://evil.example.com/hrn.zip"),
            "/plain" => Reply::status(302).header("Location", "http://github.com/hrn.zip"),
            p if p.starts_with("/loop/") => {
                let n: u32 = p.trim_start_matches("/loop/").parse().unwrap_or(0);
                Reply::status(302).header("Location", &format!("{base}/loop/{}", n + 1))
            }
            "/five" => Reply::status(302).header("Location", &format!("{base}/hop/1")),
            p if p.starts_with("/hop/") => {
                let n: u32 = p.trim_start_matches("/hop/").parse().unwrap_or(0);
                if n < 5 {
                    Reply::status(302).header("Location", &format!("{base}/hop/{}", n + 1))
                } else {
                    Reply::ok("done")
                }
            }
            _ => Reply::status(404),
        }
    }))
    .await;
    fake.base.clone_into(&mut base.lock().expect("base"));
    let client = HttpClient::new().expect("client");
    let get = |path: &str| {
        let url = format!("{}{path}", fake.base);
        let client = &client;
        let prefix = fake.base.clone();
        async move { http_get_verified(client, &url, 1024, Some(&prefix)).await }
    };
    let err = get("/evil").await.expect_err("off allowlist");
    assert!(err.to_string().contains("untrusted update host"), "{err}");
    let err = get("/plain").await.expect_err("plain http");
    assert!(err.to_string().contains("non-HTTPS"), "{err}");
    let err = get("/loop/0").await.expect_err("too many");
    assert!(err.to_string().contains("too many redirects"), "{err}");
    assert_eq!(get("/five").await.expect("5 hops"), b"done");
    let err = http_get_verified(&client, "http://127.0.0.1:9/x", 16, None)
        .await
        .expect_err("http without the test prefix");
    assert!(err.to_string().contains("non-HTTPS"), "{err}");
}

#[test]
fn cache_ignores_corrupt_files_and_resets_on_repo_change() {
    let dir = temp_dir("cache");
    let path = dir.join(CACHE_FILE);
    fs::write(&path, b"{not json").expect("write");
    assert_eq!(UpdateCache::load(&path), UpdateCache::default());
    let mut cache = UpdateCache {
        checked_at: Some(5),
        etag: Some("e".to_owned()),
        latest_version: Some("0.1.5".to_owned()),
        release_url: Some("https://github.com/hrn-rs/hrn/releases/tag/v0.1.5".to_owned()),
        dismissed_version: Some("0.1.5".to_owned()),
        staged_version: None,
        source: Some("hrn-rs/hrn@stable".to_owned()),
    };
    cache.save(&path).expect("save");
    assert_eq!(UpdateCache::load(&path), cache);
    cache.reset_if_source_changed("fork/hrn@stable");
    assert_eq!(cache.etag, None);
    assert_eq!(cache.latest_version, None);
    assert_eq!(cache.dismissed_version.as_deref(), Some("0.1.5"));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn check_report_names_the_install_method_and_the_managed_command() {
    let cache = UpdateCache {
        latest_version: Some("0.1.5".to_owned()),
        release_url: Some("https://github.com/hrn-rs/hrn/releases/tag/v0.1.5".to_owned()),
        ..UpdateCache::default()
    };
    let scoop =
        crate::update::check_report(&cache, "0.1.4", UpdateChannel::Stable, InstallMethod::Scoop);
    assert_eq!(
        scoop,
        "Update available (stable): v0.1.4 -> v0.1.5\nInstall method: scoop\n\
         Run `scoop update hrn` to update.\n\
         Release: https://github.com/hrn-rs/hrn/releases/tag/v0.1.5\n"
    );
    let standalone = crate::update::check_report(
        &cache,
        "0.1.4",
        UpdateChannel::Stable,
        InstallMethod::Standalone,
    );
    assert!(standalone.contains("Install method: standalone\nRun `hrn update` to update."));
    let current =
        crate::update::check_report(&cache, "0.1.5", UpdateChannel::Stable, InstallMethod::Cargo);
    assert!(current.starts_with(
        "hrn v0.1.5 is up to date (stable, latest: v0.1.5).\nInstall method: cargo\n"
    ));
}

#[tokio::test]
async fn check_refuses_unsafe_tags_and_replaces_foreign_release_urls() {
    let body = Arc::new(Mutex::new(String::new()));
    let b = Arc::clone(&body);
    let fake = FakeGitHub::start(Box::new(move |_| Reply::ok(b.lock().expect("b").clone()))).await;
    let data = temp_dir("tags");
    let svc = Arc::new(
        UpdateService::new(&UpdateConfig::default(), &data, None, None)
            .expect("service")
            .with_endpoints(fake.endpoints(), "0.1.4")
            .with_throttle(0, Duration::ZERO),
    );
    let set = |tag: &str, url: &str| {
        *body.lock().expect("body") =
            serde_json::json!({"tag_name": tag, "html_url": url, "assets": []}).to_string();
    };

    for tag in [
        "v0.9.9/../../x",
        "latest",
        "v1.2.3.4",
        "v1.2",
        "v1.2.3-",
        "v1.2.3 ",
    ] {
        set(tag, "https://github.com/hrn-rs/hrn/releases/tag/v0.9.9");
        assert!(svc.check_now().await.is_err(), "{tag:?} must be refused");
        let cache = UpdateCache::load(&data.join(CACHE_FILE));
        assert_eq!(cache.latest_version, None, "{tag:?}");
        assert_eq!(cache.release_url, None, "{tag:?}");
    }

    for url in [
        "file:///C:/Windows/System32/calc.exe",
        r"\\203.0.113.9\share\notes.exe",
        "http://github.com/hrn-rs/hrn/releases/tag/v0.1.5",
        "https://evil.example.com/hrn-rs/hrn/releases/tag/v0.1.5",
        "https://objects.githubusercontent.com/hrn-rs/hrn/releases/tag/v0.1.5",
        "https://github.com/other/repo/releases/tag/v0.1.5",
        "https://github.com/hrn-rs/hrn/releases/tag/v0.1.6",
        "https://github.com/hrn-rs/hrn/releases/tag/v0.1.5?x=1",
        "",
    ] {
        set("v0.1.5", url);
        let st = svc.check_now().await.expect("check");
        assert_eq!(st.latest.as_deref(), Some("0.1.5"), "{url}");
        assert!(st.update_available, "{url}");
        assert_eq!(
            st.release_url.as_deref(),
            Some("https://github.com/hrn-rs/hrn/releases/tag/v0.1.5"),
            "{url}"
        );
    }
    let _ = fs::remove_dir_all(&data);
}

#[test]
fn cache_load_drops_tampered_versions_and_release_urls() {
    let dir = temp_dir("tamper");
    let path = dir.join(CACHE_FILE);
    let good = UpdateCache {
        checked_at: Some(5),
        etag: Some("W/\"e\"".to_owned()),
        latest_version: Some("0.1.5".to_owned()),
        release_url: Some("https://github.com/hrn-rs/hrn/releases/tag/v0.1.5".to_owned()),
        dismissed_version: Some("0.1.3".to_owned()),
        staged_version: Some("0.1.5".to_owned()),
        source: Some("hrn-rs/hrn@stable".to_owned()),
    };
    good.save(&path).expect("save");
    assert_eq!(UpdateCache::load(&path), good);

    let bad_version = UpdateCache {
        latest_version: Some("0.9.9/../../x".to_owned()),
        release_url: Some("https://github.com/hrn-rs/hrn/releases/tag/v0.9.9/../../x".to_owned()),
        dismissed_version: Some("v0.1.3".to_owned()),
        staged_version: Some("..\\hrn".to_owned()),
        ..good.clone()
    };
    bad_version.save(&path).expect("save");
    let loaded = UpdateCache::load(&path);
    assert_eq!(loaded.latest_version, None);
    assert_eq!(loaded.etag, None);
    assert_eq!(loaded.release_url, None);
    assert_eq!(loaded.dismissed_version, None);
    assert_eq!(loaded.staged_version, None);
    assert_eq!(loaded.checked_at, Some(5));
    let st = status_dto(&loaded, "0.1.4", InstallMethod::Standalone, true, None);
    assert!(!st.update_available);
    assert_eq!(st.latest, None);

    for url in [
        "file:///C:/Windows/System32/calc.exe",
        "ms-msdt:/id PCWDiagnostic",
        "https://evil.example.com/hrn-rs/hrn/releases/tag/v0.1.5",
        "https://github.com/hrn-rs/hrn/releases/tag/v0.1.6",
        "https://github.com/other/repo/releases/tag/v0.1.5",
        "https://github.com/hrn-rs/hrn/releases/tag/v0.1.5#x",
    ] {
        let tampered = UpdateCache {
            release_url: Some(url.to_owned()),
            ..good.clone()
        };
        tampered.save(&path).expect("save");
        let loaded = UpdateCache::load(&path);
        assert_eq!(loaded.release_url, None, "{url}");
        assert_eq!(loaded.latest_version.as_deref(), Some("0.1.5"), "{url}");
    }

    let no_source = UpdateCache {
        source: None,
        ..good.clone()
    };
    no_source.save(&path).expect("save");
    assert_eq!(UpdateCache::load(&path).release_url, None);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn checks_within_a_minute_are_served_from_the_cache() {
    let fake = FakeGitHub::start(Box::new(|_| {
        Reply::ok(
            r#"{"tag_name":"v0.1.5","html_url":"https://github.com/hrn-rs/hrn/releases/tag/v0.1.5","assets":[]}"#,
        )
    }))
    .await;
    let data = temp_dir("throttle");
    let api = UpdateApi(service(&fake, &data, None));
    let (a, b, c) = tokio::join!(api.check(), api.check(), api.check());
    for st in [a, b, c] {
        assert_eq!(st.expect("check").latest.as_deref(), Some("0.1.5"));
    }
    assert_eq!(fake.seen().len(), 1);

    let mut cache = UpdateCache::load(&data.join(CACHE_FILE));
    cache.checked_at = cache.checked_at.map(|t| t - 61);
    cache.save(&data.join(CACHE_FILE)).expect("save");
    api.check().await.expect("check");
    assert_eq!(fake.seen().len(), 2);

    let mut cache = UpdateCache::load(&data.join(CACHE_FILE));
    cache.checked_at = Some(i64::MAX);
    cache.save(&data.join(CACHE_FILE)).expect("save");
    api.check().await.expect("check");
    assert_eq!(
        fake.seen().len(),
        3,
        "a future checked_at must not pin the cache"
    );
    let _ = fs::remove_dir_all(&data);
}

#[tokio::test]
async fn stage_reuses_a_staged_latest_and_spaces_out_downloads() {
    let fake = fixture_server(None).await;
    let root = temp_dir("stage-throttle");
    let exe = root.join(hrn_exe_name());
    fs::write(&exe, b"RUNNING 0.1.4").expect("exe");
    let svc = service(&fake, &root, Some(exe.clone()));
    let api = UpdateApi(Arc::clone(&svc));
    let downloads = |fake: &FakeGitHub| {
        fake.seen()
            .iter()
            .filter(|s| s.path.contains("/releases/download/"))
            .count()
    };

    let first = api.stage().await.expect("stage");
    assert_eq!(first.staged.map(|s| s.version).as_deref(), Some("0.1.5"));
    assert_eq!(downloads(&fake), 2, "sums + archive once");

    let mut cache = UpdateCache::load(&root.join(CACHE_FILE));
    cache.latest_version = Some("0.1.5".to_owned());
    cache.save(&root.join(CACHE_FILE)).expect("save");
    let (a, b) = tokio::join!(api.stage(), api.stage());
    for st in [a, b] {
        let st = st.expect("stage again");
        assert_eq!(st.staged.map(|s| s.version).as_deref(), Some("0.1.5"));
    }
    assert_eq!(downloads(&fake), 2);

    fs::remove_file(staged_path(&exe)).expect("rm new");
    match svc.stage_now().await {
        Err(StageError::Failed(HrnError::InvalidState(msg))) => {
            assert!(msg.contains("try again"), "{msg}");
        }
        other => panic!("expected a throttled stage, got {other:?}"),
    }
    assert_eq!(downloads(&fake), 2);
    assert!(!staged_path(&exe).exists());
    let _ = fs::remove_dir_all(&root);
}
