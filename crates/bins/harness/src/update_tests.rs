use super::*;
use crate::update_archive::{extract_release_binaries, hrn_ast_exe_name, hrn_exe_name};
use flate2::Compression;
use flate2::write::GzEncoder;
use std::io::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

fn temp_dir(tag: &str) -> PathBuf {
    let n = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("hrn-update-test-{tag}-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

#[test]
fn update_check_parses_release() {
    let stable_json = r#"{
        "tag_name": "v9.2.1",
        "prerelease": false,
        "draft": false,
        "html_url": "https://github.com/hrn-rs/hrn/releases/tag/v9.2.1",
        "assets": [
            {
                "name": "hrn-v9.2.1-x86_64-pc-windows-msvc.zip",
                "browser_download_url": "https://github.com/hrn-rs/hrn/releases/download/v9.2.1/hrn-v9.2.1-x86_64-pc-windows-msvc.zip",
                "size": 1024
            },
            {
                "name": "SHA256SUMS",
                "browser_download_url": "https://github.com/hrn-rs/hrn/releases/download/v9.2.1/SHA256SUMS",
                "size": 128
            }
        ]
    }"#;
    let rel = parse_release_response(stable_json, UpdateChannel::Stable).expect("parse stable");
    assert_eq!(rel.tag_name, "v9.2.1");
    assert!(!rel.prerelease);
    assert!(is_newer_version("0.1.0", &rel.tag_name));
    assert!(!is_newer_version("9.2.1", &rel.tag_name));
    assert!(is_newer_version("1.0.0-canary.1", "1.0.0"));
    assert!(!is_newer_version("1.0.0", "1.0.0-canary.1"));

    let (bin, sums) = select_release_assets(&rel, "windows", "x86_64").expect("select assets");
    assert_eq!(bin.name, "hrn-v9.2.1-x86_64-pc-windows-msvc.zip");
    assert_eq!(sums.name, "SHA256SUMS");

    // Canary list picks first non-draft prerelease.
    let list_json = r#"[
        {"tag_name": "v9.3.0-draft", "prerelease": true, "draft": true, "assets": []},
        {"tag_name": "v9.3.0-canary.1", "prerelease": true, "draft": false, "assets": []},
        {"tag_name": "v9.2.1", "prerelease": false, "draft": false, "assets": []}
    ]"#;
    let canary = parse_release_response(list_json, UpdateChannel::Canary).expect("parse canary");
    assert_eq!(canary.tag_name, "v9.3.0-canary.1");
    let stable_from_list =
        parse_release_response(list_json, UpdateChannel::Stable).expect("stable skips prerelease");
    assert_eq!(stable_from_list.tag_name, "v9.2.1");
}

// Asset names produced by .github/workflows/release.yml; see docs/RELEASES.md.
#[test]
fn update_selects_published_release_assets() {
    let names = [
        "hrn-x86_64-pc-windows-msvc.zip",
        "hrn-x86_64-unknown-linux-gnu.tar.gz",
        "hrn-aarch64-apple-darwin.tar.gz",
        "SHA256SUMS.txt",
    ];
    let rel = ReleaseInfo {
        tag_name: "v0.1.1".to_owned(),
        prerelease: false,
        draft: false,
        html_url: String::new(),
        assets: names
            .iter()
            .map(|n| ReleaseAsset {
                name: (*n).to_owned(),
                browser_download_url: format!(
                    "https://github.com/hrn-rs/hrn/releases/download/v0.1.1/{n}"
                ),
                size: 1,
            })
            .collect(),
    };
    for (os, arch, want) in [
        ("windows", "x86_64", names[0]),
        ("linux", "x86_64", names[1]),
        ("darwin", "aarch64", names[2]),
    ] {
        let (bin, sums) = select_release_assets(&rel, os, arch).expect("select assets");
        assert_eq!(bin.name, want);
        assert_eq!(sums.name, "SHA256SUMS.txt");
    }
    assert!(select_release_assets(&rel, "linux", "aarch64").is_err());

    let sums = format!(
        "{}  hrn-x86_64-unknown-linux-gnu.tar.gz\n{}  hrn-aarch64-apple-darwin.tar.gz\n",
        "a".repeat(64),
        "b".repeat(64)
    );
    assert_eq!(
        parse_sha256_for_asset(&sums, "hrn-aarch64-apple-darwin.tar.gz").expect("digest"),
        "b".repeat(64)
    );
}

#[test]
fn update_replace_rename_dance() {
    let dir = temp_dir("rename");
    let target = dir.join(hrn_exe_name());
    fs::write(&target, b"OLD_BINARY_V1").expect("write v1");

    // Verify SHA-256 mismatch refuses update before touching disk.
    let new_bytes = b"NEW_BINARY_V2";
    let bad_hex = "0".repeat(64);
    assert!(verify_sha256(new_bytes, &bad_hex).is_err());
    assert_eq!(fs::read(&target).expect("v1 intact"), b"OLD_BINARY_V1");

    // Verify matching SHA-256 passes and rename dance moves v1 -> .old and stages v2 -> target.
    let good_hex = sha256_hex(new_bytes);
    let sums_body = format!("{good_hex}  hrn-release.zip\n");
    let parsed_hex = parse_sha256_for_asset(&sums_body, "hrn-release.zip").expect("parse sums");
    verify_sha256(new_bytes, &parsed_hex).expect("sha256 match");

    replace_binary_atomic(&target, new_bytes).expect("atomic replace");
    assert_eq!(fs::read(&target).expect("read v2"), b"NEW_BINARY_V2");
    let old = old_backup_path(&target);
    assert_eq!(fs::read(&old).expect("read .old"), b"OLD_BINARY_V1");

    // Startup cleanup deletes stale .old and sibling hrn-ast.old safely.
    let ast_old = old_backup_path(&dir.join(hrn_ast_exe_name()));
    fs::write(&ast_old, b"OLD_AST").expect("write ast old");
    cleanup_stale_old_binaries_for(&target);
    assert!(!old.exists(), "stale .old should be cleaned on startup");
    assert!(
        !ast_old.exists(),
        "stale sibling .old should be cleaned on startup"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn update_rejects_non_https_and_untrusted_hosts() {
    for bad in [
        "http://api.github.com/repos/hrn-rs/hrn/releases/latest",
        "https://evil.example.com/hrn.zip",
        "https://api.github.com@evil.example.com/hrn.zip",
        "https://github.com.evil.com/hrn.zip",
        "https://github.com:8443/hrn-rs/hrn/releases/download/v1/hrn.zip",
        "file:///etc/passwd",
        "https://github.com/foo\r\nbar",
    ] {
        assert!(
            validate_update_url(bad).is_err(),
            "expected URL `{bad}` to be rejected"
        );
    }
    for ok in [
        "https://api.github.com/repos/hrn-rs/hrn/releases/latest",
        "https://github.com/hrn-rs/hrn/releases/download/v1.0.0/hrn.zip",
        "https://objects.githubusercontent.com/github-production-release-asset-123/abc",
        "https://release-assets.githubusercontent.com/foo/bar",
    ] {
        assert!(
            validate_update_url(ok).is_ok(),
            "expected valid GitHub URL `{ok}`"
        );
    }
}

#[test]
fn update_rejects_invalid_repo_slugs_and_missing_checksums() {
    for bad in [
        "",
        "noslash",
        "a/b/c",
        "../evil",
        "owner/..",
        "owner/repo?foo=bar",
        "owner/repo#frag",
        "https://evil.com/repo",
    ] {
        assert!(
            validate_repo_slug(bad).is_err(),
            "expected repo slug `{bad}` to be rejected"
        );
    }
    assert!(validate_repo_slug("hrn-rs/hrn").is_ok());

    let no_sum_rel = ReleaseInfo {
        tag_name: "v2.0.0".to_owned(),
        prerelease: false,
        draft: false,
        html_url: String::new(),
        assets: vec![ReleaseAsset {
            name: "hrn-v2.0.0-x86_64-pc-windows-msvc.zip".to_owned(),
            browser_download_url: "https://github.com/hrn-rs/hrn/releases/download/v2.0.0/a.zip"
                .to_owned(),
            size: 100,
        }],
    };
    let err = select_release_assets(&no_sum_rel, "windows", "x86_64")
        .expect_err("must refuse release without SHA-256 asset");
    assert!(err.to_string().contains("SHA-256"), "{err}");
}

fn build_tar_gz(entries: &[(&str, u8, &[u8])]) -> Vec<u8> {
    let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
    for (name, typeflag, data) in entries {
        let mut hdr = [0u8; 512];
        let nb = name.as_bytes();
        hdr[..nb.len()].copy_from_slice(nb);
        let size_oct = format!("{:011o}\0", data.len());
        hdr[124..136].copy_from_slice(size_oct.as_bytes());
        hdr[156] = *typeflag;
        enc.write_all(&hdr).expect("write tar hdr");
        enc.write_all(data).expect("write tar data");
        let pad = (512 - (data.len() % 512)) % 512;
        if pad > 0 {
            enc.write_all(&vec![0u8; pad]).expect("pad");
        }
    }
    enc.write_all(&[0u8; 1024]).expect("eof");
    enc.finish().expect("finish gz")
}

#[test]
fn update_archive_rejects_zip_slip_and_symlinks() {
    let traversal = build_tar_gz(&[("../evil.exe", b'0', b"pwn")]);
    assert!(
        extract_release_binaries("hrn.tar.gz", &traversal, MAX_ASSET_BYTES).is_err(),
        "must reject .. traversal"
    );

    let abs_path = build_tar_gz(&[("/usr/bin/hrn", b'0', b"pwn")]);
    assert!(
        extract_release_binaries("hrn.tar.gz", &abs_path, MAX_ASSET_BYTES).is_err(),
        "must reject absolute path"
    );

    let symlink = build_tar_gz(&[(hrn_exe_name(), b'2', b"")]);
    assert!(
        extract_release_binaries("hrn.tar.gz", &symlink, MAX_ASSET_BYTES).is_err(),
        "must reject symlink entry"
    );

    // Valid tar.gz with hrn + hrn-ast succeeds.
    let valid = build_tar_gz(&[
        (&format!("bundle/{}", hrn_exe_name()), b'0', b"HRN_BIN"),
        (&format!("bundle/{}", hrn_ast_exe_name()), b'0', b"AST_BIN"),
        ("bundle/README.md", b'0', b"ignored"),
    ]);
    let extracted =
        extract_release_binaries("hrn.tar.gz", &valid, MAX_ASSET_BYTES).expect("valid tar.gz");
    assert_eq!(extracted.hrn, b"HRN_BIN");
    assert_eq!(extracted.hrn_ast.as_deref(), Some(b"AST_BIN".as_slice()));

    let flat = build_tar_gz(&[
        (hrn_exe_name(), b'0', b"HRN_BIN"),
        (hrn_ast_exe_name(), b'0', b"AST_BIN"),
        ("LICENSE", b'0', b"MIT"),
    ]);
    let extracted = extract_release_binaries("hrn-x86_64-unknown-linux-gnu.tar.gz", &flat, 1024)
        .expect("flat release tar.gz");
    assert_eq!(extracted.hrn, b"HRN_BIN");
    assert_eq!(extracted.hrn_ast.as_deref(), Some(b"AST_BIN".as_slice()));
}

#[test]
fn update_archive_rejects_tar_overflow_and_oversized_entries() {
    // Base-256 size field set to u64::MAX must be rejected cleanly (no overflow panic).
    let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
    let mut hdr = [0u8; 512];
    let name = b"README.md";
    hdr[..name.len()].copy_from_slice(name);
    // Base-256 positive value = u64::MAX (0x80, 0, 0, 0, 0xff..0xff)
    hdr[124] = 0x80;
    hdr[128..136].fill(0xff);
    hdr[156] = b'0';
    enc.write_all(&hdr).expect("write hdr");
    enc.write_all(&[0u8; 1024]).expect("write eof");
    let overflow_gz = enc.finish().expect("finish gz");
    let err = extract_release_binaries("hrn.tar.gz", &overflow_gz, MAX_ASSET_BYTES)
        .expect_err("must reject u64::MAX tar size");
    assert!(
        err.to_string().contains("maximum size") || err.to_string().contains("overflow"),
        "{err}"
    );

    // Non-target entry larger than max_bytes must also be rejected before skipping.
    let oversized = build_tar_gz(&[("ignored.bin", b'0', &[b'x'; 2048])]);
    let err = extract_release_binaries("hrn.tar.gz", &oversized, 1024)
        .expect_err("must reject oversized non-target tar entry");
    assert!(err.to_string().contains("maximum size"), "{err}");
}

#[test]
fn install_sh_stages_binaries_with_mktemp() {
    let script = include_str!("../../../../install.sh");
    assert!(!script.contains("$$"), "pid-named temp files are guessable");
    assert!(script.contains(r#"staged="$(mktemp "$install_dir/.$bin.XXXXXX")""#));
    assert!(script.contains(r#"mv -f "$staged" "$install_dir/$bin""#));
}

#[test]
fn non_semver_versions_are_never_newer() {
    for remote in [
        "0.9.9/../../x",
        "v0.9.9/../../x",
        "latest",
        "v1.2.3.4",
        "1.2",
        "1.2.3-",
        "1.2.3+",
        "1.2.3-rc..1",
        "vv1.2.3",
        " 1.2.3",
        "1.2.3\n",
        "+1.2.3",
        "",
    ] {
        assert!(!is_newer_version("0.1.4", remote), "{remote:?}");
        assert_eq!(release_version(remote), None, "{remote:?}");
    }
    assert!(!is_newer_version("garbage", "9.9.9"));
    assert!(is_newer_version("0.1.4", "v0.1.5"));
    assert!(is_newer_version("0.1.5-rc.1", "0.1.5"));
    assert_eq!(release_version("v0.1.5").as_deref(), Some("0.1.5"));
    assert_eq!(
        release_version("v1.0.0-canary.3+build.7").as_deref(),
        Some("1.0.0-canary.3+build.7")
    );
    assert_eq!(release_version(&format!("1.2.3-{}", "a".repeat(64))), None);
}

#[test]
fn sums_parser_wants_one_exact_line_per_asset() {
    let asset = "hrn-x86_64-pc-windows-msvc.zip";
    let a = "a".repeat(64);
    let b = "b".repeat(64);

    let bare = format!("{a}\n");
    assert!(parse_sha256_for_asset(&bare, asset).is_err(), "bare digest");
    let bare_with_comment = format!("# sums\n{a}\n");
    assert!(parse_sha256_for_asset(&bare_with_comment, asset).is_err());

    let conflict = format!("{a}  {asset}\n{b}  {asset}\n");
    let err = parse_sha256_for_asset(&conflict, asset).expect_err("conflict");
    assert!(err.to_string().contains("conflicting"), "{err}");
    let conflict_star = format!("{a}  {asset}\n{b} *./{asset}\n");
    assert!(parse_sha256_for_asset(&conflict_star, asset).is_err());

    let same_twice = format!("{a}  {asset}\n{}  {asset}\n", a.to_ascii_uppercase());
    assert_eq!(parse_sha256_for_asset(&same_twice, asset).expect("dup"), a);

    let binary_mode = format!("{b} *{asset}\n");
    assert_eq!(parse_sha256_for_asset(&binary_mode, asset).expect("bin"), b);

    let malformed = format!("{}  {asset}\n{a}  {asset}\n", "z".repeat(64));
    assert!(parse_sha256_for_asset(&malformed, asset).is_err());

    for near in [
        format!("{a}  {asset}.sig"),
        format!("{a}  x{asset}"),
        format!("{a}  {asset} extra"),
        format!("{a}  dir/{asset}"),
        format!("{a}  {}", asset.to_ascii_uppercase()),
    ] {
        assert!(parse_sha256_for_asset(&near, asset).is_err(), "{near}");
    }
}

#[test]
fn hrn_update_refuses_the_exe_a_live_daemon_runs_from() {
    let dir = temp_dir("live-daemon");
    let target = dir.join(hrn_exe_name());
    let other = dir.join("other").join(hrn_exe_name());
    fs::create_dir_all(other.parent().expect("parent")).expect("mkdir");
    fs::write(&target, b"RUNNING").expect("exe");
    fs::write(&other, b"OTHER").expect("other");
    let run_path = dir.join("run.json");
    let write = |pid: u32, exe: Option<&Path>| {
        hrn_edge_ipc::write_run_file(
            &run_path,
            &hrn_edge_ipc::RunFile {
                pid,
                addr: "127.0.0.1:1".to_owned(),
                token: "t".to_owned(),
                host_key: "SHA256:x".to_owned(),
                started_at_ms: 1,
                protocol_version: hrn_edge_ipc::IPC_PROTOCOL_VERSION,
                capabilities: Vec::new(),
                exe: exe.map(|p| p.to_string_lossy().into_owned()),
            },
        )
        .expect("run.json");
    };
    let live = std::process::id();

    assert!(
        refuse_if_daemon_runs_from(&run_path, &target).is_ok(),
        "no run.json"
    );

    write(live, Some(&target));
    let err = refuse_if_daemon_runs_from(&run_path, &target).expect_err("live daemon");
    let msg = err.to_string();
    assert!(matches!(err, HrnError::InvalidState(_)), "{msg}");
    assert!(msg.contains("/v1/update/stage"), "{msg}");
    assert!(msg.contains(".new"), "{msg}");

    let dotted = dir.join(".").join(hrn_exe_name());
    write(live, Some(&dotted));
    assert!(
        refuse_if_daemon_runs_from(&run_path, &target).is_err(),
        "same file, other spelling"
    );

    write(live, None);
    assert!(
        refuse_if_daemon_runs_from(&run_path, &target).is_err(),
        "legacy run.json"
    );

    write(live, Some(&other));
    assert!(
        refuse_if_daemon_runs_from(&run_path, &target).is_ok(),
        "other exe"
    );

    write(u32::MAX, Some(&target));
    assert!(
        refuse_if_daemon_runs_from(&run_path, &target).is_ok(),
        "dead pid"
    );

    assert_eq!(fs::read(&target).expect("exe"), b"RUNNING");
    let _ = fs::remove_dir_all(&dir);
}
