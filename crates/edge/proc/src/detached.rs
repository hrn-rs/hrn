//! Detached Windows process spawn via `CreateProcessW` with `bInheritHandles = FALSE`.
//!
//! `std::process::Command::spawn` always passes `bInheritHandles = TRUE` on Windows, which leaks
//! inheritable parent pipe and `ConPTY` handles into background daemons (blocking piped callers on
//! EOF and delaying `ConPTY` teardown). Calling `CreateProcessW` directly with
//! `bInheritHandles = FALSE` avoids both handle inheritance and the cold-start cost of shelling
//! out to `powershell.exe Start-Process`.

use std::collections::BTreeMap;
use std::io;

fn push_quoted_windows_arg(
    units: &[u16],
    always_quote: bool,
    out: &mut Vec<u16>,
) -> io::Result<()> {
    if units.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "argument contains an interior NUL",
        ));
    }
    let needs_quotes = always_quote
        || units.is_empty()
        || units
            .iter()
            .any(|&u| u == u16::from(b' ') || u == u16::from(b'\t') || u == u16::from(b'"'));
    if !needs_quotes {
        out.extend_from_slice(units);
        return Ok(());
    }
    out.push(u16::from(b'"'));
    let mut backslashes = 0usize;
    for &u in units {
        if u == u16::from(b'\\') {
            backslashes = backslashes.saturating_add(1);
        } else if u == u16::from(b'"') {
            for _ in 0..backslashes.saturating_mul(2).saturating_add(1) {
                out.push(u16::from(b'\\'));
            }
            backslashes = 0;
            out.push(u16::from(b'"'));
        } else {
            for _ in 0..backslashes {
                out.push(u16::from(b'\\'));
            }
            backslashes = 0;
            out.push(u);
        }
    }
    for _ in 0..backslashes.saturating_mul(2) {
        out.push(u16::from(b'\\'));
    }
    out.push(u16::from(b'"'));
    Ok(())
}

fn build_command_line_units(exe: &[u16], args: &[&str]) -> io::Result<Vec<u16>> {
    if exe.is_empty() || exe.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "executable path is empty or contains NUL",
        ));
    }
    let mut cmd = Vec::with_capacity(exe.len().saturating_add(32));
    push_quoted_windows_arg(exe, true, &mut cmd)?;
    for arg in args {
        cmd.push(u16::from(b' '));
        let arg_units: Vec<u16> = arg.encode_utf16().collect();
        push_quoted_windows_arg(&arg_units, false, &mut cmd)?;
    }
    cmd.push(0);
    Ok(cmd)
}

fn build_env_block_units(
    base: impl IntoIterator<Item = (Vec<u16>, Vec<u16>)>,
    env_set: &[(&str, Vec<u16>)],
    env_remove: &[&str],
) -> io::Result<Vec<u16>> {
    let mut vars: BTreeMap<String, (Vec<u16>, Vec<u16>)> = BTreeMap::new();
    for (k, v) in base {
        if k.is_empty() || k.contains(&0) || v.contains(&0) {
            continue;
        }
        let upper = String::from_utf16_lossy(&k).to_uppercase();
        vars.insert(upper, (k, v));
    }
    for key in env_remove {
        vars.remove(&key.to_uppercase());
    }
    for (k, v) in env_set {
        if k.is_empty() || k.contains('=') || k.contains('\0') || v.contains(&0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid environment variable for detached spawn",
            ));
        }
        let key_units: Vec<u16> = k.encode_utf16().collect();
        vars.insert(k.to_uppercase(), (key_units, v.clone()));
    }
    let mut block = Vec::new();
    for (k, v) in vars.into_values() {
        block.extend_from_slice(&k);
        block.push(u16::from(b'='));
        block.extend_from_slice(&v);
        block.push(0);
    }
    if block.is_empty() {
        block.push(0);
    }
    block.push(0);
    Ok(block)
}

#[cfg(windows)]
#[expect(
    unsafe_code,
    reason = "Win32 CreateProcessW and CloseHandle FFI for handle-leak-free detached spawn"
)]
mod win32 {
    use super::{build_command_line_units, build_env_block_units};
    use std::ffi::OsStr;
    use std::io;
    use std::os::windows::ffi::OsStrExt as _;
    use std::path::Path;
    use windows_sys::Win32::Foundation::{CloseHandle, ERROR_ACCESS_DENIED};
    use windows_sys::Win32::System::Threading::{
        CREATE_BREAKAWAY_FROM_JOB, CREATE_NEW_PROCESS_GROUP, CREATE_NO_WINDOW,
        CREATE_UNICODE_ENVIRONMENT, CreateProcessW, DETACHED_PROCESS, PROCESS_INFORMATION,
        STARTUPINFOW,
    };

    /// Spawn `exe` detached with `args` and zero inherited handles (`bInheritHandles = FALSE`).
    ///
    /// Inherits the current process environment with `env_remove` keys removed and `env_set`
    /// entries applied (case-insensitively, per Win32 environment block rules). Tries
    /// `CREATE_BREAKAWAY_FROM_JOB` first so the child leaves the caller's kill-on-close job,
    /// falling back without breakaway if an enclosing job forbids it (`ERROR_ACCESS_DENIED`).
    pub fn spawn_detached_windows(
        exe: &Path,
        args: &[&str],
        env_set: &[(&str, &OsStr)],
        env_remove: &[&str],
    ) -> io::Result<()> {
        let exe_units: Vec<u16> = exe.as_os_str().encode_wide().collect();
        let cmd_template = build_command_line_units(&exe_units, args)?;
        let mut app = exe_units;
        app.push(0);

        let base_env = std::env::vars_os()
            .map(|(k, v)| (k.encode_wide().collect(), v.encode_wide().collect()));
        let set_env: Vec<(&str, Vec<u16>)> = env_set
            .iter()
            .map(|(k, v)| (*k, v.encode_wide().collect()))
            .collect();
        let env_block = build_env_block_units(base_env, &set_env, env_remove)?;

        let base_flags = CREATE_NO_WINDOW
            | DETACHED_PROCESS
            | CREATE_NEW_PROCESS_GROUP
            | CREATE_UNICODE_ENVIRONMENT;
        let access_denied = i32::try_from(ERROR_ACCESS_DENIED).ok();
        let mut last_err = None;

        for flags in [base_flags | CREATE_BREAKAWAY_FROM_JOB, base_flags] {
            let mut cmd = cmd_template.clone();
            let si = STARTUPINFOW {
                cb: u32::try_from(size_of::<STARTUPINFOW>()).unwrap_or(0),
                ..STARTUPINFOW::default()
            };
            let mut pi = PROCESS_INFORMATION::default();
            // SAFETY: `app`, `cmd`, `env_block`, `si`, and `pi` are valid, properly aligned, and
            // remain live across the call; `app` and `cmd` are NUL-terminated UTF-16 and
            // `env_block` is double-NUL-terminated UTF-16. `bInheritHandles` is `0` (`FALSE`).
            let ok = unsafe {
                CreateProcessW(
                    app.as_ptr(),
                    cmd.as_mut_ptr(),
                    std::ptr::null(),
                    std::ptr::null(),
                    0,
                    flags,
                    env_block.as_ptr().cast(),
                    std::ptr::null(),
                    &raw const si,
                    &raw mut pi,
                )
            };
            if ok != 0 {
                // SAFETY: both handles were returned by a successful `CreateProcessW` call and are
                // closed once immediately since the child runs fully detached.
                unsafe {
                    CloseHandle(pi.hThread);
                    CloseHandle(pi.hProcess);
                }
                return Ok(());
            }
            let err = io::Error::last_os_error();
            let retry_without_breakaway = err.raw_os_error() == access_denied;
            last_err = Some(err);
            if !retry_without_breakaway {
                break;
            }
        }
        Err(last_err.unwrap_or_else(|| io::Error::other("CreateProcessW failed")))
    }
}

#[cfg(windows)]
pub use win32::spawn_detached_windows;

#[cfg(test)]
mod tests {
    use super::*;

    fn utf16(s: &str) -> Vec<u16> {
        s.encode_utf16().collect()
    }

    fn from_utf16_nul(units: &[u16]) -> String {
        let trimmed = units.strip_suffix(&[0]).unwrap_or(units);
        String::from_utf16_lossy(trimmed)
    }

    #[test]
    fn command_line_quotes_paths_spaces_quotes_and_trailing_backslashes() {
        let cmd = build_command_line_units(
            &utf16(r"C:\Program Files\hrn\hrn.exe"),
            &[
                "daemon",
                "with space",
                r#"a\"b"#,
                r"C:\dir\",
                r"C:\my dir\",
                "",
            ],
        )
        .expect("command line");
        assert_eq!(
            from_utf16_nul(&cmd),
            r#""C:\Program Files\hrn\hrn.exe" daemon "with space" "a\\\"b" C:\dir\ "C:\my dir\\" """#
        );
    }

    #[test]
    fn command_line_rejects_interior_nul() {
        assert!(build_command_line_units(&utf16("hrn\0.exe"), &[]).is_err());
        assert!(build_command_line_units(&utf16("hrn.exe"), &["bad\0arg"]).is_err());
    }

    #[test]
    fn env_block_sorts_case_insensitively_applies_overrides_and_removes_keys() {
        let block = build_env_block_units(
            vec![
                (utf16("z_var"), utf16("1")),
                (utf16("hrn_mux_native_hooks"), utf16("1")),
                (utf16("Path"), utf16(r"C:\Windows")),
                (utf16("hrn_profile"), utf16("old")),
            ],
            &[
                ("HRN_PROFILE", utf16("fresh")),
                ("HRN_DAEMON_STARTUP_LOG", utf16(r"C:\tmp\startup.log")),
            ],
            &["HRN_MUX_NATIVE_HOOKS"],
        )
        .expect("env block");
        assert!(block.ends_with(&[0, 0]));
        let entries: Vec<String> = block
            .split(|&u| u == 0)
            .filter(|part| !part.is_empty())
            .map(String::from_utf16_lossy)
            .collect();
        assert_eq!(
            entries,
            vec![
                r"HRN_DAEMON_STARTUP_LOG=C:\tmp\startup.log",
                "HRN_PROFILE=fresh",
                r"Path=C:\Windows",
                "z_var=1",
            ]
        );
    }

    #[cfg(windows)]
    #[test]
    fn detached_child_helper() {
        let Ok(started_path) = std::env::var("HRN_DETACHED_TEST_STARTED") else {
            return;
        };
        let marker = std::env::var("HRN_DETACHED_TEST_MARKER").unwrap_or_default();
        let removed = if std::env::var_os("HRN_DETACHED_TEST_REMOVE").is_some() {
            "present"
        } else {
            "absent"
        };
        let _ = std::fs::write(
            &started_path,
            format!("marker={marker}\nremoved={removed}\n"),
        );
        if let Ok(release_path) = std::env::var("HRN_DETACHED_TEST_RELEASE") {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !std::path::Path::new(&release_path).exists()
                && std::time::Instant::now() < deadline
            {
                std::thread::sleep(std::time::Duration::from_millis(25));
            }
        }
    }

    #[cfg(windows)]
    #[test]
    fn detached_parent_helper() {
        let Ok(started_path) = std::env::var("HRN_DETACHED_TEST_PARENT_STARTED") else {
            return;
        };
        let release_path = std::env::var("HRN_DETACHED_TEST_PARENT_RELEASE").expect("release");
        let exe = std::env::current_exe().expect("current_exe");
        spawn_detached_windows(
            &exe,
            &[
                "--exact",
                "detached::tests::detached_child_helper",
                "--nocapture",
            ],
            &[
                (
                    "HRN_DETACHED_TEST_STARTED",
                    std::ffi::OsStr::new(&started_path),
                ),
                (
                    "HRN_DETACHED_TEST_RELEASE",
                    std::ffi::OsStr::new(&release_path),
                ),
                ("HRN_DETACHED_TEST_MARKER", std::ffi::OsStr::new("ok")),
            ],
            &["HRN_DETACHED_TEST_REMOVE"],
        )
        .expect("spawn_detached_windows");
        println!("PARENT_DONE");
    }

    #[cfg(windows)]
    #[test]
    fn spawn_detached_windows_does_not_inherit_parent_stdout_pipe() {
        use std::process::{Command, Stdio};
        use std::time::{Duration, Instant};

        let dir = std::env::temp_dir().join(format!("hrn-detached-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let started_path = dir.join("started.txt");
        let release_path = dir.join("release.flag");
        let _ = std::fs::remove_file(&started_path);
        let _ = std::fs::remove_file(&release_path);

        let exe = std::env::current_exe().expect("current_exe");
        let out = Command::new(&exe)
            .args([
                "--exact",
                "detached::tests::detached_parent_helper",
                "--nocapture",
            ])
            .env("HRN_DETACHED_TEST_PARENT_STARTED", &started_path)
            .env("HRN_DETACHED_TEST_PARENT_RELEASE", &release_path)
            .env("HRN_DETACHED_TEST_REMOVE", "should-be-stripped")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .expect("run parent helper");
        assert!(
            out.status.success(),
            "parent failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            String::from_utf8_lossy(&out.stdout).contains("PARENT_DONE"),
            "stdout: {}",
            String::from_utf8_lossy(&out.stdout)
        );

        // Wait for the detached grandchild to write its marker while still held alive on
        // `release_path` — proving the parent's piped stdout reached EOF without waiting for it.
        let deadline = Instant::now() + Duration::from_secs(10);
        while !started_path.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(25));
        }
        let body = std::fs::read_to_string(&started_path).expect("detached child marker");
        assert!(body.contains("marker=ok"), "{body}");
        assert!(body.contains("removed=absent"), "{body}");

        let _ = std::fs::write(&release_path, b"go");
        std::thread::sleep(Duration::from_millis(100));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
