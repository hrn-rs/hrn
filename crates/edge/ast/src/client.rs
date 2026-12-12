//! Shared `hrn-ast` sidecar discovery and JSON-lines RPC client.
//!
//! Used by both `hrn-mod-ast` (`ast_grep` / `ast_edit` / `resolve`) and `hrn-mod-edit`
//! (post-edit AST syntax verification) so sidecar lookup, process spawning, timeout, and
//! cancellation live in one Edge crate.

use crate::protocol::{Data, Request, Response, SyntaxData};
use crate::table;
use hrn_kernel::{CancelFlag, HrnError, Result};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::time::timeout;

/// Default round-trip timeout for `ast_grep` and `ast_edit` sidecar requests.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_mins(2);

/// Shorter timeout for non-blocking post-edit syntax checks.
pub const SYNTAX_CHECK_TIMEOUT: Duration = Duration::from_secs(15);

/// Windows `CREATE_NO_WINDOW` flag to prevent console window flashes when spawning the sidecar.
#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

/// Locate the `hrn-ast` sidecar binary (`HRN_AST_SIDECAR` override, else `hrn-ast(.exe)` next to
/// the current executable). Returns `None` if absent.
#[must_use]
pub fn find_sidecar() -> Option<PathBuf> {
    if let Ok(overridden) = std::env::var("HRN_AST_SIDECAR") {
        let path = PathBuf::from(overridden);
        if path.is_file() {
            return Some(path);
        }
    }
    let dir = std::env::current_exe().ok()?.parent()?.to_path_buf();
    let path = dir.join(format!("hrn-ast{}", std::env::consts::EXE_SUFFIX));
    path.is_file().then_some(path)
}

/// Locate the `hrn-ast` sidecar binary, returning an actionable build hint when missing.
///
/// # Errors
///
/// Returns `HrnError::Tool` if the sidecar binary cannot be found.
pub fn require_sidecar() -> Result<PathBuf> {
    if let Some(found) = find_sidecar() {
        return Ok(found);
    }
    let dir = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| PathBuf::from("."));
    let name = format!("hrn-ast{}", std::env::consts::EXE_SUFFIX);
    Err(HrnError::Tool(format!(
        "ast: the `{name}` sidecar is missing next to hrn (looked in `{}`); build it with \
         `cargo build -p hrn-ast --release`",
        dir.display()
    )))
}

/// Execute `request` against the discovered `hrn-ast` sidecar using [`DEFAULT_TIMEOUT`].
///
/// # Errors
///
/// Returns `HrnError::Tool` when the sidecar is missing, times out, or misbehaves, and
/// `HrnError::Cancelled` when `cancel` fires while the child runs (the child dies on drop).
pub async fn run(request: &Request, cancel: &CancelFlag) -> Result<Response> {
    let exe = require_sidecar()?;
    run_with_timeout(&exe, request, cancel, DEFAULT_TIMEOUT).await
}

/// Execute `request` against an explicit sidecar binary `exe` with a caller-chosen timeout.
///
/// # Errors
///
/// Returns `HrnError::Tool` on spawn/IO/protocol failure or timeout, and `HrnError::Cancelled`
/// when `cancel` fires.
pub async fn run_with_timeout(
    exe: &Path,
    request: &Request,
    cancel: &CancelFlag,
    limit: Duration,
) -> Result<Response> {
    match roundtrip_with_timeout(exe, request, cancel, limit).await? {
        Some(response) => Ok(response),
        None => Err(HrnError::Tool(
            "ast: the hrn-ast sidecar timed out; narrow the scope".to_owned(),
        )),
    }
}

/// Check an in-memory buffer for tree-sitter syntax errors via `hrn-ast`.
///
/// Degrades gracefully (`supported: false`) when `path`'s extension is unsupported, the sidecar
/// binary is not installed, or the check exceeds [`SYNTAX_CHECK_TIMEOUT`].
///
/// # Errors
///
/// Returns `HrnError::Cancelled` if cancelled, or `HrnError::Tool` / `HrnError::Internal` if a
/// running sidecar returns an error or unexpected payload.
pub async fn check_syntax(path: &Path, content: &str, cancel: &CancelFlag) -> Result<SyntaxData> {
    let unsupported = || SyntaxData {
        supported: false,
        error_count: 0,
        errors: Vec::new(),
    };
    let Some(lang) = table::key_for_path(path) else {
        return Ok(unsupported());
    };
    let Some(exe) = find_sidecar() else {
        return Ok(unsupported());
    };
    let request = Request::CheckSyntax {
        path: path.to_string_lossy().into_owned(),
        lang: Some(lang.to_owned()),
        content: content.to_owned(),
    };
    let Some(response) =
        roundtrip_with_timeout(&exe, &request, cancel, SYNTAX_CHECK_TIMEOUT).await?
    else {
        return Ok(unsupported());
    };
    match response.into_data().map_err(HrnError::Tool)? {
        Data::Syntax(data) => Ok(data),
        Data::Search(_) | Data::Rewrite(_) => Err(HrnError::Internal(
            "ast sidecar answered CheckSyntax with unexpected payload".to_owned(),
        )),
    }
}

async fn roundtrip_with_timeout(
    exe: &Path,
    request: &Request,
    cancel: &CancelFlag,
    limit: Duration,
) -> Result<Option<Response>> {
    if cancel.is_cancelled() {
        return Err(HrnError::Cancelled);
    }
    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(HrnError::Cancelled),
        made = timeout(limit, roundtrip(exe, request)) => match made {
            Ok(done) => done.map(Some),
            Err(_) => Ok(None),
        },
    }
}

async fn roundtrip(exe: &Path, request: &Request) -> Result<Response> {
    let mut cmd = Command::new(exe);
    cmd.stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    #[cfg(windows)]
    cmd.creation_flags(CREATE_NO_WINDOW);
    let mut child = cmd
        .spawn()
        .map_err(|e| HrnError::Tool(format!("ast: cannot start `{}`: {e}", exe.display())))?;
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| HrnError::Tool("ast: sidecar stdin is taken".to_owned()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| HrnError::Tool("ast: sidecar stdout is taken".to_owned()))?;
    let mut input = serde_json::to_string(request)
        .map_err(|e| HrnError::Internal(format!("ast request: {e}")))?;
    input.push('\n');
    let writer = async move {
        let mut stdin = stdin;
        stdin
            .write_all(input.as_bytes())
            .await
            .map_err(|e| HrnError::Tool(format!("ast: sidecar stdin: {e}")))?;
        stdin
            .flush()
            .await
            .map_err(|e| HrnError::Tool(format!("ast: sidecar stdin: {e}")))?;
        Ok::<(), HrnError>(())
    };
    let reader = async move {
        let mut lines = BufReader::new(stdout).lines();
        while let Some(line) = lines
            .next_line()
            .await
            .map_err(|e| HrnError::Tool(format!("ast: sidecar stdout: {e}")))?
        {
            if line.trim().is_empty() {
                continue;
            }
            let parsed: Response = serde_json::from_str(line.trim())
                .map_err(|e| HrnError::Tool(format!("ast: malformed sidecar response: {e}")))?;
            return Ok(parsed);
        }
        Err(HrnError::Tool(
            "ast: the hrn-ast sidecar answered nothing".to_owned(),
        ))
    };
    let (written, response) = tokio::join!(writer, reader);
    written?;
    let response = response?;
    let _status = child
        .wait()
        .await
        .map_err(|e| HrnError::Tool(format!("ast: sidecar wait: {e}")))?;
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn check_syntax_reports_unsupported_for_unknown_extension() {
        let res = check_syntax(
            Path::new("notes.unknown_ext_xyz"),
            "not code",
            &CancelFlag::new(),
        )
        .await
        .expect("unknown extension degrades gracefully");
        assert!(!res.supported);
        assert_eq!(res.error_count, 0);
        assert!(res.errors.is_empty(), "{:?}", res.errors);
    }

    #[tokio::test]
    async fn run_with_timeout_respects_pre_cancelled_flag() {
        let cancel = CancelFlag::new();
        cancel.cancel();
        let req = Request::CheckSyntax {
            path: "a.rs".to_owned(),
            lang: Some("rust".to_owned()),
            content: "fn main() {}".to_owned(),
        };
        let err = run_with_timeout(
            Path::new("nonexistent-hrn-ast"),
            &req,
            &cancel,
            DEFAULT_TIMEOUT,
        )
        .await
        .expect_err("cancelled request must error");
        assert!(matches!(err, HrnError::Cancelled));
    }
}
