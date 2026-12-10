//! Direct ACP (Agent Client Protocol) bridge for IDE Agent Panels (Zed) backed by `hrn-mux`.
//!
//! Exposes two modes over JSON-RPC 2.0 NDJSON stdio:
//! - `hrn acp --driver agy` — multi-session supervisor proxying native `agy.exe acp --stdio`.
//! - `hrn acp --driver hrn` — multi-session supervisor backed by isolated `hrn acp-worker`
//!   processes running `hrn`'s native `AgentRuntime` (`NativeLoop`) with Zed Keep/Reject support.

pub(crate) mod daemon_link;
pub(crate) mod hrn_worker;
pub(crate) mod supervisor;

use crate::cli::{AcpArgs, AcpWorkerArgs};
use hrn_edge_ipc::AgentDriverKind;
use hrn_edge_proc::resolve_on_path;
use hrn_edge_tools::StdWorkspaceFs;
use hrn_kernel::{HrnError, Result, WorkspaceFs};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

/// Parse `--driver` for `hrn acp` (`agy` or `hrn`).
pub(crate) fn parse_acp_driver(raw: &str) -> Result<AgentDriverKind> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "agy" | "antigravity" => Ok(AgentDriverKind::Agy),
        "hrn" | "harness" => Ok(AgentDriverKind::Hrn),
        other => Err(HrnError::Config(format!(
            "unsupported ACP driver `{other}` (expected `agy` or `hrn`)"
        ))),
    }
}

/// Resolve the worker command `(program, base_args)` for `driver`.
pub(crate) fn resolve_worker_command(
    driver: AgentDriverKind,
    worker_bin_override: Option<&Path>,
    overlays: &[PathBuf],
    profile: Option<&str>,
    model: Option<&str>,
    append_system_prompt: Option<&str>,
) -> Result<(PathBuf, Vec<String>)> {
    if let Some(custom) = worker_bin_override {
        let args = match driver {
            AgentDriverKind::Agy => vec!["acp".to_owned(), "--stdio".to_owned()],
            AgentDriverKind::Hrn => {
                build_hrn_worker_args(overlays, profile, model, append_system_prompt)
            }
            _ => Vec::new(),
        };
        return Ok((custom.to_path_buf(), args));
    }

    match driver {
        AgentDriverKind::Agy => Ok((
            resolve_agy_binary(),
            vec!["acp".to_owned(), "--stdio".to_owned()],
        )),
        AgentDriverKind::Hrn => {
            let hrn_exe = std::env::current_exe().map_err(|e| {
                HrnError::Io(format!("failed to locate current `hrn` executable: {e}"))
            })?;
            Ok((
                hrn_exe,
                build_hrn_worker_args(overlays, profile, model, append_system_prompt),
            ))
        }
        other => Err(HrnError::Config(format!(
            "unsupported ACP driver `{}`",
            other.as_str()
        ))),
    }
}

fn build_hrn_worker_args(
    overlays: &[PathBuf],
    profile: Option<&str>,
    model: Option<&str>,
    append_system_prompt: Option<&str>,
) -> Vec<String> {
    let mut args = Vec::new();
    for overlay in overlays {
        args.push("--config".to_owned());
        args.push(overlay.to_string_lossy().into_owned());
    }
    if let Some(p) = profile.map(str::trim).filter(|s| !s.is_empty()) {
        args.push("--profile".to_owned());
        args.push(p.to_owned());
    }
    args.push("acp-worker".to_owned());
    if let Some(m) = model.map(str::trim).filter(|s| !s.is_empty()) {
        args.push("--model".to_owned());
        args.push(m.to_owned());
    }
    if let Some(prompt) = append_system_prompt
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        args.push("--append-system-prompt".to_owned());
        args.push(prompt.to_owned());
    }
    args
}

/// Resolve `agy` binary on `PATH` or common Windows install locations.
fn resolve_agy_binary() -> PathBuf {
    if let Some(found) = resolve_on_path("agy") {
        return found;
    }
    #[cfg(windows)]
    if let Ok(local) = std::env::var("LOCALAPPDATA") {
        let candidate = PathBuf::from(local).join("agy").join("bin").join("agy.exe");
        if candidate.is_file() {
            return candidate;
        }
    }
    PathBuf::from("agy")
}

/// Derive the canonical native transcript path for `driver` + `session_id`, if applicable.
#[must_use]
pub(crate) fn derive_transcript_path(driver: AgentDriverKind, session_id: &str) -> Option<String> {
    let sid = session_id.trim();
    if sid.is_empty() {
        return None;
    }
    match driver {
        AgentDriverKind::Agy => {
            let home = StdWorkspaceFs.home_dir()?;
            let path = home
                .join(".gemini")
                .join("antigravity-cli")
                .join("brain")
                .join(sid)
                .join(".system_generated")
                .join("logs")
                .join("transcript.jsonl");
            Some(path.to_string_lossy().into_owned())
        }
        _ => None,
    }
}

/// Entry point for `hrn acp` (multi-session ACP stdio supervisor bridged to live `hrn daemon`).
pub(crate) async fn run_acp(
    overlays: &[PathBuf],
    profile: Option<String>,
    run_file: PathBuf,
    args: AcpArgs,
) -> Result<ExitCode> {
    let driver = parse_acp_driver(&args.driver)?;
    let run_file = args.run_file.unwrap_or(run_file);
    supervisor::run_supervisor(supervisor::SupervisorConfig {
        driver,
        client: args.client,
        model: args.model,
        run_file,
        overlays: overlays.to_vec(),
        profile,
        worker_bin_override: args.worker_bin,
    })
    .await?;
    Ok(ExitCode::SUCCESS)
}

/// Entry point for hidden `hrn acp-worker` (isolated single-session native `hrn` ACP server).
pub(crate) async fn run_acp_worker(
    overlays: &[PathBuf],
    approval_override: Option<hrn_kernel::PermissionMode>,
    db_path: PathBuf,
    args: AcpWorkerArgs,
) -> Result<ExitCode> {
    hrn_worker::run_worker(overlays, approval_override, db_path, args).await?;
    Ok(ExitCode::SUCCESS)
}
