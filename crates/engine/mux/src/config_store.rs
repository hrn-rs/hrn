//! Mux configuration normalization and installed CLI driver probing.

use crate::drivers::{resolve_agy_binary, resolve_native_codex_binary};
use hrn_edge_ipc::{AgentDriverKind, DriverAvailabilityDto, MuxConfigDto, SavedWorkspaceDto};
use hrn_edge_proc::resolve_on_path;

/// Probe which agent CLI binaries are locally installed on this machine.
pub fn detect_available_drivers() -> Vec<DriverAvailabilityDto> {
    let claude_ok = std::env::var("HRN_CLAUDE_BIN").is_ok_and(|v| !v.trim().is_empty())
        || resolve_on_path("claude").is_some();
    let codex_ok = resolve_native_codex_binary().is_ok();
    let agy_ok = resolve_agy_binary().is_ok();

    vec![
        DriverAvailabilityDto {
            driver: AgentDriverKind::Hrn,
            available: true,
            detail: "built-in".to_owned(),
        },
        DriverAvailabilityDto {
            driver: AgentDriverKind::Claude,
            available: claude_ok,
            detail: if claude_ok {
                "installed"
            } else {
                "not on PATH"
            }
            .to_owned(),
        },
        DriverAvailabilityDto {
            driver: AgentDriverKind::Codex,
            available: codex_ok,
            detail: if codex_ok {
                "native binary"
            } else {
                "not installed"
            }
            .to_owned(),
        },
        DriverAvailabilityDto {
            driver: AgentDriverKind::Agy,
            available: agy_ok,
            detail: if agy_ok { "installed" } else { "not installed" }.to_owned(),
        },
        DriverAvailabilityDto {
            driver: AgentDriverKind::Shell,
            available: true,
            detail: "local shell".to_owned(),
        },
    ]
}

/// Normalize whitespace/deduplication on a [`MuxConfigDto`] and populate live driver probes.
pub fn normalize_mux_config(mut cfg: MuxConfigDto) -> MuxConfigDto {
    cfg.director.model = clean_opt(cfg.director.model);
    cfg.subdirector.model = clean_opt(cfg.subdirector.model);

    let mut seen = Vec::<String>::new();
    let mut cleaned = Vec::with_capacity(cfg.workspaces.len());
    for ws in cfg.workspaces {
        let cwd = ws.cwd.trim().to_owned();
        if cwd.is_empty() {
            continue;
        }
        let key = workspace_dedup_key(&cwd);
        if seen.contains(&key) {
            continue;
        }
        seen.push(key);
        cleaned.push(SavedWorkspaceDto {
            id: clean_opt(ws.id),
            name: clean_opt(ws.name),
            cwd,
            subdirector_driver: ws.subdirector_driver,
            subdirector_model: clean_opt(ws.subdirector_model),
        });
    }
    cfg.workspaces = cleaned;
    cfg.detected_drivers = detect_available_drivers();
    cfg
}

fn clean_opt(opt: Option<String>) -> Option<String> {
    opt.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty())
}

fn workspace_dedup_key(raw: &str) -> String {
    let normalized = raw.replace('\\', "/");
    let trimmed = normalized.trim_end_matches('/');
    #[cfg(windows)]
    {
        trimmed.to_ascii_lowercase()
    }
    #[cfg(not(windows))]
    {
        trimmed.to_owned()
    }
}
