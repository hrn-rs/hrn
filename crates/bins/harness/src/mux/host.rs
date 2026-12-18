//! Binary-side [`hrn_mux::MuxHost`] implementation: comment-preserving `[mux]` config persistence
//! via `toml_edit`, git worktree isolation, and profile resolution.

use crate::task_isolation::GitWorktreeIsolator;
use crate::toml_write;
use hrn_edge_ipc::{MuxConfigDto, RoleAgentConfigDto, SavedWorkspaceDto};
use hrn_harness::{ArtifactStore, WorktreeIsolator};
use hrn_kernel::Result;
use hrn_mux::MuxHost;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use toml_edit::{ArrayOfTables, Item, Table, value};

/// Concrete [`MuxHost`] wired by `hrn daemon`.
#[derive(Debug, Default)]
pub(crate) struct BinMuxHost;

impl MuxHost for BinMuxHost {
    fn save_mux_config(&self, config_path: &Path, cfg: &MuxConfigDto) -> Result<()> {
        save_mux_config(config_path, cfg)
    }

    fn create_worktree_isolator(
        &self,
        artifacts: Option<Arc<ArtifactStore>>,
    ) -> Option<Arc<dyn WorktreeIsolator>> {
        Some(Arc::new(GitWorktreeIsolator::new(artifacts)))
    }

    fn resolve_self_exe(&self) -> Result<PathBuf> {
        hrn_mux::drivers::resolve_hrn_binary()
    }

    fn active_profile(&self) -> Option<String> {
        crate::paths::active_profile()
    }
}

/// Persist the `[mux]` section into `config_path` via comment-preserving `toml_edit`.
pub(crate) fn save_mux_config(config_path: &Path, cfg: &MuxConfigDto) -> Result<()> {
    let _ = toml_write::edit_document(config_path, |doc| {
        let mux_tbl = build_mux_toml_table(cfg);
        doc.insert("mux", Item::Table(mux_tbl));
        Ok(())
    })?;
    Ok(())
}

fn build_mux_toml_table(cfg: &MuxConfigDto) -> Table {
    let mut mux = Table::new();
    mux.insert("configured", value(cfg.configured));
    mux.insert("startup", value(cfg.startup.as_str()));
    mux.insert(
        "default_session_driver",
        value(cfg.default_session_driver.as_str()),
    );
    mux.insert("auto_approve", value(cfg.auto_approve));
    mux.insert("persist_workspaces", value(cfg.persist_workspaces));
    mux.insert("persist_sessions", value(cfg.persist_sessions));
    mux.insert(
        "max_tabs_per_workspace",
        value(i64::try_from(cfg.max_tabs_per_workspace).unwrap_or(i64::MAX)),
    );
    mux.insert(
        "max_total_tabs",
        value(i64::try_from(cfg.max_total_tabs).unwrap_or(i64::MAX)),
    );
    mux.insert("orchestrator_notify", value(cfg.orchestrator_notify));
    mux.insert(
        "notify_max_per_hour",
        value(i64::try_from(cfg.notify_max_per_hour).unwrap_or(i64::MAX)),
    );
    mux.insert("notify_sound", value(cfg.notify_sound.as_str()));
    mux.insert("director", Item::Table(build_role_table(&cfg.director)));
    mux.insert(
        "subdirector",
        Item::Table(build_role_table(&cfg.subdirector)),
    );
    if !cfg.workspaces.is_empty() {
        let mut arr = ArrayOfTables::new();
        for ws in &cfg.workspaces {
            arr.push(build_workspace_table(ws));
        }
        mux.insert("workspaces", Item::ArrayOfTables(arr));
    }
    mux
}

fn build_role_table(role: &RoleAgentConfigDto) -> Table {
    let mut tbl = Table::new();
    tbl.insert("driver", value(role.driver.as_str()));
    if let Some(model) = role
        .model
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        tbl.insert("model", value(model));
    }
    tbl.insert("auto_start", value(role.auto_start));
    tbl
}

fn build_workspace_table(ws: &SavedWorkspaceDto) -> Table {
    let mut tbl = Table::new();
    if let Some(id) = ws.id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        tbl.insert("id", value(id));
    }
    if let Some(name) = ws.name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        tbl.insert("name", value(name));
    }
    tbl.insert("cwd", value(ws.cwd.as_str()));
    if let Some(driver) = ws.subdirector_driver {
        tbl.insert("subdirector_driver", value(driver.as_str()));
    }
    if let Some(model) = ws
        .subdirector_model
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        tbl.insert("subdirector_model", value(model));
    }
    tbl
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use hrn_edge_ipc::{AgentDriverKind, MuxStartupView};
    use hrn_mux::config_store::normalize_mux_config;

    #[test]
    fn save_and_reload_mux_config_preserves_comments_and_roundtrips() {
        let dir = std::env::temp_dir().join(format!("hrn-mux-cfg-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let path = dir.join("config.toml");

        let seed = "\
# Keep this top comment
thinking = \"high\"

[[providers]]
name = \"gateway\"
kind = \"openai_chat\"
base_url = \"http://127.0.0.1:1/v1\"
api_key_env = \"OPENAI_API_KEY\"

[models.test]
provider = \"gateway\"
id = \"test-model\"
context_window = 128000

[roles]
default = \"test\"

[tui]
# Keep TUI comment
theme = \"titanium\"
";
        toml_write::atomic_write(&path, seed).expect("seed config.toml");

        let to_save = normalize_mux_config(MuxConfigDto {
            configured: true,
            startup: MuxStartupView::Director,
            director: RoleAgentConfigDto {
                driver: AgentDriverKind::Claude,
                model: Some("opus".to_owned()),
                auto_start: true,
            },
            subdirector: RoleAgentConfigDto {
                driver: AgentDriverKind::Codex,
                model: None,
                auto_start: false,
            },
            default_session_driver: AgentDriverKind::Hrn,
            auto_approve: false,
            persist_workspaces: true,
            persist_sessions: false,
            max_tabs_per_workspace: 6,
            max_total_tabs: 18,
            orchestrator_notify: false,
            notify_max_per_hour: 15,
            notify_sound: hrn_edge_ipc::NotifySound::default(),
            workspaces: vec![
                SavedWorkspaceDto {
                    id: Some("ws_api".to_owned()),
                    name: Some("api".to_owned()),
                    cwd: "C:/projects/api".to_owned(),
                    subdirector_driver: Some(AgentDriverKind::Claude),
                    subdirector_model: Some("sonnet".to_owned()),
                },
                SavedWorkspaceDto {
                    id: None,
                    name: None,
                    cwd: "C:/projects/web".to_owned(),
                    subdirector_driver: None,
                    subdirector_model: None,
                },
            ],
            detected_drivers: Vec::new(),
        });

        BinMuxHost
            .save_mux_config(&path, &to_save)
            .expect("save [mux]");
        let raw = std::fs::read_to_string(&path).expect("read config.toml");
        assert!(raw.contains("# Keep this top comment"), "{raw}");
        assert!(raw.contains("# Keep TUI comment"), "{raw}");
        assert!(raw.contains("thinking = \"high\""), "{raw}");

        let parsed = Config::parse(&raw).expect("parse saved config.toml");
        assert!(parsed.mux.configured);
        assert_eq!(parsed.mux.startup, MuxStartupView::Director);
        assert_eq!(parsed.mux.director.driver, AgentDriverKind::Claude);
        assert_eq!(parsed.mux.director.model.as_deref(), Some("opus"));
        assert!(parsed.mux.director.auto_start);
        assert_eq!(parsed.mux.subdirector.driver, AgentDriverKind::Codex);
        assert!(!parsed.mux.subdirector.auto_start);
        assert_eq!(parsed.mux.default_session_driver, AgentDriverKind::Hrn);
        assert!(parsed.mux.persist_workspaces);
        assert!(!parsed.mux.persist_sessions);
        assert_eq!(parsed.mux.max_tabs_per_workspace, 6);
        assert_eq!(parsed.mux.max_total_tabs, 18);
        assert!(!parsed.mux.orchestrator_notify);
        assert_eq!(parsed.mux.notify_max_per_hour, 15);
        assert_eq!(parsed.mux.workspaces.len(), 2);
        assert_eq!(
            parsed.mux.workspaces.first().and_then(|w| w.id.as_deref()),
            Some("ws_api")
        );
        assert_eq!(
            parsed
                .mux
                .workspaces
                .first()
                .and_then(|w| w.name.as_deref()),
            Some("api")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
