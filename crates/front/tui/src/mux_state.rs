//! Pure state machine, workspace/tab navigation tree, `Ctrl+b` prefix mode, mouse hit-testing,
//! modal forms, and backend dispatch for fullscreen `hrn-mux`.

use crate::mux::{MuxExitAction, MuxUiBackend, MuxUiUpdate};
use crate::mux_draw::{MuxHitMap, rect_contains};
use crate::mux_draw_monitor::MonitorHitTarget;
use crate::mux_keys::{
    AttachedShortcut, PrefixAction, classify_attached_shortcut, classify_prefix_key,
    encode_alt_scroll_arrows, encode_bracketed_paste, encode_key_for_pty,
    encode_mouse_wheel_for_pty,
};
use crate::mux_modals_state::{
    BulkRestartTarget, DaemonConfigForm, MuxModal, NewTabForm, NewWorkspaceForm, RenameTarget,
    non_empty,
};
use crate::mux_theme::MuxPalette;
use crossterm::event::{
    Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use hrn_edge_ipc::{
    AgentDriverKind, CreateTabRequest, CreateWorkspaceRequest, MuxConfigDto, MuxEvent,
    MuxStartupView, RestartTabRequest, RestartTabsRequest, SubResultDto, SubagentPaneDto, TabDto,
    TabRole, TabStatus, WorkspaceDto,
};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

pub(crate) const SIDEBAR_FULL_WIDTH: u16 = 26;
pub(crate) const SIDEBAR_COMPACT_WIDTH: u16 = 5;
const MIN_WIDTH_FULL_SIDEBAR: u16 = 68;
const MIN_WIDTH_COMPACT_SIDEBAR: u16 = 48;
const DEFAULT_SCROLLBACK: usize = 1000;

/// Sidebar display density cycled via `b` or `Ctrl+b b`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SidebarView {
    Full,
    Compact,
    Hidden,
}

impl SidebarView {
    fn next(self) -> Self {
        match self {
            Self::Full => Self::Compact,
            Self::Compact => Self::Hidden,
            Self::Hidden => Self::Full,
        }
    }
}

/// Active input mode of the `hrn-mux` TUI.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MuxMode {
    /// Sidebar & multiplexer shortcut navigation (`j/k/t/n/W/r/0-9/Enter/b/?/q/Q`).
    Nav,
    /// Raw keyboard passthrough directly to the active PTY pane (`F12`/`Ctrl+]`/`Ctrl+b`).
    Attached,
}

/// One selectable entry in the left sidebar navigation tree (4-tier hierarchy).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum NavEntry {
    /// Live Daemon Monitor Dashboard (overview of all tiers and controls).
    Monitor,
    /// L3 Global Director (manages all workspaces & Sub-directors).
    Director,
    /// Project workspace container grouping a Sub-director, Sessions & Tasks.
    Workspace { workspace_id: String },
    /// L2 Workspace Sub-director strictly scoped to `workspace_id`.
    Subdirector { workspace_id: String },
    /// L1 Main Agent session (or shell terminal) inside the active workspace.
    Tab { tab_id: String },
    /// L0 flat (`depth = 1`) leaf task subagent under `tab_id`.
    Subagent { tab_id: String, sub_id: String },
}

/// Complete client-side state for the fullscreen `hrn-mux` TUI.
pub(crate) struct MuxAppState {
    pub(crate) default_cwd: PathBuf,
    pub(crate) mux_config: MuxConfigDto,
    pub(crate) workspaces: Vec<WorkspaceDto>,
    pub(crate) active_workspace_id: Option<String>,
    pub(crate) last_tab_per_workspace: HashMap<String, String>,
    pub(crate) tabs: Vec<TabDto>,
    pub(crate) expanded_tabs: HashSet<String>,
    pub(crate) nav_items: Vec<NavEntry>,
    pub(crate) selected: usize,
    pub(crate) mode: MuxMode,
    pub(crate) prefix_active: bool,
    pub(crate) sidebar_view: SidebarView,
    pub(crate) modal: Option<MuxModal>,
    pub(crate) active_pane_id: Option<String>,
    pub(crate) parser: vt100::Parser,
    pub(crate) pane_cols: u16,
    pub(crate) pane_rows: u16,
    pub(crate) inspected_sub_result: Option<SubResultDto>,
    pub(crate) artifact_scroll: u16,
    pub(crate) monitor_scroll: u16,
    pub(crate) status_notice: Option<String>,
    pub(crate) update_badge: Option<String>,
    pub(crate) exit_action: Option<MuxExitAction>,
    pub(crate) hit_map: MuxHitMap,
    pub(crate) palette: MuxPalette,
    pub(crate) activity: crate::mux_activity::ActivityTracker,
}

impl MuxAppState {
    pub(crate) fn new(default_cwd: PathBuf, term_cols: u16, term_rows: u16) -> Self {
        let (pane_cols, pane_rows) = compute_pane_size(term_cols, term_rows, SidebarView::Full);
        let mut state = Self {
            default_cwd,
            mux_config: MuxConfigDto::default(),
            workspaces: Vec::new(),
            active_workspace_id: None,
            last_tab_per_workspace: HashMap::new(),
            tabs: Vec::new(),
            expanded_tabs: HashSet::new(),
            nav_items: Vec::new(),
            selected: 0,
            mode: MuxMode::Nav,
            prefix_active: false,
            sidebar_view: SidebarView::Full,
            modal: None,
            active_pane_id: None,
            parser: crate::vt::parser(pane_rows, pane_cols, DEFAULT_SCROLLBACK),
            pane_cols,
            pane_rows,
            inspected_sub_result: None,
            artifact_scroll: 0,
            monitor_scroll: 0,
            status_notice: None,
            update_badge: None,
            exit_action: None,
            hit_map: MuxHitMap::default(),
            palette: MuxPalette::current(),
            activity: crate::mux_activity::ActivityTracker::default(),
        };
        state.rebuild_nav_preserving_selection();
        state
    }

    pub(crate) fn effective_sidebar_width(&self, body_width: u16) -> u16 {
        sidebar_width_for(body_width, self.sidebar_view)
    }

    pub(crate) fn is_monitor_selected(&self) -> bool {
        matches!(self.selected_entry(), Some(NavEntry::Monitor))
    }

    pub(crate) fn active_workspace(&self) -> Option<&WorkspaceDto> {
        let id = self.active_workspace_id.as_deref()?;
        self.workspaces.iter().find(|w| w.id == id)
    }

    /// L3 Global Director tab if currently spawned.
    pub(crate) fn director_tab(&self) -> Option<&TabDto> {
        self.tabs.iter().find(|t| t.effective_role().is_director())
    }

    /// L2 Sub-director tab for `workspace_id` if currently spawned.
    pub(crate) fn workspace_subdirector(&self, workspace_id: &str) -> Option<&TabDto> {
        self.tabs.iter().find(|t| {
            t.effective_role().is_subdirector() && t.workspace_id.as_deref() == Some(workspace_id)
        })
    }

    /// L1 Main Agent session tabs inside `workspace_id` (excludes Director & Sub-director).
    pub(crate) fn workspace_sessions(&self, workspace_id: &str) -> Vec<&TabDto> {
        self.tabs
            .iter()
            .filter(|t| {
                t.effective_role() == TabRole::Session
                    && t.workspace_id.as_deref() == Some(workspace_id)
            })
            .collect()
    }

    /// All tabs belonging to `workspace_id` (Sub-director + L1 Sessions) for status rollups.
    pub(crate) fn workspace_all_tabs(&self, workspace_id: &str) -> Vec<&TabDto> {
        self.tabs
            .iter()
            .filter(|t| {
                !t.effective_role().is_director() && t.workspace_id.as_deref() == Some(workspace_id)
            })
            .collect()
    }

    /// L1 Main Agent session tabs inside the active workspace.
    pub(crate) fn active_workspace_sessions(&self) -> Vec<&TabDto> {
        if let Some(ws_id) = self.active_workspace_id.as_deref() {
            self.workspace_sessions(ws_id)
        } else {
            self.tabs
                .iter()
                .filter(|t| t.effective_role() == TabRole::Session)
                .collect()
        }
    }

    /// Resolve the configured `(driver, model)` for `workspace_id`'s Sub-director (honoring any
    /// per-workspace override stored in `mux_config.workspaces`).
    pub(crate) fn effective_subdirector_spec(
        &self,
        workspace_id: &str,
    ) -> (AgentDriverKind, Option<String>) {
        if let Some(ws) = self.workspaces.iter().find(|w| w.id == workspace_id)
            && let Some(saved) = self
                .mux_config
                .workspaces
                .iter()
                .find(|s| paths_match(&s.cwd, &ws.cwd))
        {
            let driver = saved
                .subdirector_driver
                .unwrap_or(self.mux_config.subdirector.driver);
            let model = saved
                .subdirector_model
                .clone()
                .or_else(|| self.mux_config.subdirector.model.clone());
            return (driver, model);
        }
        (
            self.mux_config.subdirector.driver,
            self.mux_config.subdirector.model.clone(),
        )
    }

    pub(crate) fn selected_entry(&self) -> Option<&NavEntry> {
        self.nav_items.get(self.selected)
    }

    /// Tab currently displayed in the main viewport and highlighted in the top tab bar.
    pub(crate) fn displayed_tab(&self) -> Option<&TabDto> {
        match self.selected_entry()? {
            NavEntry::Monitor => None,
            NavEntry::Director => self.director_tab(),
            NavEntry::Subdirector { workspace_id } => self.workspace_subdirector(workspace_id),
            NavEntry::Tab { tab_id } | NavEntry::Subagent { tab_id, .. } => {
                self.tabs.iter().find(|t| t.id == *tab_id)
            }
            NavEntry::Workspace { workspace_id } => self.preferred_tab_in_workspace(workspace_id),
        }
    }

    fn preferred_tab_in_workspace(&self, workspace_id: &str) -> Option<&TabDto> {
        if let Some(last_id) = self.last_tab_per_workspace.get(workspace_id)
            && let Some(tab) = self.tabs.iter().find(|t| {
                t.effective_role() == TabRole::Session
                    && t.id == *last_id
                    && t.workspace_id.as_deref() == Some(workspace_id)
            })
        {
            return Some(tab);
        }
        self.workspace_sessions(workspace_id).into_iter().next()
    }

    pub(crate) fn selected_subagent(&self) -> Option<(&TabDto, &SubagentPaneDto)> {
        let NavEntry::Subagent { tab_id, sub_id } = self.selected_entry()? else {
            return None;
        };
        let tab = self.tabs.iter().find(|t| t.id == *tab_id)?;
        let sub = tab.subagents.iter().find(|s| s.id == *sub_id)?;
        Some((tab, sub))
    }

    pub(crate) fn selected_pane_id(&self) -> Option<String> {
        match self.selected_entry()? {
            NavEntry::Monitor => None,
            NavEntry::Subagent { tab_id, sub_id } => self
                .tabs
                .iter()
                .find(|t| t.id == *tab_id)
                .and_then(|t| t.subagents.iter().find(|s| s.id == *sub_id))
                .and_then(|s| s.pane_id.clone()),
            NavEntry::Tab { .. }
            | NavEntry::Director
            | NavEntry::Subdirector { .. }
            | NavEntry::Workspace { .. } => self.displayed_tab().map(|t| t.pane_id.clone()),
        }
    }

    /// Apply one background SSE/PTY update from the daemon bridge.
    ///
    /// Returns `true` when visible TUI state changed and requires a redraw.
    pub(crate) fn apply_update(&mut self, update: MuxUiUpdate, backend: &dyn MuxUiBackend) -> bool {
        match update {
            MuxUiUpdate::ConfigSnapshot(cfg) => {
                self.mux_config = *cfg;
                true
            }
            MuxUiUpdate::WorkspacesSnapshot(workspaces) => {
                self.replace_workspaces(workspaces);
                self.sync_attachment(backend);
                true
            }
            MuxUiUpdate::TabsSnapshot(tabs) => {
                self.activity
                    .baseline(&tabs, crate::mux_activity::now_unix_ms());
                self.replace_tabs(tabs);
                self.sync_attachment(backend);
                true
            }
            MuxUiUpdate::MuxEvent(env) => self.apply_mux_event(env.event, backend),
            MuxUiUpdate::PtyReset {
                pane_id,
                cols,
                rows,
                initial_state,
            } => {
                if self.active_pane_id.as_deref() == Some(pane_id.as_str()) {
                    let c = cols.max(1);
                    let r = rows.max(1);
                    self.parser = crate::vt::parser(r, c, DEFAULT_SCROLLBACK);
                    self.parser.process(&initial_state);
                    if c != self.pane_cols || r != self.pane_rows {
                        crate::vt::set_size(
                            self.parser.screen_mut(),
                            self.pane_rows,
                            self.pane_cols,
                        );
                    }
                    true
                } else {
                    false
                }
            }
            MuxUiUpdate::PtyBytes { pane_id, bytes } => {
                if self.active_pane_id.as_deref() == Some(pane_id.as_str()) && !bytes.is_empty() {
                    self.parser.process(&bytes);
                    true
                } else {
                    false
                }
            }
            MuxUiUpdate::PtyClosed { pane_id } => {
                if self.active_pane_id.as_deref() == Some(pane_id.as_str()) {
                    self.status_notice = Some(format!("Pane `{pane_id}` closed"));
                    self.mode = MuxMode::Nav;
                    self.prefix_active = false;
                    true
                } else {
                    false
                }
            }
            MuxUiUpdate::DaemonReconnected { notice } => {
                backend.detach_pane();
                self.active_pane_id = None;
                self.parser = crate::vt::parser(self.pane_rows, self.pane_cols, DEFAULT_SCROLLBACK);
                self.mode = MuxMode::Nav;
                self.prefix_active = false;
                self.status_notice = Some(notice);
                true
            }
            MuxUiUpdate::Error(msg) => {
                self.status_notice = Some(msg);
                true
            }
            MuxUiUpdate::UpdateAvailable(version) => {
                let changed = self.update_badge != version;
                self.update_badge = version;
                changed
            }
        }
    }

    fn apply_mux_event(&mut self, event: MuxEvent, backend: &dyn MuxUiBackend) -> bool {
        match event {
            MuxEvent::ConfigUpdated { config } => {
                self.mux_config = *config;
                true
            }
            MuxEvent::WorkspaceCreated { workspace } | MuxEvent::WorkspaceUpdated { workspace } => {
                self.upsert_workspace(workspace);
                self.sync_attachment(backend);
                true
            }
            MuxEvent::WorkspaceClosed { workspace_id } => {
                self.workspaces.retain(|w| w.id != workspace_id);
                self.last_tab_per_workspace.remove(&workspace_id);
                if self.active_workspace_id.as_deref() == Some(workspace_id.as_str()) {
                    self.active_workspace_id = self.workspaces.first().map(|w| w.id.clone());
                }
                self.rebuild_nav_preserving_selection();
                self.sync_attachment(backend);
                true
            }
            MuxEvent::TabCreated { tab } | MuxEvent::TabUpdated { tab } => {
                let exited_notice = if matches!(tab.status, TabStatus::Exited | TabStatus::Error)
                    && self.displayed_tab().is_some_and(|sel| sel.id == tab.id)
                {
                    let code_info = tab
                        .exit_code
                        .map_or_else(String::new, |c| format!(" (code {c})"));
                    Some(format!(
                        "{} exited{code_info} — press [R] resume, [x] close, or [m] monitor",
                        tab.title
                    ))
                } else {
                    None
                };
                let on_screen = self.displayed_tab().is_some_and(|t| t.id == tab.id);
                self.activity.observe(
                    &tab,
                    on_screen,
                    self.mux_config.notify_sound,
                    crate::mux_activity::now_unix_ms(),
                );
                self.upsert_tab(tab);
                self.sync_attachment(backend);
                if let Some(notice) = exited_notice {
                    if self.mode == MuxMode::Attached {
                        self.mode = MuxMode::Nav;
                        self.prefix_active = false;
                    }
                    self.status_notice = Some(notice);
                }
                true
            }
            MuxEvent::TabClosed { tab_id } => {
                self.activity.forget(&tab_id);
                self.tabs.retain(|t| t.id != tab_id);
                self.expanded_tabs.remove(&tab_id);
                self.last_tab_per_workspace.retain(|_, v| v != &tab_id);
                self.rebuild_nav_preserving_selection();
                self.sync_attachment(backend);
                true
            }
            MuxEvent::SubagentUpdated { tab_id, subagent } => {
                if let Some(tab) = self.tabs.iter_mut().find(|t| t.id == tab_id) {
                    if let Some(slot) = tab.subagents.iter_mut().find(|s| s.id == subagent.id) {
                        *slot = subagent;
                    } else {
                        tab.subagents.push(subagent);
                        self.expanded_tabs.insert(tab_id);
                    }
                }
                self.rebuild_nav_preserving_selection();
                self.refresh_sub_result_if_needed(backend);
                true
            }
            MuxEvent::ChatMessage { tab_id, entry } => {
                if let Some(tab) = self.tabs.iter_mut().find(|t| t.id == tab_id) {
                    tab.chat_history.push(entry);
                }
                false
            }
            MuxEvent::HookReceived { .. } | MuxEvent::Unknown => false,
        }
    }

    fn replace_workspaces(&mut self, mut workspaces: Vec<WorkspaceDto>) {
        workspaces.sort_by_key(|w| w.index);
        self.workspaces = workspaces;
        let still_valid = self
            .active_workspace_id
            .as_deref()
            .is_some_and(|id| self.workspaces.iter().any(|w| w.id == id));
        if !still_valid {
            self.active_workspace_id = self.workspaces.first().map(|w| w.id.clone());
        }
        self.rebuild_nav_preserving_selection();
    }

    fn upsert_workspace(&mut self, ws: WorkspaceDto) {
        if let Some(slot) = self.workspaces.iter_mut().find(|w| w.id == ws.id) {
            *slot = ws;
        } else {
            let ws_id = ws.id.clone();
            self.workspaces.push(ws);
            self.workspaces.sort_by_key(|w| w.index);
            if self.active_workspace_id.is_none() {
                self.active_workspace_id = Some(ws_id);
            }
        }
        self.rebuild_nav_preserving_selection();
    }

    fn replace_tabs(&mut self, mut tabs: Vec<TabDto>) {
        tabs.sort_by_key(|t| t.index);
        for tab in &tabs {
            if !tab.subagents.is_empty() {
                self.expanded_tabs.insert(tab.id.clone());
            }
        }
        self.tabs = tabs;
        if self.active_workspace_id.is_none() {
            self.active_workspace_id =
                self.workspaces.first().map(|w| w.id.clone()).or_else(|| {
                    self.tabs
                        .iter()
                        .find(|t| !t.effective_role().is_director())
                        .and_then(|t| t.workspace_id.clone())
                });
        }
        self.rebuild_nav_preserving_selection();
    }

    /// Set the active workspace to the one matching `default_cwd` without leaving the Monitor view.
    pub(crate) fn focus_workspace_for_cwd(&mut self) {
        let cwd_str = self.default_cwd.to_string_lossy().into_owned();
        if let Some(ws_id) = self
            .workspaces
            .iter()
            .find(|w| paths_match(&w.cwd, &cwd_str))
            .map(|w| w.id.clone())
            && self.active_workspace_id.as_deref() != Some(ws_id.as_str())
        {
            self.active_workspace_id = Some(ws_id);
            self.rebuild_nav_preserving_selection();
        }
    }

    /// Return focus to the Daemon Monitor Dashboard (detaching any attached PTY).
    pub(crate) fn select_monitor(&mut self, backend: &dyn MuxUiBackend) {
        self.selected = 0;
        self.mode = MuxMode::Nav;
        self.prefix_active = false;
        self.sync_attachment(backend);
    }

    /// Attach the most recent live session (used by `startup = "last_session"`), falling back to
    /// the Daemon Monitor Dashboard when no live sessions exist.
    pub(crate) fn attach_most_recent_session(&mut self, backend: &dyn MuxUiBackend) {
        let candidate = self
            .active_workspace_sessions()
            .into_iter()
            .chain(
                self.tabs
                    .iter()
                    .filter(|t| t.effective_role() == TabRole::Session),
            )
            .find(|t| {
                !t.transport.is_acp() && !matches!(t.status, TabStatus::Exited | TabStatus::Error)
            })
            .or_else(|| {
                self.active_workspace_sessions()
                    .into_iter()
                    .chain(
                        self.tabs
                            .iter()
                            .filter(|t| t.effective_role() == TabRole::Session),
                    )
                    .find(|t| !matches!(t.status, TabStatus::Exited | TabStatus::Error))
            })
            .map(|t| t.id.clone());
        if let Some(tab_id) = candidate {
            self.select_tab_by_id(&tab_id, backend);
            if self.active_pane_id.is_some() && !self.is_displayed_tab_acp() {
                self.mode = MuxMode::Attached;
                self.prefix_active = false;
            }
        } else {
            self.select_monitor(backend);
        }
    }

    /// Open the OMP-style First-Run Setup Wizard (`is_wizard = true`) or live Daemon Config editor.
    pub(crate) fn open_daemon_config_modal(&mut self, is_wizard: bool) {
        let form = DaemonConfigForm::from_config(&self.mux_config, is_wizard);
        self.modal = Some(MuxModal::DaemonConfig(form));
    }

    fn upsert_tab(&mut self, tab: TabDto) {
        if !tab.subagents.is_empty() {
            self.expanded_tabs.insert(tab.id.clone());
        }
        if let Some(slot) = self.tabs.iter_mut().find(|t| t.id == tab.id) {
            *slot = tab;
        } else {
            self.tabs.push(tab);
            self.tabs.sort_by_key(|t| t.index);
        }
        self.rebuild_nav_preserving_selection();
    }

    fn rebuild_nav_preserving_selection(&mut self) {
        let prev = self.selected_entry().cloned();
        self.nav_items.clear();

        self.nav_items.push(NavEntry::Monitor);
        self.nav_items.push(NavEntry::Director);

        for ws in &self.workspaces {
            self.nav_items.push(NavEntry::Workspace {
                workspace_id: ws.id.clone(),
            });
        }

        if let Some(ws_id) = self.active_workspace_id.clone() {
            self.nav_items.push(NavEntry::Subdirector {
                workspace_id: ws_id,
            });
        }

        let ws_tab_ids: Vec<String> = self
            .active_workspace_sessions()
            .into_iter()
            .map(|t| t.id.clone())
            .collect();
        for tab_id in ws_tab_ids {
            self.nav_items.push(NavEntry::Tab {
                tab_id: tab_id.clone(),
            });
            if self.expanded_tabs.contains(&tab_id)
                && let Some(tab) = self.tabs.iter().find(|t| t.id == tab_id)
            {
                for sub in &tab.subagents {
                    self.nav_items.push(NavEntry::Subagent {
                        tab_id: tab_id.clone(),
                        sub_id: sub.id.clone(),
                    });
                }
            }
        }

        if let Some(prev_entry) = prev
            && let Some(pos) = self.nav_items.iter().position(|e| *e == prev_entry)
        {
            self.selected = pos;
        } else if self.selected >= self.nav_items.len() {
            self.selected = 0;
        }
    }

    /// Update viewport dimensions on terminal resize or sidebar toggle and resize active PTY.
    pub(crate) fn update_viewport(
        &mut self,
        term_cols: u16,
        term_rows: u16,
        backend: &dyn MuxUiBackend,
    ) {
        let (cols, rows) = compute_pane_size(term_cols, term_rows, self.sidebar_view);
        if cols == self.pane_cols && rows == self.pane_rows {
            return;
        }
        self.pane_cols = cols;
        self.pane_rows = rows;
        crate::vt::set_size(self.parser.screen_mut(), rows, cols);
        if let Some(pane_id) = self.active_pane_id.as_deref() {
            let _ = backend.resize_pty(pane_id, cols, rows);
        }
    }

    /// Ensure the active PTY WS attachment or Tier A/B artifact view matches the current selection.
    pub(crate) fn sync_attachment(&mut self, backend: &dyn MuxUiBackend) {
        if let Some(tab) = self.displayed_tab()
            && tab.effective_role() == TabRole::Session
            && let Some(ws_id) = tab.workspace_id.clone()
        {
            self.last_tab_per_workspace.insert(ws_id, tab.id.clone());
        }
        let desired_pane = self.selected_pane_id();
        if desired_pane != self.active_pane_id {
            self.active_pane_id.clone_from(&desired_pane);
            self.parser = crate::vt::parser(self.pane_rows, self.pane_cols, DEFAULT_SCROLLBACK);
            if let Some(pane_id) = desired_pane {
                if let Err(err) = backend.attach_pane(&pane_id, self.pane_cols, self.pane_rows) {
                    self.status_notice = Some(err);
                }
                if self.is_displayed_tab_acp() && self.mode == MuxMode::Attached {
                    self.mode = MuxMode::Nav;
                    self.prefix_active = false;
                }
            } else {
                backend.detach_pane();
                if self.mode == MuxMode::Attached {
                    self.mode = MuxMode::Nav;
                    self.prefix_active = false;
                }
            }
        }
        self.refresh_sub_result_if_needed(backend);
    }

    fn refresh_sub_result_if_needed(&mut self, backend: &dyn MuxUiBackend) {
        if let Some(NavEntry::Subagent { tab_id, sub_id }) = self.selected_entry().cloned() {
            if self.selected_pane_id().is_some() {
                self.inspected_sub_result = None;
                return;
            }
            if let Ok(res) = backend.sub_result(&tab_id, &sub_id) {
                self.inspected_sub_result = Some(res);
            }
        } else {
            self.inspected_sub_result = None;
            self.artifact_scroll = 0;
        }
    }

    /// Handle one crossterm terminal event (keyboard, paste, mouse, resize).
    ///
    /// Returns `true` when visible TUI state changed and requires a redraw (pure PTY passthrough
    /// keypresses return `false` so we do not repaint twice before the child echoes bytes back).
    pub(crate) fn handle_terminal_event(
        &mut self,
        event: Event,
        term_cols: u16,
        term_rows: u16,
        backend: &dyn MuxUiBackend,
    ) -> bool {
        match event {
            Event::Resize(cols, rows) => {
                self.update_viewport(cols, rows, backend);
                true
            }
            Event::Paste(text) => self.handle_paste(&text, backend),
            Event::Mouse(mouse) => self.handle_mouse(mouse, backend),
            Event::Key(key) if key.kind != KeyEventKind::Release => {
                let had_notice = self.status_notice.take().is_some();
                let changed = if self.modal.is_some() {
                    self.handle_modal_key(key, backend);
                    true
                } else if self.mode == MuxMode::Attached {
                    self.handle_attached_key(key, term_cols, term_rows, backend)
                } else {
                    self.handle_nav_key(key, term_cols, term_rows, backend);
                    true
                };
                had_notice || changed
            }
            _ => false,
        }
    }

    fn handle_mouse(&mut self, mouse: MouseEvent, backend: &dyn MuxUiBackend) -> bool {
        if self.modal.is_some() {
            return false;
        }
        let col = mouse.column;
        let row = mouse.row;
        match mouse.kind {
            MouseEventKind::ScrollUp => {
                self.scroll_active_pane(true, 3, Some((col, row)), mouse.modifiers, backend)
            }
            MouseEventKind::ScrollDown => {
                self.scroll_active_pane(false, 3, Some((col, row)), mouse.modifiers, backend)
            }
            MouseEventKind::Down(MouseButton::Left) => {
                self.status_notice = None;
                self.prefix_active = false;
                self.handle_left_click(col, row, backend);
                true
            }
            _ => false,
        }
    }

    fn scroll_active_pane(
        &mut self,
        up: bool,
        lines: usize,
        mouse_pos: Option<(u16, u16)>,
        modifiers: KeyModifiers,
        backend: &dyn MuxUiBackend,
    ) -> bool {
        if self.is_monitor_selected() {
            let step = u16::try_from(lines).unwrap_or(3);
            let prev = self.monitor_scroll;
            self.monitor_scroll = if up {
                prev.saturating_sub(step)
            } else {
                prev.saturating_add(step)
                    .min(self.hit_map.monitor_max_scroll)
            };
            return self.monitor_scroll != prev;
        }
        if self.active_pane_id.is_none() && self.selected_subagent().is_some() {
            let step = u16::try_from(lines).unwrap_or(3);
            let prev = self.artifact_scroll;
            self.artifact_scroll = if up {
                prev.saturating_sub(step)
            } else {
                prev.saturating_add(step)
                    .min(self.hit_map.artifact_max_scroll)
            };
            return self.artifact_scroll != prev;
        }
        let Some(pane_id) = self.active_pane_id.clone() else {
            return false;
        };
        let force_local = modifiers.contains(KeyModifiers::SHIFT);
        let screen = self.parser.screen();
        let mouse_mode = screen.mouse_protocol_mode();
        let mouse_enc = screen.mouse_protocol_encoding();
        let alt_screen = screen.alternate_screen();
        let app_cursor = screen.application_cursor();

        if !force_local && mouse_mode != vt100::MouseProtocolMode::None {
            let (cx, cy) = self.pane_relative_1based(mouse_pos);
            let bytes = encode_mouse_wheel_for_pty(up, cx, cy, modifiers, mouse_enc);
            if let Err(err) = backend.send_pty_bytes(&pane_id, bytes) {
                self.status_notice = Some(err);
                return true;
            }
            return false;
        }
        if !force_local && alt_screen {
            let bytes = encode_alt_scroll_arrows(up, lines, app_cursor);
            if let Err(err) = backend.send_pty_bytes(&pane_id, bytes) {
                self.status_notice = Some(err);
                return true;
            }
            return false;
        }
        self.scroll_local_vt100(up, lines)
    }

    fn pane_relative_1based(&self, mouse_pos: Option<(u16, u16)>) -> (u16, u16) {
        let pane = self.hit_map.main_pane_rect;
        let max_w = if pane.width > 0 {
            pane.width
        } else {
            self.pane_cols.max(1)
        };
        let max_h = if pane.height > 0 {
            pane.height
        } else {
            self.pane_rows.max(1)
        };
        let Some((col, row)) = mouse_pos else {
            return ((max_w / 2).max(1), (max_h / 2).max(1));
        };
        let cx = col
            .saturating_sub(pane.x)
            .min(max_w.saturating_sub(1))
            .saturating_add(1);
        let cy = row
            .saturating_sub(pane.y)
            .min(max_h.saturating_sub(1))
            .saturating_add(1);
        (cx, cy)
    }

    fn scroll_local_vt100(&mut self, up: bool, lines: usize) -> bool {
        let current = self.parser.screen().scrollback();
        let target = if up {
            current.saturating_add(lines)
        } else {
            current.saturating_sub(lines)
        };
        self.parser.screen_mut().set_scrollback(target);
        self.parser.screen().scrollback() != current
    }

    fn reset_pty_scrollback(&mut self) -> bool {
        if self.parser.screen().scrollback() > 0 {
            self.parser.screen_mut().set_scrollback(0);
            true
        } else {
            false
        }
    }

    fn handle_left_click(&mut self, col: u16, row: u16, backend: &dyn MuxUiBackend) {
        if self.handle_chrome_click(col, row, backend) {
            return;
        }
        if let Some(target) = self
            .hit_map
            .monitor_hits
            .iter()
            .find_map(|(r, t)| rect_contains(*r, col, row).then(|| t.clone()))
        {
            self.handle_monitor_hit(target, backend);
            return;
        }
        if let Some(ws_id) = self
            .hit_map
            .workspace_rects
            .iter()
            .find_map(|(r, id)| rect_contains(*r, col, row).then(|| id.clone()))
        {
            self.activate_workspace(&ws_id, true, backend);
            if self.active_pane_id.is_some() {
                self.try_attach_current();
            }
            return;
        }
        if let Some(tab_id) = self
            .hit_map
            .activity_rects
            .iter()
            .find_map(|(r, id)| rect_contains(*r, col, row).then(|| id.clone()))
        {
            self.select_tab_by_id(&tab_id, backend);
            self.try_attach_current();
            return;
        }
        if let Some(tab_id) = self
            .hit_map
            .tab_bar_rects
            .iter()
            .find_map(|(r, id)| rect_contains(*r, col, row).then(|| id.clone()))
        {
            self.select_tab_by_id(&tab_id, backend);
            self.try_attach_current();
            return;
        }
        if let Some(entry) = self
            .hit_map
            .tab_sidebar_rects
            .iter()
            .find_map(|(r, e)| rect_contains(*r, col, row).then(|| e.clone()))
        {
            if let Some(pos) = self.nav_items.iter().position(|e| *e == entry) {
                self.selected = pos;
                self.sync_attachment(backend);
                if matches!(entry, NavEntry::Tab { .. }) {
                    self.try_attach_current();
                }
            }
            return;
        }
        if rect_contains(self.hit_map.main_pane_rect, col, row) && self.active_pane_id.is_some() {
            self.try_attach_current();
        }
    }

    fn handle_chrome_click(&mut self, col: u16, row: u16, backend: &dyn MuxUiBackend) -> bool {
        if self
            .hit_map
            .monitor_rect
            .is_some_and(|r| rect_contains(r, col, row))
            || self
                .hit_map
                .monitor_pill_rect
                .is_some_and(|r| rect_contains(r, col, row))
        {
            self.select_monitor(backend);
            return true;
        }
        if self
            .hit_map
            .director_rect
            .is_some_and(|r| rect_contains(r, col, row))
        {
            self.jump_or_spawn_director(true, backend);
            return true;
        }
        if let Some((rect, ws_id)) = self.hit_map.subdirector_rect.clone()
            && rect_contains(rect, col, row)
        {
            self.jump_or_spawn_subdirector(&ws_id, true, backend);
            return true;
        }
        if self
            .hit_map
            .config_btn_rect
            .is_some_and(|r| rect_contains(r, col, row))
        {
            self.open_daemon_config_modal(false);
            return true;
        }
        if self
            .hit_map
            .help_btn_rect
            .is_some_and(|r| rect_contains(r, col, row))
        {
            self.modal = Some(MuxModal::Help);
            return true;
        }
        if self
            .hit_map
            .quit_btn_rect
            .is_some_and(|r| rect_contains(r, col, row))
        {
            self.exit_action = Some(MuxExitAction::Detached);
            return true;
        }
        if self
            .hit_map
            .spaces_add_rect
            .is_some_and(|r| rect_contains(r, col, row))
        {
            self.open_new_workspace_modal();
            return true;
        }
        if self
            .hit_map
            .tab_bar_add_rect
            .is_some_and(|r| rect_contains(r, col, row))
        {
            self.open_new_tab_modal();
            return true;
        }
        if self
            .hit_map
            .mode_pill_rect
            .is_some_and(|r| rect_contains(r, col, row))
        {
            if !self.is_monitor_selected() {
                if self.mode == MuxMode::Attached {
                    self.mode = MuxMode::Nav;
                } else {
                    self.try_attach_current();
                }
            }
            return true;
        }
        false
    }

    fn handle_monitor_hit(&mut self, target: MonitorHitTarget, backend: &dyn MuxUiBackend) {
        match target {
            MonitorHitTarget::StartOrAttachDirector => {
                self.jump_or_spawn_director(true, backend);
            }
            MonitorHitTarget::PromptDirector => {
                if let Some(dir) = self.director_tab()
                    && is_tab_alive(dir)
                {
                    self.modal = Some(MuxModal::Prompt {
                        tab_id: dir.id.clone(),
                        text: String::new(),
                    });
                } else {
                    self.jump_or_spawn_director(true, backend);
                }
            }
            MonitorHitTarget::NewWorkspace => self.open_new_workspace_modal(),
            MonitorHitTarget::NewSession => self.open_new_tab_modal(),
            MonitorHitTarget::OpenConfig => self.open_daemon_config_modal(false),
            MonitorHitTarget::OpenHelp => self.modal = Some(MuxModal::Help),
            MonitorHitTarget::SelectWorkspace(ws_id) => {
                self.active_workspace_id = Some(ws_id);
                self.rebuild_nav_preserving_selection();
            }
            MonitorHitTarget::StartOrAttachSubdirector(ws_id) => {
                self.jump_or_spawn_subdirector(&ws_id, true, backend);
            }
            MonitorHitTarget::NewSessionInWorkspace(ws_id) => {
                self.active_workspace_id = Some(ws_id);
                self.rebuild_nav_preserving_selection();
                self.open_new_tab_modal();
            }
            MonitorHitTarget::AttachTab(tab_id) => {
                self.select_tab_by_id(&tab_id, backend);
                self.try_attach_current();
            }
        }
    }

    fn handle_paste(&mut self, text: &str, backend: &dyn MuxUiBackend) -> bool {
        if let Some(modal) = &mut self.modal {
            match modal {
                MuxModal::DaemonConfig(form) => {
                    if let Some(buf) = form.active_input_mut() {
                        buf.push_str(text);
                    }
                }
                MuxModal::NewTab(form) => {
                    if let Some(buf) = form.active_input_mut() {
                        buf.push_str(text);
                    }
                }
                MuxModal::NewWorkspace(form) => {
                    if let Some(buf) = form.active_input_mut() {
                        buf.push_str(text);
                    }
                }
                MuxModal::Prompt { text: buf, .. } | MuxModal::Rename { text: buf, .. } => {
                    buf.push_str(text);
                }
                MuxModal::ConfirmStopDaemon
                | MuxModal::ConfirmCloseWorkspace { .. }
                | MuxModal::ConfirmCloseTab { .. }
                | MuxModal::RestartTab { .. }
                | MuxModal::BulkRestart { .. }
                | MuxModal::Help => {}
            }
            return true;
        }
        if self.mode == MuxMode::Attached
            && let Some(pane_id) = self.active_pane_id.clone()
        {
            let jumped = self.reset_pty_scrollback();
            let payload = encode_bracketed_paste(text);
            if let Err(err) = backend.send_pty_bytes(&pane_id, payload) {
                self.status_notice = Some(err);
                return true;
            }
            return jumped;
        }
        false
    }

    fn handle_attached_scroll_key(&mut self, key: KeyEvent) -> Option<bool> {
        let half = usize::from(self.pane_rows / 2).max(3);
        let shift = key.modifiers.contains(KeyModifiers::SHIFT);
        let ctrl_or_alt = key
            .modifiers
            .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT);
        if shift && !ctrl_or_alt {
            match key.code {
                KeyCode::PageUp => return Some(self.scroll_local_vt100(true, half)),
                KeyCode::PageDown => return Some(self.scroll_local_vt100(false, half)),
                KeyCode::Home => {
                    let prev = self.parser.screen().scrollback();
                    self.parser.screen_mut().set_scrollback(usize::MAX);
                    return Some(self.parser.screen().scrollback() != prev);
                }
                KeyCode::End => return Some(self.reset_pty_scrollback()),
                _ => {}
            }
        }
        if self.parser.screen().scrollback() > 0 && !ctrl_or_alt {
            match key.code {
                KeyCode::PageUp => return Some(self.scroll_local_vt100(true, half)),
                KeyCode::PageDown => return Some(self.scroll_local_vt100(false, half)),
                KeyCode::Home => {
                    let prev = self.parser.screen().scrollback();
                    self.parser.screen_mut().set_scrollback(usize::MAX);
                    return Some(self.parser.screen().scrollback() != prev);
                }
                KeyCode::End | KeyCode::Esc => return Some(self.reset_pty_scrollback()),
                _ => {}
            }
        }
        None
    }

    fn handle_attached_key(
        &mut self,
        key: KeyEvent,
        term_cols: u16,
        term_rows: u16,
        backend: &dyn MuxUiBackend,
    ) -> bool {
        if self.prefix_active {
            self.prefix_active = false;
            self.dispatch_prefix_action(classify_prefix_key(key), term_cols, term_rows, backend);
            return true;
        }
        if let Some(shortcut) = classify_attached_shortcut(key) {
            match shortcut {
                AttachedShortcut::DetachToNav => self.mode = MuxMode::Nav,
                AttachedShortcut::EnterPrefix => self.prefix_active = true,
                AttachedShortcut::SwitchTabIndex(idx) => {
                    self.jump_or_spawn_workspace_slot(idx, true, backend);
                }
                AttachedShortcut::NewTab => self.open_new_tab_modal(),
                AttachedShortcut::DetachTui => {
                    self.exit_action = Some(MuxExitAction::Detached);
                }
            }
            return true;
        }
        if let Some(changed) = self.handle_attached_scroll_key(key) {
            return changed;
        }
        let Some(pane_id) = self.active_pane_id.clone() else {
            self.mode = MuxMode::Nav;
            return true;
        };
        let bytes = encode_key_for_pty(key);
        let jumped = !bytes.is_empty() && self.reset_pty_scrollback();
        if !bytes.is_empty()
            && let Err(err) = backend.send_pty_bytes(&pane_id, bytes)
        {
            self.status_notice = Some(err);
            return true;
        }
        jumped
    }

    fn dispatch_prefix_action(
        &mut self,
        action: PrefixAction,
        term_cols: u16,
        term_rows: u16,
        backend: &dyn MuxUiBackend,
    ) {
        match action {
            PrefixAction::Monitor => self.select_monitor(backend),
            PrefixAction::Director => self.jump_or_spawn_director(true, backend),
            PrefixAction::Subdirector => self.jump_or_spawn_active_subdirector(true, backend),
            PrefixAction::Config => self.open_daemon_config_modal(false),
            PrefixAction::NewTab => self.open_new_tab_modal(),
            PrefixAction::QuickDefaultAgent => {
                let drv = self.mux_config.default_session_driver;
                self.spawn_quick_driver(drv, backend);
            }
            PrefixAction::QuickShell => self.spawn_quick_driver(AgentDriverKind::Shell, backend),
            PrefixAction::NewWorkspace => self.open_new_workspace_modal(),
            PrefixAction::FocusSpaces => {
                self.mode = MuxMode::Nav;
                if let Some(ws_id) = self.active_workspace_id.as_deref()
                    && let Some(pos) = self.nav_items.iter().position(|e| {
                        matches!(e, NavEntry::Workspace { workspace_id } if workspace_id == ws_id)
                    })
                {
                    self.selected = pos;
                }
            }
            PrefixAction::DetachToNav => self.mode = MuxMode::Nav,
            PrefixAction::NextTab => self.cycle_workspace_tab(1, true, backend),
            PrefixAction::PrevTab => self.cycle_workspace_tab(-1, true, backend),
            PrefixAction::SwitchWorkspaceTab(slot) => {
                self.jump_or_spawn_workspace_slot(slot, true, backend);
            }
            PrefixAction::RenameActive => self.open_rename_for_displayed_tab(),
            PrefixAction::RestartTab => self.open_or_run_restart(backend),
            PrefixAction::CloseActiveTab => self.close_selected(backend),
            PrefixAction::ToggleSidebar => {
                self.sidebar_view = self.sidebar_view.next();
                self.update_viewport(term_cols, term_rows, backend);
            }
            PrefixAction::DetachTui => self.exit_action = Some(MuxExitAction::Detached),
            PrefixAction::ShowHelp => self.modal = Some(MuxModal::Help),
            PrefixAction::SendLiteralCtrlB => {
                if let Some(pane_id) = self.active_pane_id.as_deref()
                    && let Err(err) = backend.send_pty_bytes(pane_id, vec![0x02])
                {
                    self.status_notice = Some(err);
                }
            }
            PrefixAction::Cancel => {}
        }
    }

    fn handle_nav_key(
        &mut self,
        key: KeyEvent,
        term_cols: u16,
        term_rows: u16,
        backend: &dyn MuxUiBackend,
    ) {
        if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
            self.exit_action = Some(MuxExitAction::Detached);
            return;
        }
        match key.code {
            KeyCode::Char('q') => self.exit_action = Some(MuxExitAction::Detached),
            KeyCode::Char('Q') => self.modal = Some(MuxModal::ConfirmStopDaemon),
            KeyCode::Char('?') => self.modal = Some(MuxModal::Help),
            KeyCode::Char('m' | 'M') => self.select_monitor(backend),
            KeyCode::Esc => {
                if !(self.active_pane_id.is_some() && self.reset_pty_scrollback()) {
                    self.select_monitor(backend);
                }
            }
            KeyCode::Char('d') => self.jump_or_spawn_director(true, backend),
            KeyCode::Char('s') => self.jump_or_spawn_active_subdirector(true, backend),
            KeyCode::Char('c') => self.open_daemon_config_modal(false),
            KeyCode::Char('j') | KeyCode::Down => self.move_selection(1, backend),
            KeyCode::Char('k') | KeyCode::Up => self.move_selection(-1, backend),
            KeyCode::Char('l' | ']') | KeyCode::Right => {
                self.cycle_workspace_tab(1, false, backend);
            }
            KeyCode::Char('h' | '[') | KeyCode::Left => {
                self.cycle_workspace_tab(-1, false, backend);
            }
            KeyCode::PageDown => {
                let step = usize::from(self.pane_rows / 2).max(6);
                let _ = self.scroll_active_pane(false, step, None, key.modifiers, backend);
            }
            KeyCode::PageUp => {
                let step = usize::from(self.pane_rows / 2).max(6);
                let _ = self.scroll_active_pane(true, step, None, key.modifiers, backend);
            }
            KeyCode::Home => {
                if self.is_monitor_selected() {
                    self.monitor_scroll = 0;
                } else if self.active_pane_id.is_some() {
                    self.parser.screen_mut().set_scrollback(usize::MAX);
                } else {
                    self.artifact_scroll = 0;
                }
            }
            KeyCode::End => {
                if self.is_monitor_selected() {
                    self.monitor_scroll = self.hit_map.monitor_max_scroll;
                } else if self.active_pane_id.is_some() {
                    let _ = self.reset_pty_scrollback();
                } else {
                    self.artifact_scroll = self.hit_map.artifact_max_scroll;
                }
            }
            KeyCode::Enter | KeyCode::Char('i') => self.activate_selected_in_nav(backend),
            KeyCode::Char('b') => {
                self.sidebar_view = self.sidebar_view.next();
                self.update_viewport(term_cols, term_rows, backend);
            }
            KeyCode::Char(' ') => self.toggle_expand_selected(),
            KeyCode::Char('a') => {
                let drv = self.mux_config.default_session_driver;
                self.spawn_quick_driver(drv, backend);
            }
            KeyCode::Char('t') => self.spawn_quick_driver(AgentDriverKind::Shell, backend),
            KeyCode::Char('n') => self.open_new_tab_modal(),
            KeyCode::Char('W') => self.open_new_workspace_modal(),
            KeyCode::Char('r') => self.open_rename_for_selection(),
            KeyCode::Char('R') => self.open_or_run_restart(backend),
            KeyCode::Char('p') => self.open_prompt_modal(),
            KeyCode::Char('x') => self.close_selected(backend),
            KeyCode::Char(ch @ '0'..='9') => {
                let idx = usize::from(u8::try_from(ch as u32 - '0' as u32).unwrap_or(0));
                self.jump_or_spawn_workspace_slot(idx, false, backend);
            }
            _ => {}
        }
    }

    fn activate_selected_in_nav(&mut self, backend: &dyn MuxUiBackend) {
        match self.selected_entry().cloned() {
            Some(NavEntry::Monitor) => {
                self.status_notice = Some(
                    "Monitor Dashboard — press [d] Director, [s] Sub-director, [a]/[n] Session, [c] Config"
                        .to_owned(),
                );
            }
            Some(NavEntry::Director) => self.jump_or_spawn_director(true, backend),
            Some(NavEntry::Subdirector { workspace_id }) => {
                self.jump_or_spawn_subdirector(&workspace_id, true, backend);
            }
            Some(NavEntry::Workspace { workspace_id }) => {
                self.activate_workspace(&workspace_id, false, backend);
                if self.active_pane_id.is_some() {
                    self.try_attach_current();
                } else {
                    self.status_notice = Some(
                        "Workspace is empty — press [s] Sub-director, [a] session, [t] shell, or [n] pick"
                            .to_owned(),
                    );
                }
            }
            Some(NavEntry::Tab { .. } | NavEntry::Subagent { .. }) => self.try_attach_current(),
            None => self.open_new_tab_modal(),
        }
    }

    /// Returns `true` when the currently displayed top-level tab is an external read-only ACP tab
    /// (not a selectable Tier-C PTY subagent underneath it).
    pub(crate) fn is_displayed_tab_acp(&self) -> bool {
        self.selected_subagent().is_none()
            && self.displayed_tab().is_some_and(|t| t.transport.is_acp())
    }

    fn try_attach_current(&mut self) {
        if self.is_displayed_tab_acp() {
            let client = self
                .displayed_tab()
                .and_then(|t| t.transport.client_badge())
                .unwrap_or_else(|| "ACP".to_owned());
            self.mode = MuxMode::Nav;
            self.prefix_active = false;
            self.status_notice = Some(format!(
                "Managed in {client} (ACP) · read-only preview · press [p] to prompt"
            ));
            return;
        }
        let tab_exited = self.selected_subagent().is_none()
            && self.displayed_tab().is_some_and(|t| !is_tab_alive(t));
        if tab_exited {
            self.mode = MuxMode::Nav;
            self.prefix_active = false;
            self.status_notice =
                Some("Session has exited — press [R] resume or [x] close".to_owned());
        } else if self.active_pane_id.is_some() {
            self.mode = MuxMode::Attached;
            self.prefix_active = false;
        } else {
            self.status_notice =
                Some("Selected item has no interactive PTY (read-only view)".to_owned());
        }
    }

    fn open_new_tab_modal(&mut self) {
        let (ws_id, ws_label, cwd) = match self.active_workspace() {
            Some(ws) => (
                Some(ws.id.clone()),
                Some(match &ws.git_branch {
                    Some(b) => format!("{} ({b})", ws.name),
                    None => ws.name.clone(),
                }),
                ws.cwd.clone(),
            ),
            None => (None, None, self.default_cwd.to_string_lossy().into_owned()),
        };
        let default_drv = self.mux_config.default_session_driver;
        self.modal = Some(MuxModal::NewTab(NewTabForm::new(
            &cwd,
            ws_id,
            ws_label,
            default_drv,
        )));
    }

    fn open_new_workspace_modal(&mut self) {
        let cwd = self.default_cwd.to_string_lossy().into_owned();
        let default_drv = self.mux_config.default_session_driver;
        self.modal = Some(MuxModal::NewWorkspace(NewWorkspaceForm::new(
            &cwd,
            default_drv,
        )));
    }

    fn open_prompt_modal(&mut self) {
        if let Some(tab) = self.displayed_tab() {
            if !is_tab_alive(tab) {
                self.status_notice =
                    Some("Session has exited — press [R] resume before prompting".to_owned());
                return;
            }
            self.modal = Some(MuxModal::Prompt {
                tab_id: tab.id.clone(),
                text: String::new(),
            });
        } else if self.is_monitor_selected()
            && let Some(dir) = self.director_tab()
        {
            if !is_tab_alive(dir) {
                self.status_notice =
                    Some("Director has exited — press [d] or [R] to resume".to_owned());
                return;
            }
            self.modal = Some(MuxModal::Prompt {
                tab_id: dir.id.clone(),
                text: String::new(),
            });
        } else {
            self.status_notice = Some(
                "No session selected — press [d] Director, [s] Sub-dir, or [a] session".to_owned(),
            );
        }
    }

    fn open_rename_for_selection(&mut self) {
        match self.selected_entry().cloned() {
            Some(NavEntry::Workspace { workspace_id }) => {
                if let Some(ws) = self.workspaces.iter().find(|w| w.id == workspace_id) {
                    self.modal = Some(MuxModal::Rename {
                        target: RenameTarget::Workspace {
                            workspace_id: ws.id.clone(),
                            current: ws.name.clone(),
                        },
                        text: ws.name.clone(),
                    });
                }
            }
            _ => self.open_rename_for_displayed_tab(),
        }
    }

    fn open_rename_for_displayed_tab(&mut self) {
        if let Some(tab) = self.displayed_tab() {
            self.modal = Some(MuxModal::Rename {
                target: RenameTarget::Tab {
                    tab_id: tab.id.clone(),
                    current: tab.title.clone(),
                },
                text: tab.title.clone(),
            });
        } else if let Some(ws) = self.active_workspace() {
            self.modal = Some(MuxModal::Rename {
                target: RenameTarget::Workspace {
                    workspace_id: ws.id.clone(),
                    current: ws.name.clone(),
                },
                text: ws.name.clone(),
            });
        } else {
            self.status_notice = Some("Nothing selected to rename".to_owned());
        }
    }

    fn spawn_quick_driver(&mut self, driver: AgentDriverKind, backend: &dyn MuxUiBackend) {
        let (ws_id, cwd) = match self.active_workspace() {
            Some(ws) => (Some(ws.id.clone()), ws.cwd.clone()),
            None => (None, self.default_cwd.to_string_lossy().into_owned()),
        };
        let req = CreateTabRequest {
            driver,
            cwd,
            workspace_id: ws_id,
            title: None,
            model: None,
            initial_prompt: None,
            role: TabRole::Session,
            is_conductor: false,
            cols: Some(self.pane_cols),
            rows: Some(self.pane_rows),
            notify_tab_id: None,
            resume_session_id: None,
            fresh: false,
            transport: None,
            auto_approve: None,
        };
        match backend.create_tab(req) {
            Ok(tab) => {
                let tab_id = tab.id.clone();
                if let Some(ws) = tab.workspace_id.clone() {
                    self.active_workspace_id = Some(ws);
                }
                self.upsert_tab(tab);
                self.select_tab_by_id(&tab_id, backend);
                self.mode = MuxMode::Attached;
                self.prefix_active = false;
            }
            Err(err) => self.status_notice = Some(err),
        }
    }

    fn handle_modal_key(&mut self, key: KeyEvent, backend: &dyn MuxUiBackend) {
        if key.code == KeyCode::Esc {
            self.modal = None;
            return;
        }
        let Some(modal) = self.modal.take() else {
            return;
        };
        match modal {
            MuxModal::Help => {
                if !matches!(key.code, KeyCode::Char('?' | 'q') | KeyCode::Enter) {
                    self.modal = Some(MuxModal::Help);
                }
            }
            MuxModal::ConfirmStopDaemon => {
                if matches!(key.code, KeyCode::Char('y' | 'Y') | KeyCode::Enter) {
                    match backend.shutdown_daemon() {
                        Ok(()) => self.exit_action = Some(MuxExitAction::DaemonStopped),
                        Err(err) => self.status_notice = Some(err),
                    }
                }
            }
            MuxModal::ConfirmCloseWorkspace { workspace_id, .. } => {
                if matches!(key.code, KeyCode::Char('y' | 'Y') | KeyCode::Enter)
                    && let Err(err) = backend.close_workspace(&workspace_id)
                {
                    self.status_notice = Some(err);
                }
            }
            MuxModal::ConfirmCloseTab { tab_id, .. } => {
                if matches!(key.code, KeyCode::Char('y' | 'Y') | KeyCode::Enter)
                    && let Err(err) = backend.close_tab(&tab_id)
                {
                    self.status_notice = Some(err);
                }
            }
            MuxModal::RestartTab {
                tab_id,
                title,
                role,
                driver,
                same_driver_count,
            } => {
                self.handle_restart_tab_modal_key(
                    tab_id,
                    title,
                    role,
                    driver,
                    same_driver_count,
                    key,
                    backend,
                );
            }
            MuxModal::BulkRestart {
                workspace_id,
                workspace_name,
                targets,
                selected,
            } => {
                self.handle_bulk_restart_modal_key(
                    workspace_id,
                    workspace_name,
                    targets,
                    selected,
                    key,
                    backend,
                );
            }
            MuxModal::Prompt { tab_id, mut text } => match key.code {
                KeyCode::Enter => {
                    let trimmed = text.trim().to_owned();
                    if !trimmed.is_empty()
                        && let Err(err) = backend.send_prompt(&tab_id, trimmed)
                    {
                        self.status_notice = Some(err);
                    }
                }
                KeyCode::Backspace => {
                    text.pop();
                    self.modal = Some(MuxModal::Prompt { tab_id, text });
                }
                KeyCode::Char(c) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                    text.push(c);
                    self.modal = Some(MuxModal::Prompt { tab_id, text });
                }
                _ => self.modal = Some(MuxModal::Prompt { tab_id, text }),
            },
            MuxModal::DaemonConfig(form) => {
                self.handle_daemon_config_modal_key(form, key, backend);
            }
            MuxModal::Rename { target, text } => {
                self.handle_rename_modal_key(target, text, key, backend);
            }
            MuxModal::NewTab(form) => self.handle_new_tab_modal_key(form, key, backend),
            MuxModal::NewWorkspace(form) => self.handle_new_workspace_modal_key(form, key, backend),
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "unpacks MuxModal::RestartTab variant fields directly"
    )]
    fn handle_restart_tab_modal_key(
        &mut self,
        tab_id: String,
        title: String,
        role: TabRole,
        driver: AgentDriverKind,
        same_driver_count: usize,
        key: KeyEvent,
        backend: &dyn MuxUiBackend,
    ) {
        match key.code {
            KeyCode::Enter | KeyCode::Char('r' | 'R') => {
                self.restart_tab_in_place(
                    &tab_id,
                    RestartTabRequest {
                        fresh: false,
                        cols: Some(self.pane_cols),
                        rows: Some(self.pane_rows),
                        ..RestartTabRequest::default()
                    },
                    true,
                    backend,
                );
            }
            KeyCode::Char('f' | 'F') => {
                self.restart_tab_in_place(
                    &tab_id,
                    RestartTabRequest {
                        fresh: true,
                        cols: Some(self.pane_cols),
                        rows: Some(self.pane_rows),
                        ..RestartTabRequest::default()
                    },
                    true,
                    backend,
                );
            }
            KeyCode::Char('d' | 'D') if same_driver_count > 1 => {
                self.run_bulk_restart(
                    RestartTabsRequest {
                        driver: Some(driver),
                        fresh: false,
                        ..RestartTabsRequest::default()
                    },
                    backend,
                );
            }
            KeyCode::Char('n' | 'N' | 'q') => {}
            _ => {
                self.modal = Some(MuxModal::RestartTab {
                    tab_id,
                    title,
                    role,
                    driver,
                    same_driver_count,
                });
            }
        }
    }

    fn handle_bulk_restart_modal_key(
        &mut self,
        workspace_id: Option<String>,
        workspace_name: Option<String>,
        targets: Vec<BulkRestartTarget>,
        mut selected: usize,
        key: KeyEvent,
        backend: &dyn MuxUiBackend,
    ) {
        match key.code {
            KeyCode::Char('j') | KeyCode::Down => {
                if !targets.is_empty() {
                    selected = (selected + 1) % targets.len();
                }
                self.modal = Some(MuxModal::BulkRestart {
                    workspace_id,
                    workspace_name,
                    targets,
                    selected,
                });
            }
            KeyCode::Char('k') | KeyCode::Up => {
                if !targets.is_empty() {
                    selected = (selected + targets.len() - 1) % targets.len();
                }
                self.modal = Some(MuxModal::BulkRestart {
                    workspace_id,
                    workspace_name,
                    targets,
                    selected,
                });
            }
            KeyCode::Enter | KeyCode::Char('r' | 'R' | 'f' | 'F') => {
                let fresh = matches!(key.code, KeyCode::Char('f' | 'F'));
                if let Some(target) = targets.get(selected) {
                    let req = match target {
                        BulkRestartTarget::Driver { driver, .. } => RestartTabsRequest {
                            driver: Some(*driver),
                            workspace_id,
                            fresh,
                            ..RestartTabsRequest::default()
                        },
                        BulkRestartTarget::Exited { .. } => RestartTabsRequest {
                            workspace_id,
                            only_exited: true,
                            fresh,
                            ..RestartTabsRequest::default()
                        },
                        BulkRestartTarget::All { .. } => RestartTabsRequest {
                            workspace_id,
                            fresh,
                            ..RestartTabsRequest::default()
                        },
                    };
                    self.run_bulk_restart(req, backend);
                }
            }
            KeyCode::Char('q') => {}
            _ => {
                self.modal = Some(MuxModal::BulkRestart {
                    workspace_id,
                    workspace_name,
                    targets,
                    selected,
                });
            }
        }
    }

    fn handle_daemon_config_modal_key(
        &mut self,
        mut form: DaemonConfigForm,
        key: KeyEvent,
        backend: &dyn MuxUiBackend,
    ) {
        let ctrl_s = key.modifiers.contains(KeyModifiers::CONTROL)
            && matches!(key.code, KeyCode::Char('s' | 'S'));
        match key.code {
            _ if ctrl_s || key.code == KeyCode::Enter => {
                let was_wizard = form.is_wizard;
                let updated = form.to_config();
                match backend.update_config(updated) {
                    Ok(saved) => {
                        self.mux_config = saved;
                        self.status_notice = Some("Saved daemon config to config.toml".to_owned());
                        if was_wizard {
                            match self.mux_config.startup {
                                MuxStartupView::Monitor => self.select_monitor(backend),
                                MuxStartupView::Director => {
                                    self.jump_or_spawn_director(true, backend);
                                }
                                MuxStartupView::LastSession => {
                                    self.attach_most_recent_session(backend);
                                }
                            }
                        }
                    }
                    Err(err) => {
                        self.status_notice = Some(err);
                        self.modal = Some(MuxModal::DaemonConfig(form));
                    }
                }
            }
            KeyCode::Tab | KeyCode::Down => {
                form.field = (form.field + 1) % DaemonConfigForm::FIELD_COUNT;
                self.modal = Some(MuxModal::DaemonConfig(form));
            }
            KeyCode::BackTab | KeyCode::Up => {
                form.field = (form.field + DaemonConfigForm::FIELD_COUNT - 1)
                    % DaemonConfigForm::FIELD_COUNT;
                self.modal = Some(MuxModal::DaemonConfig(form));
            }
            KeyCode::Left => {
                form.step_active_field(-1);
                self.modal = Some(MuxModal::DaemonConfig(form));
            }
            KeyCode::Right => {
                form.step_active_field(1);
                self.modal = Some(MuxModal::DaemonConfig(form));
            }
            KeyCode::Char(' ') => {
                if let Some(buf) = form.active_input_mut() {
                    buf.push(' ');
                } else {
                    form.step_active_field(1);
                }
                self.modal = Some(MuxModal::DaemonConfig(form));
            }
            KeyCode::Backspace => {
                if let Some(buf) = form.active_input_mut() {
                    buf.pop();
                }
                self.modal = Some(MuxModal::DaemonConfig(form));
            }
            KeyCode::Char(c) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                if let Some(buf) = form.active_input_mut() {
                    buf.push(c);
                }
                self.modal = Some(MuxModal::DaemonConfig(form));
            }
            _ => self.modal = Some(MuxModal::DaemonConfig(form)),
        }
    }

    fn handle_rename_modal_key(
        &mut self,
        target: RenameTarget,
        mut text: String,
        key: KeyEvent,
        backend: &dyn MuxUiBackend,
    ) {
        match key.code {
            KeyCode::Enter => {
                let trimmed = text.trim().to_owned();
                if trimmed.is_empty() {
                    self.status_notice = Some("Name cannot be empty".to_owned());
                    self.modal = Some(MuxModal::Rename { target, text });
                    return;
                }
                match target {
                    RenameTarget::Workspace { workspace_id, .. } => {
                        match backend.rename_workspace(&workspace_id, trimmed) {
                            Ok(ws) => self.upsert_workspace(ws),
                            Err(err) => self.status_notice = Some(err),
                        }
                    }
                    RenameTarget::Tab { tab_id, .. } => {
                        match backend.rename_tab(&tab_id, trimmed) {
                            Ok(tab) => self.upsert_tab(tab),
                            Err(err) => self.status_notice = Some(err),
                        }
                    }
                }
            }
            KeyCode::Backspace => {
                text.pop();
                self.modal = Some(MuxModal::Rename { target, text });
            }
            KeyCode::Char(c) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                text.push(c);
                self.modal = Some(MuxModal::Rename { target, text });
            }
            _ => self.modal = Some(MuxModal::Rename { target, text }),
        }
    }

    fn handle_new_tab_modal_key(
        &mut self,
        mut form: NewTabForm,
        key: KeyEvent,
        backend: &dyn MuxUiBackend,
    ) {
        match key.code {
            KeyCode::Tab | KeyCode::Down => {
                form.field = (form.field + 1) % 5;
                self.modal = Some(MuxModal::NewTab(form));
            }
            KeyCode::BackTab | KeyCode::Up => {
                form.field = (form.field + 4) % 5;
                self.modal = Some(MuxModal::NewTab(form));
            }
            KeyCode::Left if form.field == 0 => {
                let len = NewTabForm::DRIVERS.len();
                form.driver_idx = (form.driver_idx + len - 1) % len;
                self.modal = Some(MuxModal::NewTab(form));
            }
            KeyCode::Right | KeyCode::Char(' ') if form.field == 0 => {
                form.driver_idx = (form.driver_idx + 1) % NewTabForm::DRIVERS.len();
                self.modal = Some(MuxModal::NewTab(form));
            }
            KeyCode::Char(ch @ '1'..='5') if form.field == 0 => {
                form.driver_idx = usize::from(u8::try_from(ch as u32 - '1' as u32).unwrap_or(0));
                self.modal = Some(MuxModal::NewTab(form));
            }
            KeyCode::Backspace => {
                if let Some(buf) = form.active_input_mut() {
                    buf.pop();
                }
                self.modal = Some(MuxModal::NewTab(form));
            }
            KeyCode::Enter => {
                let req = CreateTabRequest {
                    driver: form.driver(),
                    cwd: if form.cwd.trim().is_empty() {
                        self.default_cwd.to_string_lossy().into_owned()
                    } else {
                        form.cwd.trim().to_owned()
                    },
                    workspace_id: form.workspace_id.clone(),
                    title: non_empty(&form.title),
                    model: non_empty(&form.model),
                    initial_prompt: non_empty(&form.prompt),
                    role: TabRole::Session,
                    is_conductor: false,
                    cols: Some(self.pane_cols),
                    rows: Some(self.pane_rows),
                    notify_tab_id: None,
                    resume_session_id: None,
                    fresh: false,
                    transport: None,
                    auto_approve: None,
                };
                match backend.create_tab(req) {
                    Ok(tab) => {
                        let tab_id = tab.id.clone();
                        if let Some(ws) = tab.workspace_id.clone() {
                            self.active_workspace_id = Some(ws);
                        }
                        self.upsert_tab(tab);
                        self.select_tab_by_id(&tab_id, backend);
                        self.mode = MuxMode::Attached;
                        self.prefix_active = false;
                    }
                    Err(err) => {
                        self.status_notice = Some(err);
                        self.modal = Some(MuxModal::NewTab(form));
                    }
                }
            }
            KeyCode::Char(c) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                if let Some(buf) = form.active_input_mut() {
                    buf.push(c);
                }
                self.modal = Some(MuxModal::NewTab(form));
            }
            _ => self.modal = Some(MuxModal::NewTab(form)),
        }
    }

    fn handle_new_workspace_modal_key(
        &mut self,
        mut form: NewWorkspaceForm,
        key: KeyEvent,
        backend: &dyn MuxUiBackend,
    ) {
        match key.code {
            KeyCode::Tab | KeyCode::Down => {
                form.field = (form.field + 1) % 3;
                self.modal = Some(MuxModal::NewWorkspace(form));
            }
            KeyCode::BackTab | KeyCode::Up => {
                form.field = (form.field + 2) % 3;
                self.modal = Some(MuxModal::NewWorkspace(form));
            }
            KeyCode::Left if form.field == 2 => {
                let len = NewWorkspaceForm::INITIAL_DRIVERS.len();
                form.initial_driver_idx = (form.initial_driver_idx + len - 1) % len;
                self.modal = Some(MuxModal::NewWorkspace(form));
            }
            KeyCode::Right | KeyCode::Char(' ') if form.field == 2 => {
                form.initial_driver_idx =
                    (form.initial_driver_idx + 1) % NewWorkspaceForm::INITIAL_DRIVERS.len();
                self.modal = Some(MuxModal::NewWorkspace(form));
            }
            KeyCode::Backspace => {
                if let Some(buf) = form.active_input_mut() {
                    buf.pop();
                }
                self.modal = Some(MuxModal::NewWorkspace(form));
            }
            KeyCode::Enter => {
                let cwd = if form.cwd.trim().is_empty() {
                    self.default_cwd.to_string_lossy().into_owned()
                } else {
                    form.cwd.trim().to_owned()
                };
                let req = CreateWorkspaceRequest {
                    cwd: cwd.clone(),
                    name: non_empty(&form.name),
                };
                match backend.create_workspace(req) {
                    Ok(ws) => {
                        let ws_id = ws.id.clone();
                        let ws_cwd = ws.cwd.clone();
                        self.upsert_workspace(ws);
                        self.activate_workspace(&ws_id, false, backend);
                        if let Some(driver) = form.initial_driver() {
                            let tab_req = CreateTabRequest {
                                driver,
                                cwd: ws_cwd,
                                workspace_id: Some(ws_id),
                                title: None,
                                model: None,
                                initial_prompt: None,
                                role: TabRole::Session,
                                is_conductor: false,
                                cols: Some(self.pane_cols),
                                rows: Some(self.pane_rows),
                                notify_tab_id: None,
                                resume_session_id: None,
                                fresh: false,
                                transport: None,
                                auto_approve: None,
                            };
                            match backend.create_tab(tab_req) {
                                Ok(tab) => {
                                    let tab_id = tab.id.clone();
                                    self.upsert_tab(tab);
                                    self.select_tab_by_id(&tab_id, backend);
                                    self.mode = MuxMode::Attached;
                                    self.prefix_active = false;
                                }
                                Err(err) => self.status_notice = Some(err),
                            }
                        }
                    }
                    Err(err) => {
                        self.status_notice = Some(err);
                        self.modal = Some(MuxModal::NewWorkspace(form));
                    }
                }
            }
            KeyCode::Char(c) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                if let Some(buf) = form.active_input_mut() {
                    buf.push(c);
                }
                self.modal = Some(MuxModal::NewWorkspace(form));
            }
            _ => self.modal = Some(MuxModal::NewWorkspace(form)),
        }
    }

    fn move_selection(&mut self, delta: isize, backend: &dyn MuxUiBackend) {
        if self.nav_items.is_empty() {
            return;
        }
        let len = self.nav_items.len();
        let next = if delta >= 0 {
            self.selected
                .saturating_add(delta.unsigned_abs())
                .min(len - 1)
        } else {
            self.selected.saturating_sub(delta.unsigned_abs())
        };
        if next != self.selected {
            self.selected = next;
            self.artifact_scroll = 0;
            if let Some(NavEntry::Workspace { workspace_id }) = self.selected_entry().cloned()
                && self.active_workspace_id.as_deref() != Some(workspace_id.as_str())
            {
                self.active_workspace_id = Some(workspace_id);
                self.rebuild_nav_preserving_selection();
            }
            self.sync_attachment(backend);
        }
    }

    fn activate_workspace(
        &mut self,
        workspace_id: &str,
        focus_tab: bool,
        backend: &dyn MuxUiBackend,
    ) {
        self.active_workspace_id = Some(workspace_id.to_owned());
        self.rebuild_nav_preserving_selection();
        if focus_tab
            && let Some(tab_id) = self
                .preferred_tab_in_workspace(workspace_id)
                .map(|t| t.id.clone())
        {
            self.select_tab_by_id(&tab_id, backend);
            return;
        }
        if let Some(pos) = self.nav_items.iter().position(
            |e| matches!(e, NavEntry::Workspace { workspace_id: id } if id == workspace_id),
        ) {
            self.selected = pos;
        }
        self.sync_attachment(backend);
    }

    fn cycle_workspace_tab(
        &mut self,
        delta: isize,
        keep_attached: bool,
        backend: &dyn MuxUiBackend,
    ) {
        let tabs: Vec<String> = self
            .active_workspace_sessions()
            .into_iter()
            .map(|t| t.id.clone())
            .collect();
        if tabs.is_empty() {
            return;
        }
        let cur_idx = self
            .displayed_tab()
            .and_then(|t| tabs.iter().position(|id| id == &t.id))
            .unwrap_or(0);
        let len = tabs.len();
        let next_idx = if delta >= 0 {
            (cur_idx + delta.unsigned_abs()) % len
        } else {
            (cur_idx + len - (delta.unsigned_abs() % len)) % len
        };
        if let Some(next_id) = tabs.get(next_idx).cloned() {
            self.select_tab_by_id(&next_id, backend);
            if keep_attached {
                self.try_attach_current();
            }
        }
    }

    fn toggle_expand_selected(&mut self) {
        let Some(tab_id) = self.displayed_tab().map(|t| t.id.clone()) else {
            return;
        };
        if !self.expanded_tabs.remove(&tab_id) {
            self.expanded_tabs.insert(tab_id);
        }
        self.rebuild_nav_preserving_selection();
    }

    fn close_selected(&mut self, backend: &dyn MuxUiBackend) {
        match self.selected_entry().cloned() {
            Some(NavEntry::Monitor) => return,
            Some(NavEntry::Subagent { .. }) => {
                self.status_notice = Some(
                    "Subagents cannot be closed directly — select the parent session".to_owned(),
                );
                return;
            }
            Some(NavEntry::Workspace { workspace_id }) => {
                if let Some(ws) = self.workspaces.iter().find(|w| w.id == workspace_id) {
                    let tab_count = self.workspace_all_tabs(&workspace_id).len();
                    self.modal = Some(MuxModal::ConfirmCloseWorkspace {
                        workspace_id: ws.id.clone(),
                        name: ws.name.clone(),
                        tab_count,
                    });
                }
                return;
            }
            _ => {}
        }
        let Some(tab) = self.displayed_tab().cloned() else {
            return;
        };
        if is_tab_alive(&tab) && tab.driver != AgentDriverKind::Shell {
            let role = tab.effective_role();
            self.modal = Some(MuxModal::ConfirmCloseTab {
                tab_id: tab.id,
                title: tab.title,
                role,
                driver: tab.driver,
            });
            return;
        }
        if let Err(err) = backend.close_tab(&tab.id) {
            self.status_notice = Some(err);
        }
    }

    fn open_or_run_restart(&mut self, backend: &dyn MuxUiBackend) {
        match self.selected_entry().cloned() {
            Some(NavEntry::Monitor) => {
                self.open_bulk_restart_modal(None);
                return;
            }
            Some(NavEntry::Workspace { workspace_id }) => {
                self.open_bulk_restart_modal(Some(workspace_id));
                return;
            }
            Some(NavEntry::Director) if self.director_tab().is_none() => {
                self.jump_or_spawn_director(true, backend);
                return;
            }
            Some(NavEntry::Subdirector { workspace_id })
                if self.workspace_subdirector(&workspace_id).is_none() =>
            {
                self.jump_or_spawn_subdirector(&workspace_id, true, backend);
                return;
            }
            _ => {}
        }
        let Some(tab) = self.displayed_tab().cloned() else {
            self.open_bulk_restart_modal(self.active_workspace_id.clone());
            return;
        };
        if tab.transport.is_acp() {
            self.status_notice = Some(match tab.cli_session_id.as_deref() {
                Some(sid) => format!(
                    "ACP tab cannot restart in place — close in IDE or resume via `hrn mux new --driver {} --resume {sid}`",
                    tab.driver.as_str()
                ),
                None => "ACP tab is managed in the IDE and cannot be restarted in place".to_owned(),
            });
            return;
        }
        if !is_tab_alive(&tab) {
            self.restart_tab_in_place(
                &tab.id,
                RestartTabRequest {
                    fresh: false,
                    cols: Some(self.pane_cols),
                    rows: Some(self.pane_rows),
                    ..RestartTabRequest::default()
                },
                true,
                backend,
            );
            return;
        }
        let same_driver_count = self.tabs.iter().filter(|t| t.driver == tab.driver).count();
        let role = tab.effective_role();
        self.modal = Some(MuxModal::RestartTab {
            tab_id: tab.id,
            title: tab.title,
            role,
            driver: tab.driver,
            same_driver_count,
        });
    }

    fn open_bulk_restart_modal(&mut self, workspace_id: Option<String>) {
        let workspace_name = workspace_id.as_deref().and_then(|ws_id| {
            self.workspaces
                .iter()
                .find(|w| w.id == ws_id)
                .map(|w| w.name.clone())
        });
        let scoped: Vec<&TabDto> = self
            .tabs
            .iter()
            .filter(|t| {
                !t.transport.is_acp()
                    && workspace_id
                        .as_deref()
                        .is_none_or(|ws| t.workspace_id.as_deref() == Some(ws))
            })
            .collect();
        if scoped.is_empty() {
            self.status_notice = Some("No tabs available to restart".to_owned());
            return;
        }
        let mut targets = Vec::new();
        for drv in [
            AgentDriverKind::Agy,
            AgentDriverKind::Claude,
            AgentDriverKind::Codex,
            AgentDriverKind::Hrn,
            AgentDriverKind::Shell,
        ] {
            let count = scoped.iter().filter(|t| t.driver == drv).count();
            if count > 0 {
                targets.push(BulkRestartTarget::Driver { driver: drv, count });
            }
        }
        let exited_count = scoped.iter().filter(|t| !is_tab_alive(t)).count();
        if exited_count > 0 {
            targets.push(BulkRestartTarget::Exited {
                count: exited_count,
            });
        }
        if scoped.len() > 1 {
            targets.push(BulkRestartTarget::All {
                count: scoped.len(),
            });
        }
        self.modal = Some(MuxModal::BulkRestart {
            workspace_id,
            workspace_name,
            targets,
            selected: 0,
        });
    }

    fn restart_tab_in_place(
        &mut self,
        tab_id: &str,
        req: RestartTabRequest,
        attach: bool,
        backend: &dyn MuxUiBackend,
    ) {
        let fresh = req.fresh;
        match backend.restart_tab(tab_id, req) {
            Ok(tab) => {
                let id = tab.id.clone();
                let title = tab.title.clone();
                let verb = if fresh || tab.cli_session_id.is_none() {
                    "Restarted"
                } else {
                    "Resumed"
                };
                self.upsert_tab(tab);
                self.select_tab_by_id(&id, backend);
                if attach && self.active_pane_id.is_some() {
                    self.mode = MuxMode::Attached;
                    self.prefix_active = false;
                }
                self.status_notice = Some(format!("{verb} {title}"));
            }
            Err(err) => self.status_notice = Some(err),
        }
    }

    fn run_bulk_restart(&mut self, req: RestartTabsRequest, backend: &dyn MuxUiBackend) {
        match backend.restart_tabs(req) {
            Ok(resp) => {
                let restarted_count = resp.restarted.len();
                let failed_count = resp.failed.len();
                for tab in resp.restarted {
                    self.upsert_tab(tab);
                }
                self.sync_attachment(backend);
                self.status_notice = Some(if restarted_count == 0 && failed_count == 0 {
                    "No matching tabs to restart".to_owned()
                } else if failed_count == 0 {
                    format!("Restarted {restarted_count} tab(s)")
                } else {
                    format!("Restarted {restarted_count} tab(s), {failed_count} failed")
                });
            }
            Err(err) => self.status_notice = Some(err),
        }
    }

    fn jump_or_spawn_workspace_slot(
        &mut self,
        slot: usize,
        keep_attached: bool,
        backend: &dyn MuxUiBackend,
    ) {
        if slot == 0 {
            self.jump_or_spawn_director(keep_attached, backend);
            return;
        }
        let ws_tabs = self.active_workspace_sessions();
        let target_id = ws_tabs
            .get(slot.saturating_sub(1))
            .map(|t| t.id.clone())
            .or_else(|| {
                self.tabs
                    .iter()
                    .find(|t| t.effective_role() == TabRole::Session && t.index == slot)
                    .map(|t| t.id.clone())
            });
        if let Some(tab_id) = target_id {
            self.select_tab_by_id(&tab_id, backend);
            if keep_attached {
                self.try_attach_current();
            }
        }
    }

    /// Focus (or spawn/resume on demand) the L3 Global Director using `[mux.director]` settings.
    pub(crate) fn jump_or_spawn_director(&mut self, attach: bool, backend: &dyn MuxUiBackend) {
        if let Some(dir) = self.director_tab().cloned() {
            if is_tab_alive(&dir) {
                self.select_director(backend);
                if attach && self.active_pane_id.is_some() {
                    self.mode = MuxMode::Attached;
                    self.prefix_active = false;
                }
            } else {
                self.restart_tab_in_place(
                    &dir.id,
                    RestartTabRequest {
                        fresh: false,
                        cols: Some(self.pane_cols),
                        rows: Some(self.pane_rows),
                        ..RestartTabRequest::default()
                    },
                    attach,
                    backend,
                );
            }
            return;
        }
        let req = CreateTabRequest {
            driver: self.mux_config.director.driver,
            cwd: self.default_cwd.to_string_lossy().into_owned(),
            workspace_id: None,
            title: Some("Director".to_owned()),
            model: self.mux_config.director.model.clone(),
            initial_prompt: None,
            role: TabRole::Director,
            is_conductor: true,
            cols: Some(self.pane_cols),
            rows: Some(self.pane_rows),
            notify_tab_id: None,
            resume_session_id: None,
            fresh: false,
            transport: None,
            auto_approve: None,
        };
        match backend.create_tab(req) {
            Ok(tab) => {
                self.upsert_tab(tab);
                self.select_director(backend);
                if attach && self.active_pane_id.is_some() {
                    self.mode = MuxMode::Attached;
                    self.prefix_active = false;
                }
            }
            Err(err) => self.status_notice = Some(err),
        }
    }

    fn select_director(&mut self, backend: &dyn MuxUiBackend) {
        if let Some(pos) = self
            .nav_items
            .iter()
            .position(|e| matches!(e, NavEntry::Director))
        {
            self.selected = pos;
            self.sync_attachment(backend);
        }
    }

    /// Focus (or spawn on demand) the L2 Sub-director for the active workspace.
    pub(crate) fn jump_or_spawn_active_subdirector(
        &mut self,
        attach: bool,
        backend: &dyn MuxUiBackend,
    ) {
        let Some(ws_id) = self
            .active_workspace_id
            .clone()
            .or_else(|| self.workspaces.first().map(|w| w.id.clone()))
        else {
            self.status_notice =
                Some("Create a workspace first (`W`) before launching a Sub-director".to_owned());
            return;
        };
        self.jump_or_spawn_subdirector(&ws_id, attach, backend);
    }

    /// Focus (or spawn/resume on demand) the L2 Sub-director strictly scoped to `workspace_id`.
    pub(crate) fn jump_or_spawn_subdirector(
        &mut self,
        workspace_id: &str,
        attach: bool,
        backend: &dyn MuxUiBackend,
    ) {
        if self.active_workspace_id.as_deref() != Some(workspace_id) {
            self.active_workspace_id = Some(workspace_id.to_owned());
            self.rebuild_nav_preserving_selection();
        }
        if let Some(sd) = self.workspace_subdirector(workspace_id).cloned() {
            if is_tab_alive(&sd) {
                self.select_subdirector(workspace_id, backend);
                if attach && self.active_pane_id.is_some() {
                    self.mode = MuxMode::Attached;
                    self.prefix_active = false;
                }
            } else {
                self.restart_tab_in_place(
                    &sd.id,
                    RestartTabRequest {
                        fresh: false,
                        cols: Some(self.pane_cols),
                        rows: Some(self.pane_rows),
                        ..RestartTabRequest::default()
                    },
                    attach,
                    backend,
                );
            }
            return;
        }
        let (driver, model) = self.effective_subdirector_spec(workspace_id);
        let cwd = self
            .workspaces
            .iter()
            .find(|w| w.id == workspace_id)
            .map_or_else(
                || self.default_cwd.to_string_lossy().into_owned(),
                |w| w.cwd.clone(),
            );
        let req = CreateTabRequest {
            driver,
            cwd,
            workspace_id: Some(workspace_id.to_owned()),
            title: Some("Sub-director".to_owned()),
            model,
            initial_prompt: None,
            role: TabRole::Subdirector,
            is_conductor: false,
            cols: Some(self.pane_cols),
            rows: Some(self.pane_rows),
            notify_tab_id: None,
            resume_session_id: None,
            fresh: false,
            transport: None,
            auto_approve: None,
        };
        match backend.create_tab(req) {
            Ok(tab) => {
                self.upsert_tab(tab);
                self.select_subdirector(workspace_id, backend);
                if attach && self.active_pane_id.is_some() {
                    self.mode = MuxMode::Attached;
                    self.prefix_active = false;
                }
            }
            Err(err) => self.status_notice = Some(err),
        }
    }

    fn select_subdirector(&mut self, workspace_id: &str, backend: &dyn MuxUiBackend) {
        if self.active_workspace_id.as_deref() != Some(workspace_id) {
            self.active_workspace_id = Some(workspace_id.to_owned());
            self.rebuild_nav_preserving_selection();
        }
        if let Some(pos) = self.nav_items.iter().position(
            |e| matches!(e, NavEntry::Subdirector { workspace_id: id } if id == workspace_id),
        ) {
            self.selected = pos;
            self.sync_attachment(backend);
        }
    }

    fn select_tab_by_id(&mut self, tab_id: &str, backend: &dyn MuxUiBackend) {
        if let Some(tab) = self.tabs.iter().find(|t| t.id == tab_id) {
            let role = tab.effective_role();
            if role.is_director() {
                self.select_director(backend);
                return;
            }
            if role.is_subdirector()
                && let Some(ws_id) = tab.workspace_id.clone()
            {
                self.select_subdirector(&ws_id, backend);
                return;
            }
            if let Some(ws_id) = tab.workspace_id.clone()
                && self.active_workspace_id.as_deref() != Some(ws_id.as_str())
            {
                self.active_workspace_id = Some(ws_id);
                self.rebuild_nav_preserving_selection();
            }
        }
        if let Some(pos) = self
            .nav_items
            .iter()
            .position(|e| matches!(e, NavEntry::Tab { tab_id: id } if id == tab_id))
        {
            self.selected = pos;
            self.sync_attachment(backend);
        }
    }
}

/// Return `true` when `tab` is still running (`Starting`, `Idle`, `Working`, or `WaitingInput`).
pub(crate) const fn is_tab_alive(tab: &TabDto) -> bool {
    !matches!(tab.status, TabStatus::Exited | TabStatus::Error)
}

fn sidebar_width_for(term_cols: u16, view: SidebarView) -> u16 {
    match view {
        SidebarView::Full if term_cols >= MIN_WIDTH_FULL_SIDEBAR => SIDEBAR_FULL_WIDTH,
        SidebarView::Compact if term_cols >= MIN_WIDTH_COMPACT_SIDEBAR => SIDEBAR_COMPACT_WIDTH,
        SidebarView::Full | SidebarView::Compact | SidebarView::Hidden => 0,
    }
}

/// Compute `(pane_cols, pane_rows)` inside the fullscreen layout (sidebar + 1 tab bar + 1 footer).
pub(crate) fn compute_pane_size(
    term_cols: u16,
    term_rows: u16,
    sidebar_view: SidebarView,
) -> (u16, u16) {
    let sidebar = sidebar_width_for(term_cols, sidebar_view);
    let cols = term_cols.saturating_sub(sidebar).max(20);
    let rows = term_rows.saturating_sub(2).max(6);
    (cols, rows)
}

/// Compare two workspace directory paths with cross-platform normalization (trimming trailing
/// separators and matching case-insensitively on Windows).
pub(crate) fn paths_match(a: &str, b: &str) -> bool {
    let norm = |raw: &str| {
        let trimmed = raw.trim().trim_end_matches(['/', '\\']);
        #[cfg(windows)]
        {
            trimmed.replace('/', "\\").to_ascii_lowercase()
        }
        #[cfg(not(windows))]
        {
            trimmed.to_owned()
        }
    };
    let na = norm(a);
    let nb = norm(b);
    !na.is_empty() && na == nb
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mux_draw::draw;
    use hrn_edge_ipc::{SubagentStatus, SubagentTier, TabStatus};
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use std::sync::Mutex;

    #[derive(Default)]
    struct FakeBackend {
        attached: Mutex<Vec<String>>,
        detached: Mutex<usize>,
        sent_bytes: Mutex<Vec<(String, Vec<u8>)>>,
        created_tabs: Mutex<Vec<CreateTabRequest>>,
        created_workspaces: Mutex<Vec<CreateWorkspaceRequest>>,
        renamed_tabs: Mutex<Vec<(String, String)>>,
        renamed_workspaces: Mutex<Vec<(String, String)>>,
        closed_tabs: Mutex<Vec<String>>,
        closed_workspaces: Mutex<Vec<String>>,
        restarted_tabs: Mutex<Vec<(String, RestartTabRequest)>>,
        bulk_restarts: Mutex<Vec<RestartTabsRequest>>,
        restart_templates: Mutex<HashMap<String, TabDto>>,
        prompts: Mutex<Vec<(String, String)>>,
        updated_configs: Mutex<Vec<MuxConfigDto>>,
        shutdowns: Mutex<usize>,
    }

    impl MuxUiBackend for FakeBackend {
        fn get_config(&self) -> Result<MuxConfigDto, String> {
            Ok(self
                .updated_configs
                .lock()
                .expect("lock")
                .last()
                .cloned()
                .unwrap_or_default())
        }

        fn update_config(&self, config: MuxConfigDto) -> Result<MuxConfigDto, String> {
            self.updated_configs
                .lock()
                .expect("lock")
                .push(config.clone());
            Ok(config)
        }

        fn list_workspaces(&self) -> Result<Vec<WorkspaceDto>, String> {
            Ok(Vec::new())
        }

        fn create_workspace(&self, req: CreateWorkspaceRequest) -> Result<WorkspaceDto, String> {
            let mut list = self.created_workspaces.lock().expect("lock");
            let idx = list.len() + 1;
            let name = req.name.clone().unwrap_or_else(|| format!("space-{idx}"));
            list.push(req.clone());
            Ok(sample_ws(&format!("ws_{idx}"), idx, &name, &req.cwd))
        }

        fn rename_workspace(
            &self,
            workspace_id: &str,
            name: String,
        ) -> Result<WorkspaceDto, String> {
            self.renamed_workspaces
                .lock()
                .expect("lock")
                .push((workspace_id.to_owned(), name.clone()));
            Ok(sample_ws(workspace_id, 1, &name, "."))
        }

        fn close_workspace(&self, workspace_id: &str) -> Result<(), String> {
            self.closed_workspaces
                .lock()
                .expect("lock")
                .push(workspace_id.to_owned());
            Ok(())
        }

        fn list_tabs(&self) -> Result<Vec<TabDto>, String> {
            Ok(Vec::new())
        }

        fn create_tab(&self, req: CreateTabRequest) -> Result<TabDto, String> {
            let mut created = self.created_tabs.lock().expect("lock");
            let role = req.effective_role();
            let idx = if role.is_director() {
                0
            } else {
                created.len() + 1
            };
            created.push(req.clone());
            Ok(sample_tab_with_role(
                &format!("tab_{idx}"),
                idx,
                req.workspace_id,
                req.driver,
                role,
            ))
        }

        fn rename_tab(&self, tab_id: &str, title: String) -> Result<TabDto, String> {
            self.renamed_tabs
                .lock()
                .expect("lock")
                .push((tab_id.to_owned(), title.clone()));
            let mut tab = sample_tab(
                tab_id,
                1,
                Some("ws_1".to_owned()),
                AgentDriverKind::Shell,
                false,
            );
            tab.title = title;
            Ok(tab)
        }

        fn send_prompt(&self, tab_id: &str, prompt: String) -> Result<(), String> {
            self.prompts
                .lock()
                .expect("lock")
                .push((tab_id.to_owned(), prompt));
            Ok(())
        }

        fn close_tab(&self, tab_id: &str) -> Result<(), String> {
            self.closed_tabs
                .lock()
                .expect("lock")
                .push(tab_id.to_owned());
            Ok(())
        }

        fn restart_tab(&self, tab_id: &str, req: RestartTabRequest) -> Result<TabDto, String> {
            self.restarted_tabs
                .lock()
                .expect("lock")
                .push((tab_id.to_owned(), req.clone()));
            let mut tab = self
                .restart_templates
                .lock()
                .expect("lock")
                .get(tab_id)
                .cloned()
                .unwrap_or_else(|| {
                    let role = if tab_id == "tab_0" {
                        TabRole::Director
                    } else {
                        TabRole::Session
                    };
                    let idx = usize::from(tab_id != "tab_0");
                    sample_tab_with_role(
                        tab_id,
                        idx,
                        (role != TabRole::Director).then(|| "ws_1".to_owned()),
                        req.driver.unwrap_or(AgentDriverKind::Claude),
                        role,
                    )
                });
            tab.pane_id = format!("pane_{tab_id}_r2");
            tab.status = TabStatus::Starting;
            tab.exit_code = None;
            if req.fresh {
                tab.cli_session_id = None;
            }
            Ok(tab)
        }

        fn restart_tabs(
            &self,
            req: RestartTabsRequest,
        ) -> Result<hrn_edge_ipc::RestartTabsResponse, String> {
            self.bulk_restarts.lock().expect("lock").push(req);
            Ok(hrn_edge_ipc::RestartTabsResponse::default())
        }

        fn attach_pane(&self, pane_id: &str, _cols: u16, _rows: u16) -> Result<(), String> {
            self.attached.lock().expect("lock").push(pane_id.to_owned());
            Ok(())
        }

        fn detach_pane(&self) {
            *self.detached.lock().expect("lock") += 1;
        }

        fn send_pty_bytes(&self, pane_id: &str, data: Vec<u8>) -> Result<(), String> {
            self.sent_bytes
                .lock()
                .expect("lock")
                .push((pane_id.to_owned(), data));
            Ok(())
        }

        fn resize_pty(&self, _pane_id: &str, _cols: u16, _rows: u16) -> Result<(), String> {
            Ok(())
        }

        fn sub_result(&self, tab_id: &str, sub_id: &str) -> Result<SubResultDto, String> {
            Ok(SubResultDto {
                subagent: sample_sub(tab_id, sub_id, None, SubagentTier::TierA),
                artifact_content: Some("# Done\nAll clean".to_owned()),
            })
        }

        fn shutdown_daemon(&self) -> Result<(), String> {
            *self.shutdowns.lock().expect("lock") += 1;
            Ok(())
        }
    }

    fn sample_ws(id: &str, index: usize, name: &str, cwd: &str) -> WorkspaceDto {
        WorkspaceDto {
            id: id.to_owned(),
            index,
            name: name.to_owned(),
            cwd: cwd.to_owned(),
            git_branch: Some("main".to_owned()),
            created_at_ms: 0,
            updated_at_ms: 0,
        }
    }

    fn sample_tab(
        id: &str,
        index: usize,
        workspace_id: Option<String>,
        driver: AgentDriverKind,
        is_conductor: bool,
    ) -> TabDto {
        sample_tab_with_role(
            id,
            index,
            workspace_id,
            driver,
            if is_conductor {
                TabRole::Director
            } else {
                TabRole::Session
            },
        )
    }

    fn sample_tab_with_role(
        id: &str,
        index: usize,
        workspace_id: Option<String>,
        driver: AgentDriverKind,
        role: TabRole,
    ) -> TabDto {
        TabDto {
            id: id.to_owned(),
            index,
            workspace_id,
            pane_id: format!("pane_{id}"),
            driver,
            transport: hrn_edge_ipc::TabTransport::Pty,
            title: match role {
                TabRole::Director => "Director".to_owned(),
                TabRole::Subdirector => "Sub-director".to_owned(),
                TabRole::Session => driver.as_str().to_owned(),
            },
            cwd: ".".to_owned(),
            model: None,
            status: TabStatus::Idle,
            role,
            is_conductor: role.is_director(),
            cols: 90,
            rows: 30,
            created_at_ms: 0,
            updated_at_ms: 0,
            cli_session_id: None,
            transcript_path: None,
            last_message: None,
            exit_code: None,
            turn_done_at_ms: None,
            chat_history: Vec::new(),
            capabilities: None,
            last_seq: 0,
            pending_approvals: 0,
            attention: hrn_edge_ipc::TabAttention::None,
            subagents: Vec::new(),
            queued_prompts: Vec::new(),
        }
    }

    fn sample_sub(
        tab_id: &str,
        sub_id: &str,
        pane_id: Option<String>,
        tier: SubagentTier,
    ) -> SubagentPaneDto {
        SubagentPaneDto {
            id: sub_id.to_owned(),
            tab_id: tab_id.to_owned(),
            pane_id,
            role: "scout".to_owned(),
            runtime: "hrn".to_owned(),
            model: None,
            tier,
            status: SubagentStatus::Completed,
            worktree_path: None,
            patch_path: None,
            branch: None,
            prompt_preview: "scan".to_owned(),
            summary: Some("ok".to_owned()),
            artifact_path: None,
            error: None,
            started_at_ms: 0,
            finished_at_ms: Some(10),
        }
    }

    fn key_ev(code: KeyCode, mods: KeyModifiers) -> Event {
        Event::Key(KeyEvent::new(code, mods))
    }

    #[test]
    fn quick_shell_prefix_mode_and_workspace_grouping_work() {
        let backend = FakeBackend::default();
        let mut state = MuxAppState::new(PathBuf::from("/proj/harness"), 120, 40);
        state.apply_update(
            MuxUiUpdate::WorkspacesSnapshot(vec![
                sample_ws("ws_1", 1, "harness", "/proj/harness"),
                sample_ws("ws_2", 2, "assistant", "/proj/assistant"),
            ]),
            &backend,
        );

        // Press `t` in Nav -> spawns a Shell tab inside ws_1 and attaches.
        state.handle_terminal_event(
            key_ev(KeyCode::Char('t'), KeyModifiers::NONE),
            120,
            40,
            &backend,
        );
        assert_eq!(state.mode, MuxMode::Attached);
        assert_eq!(state.active_pane_id.as_deref(), Some("pane_tab_1"));
        assert_eq!(
            backend.created_tabs.lock().expect("lock")[0].driver,
            AgentDriverKind::Shell
        );
        assert_eq!(
            backend.created_tabs.lock().expect("lock")[0]
                .workspace_id
                .as_deref(),
            Some("ws_1")
        );

        // `Ctrl+b` arms prefix; `t` spawns a second Shell tab in ws_1.
        state.handle_terminal_event(
            key_ev(KeyCode::Char('b'), KeyModifiers::CONTROL),
            120,
            40,
            &backend,
        );
        assert!(state.prefix_active);
        state.handle_terminal_event(
            key_ev(KeyCode::Char('t'), KeyModifiers::NONE),
            120,
            40,
            &backend,
        );
        assert!(!state.prefix_active);
        assert_eq!(state.active_pane_id.as_deref(), Some("pane_tab_2"));

        // `Ctrl+b [` cycles back to tab_1 while staying Attached.
        state.handle_terminal_event(
            key_ev(KeyCode::Char('b'), KeyModifiers::CONTROL),
            120,
            40,
            &backend,
        );
        state.handle_terminal_event(
            key_ev(KeyCode::Char('['), KeyModifiers::NONE),
            120,
            40,
            &backend,
        );
        assert_eq!(state.active_pane_id.as_deref(), Some("pane_tab_1"));
        assert_eq!(state.mode, MuxMode::Attached);

        // `Ctrl+b Ctrl+b` forwards literal 0x02 byte to PTY.
        state.handle_terminal_event(
            key_ev(KeyCode::Char('b'), KeyModifiers::CONTROL),
            120,
            40,
            &backend,
        );
        state.handle_terminal_event(
            key_ev(KeyCode::Char('b'), KeyModifiers::CONTROL),
            120,
            40,
            &backend,
        );
        assert_eq!(
            backend.sent_bytes.lock().expect("lock").last(),
            Some(&("pane_tab_1".to_owned(), vec![0x02]))
        );

        // `Ctrl+b q` detaches cleanly.
        state.handle_terminal_event(
            key_ev(KeyCode::Char('b'), KeyModifiers::CONTROL),
            120,
            40,
            &backend,
        );
        state.handle_terminal_event(
            key_ev(KeyCode::Char('q'), KeyModifiers::NONE),
            120,
            40,
            &backend,
        );
        assert_eq!(state.exit_action, Some(MuxExitAction::Detached));
    }

    #[test]
    fn mouse_click_switches_workspaces_tabs_and_mode_pill() {
        let backend = FakeBackend::default();
        let mut state = MuxAppState::new(PathBuf::from("/proj/harness"), 120, 36);
        state.apply_update(
            MuxUiUpdate::WorkspacesSnapshot(vec![
                sample_ws("ws_1", 1, "harness", "/proj/harness"),
                sample_ws("ws_2", 2, "assistant", "/proj/assistant"),
            ]),
            &backend,
        );
        state.apply_update(
            MuxUiUpdate::TabsSnapshot(vec![
                sample_tab(
                    "tab_1",
                    1,
                    Some("ws_1".to_owned()),
                    AgentDriverKind::Shell,
                    false,
                ),
                sample_tab(
                    "tab_2",
                    2,
                    Some("ws_2".to_owned()),
                    AgentDriverKind::Claude,
                    false,
                ),
            ]),
            &backend,
        );

        let mut term = Terminal::new(TestBackend::new(120, 36)).expect("term");
        term.draw(|f| draw(f, &mut state)).expect("draw");

        // Click workspace 2 in the sidebar -> switches active workspace and immediately attaches tab_2!
        let ws2_rect = state
            .hit_map
            .workspace_rects
            .iter()
            .find_map(|(r, id)| (id == "ws_2").then_some(*r))
            .expect("ws_2 hit rect");
        state.handle_terminal_event(
            Event::Mouse(MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: ws2_rect.x + 1,
                row: ws2_rect.y,
                modifiers: KeyModifiers::NONE,
            }),
            120,
            36,
            &backend,
        );
        assert_eq!(state.active_workspace_id.as_deref(), Some("ws_2"));
        assert_eq!(state.active_pane_id.as_deref(), Some("pane_tab_2"));
        assert_eq!(state.mode, MuxMode::Attached);

        // Redraw so the mode pill updates from MONITOR to PTY, then click mode pill -> Attached -> Nav -> Attached.
        term.draw(|f| draw(f, &mut state)).expect("draw");
        let pill = state.hit_map.mode_pill_rect.expect("mode pill rect");
        state.handle_terminal_event(
            Event::Mouse(MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: pill.x + 1,
                row: pill.y,
                modifiers: KeyModifiers::NONE,
            }),
            120,
            36,
            &backend,
        );
        assert_eq!(state.mode, MuxMode::Nav);

        state.handle_terminal_event(
            Event::Mouse(MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: pill.x + 1,
                row: pill.y,
                modifiers: KeyModifiers::NONE,
            }),
            120,
            36,
            &backend,
        );
        assert_eq!(state.mode, MuxMode::Attached);
    }

    #[test]
    fn hrn_first_defaults_quick_hrn_and_initial_attach_work() {
        let backend = FakeBackend::default();
        let mut state = MuxAppState::new(PathBuf::from("/proj/assistant"), 120, 40);
        state.apply_update(
            MuxUiUpdate::WorkspacesSnapshot(vec![
                sample_ws("ws_1", 1, "harness", "/proj/harness"),
                sample_ws("ws_2", 2, "assistant", "/proj/assistant"),
            ]),
            &backend,
        );
        state.apply_update(
            MuxUiUpdate::TabsSnapshot(vec![
                sample_tab(
                    "tab_1",
                    1,
                    Some("ws_1".to_owned()),
                    AgentDriverKind::Hrn,
                    false,
                ),
                sample_tab(
                    "tab_2",
                    2,
                    Some("ws_2".to_owned()),
                    AgentDriverKind::Hrn,
                    false,
                ),
            ]),
            &backend,
        );
        state.focus_workspace_for_cwd();
        state.attach_most_recent_session(&backend);
        assert_eq!(state.active_workspace_id.as_deref(), Some("ws_2"));
        assert_eq!(state.active_pane_id.as_deref(), Some("pane_tab_2"));
        assert_eq!(state.mode, MuxMode::Attached);

        // `Ctrl+b a` quick-spawns an `hrn` session in active workspace `ws_2`.
        state.handle_terminal_event(
            key_ev(KeyCode::Char('b'), KeyModifiers::CONTROL),
            120,
            40,
            &backend,
        );
        state.handle_terminal_event(
            key_ev(KeyCode::Char('a'), KeyModifiers::NONE),
            120,
            40,
            &backend,
        );
        assert_eq!(
            backend.created_tabs.lock().expect("lock")[0].driver,
            AgentDriverKind::Hrn
        );
        assert_eq!(
            backend.created_tabs.lock().expect("lock")[0]
                .workspace_id
                .as_deref(),
            Some("ws_2")
        );

        // New Session and New Workspace modals both default to `hrn`.
        assert_eq!(
            NewTabForm::new("/proj", None, None, AgentDriverKind::Hrn).driver(),
            AgentDriverKind::Hrn
        );
        assert_eq!(
            NewWorkspaceForm::new("/proj", AgentDriverKind::Hrn).initial_driver(),
            Some(AgentDriverKind::Hrn)
        );
    }

    #[test]
    fn rename_sidebar_cycling_director_and_subdirector_launch_work() {
        let backend = FakeBackend::default();
        let mut state = MuxAppState::new(PathBuf::from("/proj"), 120, 40);
        state.apply_update(
            MuxUiUpdate::WorkspacesSnapshot(vec![sample_ws("ws_1", 1, "proj", "/proj")]),
            &backend,
        );

        // Focus workspace row before pressing `r` -> rename modal -> append "-v2" -> Enter.
        state.activate_workspace("ws_1", false, &backend);
        state.handle_terminal_event(
            key_ev(KeyCode::Char('r'), KeyModifiers::NONE),
            120,
            40,
            &backend,
        );
        assert!(matches!(state.modal, Some(MuxModal::Rename { .. })));
        for c in "-v2".chars() {
            state.handle_terminal_event(
                key_ev(KeyCode::Char(c), KeyModifiers::NONE),
                120,
                40,
                &backend,
            );
        }
        state.handle_terminal_event(
            key_ev(KeyCode::Enter, KeyModifiers::NONE),
            120,
            40,
            &backend,
        );
        assert_eq!(
            backend.renamed_workspaces.lock().expect("lock").as_slice(),
            &[("ws_1".to_owned(), "proj-v2".to_owned())]
        );

        // Press `b` cycles Full -> Compact -> Hidden -> Full.
        assert_eq!(state.sidebar_view, SidebarView::Full);
        state.handle_terminal_event(
            key_ev(KeyCode::Char('b'), KeyModifiers::NONE),
            120,
            40,
            &backend,
        );
        assert_eq!(state.sidebar_view, SidebarView::Compact);
        assert_eq!(state.pane_cols, 120 - SIDEBAR_COMPACT_WIDTH);
        state.handle_terminal_event(
            key_ev(KeyCode::Char('b'), KeyModifiers::NONE),
            120,
            40,
            &backend,
        );
        assert_eq!(state.sidebar_view, SidebarView::Hidden);
        assert_eq!(state.pane_cols, 120);
        state.handle_terminal_event(
            key_ev(KeyCode::Char('b'), KeyModifiers::NONE),
            120,
            40,
            &backend,
        );
        assert_eq!(state.sidebar_view, SidebarView::Full);

        // Press `d` spawns L3 Global Director and attaches.
        state.handle_terminal_event(
            key_ev(KeyCode::Char('d'), KeyModifiers::NONE),
            120,
            40,
            &backend,
        );
        assert!(state.director_tab().is_some());
        assert_eq!(state.active_pane_id.as_deref(), Some("pane_tab_0"));
        assert_eq!(state.mode, MuxMode::Attached);

        // `Ctrl+b m` returns to Monitor Dashboard and detaches PTY.
        state.handle_terminal_event(
            key_ev(KeyCode::Char('b'), KeyModifiers::CONTROL),
            120,
            40,
            &backend,
        );
        state.handle_terminal_event(
            key_ev(KeyCode::Char('m'), KeyModifiers::NONE),
            120,
            40,
            &backend,
        );
        assert!(state.is_monitor_selected());
        assert_eq!(state.active_pane_id, None);
        assert_eq!(state.mode, MuxMode::Nav);

        // Press `s` spawns L2 Sub-director scoped to `ws_1` and attaches.
        state.handle_terminal_event(
            key_ev(KeyCode::Char('s'), KeyModifiers::NONE),
            120,
            40,
            &backend,
        );
        let subdir = state
            .workspace_subdirector("ws_1")
            .expect("sub-director spawned");
        assert_eq!(subdir.effective_role(), TabRole::Subdirector);
        assert_eq!(subdir.workspace_id.as_deref(), Some("ws_1"));
        assert_eq!(state.mode, MuxMode::Attached);
    }

    #[test]
    fn setup_wizard_saves_config_and_monitor_dashboard_click_starts_director() {
        let backend = FakeBackend::default();
        let mut state = MuxAppState::new(PathBuf::from("/proj"), 120, 40);
        state.apply_update(
            MuxUiUpdate::WorkspacesSnapshot(vec![sample_ws("ws_1", 1, "proj", "/proj")]),
            &backend,
        );
        state.open_daemon_config_modal(true);
        assert!(matches!(
            state.modal,
            Some(MuxModal::DaemonConfig(ref f)) if f.is_wizard
        ));

        // Step Director driver right (Hrn -> Claude) and press Enter to save.
        state.handle_terminal_event(
            key_ev(KeyCode::Right, KeyModifiers::NONE),
            120,
            40,
            &backend,
        );
        state.handle_terminal_event(
            key_ev(KeyCode::Enter, KeyModifiers::NONE),
            120,
            40,
            &backend,
        );
        assert!(state.modal.is_none());
        assert!(state.mux_config.configured);
        assert_eq!(state.mux_config.director.driver, AgentDriverKind::Claude);
        assert_eq!(backend.updated_configs.lock().expect("lock").len(), 1);

        // Render Monitor Dashboard and click its Director Start/Attach button.
        assert!(state.is_monitor_selected());
        let mut term = Terminal::new(TestBackend::new(120, 40)).expect("term");
        term.draw(|f| draw(f, &mut state)).expect("draw");
        let director_btn = state
            .hit_map
            .monitor_hits
            .iter()
            .find_map(|(r, t)| matches!(t, MonitorHitTarget::StartOrAttachDirector).then_some(*r))
            .expect("monitor director hit rect");
        state.handle_terminal_event(
            Event::Mouse(MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: director_btn.x + 1,
                row: director_btn.y,
                modifiers: KeyModifiers::NONE,
            }),
            120,
            40,
            &backend,
        );
        let dir = state.director_tab().expect("director created");
        assert_eq!(dir.driver, AgentDriverKind::Claude);
        assert_eq!(state.mode, MuxMode::Attached);
    }

    #[test]
    fn tier_a_subagent_detaches_pty_and_loads_artifact() {
        let backend = FakeBackend::default();
        let mut state = MuxAppState::new(PathBuf::from("/proj"), 120, 40);
        let mut t1 = sample_tab(
            "tab_1",
            1,
            Some("ws_1".to_owned()),
            AgentDriverKind::Hrn,
            false,
        );
        t1.subagents = vec![sample_sub("tab_1", "sub_01", None, SubagentTier::TierA)];
        state.apply_update(
            MuxUiUpdate::WorkspacesSnapshot(vec![sample_ws("ws_1", 1, "proj", "/proj")]),
            &backend,
        );
        state.apply_update(MuxUiUpdate::TabsSnapshot(vec![t1]), &backend);
        state.select_tab_by_id("tab_1", &backend);
        assert_eq!(state.active_pane_id.as_deref(), Some("pane_tab_1"));

        // Move down onto sub_01 -> detaches PTY and loads artifact.
        state.handle_terminal_event(
            key_ev(KeyCode::Char('j'), KeyModifiers::NONE),
            120,
            40,
            &backend,
        );
        assert_eq!(state.active_pane_id, None);
        assert!(
            state
                .inspected_sub_result
                .as_ref()
                .and_then(|r| r.artifact_content.as_deref())
                .is_some_and(|s| s.contains("All clean"))
        );
    }

    #[test]
    fn mouse_wheel_forwards_sgr_when_child_enables_mouse_mode() {
        let backend = FakeBackend::default();
        let mut state = MuxAppState::new(PathBuf::from("/proj"), 120, 36);
        state.apply_update(
            MuxUiUpdate::WorkspacesSnapshot(vec![sample_ws("ws_1", 1, "proj", "/proj")]),
            &backend,
        );
        state.apply_update(
            MuxUiUpdate::TabsSnapshot(vec![sample_tab(
                "tab_1",
                1,
                Some("ws_1".to_owned()),
                AgentDriverKind::Claude,
                false,
            )]),
            &backend,
        );
        state.select_tab_by_id("tab_1", &backend);
        let mut term = Terminal::new(TestBackend::new(120, 36)).expect("term");
        term.draw(|f| draw(f, &mut state)).expect("draw");
        let pane_rect = state.hit_map.main_pane_rect;

        // Simulate Claude Code fullscreen enabling SGR any-motion mouse tracking (?1003h ?1006h).
        state.apply_update(
            MuxUiUpdate::PtyReset {
                pane_id: "pane_tab_1".to_owned(),
                cols: pane_rect.width,
                rows: pane_rect.height,
                initial_state: b"\x1b[?1049h\x1b[?1003h\x1b[?1006hClaude Fullscreen".to_vec(),
            },
            &backend,
        );

        let col = pane_rect.x + 9;
        let row = pane_rect.y + 4;
        state.handle_terminal_event(
            Event::Mouse(MouseEvent {
                kind: MouseEventKind::ScrollUp,
                column: col,
                row,
                modifiers: KeyModifiers::NONE,
            }),
            120,
            36,
            &backend,
        );
        state.handle_terminal_event(
            Event::Mouse(MouseEvent {
                kind: MouseEventKind::ScrollDown,
                column: col,
                row,
                modifiers: KeyModifiers::NONE,
            }),
            120,
            36,
            &backend,
        );
        let sent = backend.sent_bytes.lock().expect("lock").clone();
        assert_eq!(sent.len(), 2);
        assert_eq!(
            sent[0],
            ("pane_tab_1".to_owned(), b"\x1b[<64;10;5M".to_vec())
        );
        assert_eq!(
            sent[1],
            ("pane_tab_1".to_owned(), b"\x1b[<65;10;5M".to_vec())
        );
    }

    #[test]
    fn mouse_wheel_scrolls_primary_vt100_scrollback_and_alt_screen_arrows() {
        use std::fmt::Write as _;
        let backend = FakeBackend::default();
        let mut state = MuxAppState::new(PathBuf::from("/proj"), 100, 20);
        state.apply_update(
            MuxUiUpdate::WorkspacesSnapshot(vec![sample_ws("ws_1", 1, "proj", "/proj")]),
            &backend,
        );
        state.apply_update(
            MuxUiUpdate::TabsSnapshot(vec![sample_tab(
                "tab_1",
                1,
                Some("ws_1".to_owned()),
                AgentDriverKind::Shell,
                false,
            )]),
            &backend,
        );
        state.select_tab_by_id("tab_1", &backend);
        state.mode = MuxMode::Attached;
        let mut term = Terminal::new(TestBackend::new(100, 20)).expect("term");
        term.draw(|f| draw(f, &mut state)).expect("draw");
        let pane_rect = state.hit_map.main_pane_rect;

        // Feed 60 lines into primary screen so scrollback has plenty of history.
        let mut out = String::new();
        for i in 1..=60 {
            let _ = write!(out, "history-line-{i:02}\r\n");
        }
        state.apply_update(
            MuxUiUpdate::PtyBytes {
                pane_id: "pane_tab_1".to_owned(),
                bytes: out.into_bytes(),
            },
            &backend,
        );
        assert_eq!(state.parser.screen().scrollback(), 0);

        // Scroll up with mouse wheel -> local vt100 scrollback moves up 3 lines, no PTY bytes sent.
        let dirty = state.handle_terminal_event(
            Event::Mouse(MouseEvent {
                kind: MouseEventKind::ScrollUp,
                column: pane_rect.x + 2,
                row: pane_rect.y + 2,
                modifiers: KeyModifiers::NONE,
            }),
            100,
            20,
            &backend,
        );
        assert!(dirty);
        assert_eq!(state.parser.screen().scrollback(), 3);
        assert!(backend.sent_bytes.lock().expect("lock").is_empty());

        // Shift+PageUp scrolls further up past viewport height (regression check for vt100 0.16 fix).
        state.handle_terminal_event(
            key_ev(KeyCode::PageUp, KeyModifiers::SHIFT),
            100,
            20,
            &backend,
        );
        assert!(state.parser.screen().scrollback() > 10);
        term.draw(|f| draw(f, &mut state)).expect("draw scrolled");

        // Typing a character snaps scrollback back to 0 and forwards the char to PTY.
        let dirty = state.handle_terminal_event(
            key_ev(KeyCode::Char('x'), KeyModifiers::NONE),
            100,
            20,
            &backend,
        );
        assert!(dirty);
        assert_eq!(state.parser.screen().scrollback(), 0);
        assert_eq!(
            backend.sent_bytes.lock().expect("lock").as_slice(),
            &[("pane_tab_1".to_owned(), b"x".to_vec())]
        );

        // On alternate screen without mouse mode (e.g. `less`), wheel forwards Up/Down arrows.
        backend.sent_bytes.lock().expect("lock").clear();
        state.apply_update(
            MuxUiUpdate::PtyBytes {
                pane_id: "pane_tab_1".to_owned(),
                bytes: b"\x1b[?1049h\x1b[?1hALT".to_vec(),
            },
            &backend,
        );
        state.handle_terminal_event(
            Event::Mouse(MouseEvent {
                kind: MouseEventKind::ScrollUp,
                column: pane_rect.x + 2,
                row: pane_rect.y + 2,
                modifiers: KeyModifiers::NONE,
            }),
            100,
            20,
            &backend,
        );
        assert_eq!(
            backend.sent_bytes.lock().expect("lock").as_slice(),
            &[("pane_tab_1".to_owned(), b"\x1bOA\x1bOA\x1bOA".to_vec())]
        );
    }

    #[test]
    fn monitor_scroll_clamps_to_rendered_max_scroll() {
        let backend = FakeBackend::default();
        let mut state = MuxAppState::new(PathBuf::from("/proj"), 100, 30);
        state.apply_update(
            MuxUiUpdate::WorkspacesSnapshot(vec![sample_ws("ws_1", 1, "proj", "/proj")]),
            &backend,
        );
        assert!(state.is_monitor_selected());
        let mut term = Terminal::new(TestBackend::new(100, 30)).expect("term");
        term.draw(|f| draw(f, &mut state)).expect("draw");
        let max_scroll = state.hit_map.monitor_max_scroll;

        for _ in 0..20 {
            state.handle_terminal_event(
                Event::Mouse(MouseEvent {
                    kind: MouseEventKind::ScrollDown,
                    column: 50,
                    row: 10,
                    modifiers: KeyModifiers::NONE,
                }),
                100,
                30,
                &backend,
            );
        }
        assert_eq!(state.monitor_scroll, max_scroll);
    }

    #[test]
    fn daemon_reconnected_resets_active_pane_and_reattaches_reused_pane_id() {
        let backend = FakeBackend::default();
        let mut state = MuxAppState::new(PathBuf::from("/proj"), 100, 30);
        state.apply_update(
            MuxUiUpdate::TabsSnapshot(vec![sample_tab(
                "tab_0",
                0,
                None,
                AgentDriverKind::Hrn,
                true,
            )]),
            &backend,
        );
        state.select_director(&backend);
        state.mode = MuxMode::Attached;
        state.apply_update(
            MuxUiUpdate::PtyBytes {
                pane_id: "pane_tab_0".to_owned(),
                bytes: b"OLD_DAEMON_OUTPUT\r\n".to_vec(),
            },
            &backend,
        );
        assert_eq!(state.active_pane_id.as_deref(), Some("pane_tab_0"));
        assert!(
            state
                .parser
                .screen()
                .contents()
                .contains("OLD_DAEMON_OUTPUT")
        );
        backend.attached.lock().expect("lock").clear();

        let detaches_before = *backend.detached.lock().expect("lock");
        state.apply_update(
            MuxUiUpdate::DaemonReconnected {
                notice: "Reconnected to hrn daemon (127.0.0.1:55555)".to_owned(),
            },
            &backend,
        );
        assert_eq!(state.active_pane_id, None);
        assert_eq!(state.mode, MuxMode::Nav);
        assert!(*backend.detached.lock().expect("lock") > detaches_before);
        assert!(
            !state
                .parser
                .screen()
                .contents()
                .contains("OLD_DAEMON_OUTPUT")
        );
        assert_eq!(
            state.status_notice.as_deref(),
            Some("Reconnected to hrn daemon (127.0.0.1:55555)")
        );

        // Restarted daemon reuses the exact same `pane_tab_0` identifier — TUI must re-attach.
        state.apply_update(
            MuxUiUpdate::TabsSnapshot(vec![sample_tab(
                "tab_0",
                0,
                None,
                AgentDriverKind::Hrn,
                true,
            )]),
            &backend,
        );
        assert_eq!(state.active_pane_id.as_deref(), Some("pane_tab_0"));
        assert_eq!(
            backend.attached.lock().expect("lock").as_slice(),
            &["pane_tab_0".to_owned()]
        );
    }

    fn send_key(state: &mut MuxAppState, code: KeyCode, mods: KeyModifiers, backend: &FakeBackend) {
        state.handle_terminal_event(key_ev(code, mods), 120, 40, backend);
    }

    #[test]
    fn close_confirm_protects_all_live_agent_tabs() {
        let backend = FakeBackend::default();
        let mut state = MuxAppState::new(PathBuf::from("/proj"), 120, 40);
        let live_dir =
            sample_tab_with_role("tab_0", 0, None, AgentDriverKind::Agy, TabRole::Director);
        let live_sd = sample_tab_with_role(
            "tab_1",
            1,
            Some("ws_1".to_owned()),
            AgentDriverKind::Claude,
            TabRole::Subdirector,
        );
        let mut live_sess = sample_tab_with_role(
            "tab_2",
            2,
            Some("ws_1".to_owned()),
            AgentDriverKind::Agy,
            TabRole::Session,
        );
        live_sess.status = TabStatus::Working;

        state.apply_update(
            MuxUiUpdate::WorkspacesSnapshot(vec![sample_ws("ws_1", 1, "proj", "/proj")]),
            &backend,
        );
        state.apply_update(
            MuxUiUpdate::TabsSnapshot(vec![live_dir, live_sd, live_sess]),
            &backend,
        );

        // Live Director requires confirmation; Esc cancels; `y` closes.
        state.select_director(&backend);
        send_key(&mut state, KeyCode::Char('x'), KeyModifiers::NONE, &backend);
        assert!(matches!(
            state.modal,
            Some(MuxModal::ConfirmCloseTab { ref tab_id, role: TabRole::Director, .. }) if tab_id == "tab_0"
        ));
        assert!(backend.closed_tabs.lock().expect("lock").is_empty());
        send_key(&mut state, KeyCode::Esc, KeyModifiers::NONE, &backend);
        assert!(state.modal.is_none());
        send_key(&mut state, KeyCode::Char('x'), KeyModifiers::NONE, &backend);
        send_key(&mut state, KeyCode::Char('y'), KeyModifiers::NONE, &backend);
        assert_eq!(
            backend.closed_tabs.lock().expect("lock").as_slice(),
            &["tab_0"]
        );
        backend.closed_tabs.lock().expect("lock").clear();

        // Live Sub-director requires confirmation.
        state.select_subdirector("ws_1", &backend);
        send_key(&mut state, KeyCode::Char('x'), KeyModifiers::NONE, &backend);
        assert!(matches!(
            state.modal,
            Some(MuxModal::ConfirmCloseTab { ref tab_id, role: TabRole::Subdirector, .. }) if tab_id == "tab_1"
        ));
        send_key(&mut state, KeyCode::Enter, KeyModifiers::NONE, &backend);
        assert_eq!(
            backend.closed_tabs.lock().expect("lock").as_slice(),
            &["tab_1"]
        );
        backend.closed_tabs.lock().expect("lock").clear();

        // Live L1 Agent Session requires confirmation.
        state.select_tab_by_id("tab_2", &backend);
        send_key(&mut state, KeyCode::Char('x'), KeyModifiers::NONE, &backend);
        assert!(matches!(
            state.modal,
            Some(MuxModal::ConfirmCloseTab { ref tab_id, role: TabRole::Session, .. }) if tab_id == "tab_2"
        ));
        send_key(&mut state, KeyCode::Esc, KeyModifiers::NONE, &backend);
        assert!(backend.closed_tabs.lock().expect("lock").is_empty());
    }

    #[test]
    fn close_skips_confirm_for_exited_shell_and_ignores_subagents() {
        let backend = FakeBackend::default();
        let mut state = MuxAppState::new(PathBuf::from("/proj"), 120, 40);
        let mut live_sess = sample_tab_with_role(
            "tab_2",
            2,
            Some("ws_1".to_owned()),
            AgentDriverKind::Agy,
            TabRole::Session,
        );
        live_sess
            .subagents
            .push(sample_sub("tab_2", "sub_01", None, SubagentTier::TierA));
        let mut exited_sess = sample_tab_with_role(
            "tab_3",
            3,
            Some("ws_1".to_owned()),
            AgentDriverKind::Claude,
            TabRole::Session,
        );
        exited_sess.status = TabStatus::Exited;
        let live_shell = sample_tab_with_role(
            "tab_4",
            4,
            Some("ws_1".to_owned()),
            AgentDriverKind::Shell,
            TabRole::Session,
        );

        state.apply_update(
            MuxUiUpdate::WorkspacesSnapshot(vec![sample_ws("ws_1", 1, "proj", "/proj")]),
            &backend,
        );
        state.apply_update(
            MuxUiUpdate::TabsSnapshot(vec![live_sess, exited_sess, live_shell]),
            &backend,
        );

        // Selecting a Subagent entry and pressing `x` does NOT close the parent tab.
        let sub_pos = state
            .nav_items
            .iter()
            .position(|e| matches!(e, NavEntry::Subagent { tab_id, sub_id } if tab_id == "tab_2" && sub_id == "sub_01"))
            .expect("subagent nav entry");
        state.selected = sub_pos;
        send_key(&mut state, KeyCode::Char('x'), KeyModifiers::NONE, &backend);
        assert!(state.modal.is_none());
        assert!(backend.closed_tabs.lock().expect("lock").is_empty());

        // Exited agent session closes immediately without modal.
        state.select_tab_by_id("tab_3", &backend);
        send_key(&mut state, KeyCode::Char('x'), KeyModifiers::NONE, &backend);
        assert!(state.modal.is_none());
        assert_eq!(
            backend.closed_tabs.lock().expect("lock").as_slice(),
            &["tab_3"]
        );
        backend.closed_tabs.lock().expect("lock").clear();

        // Live Shell tab closes immediately without modal.
        state.select_tab_by_id("tab_4", &backend);
        send_key(&mut state, KeyCode::Char('x'), KeyModifiers::NONE, &backend);
        assert!(state.modal.is_none());
        assert_eq!(
            backend.closed_tabs.lock().expect("lock").as_slice(),
            &["tab_4"]
        );
    }

    #[test]
    fn exited_director_and_subdirector_resume_while_exited_session_enter_is_view_only() {
        let backend = FakeBackend::default();
        let mut state = MuxAppState::new(PathBuf::from("/proj"), 120, 40);
        let mut dead_dir =
            sample_tab_with_role("tab_0", 0, None, AgentDriverKind::Agy, TabRole::Director);
        dead_dir.status = TabStatus::Exited;
        dead_dir.cli_session_id = Some("11111111-2222-3333-4444-555555555555".to_owned());
        let mut dead_sd = sample_tab_with_role(
            "tab_5",
            5,
            Some("ws_1".to_owned()),
            AgentDriverKind::Claude,
            TabRole::Subdirector,
        );
        dead_sd.status = TabStatus::Exited;
        dead_sd.cli_session_id = Some("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned());
        let mut dead_sess = sample_tab_with_role(
            "tab_2",
            2,
            Some("ws_1".to_owned()),
            AgentDriverKind::Claude,
            TabRole::Session,
        );
        dead_sess.status = TabStatus::Exited;
        dead_sess.cli_session_id = Some("bbbbbbbb-cccc-dddd-eeee-ffffffffffff".to_owned());

        {
            let mut templates = backend.restart_templates.lock().expect("lock");
            templates.insert("tab_0".to_owned(), dead_dir.clone());
            templates.insert("tab_5".to_owned(), dead_sd.clone());
            templates.insert("tab_2".to_owned(), dead_sess.clone());
        }
        state.apply_update(
            MuxUiUpdate::WorkspacesSnapshot(vec![sample_ws("ws_1", 1, "proj", "/proj")]),
            &backend,
        );
        state.apply_update(
            MuxUiUpdate::TabsSnapshot(vec![dead_dir, dead_sd, dead_sess]),
            &backend,
        );

        // Regular Exited session: Enter is view-only (stays in Nav, no restart, hints [R] resume).
        state.select_tab_by_id("tab_2", &backend);
        send_key(&mut state, KeyCode::Enter, KeyModifiers::NONE, &backend);
        assert_eq!(state.mode, MuxMode::Nav);
        assert!(backend.restarted_tabs.lock().expect("lock").is_empty());
        assert!(
            state
                .status_notice
                .as_deref()
                .is_some_and(|n| n.contains("[R] resume"))
        );

        // Explicit `R` on Exited session restarts it with fresh=false and attaches to new pane.
        send_key(
            &mut state,
            KeyCode::Char('R'),
            KeyModifiers::SHIFT,
            &backend,
        );
        assert_eq!(state.mode, MuxMode::Attached);
        assert_eq!(state.active_pane_id.as_deref(), Some("pane_tab_2_r2"));
        {
            let restarted = backend.restarted_tabs.lock().expect("lock");
            assert_eq!(restarted.len(), 1);
            assert_eq!(restarted[0].0, "tab_2");
            assert!(!restarted[0].1.fresh);
        }
        backend.restarted_tabs.lock().expect("lock").clear();

        // Exited Director: `d` resumes in place and attaches to new pane.
        state.mode = MuxMode::Nav;
        send_key(&mut state, KeyCode::Char('d'), KeyModifiers::NONE, &backend);
        assert_eq!(state.mode, MuxMode::Attached);
        assert_eq!(state.active_pane_id.as_deref(), Some("pane_tab_0_r2"));
        {
            let restarted = backend.restarted_tabs.lock().expect("lock");
            assert_eq!(restarted.len(), 1);
            assert_eq!(restarted[0].0, "tab_0");
            assert!(!restarted[0].1.fresh);
        }
        backend.restarted_tabs.lock().expect("lock").clear();

        // Exited Sub-director: `s` resumes in place and attaches to new pane.
        state.mode = MuxMode::Nav;
        send_key(&mut state, KeyCode::Char('s'), KeyModifiers::NONE, &backend);
        assert_eq!(state.mode, MuxMode::Attached);
        assert_eq!(state.active_pane_id.as_deref(), Some("pane_tab_5_r2"));
        {
            let restarted = backend.restarted_tabs.lock().expect("lock");
            assert_eq!(restarted.len(), 1);
            assert_eq!(restarted[0].0, "tab_5");
            assert!(!restarted[0].1.fresh);
        }
    }

    #[test]
    fn restart_modals_handle_single_fresh_driver_group_and_render_cleanly() {
        let backend = FakeBackend::default();
        let mut state = MuxAppState::new(PathBuf::from("/proj"), 120, 40);
        let dir = sample_tab_with_role("tab_0", 0, None, AgentDriverKind::Agy, TabRole::Director);
        let agy2 = sample_tab_with_role(
            "tab_2",
            2,
            Some("ws_1".to_owned()),
            AgentDriverKind::Agy,
            TabRole::Session,
        );
        let claude = sample_tab_with_role(
            "tab_3",
            3,
            Some("ws_1".to_owned()),
            AgentDriverKind::Claude,
            TabRole::Session,
        );
        state.apply_update(
            MuxUiUpdate::WorkspacesSnapshot(vec![sample_ws("ws_1", 1, "proj", "/proj")]),
            &backend,
        );
        state.apply_update(MuxUiUpdate::TabsSnapshot(vec![dir, agy2, claude]), &backend);
        let mut term = Terminal::new(TestBackend::new(120, 40)).expect("term");

        // `R` on live AGY tab opens RestartTab modal with same_driver_count == 2; `d` bulk-restarts AGY.
        state.select_tab_by_id("tab_2", &backend);
        send_key(
            &mut state,
            KeyCode::Char('R'),
            KeyModifiers::SHIFT,
            &backend,
        );
        assert!(matches!(
            state.modal,
            Some(MuxModal::RestartTab { ref tab_id, same_driver_count: 2, .. }) if tab_id == "tab_2"
        ));
        term.draw(|f| draw(f, &mut state)).expect("draw RestartTab");
        send_key(&mut state, KeyCode::Char('d'), KeyModifiers::NONE, &backend);
        assert!(state.modal.is_none());
        assert_eq!(
            backend.bulk_restarts.lock().expect("lock")[0].driver,
            Some(AgentDriverKind::Agy)
        );
        backend.bulk_restarts.lock().expect("lock").clear();

        // `Ctrl+b R` from Attached mode opens RestartTab, and `f` triggers fresh restart.
        state.select_tab_by_id("tab_2", &backend);
        state.mode = MuxMode::Attached;
        send_key(
            &mut state,
            KeyCode::Char('b'),
            KeyModifiers::CONTROL,
            &backend,
        );
        send_key(
            &mut state,
            KeyCode::Char('R'),
            KeyModifiers::SHIFT,
            &backend,
        );
        assert!(matches!(state.modal, Some(MuxModal::RestartTab { .. })));
        send_key(&mut state, KeyCode::Char('f'), KeyModifiers::NONE, &backend);
        assert!(backend.restarted_tabs.lock().expect("lock")[0].1.fresh);

        // `R` on Monitor opens BulkRestart modal; Enter restarts first target (AGY).
        state.select_monitor(&backend);
        send_key(
            &mut state,
            KeyCode::Char('R'),
            KeyModifiers::SHIFT,
            &backend,
        );
        assert!(matches!(state.modal, Some(MuxModal::BulkRestart { .. })));
        term.draw(|f| draw(f, &mut state))
            .expect("draw BulkRestart");
        send_key(&mut state, KeyCode::Enter, KeyModifiers::NONE, &backend);
        assert_eq!(
            backend.bulk_restarts.lock().expect("lock")[0].driver,
            Some(AgentDriverKind::Agy)
        );

        // Render ConfirmCloseTab modal too to ensure no layout panics.
        state.select_director(&backend);
        send_key(&mut state, KeyCode::Char('x'), KeyModifiers::NONE, &backend);
        assert!(matches!(
            state.modal,
            Some(MuxModal::ConfirmCloseTab { .. })
        ));
        term.draw(|f| draw(f, &mut state))
            .expect("draw ConfirmCloseTab");
    }

    #[test]
    fn acp_tab_is_read_only_in_tui_blocks_restart_and_renders_zed_badge() {
        let backend = FakeBackend::default();
        let ws = sample_ws("ws_1", 1, "harness", "/harness");
        let mut acp_tab = sample_tab_with_role(
            "tab_1",
            1,
            Some("ws_1".to_owned()),
            AgentDriverKind::Agy,
            TabRole::Session,
        );
        acp_tab.title = "Zed Feature".to_owned();
        acp_tab.transport = hrn_edge_ipc::TabTransport::Acp {
            client: Some("zed".to_owned()),
        };
        acp_tab.cli_session_id = Some("11111111-2222-3333-4444-555555555555".to_owned());

        let mut state = MuxAppState::new(PathBuf::from("/harness"), 120, 40);
        state.apply_update(MuxUiUpdate::WorkspacesSnapshot(vec![ws]), &backend);
        state.apply_update(MuxUiUpdate::TabsSnapshot(vec![acp_tab]), &backend);
        state.select_tab_by_id("tab_1", &backend);

        assert!(state.is_displayed_tab_acp());
        // Attaches read-only VirtualPane for live preview.
        assert_eq!(state.active_pane_id.as_deref(), Some("pane_tab_1"));

        // Enter stays in Nav mode and displays read-only Zed notice.
        send_key(&mut state, KeyCode::Enter, KeyModifiers::NONE, &backend);
        assert_eq!(state.mode, MuxMode::Nav);
        let notice = state.status_notice.as_deref().unwrap_or("");
        assert!(
            notice.contains("ZED") && notice.contains("read-only"),
            "notice={notice}"
        );

        // `R` refuses in-place restart and hints `--resume`.
        send_key(
            &mut state,
            KeyCode::Char('R'),
            KeyModifiers::SHIFT,
            &backend,
        );
        assert!(state.modal.is_none());
        let restart_notice = state.status_notice.as_deref().unwrap_or("");
        assert!(
            restart_notice.contains("--resume")
                && restart_notice.contains("11111111-2222-3333-4444-555555555555"),
            "restart_notice={restart_notice}"
        );

        // Rendering draws `[AGY·ZED]` and ACP pill cleanly without layout panics.
        let mut term = Terminal::new(TestBackend::new(120, 40)).expect("term");
        term.draw(|f| draw(f, &mut state)).expect("draw ACP tab");
        let rendered: String = term
            .backend()
            .buffer()
            .content
            .iter()
            .map(ratatui::buffer::Cell::symbol)
            .collect();
        assert!(rendered.contains("AGY·ZED"), "missing AGY·ZED badge");
        assert!(rendered.contains("ACP"), "missing ACP pill");
    }
}
