//! Interactive modal form models for `hrn-mux`
//! (`NewTabForm`, `NewWorkspaceForm`, `DaemonConfigForm`, `RenameTarget`, `MuxModal`).

use hrn_edge_ipc::{
    AgentDriverKind, DriverAvailabilityDto, MuxConfigDto, MuxStartupView, RoleAgentConfigDto,
    SavedWorkspaceDto, TabRole,
};

/// Target object being renamed in the inline Rename modal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RenameTarget {
    Workspace {
        workspace_id: String,
        current: String,
    },
    Tab {
        tab_id: String,
        current: String,
    },
}

/// Target filter choice inside the Bulk Restart modal (`R` on Monitor or Workspace).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum BulkRestartTarget {
    /// Restart all tabs running `driver` within scope.
    Driver {
        driver: AgentDriverKind,
        count: usize,
    },
    /// Restart only exited or errored tabs within scope.
    Exited { count: usize },
    /// Restart every tab within scope.
    All { count: usize },
}

/// Interactive overlay modal displayed on top of the main viewport.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum MuxModal {
    /// OMP-style First-Run Setup Wizard or live Daemon Config Editor (`c`).
    DaemonConfig(DaemonConfigForm),
    /// Create a new terminal or AI agent session (`n`).
    NewTab(NewTabForm),
    /// Create a new project workspace (`W`).
    NewWorkspace(NewWorkspaceForm),
    /// Rename the selected workspace or session (`r`).
    Rename { target: RenameTarget, text: String },
    /// Send a prompt via the driver's verified submit path (`p`).
    Prompt { tab_id: String, text: String },
    /// Confirm closing a live agent tab (`x` / `Ctrl+b x`).
    ConfirmCloseTab {
        tab_id: String,
        title: String,
        role: TabRole,
        driver: AgentDriverKind,
    },
    /// Choose how to restart a live tab or its driver group (`R` / `Ctrl+b R`).
    RestartTab {
        tab_id: String,
        title: String,
        role: TabRole,
        driver: AgentDriverKind,
        same_driver_count: usize,
    },
    /// Choose a driver group or exited tabs to bulk-restart (`R` on Monitor or Workspace).
    BulkRestart {
        workspace_id: Option<String>,
        workspace_name: Option<String>,
        targets: Vec<BulkRestartTarget>,
        selected: usize,
    },
    /// Confirm closing a workspace and all of its sessions (`x` on a workspace).
    ConfirmCloseWorkspace {
        workspace_id: String,
        name: String,
        tab_count: usize,
    },
    /// Confirm stopping the entire detached daemon (`Q`).
    ConfirmStopDaemon,
    /// Keyboard & mouse cheat sheet (`?`).
    Help,
}

/// Editable fields inside the New Session modal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NewTabForm {
    pub(crate) driver_idx: usize,
    pub(crate) field: usize,
    pub(crate) workspace_id: Option<String>,
    pub(crate) workspace_label: Option<String>,
    pub(crate) cwd: String,
    pub(crate) title: String,
    pub(crate) model: String,
    pub(crate) prompt: String,
}

impl NewTabForm {
    pub(crate) const DRIVERS: [AgentDriverKind; 5] = [
        AgentDriverKind::Hrn,
        AgentDriverKind::Shell,
        AgentDriverKind::Claude,
        AgentDriverKind::Codex,
        AgentDriverKind::Agy,
    ];

    pub(crate) fn new(
        default_cwd: &str,
        workspace_id: Option<String>,
        workspace_label: Option<String>,
        default_driver: AgentDriverKind,
    ) -> Self {
        let driver_idx = Self::DRIVERS
            .iter()
            .position(|d| *d == default_driver)
            .unwrap_or(0);
        Self {
            driver_idx,
            field: 0,
            workspace_id,
            workspace_label,
            cwd: default_cwd.to_owned(),
            title: String::new(),
            model: String::new(),
            prompt: String::new(),
        }
    }

    pub(crate) fn driver(&self) -> AgentDriverKind {
        Self::DRIVERS
            .get(self.driver_idx)
            .copied()
            .unwrap_or(AgentDriverKind::Hrn)
    }

    pub(crate) fn active_input_mut(&mut self) -> Option<&mut String> {
        match self.field {
            1 => Some(&mut self.cwd),
            2 => Some(&mut self.title),
            3 => Some(&mut self.model),
            4 => Some(&mut self.prompt),
            _ => None,
        }
    }
}

/// Editable fields inside the New Workspace modal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NewWorkspaceForm {
    pub(crate) field: usize,
    pub(crate) name: String,
    pub(crate) cwd: String,
    pub(crate) initial_driver_idx: usize,
}

impl NewWorkspaceForm {
    pub(crate) const INITIAL_DRIVERS: [Option<AgentDriverKind>; 6] = [
        Some(AgentDriverKind::Hrn),
        Some(AgentDriverKind::Shell),
        Some(AgentDriverKind::Claude),
        Some(AgentDriverKind::Codex),
        Some(AgentDriverKind::Agy),
        None,
    ];

    pub(crate) fn new(default_cwd: &str, default_driver: AgentDriverKind) -> Self {
        let initial_driver_idx = Self::INITIAL_DRIVERS
            .iter()
            .position(|d| *d == Some(default_driver))
            .unwrap_or(0);
        Self {
            field: 0,
            name: String::new(),
            cwd: default_cwd.to_owned(),
            initial_driver_idx,
        }
    }

    pub(crate) fn initial_driver(&self) -> Option<AgentDriverKind> {
        Self::INITIAL_DRIVERS
            .get(self.initial_driver_idx)
            .copied()
            .flatten()
    }

    pub(crate) fn active_input_mut(&mut self) -> Option<&mut String> {
        match self.field {
            0 => Some(&mut self.name),
            1 => Some(&mut self.cwd),
            _ => None,
        }
    }
}

/// Interactive OMP-style First-Run Setup Wizard and live Daemon `[mux]` Config editor form.
#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "wizard mode flag plus five independent daemon config toggles"
)]
pub(crate) struct DaemonConfigForm {
    pub(crate) is_wizard: bool,
    pub(crate) field: usize,
    pub(crate) director_driver_idx: usize,
    pub(crate) director_model: String,
    pub(crate) director_auto_start: bool,
    pub(crate) subdirector_driver_idx: usize,
    pub(crate) subdirector_model: String,
    pub(crate) subdirector_auto_start: bool,
    pub(crate) default_session_driver_idx: usize,
    pub(crate) startup_idx: usize,
    pub(crate) persist_workspaces: bool,
    pub(crate) persist_sessions: bool,
    pub(crate) max_tabs_per_workspace: usize,
    pub(crate) max_total_tabs: usize,
    pub(crate) orchestrator_notify: bool,
    pub(crate) notify_max_per_hour: usize,
    pub(crate) workspaces: Vec<SavedWorkspaceDto>,
    pub(crate) detected_drivers: Vec<DriverAvailabilityDto>,
}

impl DaemonConfigForm {
    pub(crate) const FIELD_COUNT: usize = 14;
    pub(crate) const ORCHESTRATOR_DRIVERS: [AgentDriverKind; 4] = [
        AgentDriverKind::Hrn,
        AgentDriverKind::Claude,
        AgentDriverKind::Codex,
        AgentDriverKind::Agy,
    ];
    pub(crate) const WORKSPACE_TAB_CAP_PRESETS: [usize; 8] = [0, 4, 6, 8, 12, 16, 24, 32];
    pub(crate) const TOTAL_TAB_CAP_PRESETS: [usize; 8] = [0, 8, 12, 16, 24, 32, 48, 64];
    pub(crate) const NOTIFY_RATE_CAP_PRESETS: [usize; 6] = [0, 10, 20, 30, 60, 120];

    pub(crate) fn from_config(cfg: &MuxConfigDto, is_wizard: bool) -> Self {
        let director_driver_idx = Self::ORCHESTRATOR_DRIVERS
            .iter()
            .position(|d| *d == cfg.director.driver)
            .unwrap_or(0);
        let subdirector_driver_idx = Self::ORCHESTRATOR_DRIVERS
            .iter()
            .position(|d| *d == cfg.subdirector.driver)
            .unwrap_or(0);
        let default_session_driver_idx = NewTabForm::DRIVERS
            .iter()
            .position(|d| *d == cfg.default_session_driver)
            .unwrap_or(0);
        let startup_idx = MuxStartupView::all()
            .iter()
            .position(|v| *v == cfg.startup)
            .unwrap_or(0);
        Self {
            is_wizard,
            field: 0,
            director_driver_idx,
            director_model: cfg.director.model.clone().unwrap_or_default(),
            director_auto_start: cfg.director.auto_start,
            subdirector_driver_idx,
            subdirector_model: cfg.subdirector.model.clone().unwrap_or_default(),
            subdirector_auto_start: cfg.subdirector.auto_start,
            default_session_driver_idx,
            startup_idx,
            persist_workspaces: cfg.persist_workspaces,
            persist_sessions: cfg.persist_sessions,
            max_tabs_per_workspace: cfg.max_tabs_per_workspace,
            max_total_tabs: cfg.max_total_tabs,
            orchestrator_notify: cfg.orchestrator_notify,
            notify_max_per_hour: cfg.notify_max_per_hour,
            workspaces: cfg.workspaces.clone(),
            detected_drivers: cfg.detected_drivers.clone(),
        }
    }

    pub(crate) fn director_driver(&self) -> AgentDriverKind {
        Self::ORCHESTRATOR_DRIVERS
            .get(self.director_driver_idx)
            .copied()
            .unwrap_or(AgentDriverKind::Hrn)
    }

    pub(crate) fn subdirector_driver(&self) -> AgentDriverKind {
        Self::ORCHESTRATOR_DRIVERS
            .get(self.subdirector_driver_idx)
            .copied()
            .unwrap_or(AgentDriverKind::Hrn)
    }

    pub(crate) fn default_session_driver(&self) -> AgentDriverKind {
        NewTabForm::DRIVERS
            .get(self.default_session_driver_idx)
            .copied()
            .unwrap_or(AgentDriverKind::Hrn)
    }

    pub(crate) fn startup(&self) -> MuxStartupView {
        MuxStartupView::all()
            .get(self.startup_idx)
            .copied()
            .unwrap_or(MuxStartupView::Monitor)
    }

    pub(crate) fn active_input_mut(&mut self) -> Option<&mut String> {
        match self.field {
            1 => Some(&mut self.director_model),
            4 => Some(&mut self.subdirector_model),
            _ => None,
        }
    }

    pub(crate) fn step_active_field(&mut self, delta: isize) {
        match self.field {
            0 => {
                self.director_driver_idx = step_ring(
                    self.director_driver_idx,
                    Self::ORCHESTRATOR_DRIVERS.len(),
                    delta,
                );
            }
            2 => self.director_auto_start = !self.director_auto_start,
            3 => {
                self.subdirector_driver_idx = step_ring(
                    self.subdirector_driver_idx,
                    Self::ORCHESTRATOR_DRIVERS.len(),
                    delta,
                );
            }
            5 => self.subdirector_auto_start = !self.subdirector_auto_start,
            6 => {
                self.default_session_driver_idx = step_ring(
                    self.default_session_driver_idx,
                    NewTabForm::DRIVERS.len(),
                    delta,
                );
            }
            7 => {
                self.startup_idx = step_ring(self.startup_idx, MuxStartupView::all().len(), delta);
            }
            8 => self.persist_workspaces = !self.persist_workspaces,
            9 => self.persist_sessions = !self.persist_sessions,
            10 => {
                self.max_tabs_per_workspace = step_limit(
                    self.max_tabs_per_workspace,
                    &Self::WORKSPACE_TAB_CAP_PRESETS,
                    delta,
                );
            }
            11 => {
                self.max_total_tabs =
                    step_limit(self.max_total_tabs, &Self::TOTAL_TAB_CAP_PRESETS, delta);
            }
            12 => self.orchestrator_notify = !self.orchestrator_notify,
            13 => {
                self.notify_max_per_hour = step_limit(
                    self.notify_max_per_hour,
                    &Self::NOTIFY_RATE_CAP_PRESETS,
                    delta,
                );
            }
            _ => {}
        }
    }

    pub(crate) fn to_config(&self) -> MuxConfigDto {
        MuxConfigDto {
            configured: true,
            startup: self.startup(),
            director: RoleAgentConfigDto {
                driver: self.director_driver(),
                model: non_empty(&self.director_model),
                auto_start: self.director_auto_start,
            },
            subdirector: RoleAgentConfigDto {
                driver: self.subdirector_driver(),
                model: non_empty(&self.subdirector_model),
                auto_start: self.subdirector_auto_start,
            },
            default_session_driver: self.default_session_driver(),
            auto_approve: false,
            persist_workspaces: self.persist_workspaces,
            persist_sessions: self.persist_sessions,
            max_tabs_per_workspace: self.max_tabs_per_workspace,
            max_total_tabs: self.max_total_tabs,
            orchestrator_notify: self.orchestrator_notify,
            notify_max_per_hour: self.notify_max_per_hour,
            notify_sound: hrn_edge_ipc::NotifySound::default(),
            workspaces: self.workspaces.clone(),
            detected_drivers: self.detected_drivers.clone(),
        }
    }
}

fn step_limit(current: usize, presets: &[usize], delta: isize) -> usize {
    if presets.is_empty() {
        return current;
    }
    if let Some(idx) = presets.iter().position(|&v| v == current) {
        let next_idx = step_ring(idx, presets.len(), delta);
        return presets.get(next_idx).copied().unwrap_or(current);
    }
    if delta >= 0 {
        presets
            .iter()
            .copied()
            .find(|&v| v > current)
            .or_else(|| presets.first().copied())
            .unwrap_or(current)
    } else {
        presets
            .iter()
            .copied()
            .rev()
            .find(|&v| v < current)
            .or_else(|| presets.last().copied())
            .unwrap_or(current)
    }
}

fn step_ring(current: usize, len: usize, delta: isize) -> usize {
    if len == 0 {
        return 0;
    }
    if delta >= 0 {
        (current + delta.unsigned_abs()) % len
    } else {
        (current + len - (delta.unsigned_abs() % len)) % len
    }
}

pub(crate) fn non_empty(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn daemon_config_form_steps_and_preserves_tab_limits() {
        let cfg = MuxConfigDto {
            max_tabs_per_workspace: 5, // custom non-preset value
            max_total_tabs: 24,
            ..MuxConfigDto::default()
        };

        let mut form = DaemonConfigForm::from_config(&cfg, false);
        // Untouched custom values roundtrip verbatim.
        let saved = form.to_config();
        assert_eq!(saved.max_tabs_per_workspace, 5);
        assert_eq!(saved.max_total_tabs, 24);

        // Toggle persist_sessions (field 9).
        assert!(form.persist_sessions);
        form.field = 9;
        form.step_active_field(1);
        assert!(!form.persist_sessions);

        // Stepping forward from custom 5 snaps to next preset (6), then 8.
        form.field = 10;
        form.step_active_field(1);
        assert_eq!(form.max_tabs_per_workspace, 6);
        form.step_active_field(1);
        assert_eq!(form.max_tabs_per_workspace, 8);

        // Stepping backward from 24 on total tabs moves to 16.
        form.field = 11;
        form.step_active_field(-1);
        assert_eq!(form.max_total_tabs, 16);

        // Toggle orchestrator_notify (field 12) and step notify_max_per_hour (field 13).
        assert!(form.orchestrator_notify);
        form.field = 12;
        form.step_active_field(1);
        assert!(!form.orchestrator_notify);
        assert_eq!(form.notify_max_per_hour, 30);
        form.field = 13;
        form.step_active_field(1);
        assert_eq!(form.notify_max_per_hour, 60);
        let saved2 = form.to_config();
        assert!(!saved2.persist_sessions);
        assert!(!saved2.orchestrator_notify);
        assert_eq!(saved2.notify_max_per_hour, 60);
    }
}
