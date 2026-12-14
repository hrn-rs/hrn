//! Fullscreen Ratatui renderer for `hrn-mux`: terminal-native transparent workspaces sidebar,
//! per-workspace top tab bar, live colored `vt100` PTY canvas, Tier A/B read-only artifact viewer,
//! mouse hit-test map, and slim footer.

use crate::mux_draw_activity::{activity_panel_height, draw_activity_panel};
use crate::mux_draw_modals::draw_modal;
use crate::mux_draw_monitor::{MonitorHitTarget, draw_monitor_dashboard};
use crate::mux_state::{
    MuxAppState, MuxMode, NavEntry, SIDEBAR_COMPACT_WIDTH, SidebarView, is_tab_alive,
};
use crate::mux_theme::{MuxPalette, clip_chars, driver_tag, tab_status_label};
use hrn_edge_ipc::{SubagentPaneDto, SubagentTier, TabDto, TabRole, TabStatus, WorkspaceDto};
use ratatui::Frame;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Borders, Padding, Paragraph, Wrap};
use std::borrow::Cow;

const SPACES_BUF: &str = "                                                                                                                                ";
const HLINE_BUF: &str = "────────────────────────────────────────────────────────────────";

pub(crate) fn pad_spaces(count: usize) -> Cow<'static, str> {
    SPACES_BUF
        .get(..count)
        .map_or_else(|| Cow::Owned(" ".repeat(count)), Cow::Borrowed)
}

pub(crate) fn hline_rule(count: usize) -> Cow<'static, str> {
    HLINE_BUF
        .get(..count.saturating_mul(3))
        .map_or_else(|| Cow::Owned("─".repeat(count)), Cow::Borrowed)
}

/// Interactive hit-test rectangles recorded during [`draw`] for mouse click navigation.
#[derive(Clone, Debug, Default)]
pub(crate) struct MuxHitMap {
    pub(crate) monitor_rect: Option<Rect>,
    pub(crate) director_rect: Option<Rect>,
    pub(crate) subdirector_rect: Option<(Rect, String)>,
    pub(crate) spaces_add_rect: Option<Rect>,
    pub(crate) workspace_rects: Vec<(Rect, String)>,
    pub(crate) tab_sidebar_rects: Vec<(Rect, NavEntry)>,
    pub(crate) config_btn_rect: Option<Rect>,
    pub(crate) help_btn_rect: Option<Rect>,
    pub(crate) quit_btn_rect: Option<Rect>,
    pub(crate) monitor_pill_rect: Option<Rect>,
    pub(crate) tab_bar_rects: Vec<(Rect, String)>,
    pub(crate) activity_rects: Vec<(Rect, String)>,
    pub(crate) tab_bar_add_rect: Option<Rect>,
    pub(crate) mode_pill_rect: Option<Rect>,
    pub(crate) monitor_hits: Vec<(Rect, MonitorHitTarget)>,
    pub(crate) monitor_max_scroll: u16,
    pub(crate) artifact_max_scroll: u16,
    pub(crate) main_pane_rect: Rect,
}

impl MuxHitMap {
    pub(crate) fn clear(&mut self) {
        self.monitor_rect = None;
        self.director_rect = None;
        self.subdirector_rect = None;
        self.spaces_add_rect = None;
        self.workspace_rects.clear();
        self.tab_sidebar_rects.clear();
        self.config_btn_rect = None;
        self.help_btn_rect = None;
        self.quit_btn_rect = None;
        self.monitor_pill_rect = None;
        self.tab_bar_rects.clear();
        self.activity_rects.clear();
        self.tab_bar_add_rect = None;
        self.mode_pill_rect = None;
        self.monitor_hits.clear();
        self.monitor_max_scroll = 0;
        self.artifact_max_scroll = 0;
        self.main_pane_rect = Rect::default();
    }
}

/// Test whether `(col, row)` falls inside `rect`.
pub(crate) fn rect_contains(rect: Rect, col: u16, row: u16) -> bool {
    col >= rect.x
        && col < rect.x.saturating_add(rect.width)
        && row >= rect.y
        && row < rect.y.saturating_add(rect.height)
}

/// Render the entire fullscreen `hrn-mux` frame, updating `state.hit_map` and cursor position.
pub(crate) fn draw(frame: &mut Frame<'_>, state: &mut MuxAppState) {
    let area = frame.area();
    state.hit_map.clear();
    if area.width < 10 || area.height < 4 {
        return;
    }
    if let Some((id, done)) = state
        .displayed_tab()
        .map(|t| (t.id.clone(), t.turn_done_at_ms))
    {
        state.activity.mark_seen(&id, done);
    }
    let mut hit_map = std::mem::take(&mut state.hit_map);
    let pal = &state.palette;

    let vertical = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(1), Constraint::Length(1)])
        .split(area);
    let body_area = vertical.first().copied().unwrap_or(area);
    let footer_area = vertical.get(1).copied().unwrap_or(area);

    let sidebar_w = state.effective_sidebar_width(body_area.width);
    let right_area = if sidebar_w > 0 {
        let horiz = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Length(sidebar_w), Constraint::Min(1)])
            .split(body_area);
        let sidebar_area = horiz.first().copied().unwrap_or(body_area);
        if sidebar_w == SIDEBAR_COMPACT_WIDTH {
            draw_compact_sidebar(frame, sidebar_area, state, &mut hit_map, pal);
        } else {
            draw_full_sidebar(frame, sidebar_area, state, &mut hit_map, pal);
        }
        horiz.get(1).copied().unwrap_or(body_area)
    } else {
        body_area
    };

    let right_split = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(1), Constraint::Min(1)])
        .split(right_area);
    let tab_bar_area = right_split.first().copied().unwrap_or(right_area);
    let main_area = right_split.get(1).copied().unwrap_or(right_area);
    hit_map.main_pane_rect = main_area;

    draw_tab_bar(frame, tab_bar_area, state, &mut hit_map, pal);
    draw_main_pane(frame, main_area, state, &mut hit_map, pal);
    draw_footer(frame, footer_area, state, pal);

    if let Some(modal) = &state.modal {
        draw_modal(frame, area, modal, pal);
    }
    state.hit_map = hit_map;
}

fn sidebar_border_color(state: &MuxAppState, pal: &MuxPalette) -> Color {
    if state.mode == MuxMode::Nav {
        pal.border_focus
    } else {
        pal.border
    }
}

fn draw_full_sidebar(
    frame: &mut Frame<'_>,
    area: Rect,
    state: &MuxAppState,
    hit_map: &mut MuxHitMap,
    pal: &MuxPalette,
) {
    let block = Block::default()
        .borders(Borders::RIGHT)
        .border_style(
            Style::default()
                .fg(sidebar_border_color(state, pal))
                .bg(pal.panel_bg),
        )
        .style(Style::default().bg(pal.panel_bg));
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 6 || inner.height < 4 {
        return;
    }

    // Reserve bottom 2 rows for divider + pinned utility bar (`[c]Cfg [?]Help [q]Quit`), and
    // the activity panel right above it.
    let column_h = inner.height.saturating_sub(2);
    let now_ms = crate::mux_activity::now_unix_ms();
    let activity = state.activity.rows(&state.tabs, now_ms);
    let panel_h = activity_panel_height(activity.len(), column_h);
    let top_h = column_h.saturating_sub(panel_h);
    let top_area = Rect::new(inner.x, inner.y, inner.width, top_h);
    let panel_area = Rect::new(inner.x, inner.y.saturating_add(top_h), inner.width, panel_h);
    let bottom_area = Rect::new(inner.x, inner.y.saturating_add(column_h), inner.width, 2);

    let y = draw_sidebar_control_and_spaces(frame, top_area, state, hit_map, pal);
    draw_sidebar_sessions(frame, top_area, y, state, hit_map, pal);
    draw_activity_panel(frame, panel_area, &activity, hit_map, pal, now_ms);
    draw_sidebar_utility_bar(frame, bottom_area, hit_map, pal);
}

fn draw_sidebar_control_and_spaces(
    frame: &mut Frame<'_>,
    area: Rect,
    state: &MuxAppState,
    hit_map: &mut MuxHitMap,
    pal: &MuxPalette,
) -> u16 {
    let mut y = area.y;
    let y_end = area.y.saturating_add(area.height);
    let w = usize::from(area.width);

    let live_count = state
        .tabs
        .iter()
        .filter(|t| !matches!(t.status, TabStatus::Exited | TabStatus::Error))
        .count();
    let badge: Cow<'static, str> = if live_count == 0 {
        Cow::Borrowed("idle")
    } else {
        Cow::Owned(format!("{live_count} live"))
    };
    let brand_pad = w.saturating_sub(7 + badge.len() + 1);
    render_row(
        frame,
        Rect::new(area.x, y, area.width, 1),
        Line::from(vec![
            Span::styled(
                " ◈ hrn",
                Style::default()
                    .fg(pal.text)
                    .bg(pal.panel_bg)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(pad_spaces(brand_pad), Style::default().bg(pal.panel_bg)),
            Span::styled(badge, Style::default().fg(pal.muted).bg(pal.panel_bg)),
            Span::styled(" ", Style::default().bg(pal.panel_bg)),
        ]),
        pal.panel_bg,
    );
    y = y.saturating_add(1);
    if y < y_end {
        let mon_rect = Rect::new(area.x, y, area.width, 1);
        draw_sidebar_monitor_row(frame, mon_rect, state, pal);
        hit_map.monitor_rect = Some(mon_rect);
        y = y.saturating_add(1);
    }
    if y < y_end {
        let dir_rect = Rect::new(area.x, y, area.width, 1);
        draw_sidebar_director_row(frame, dir_rect, state, pal);
        hit_map.director_rect = Some(dir_rect);
        y = y.saturating_add(1);
    }
    if y < y_end {
        render_row(
            frame,
            Rect::new(area.x, y, area.width, 1),
            Line::from(vec![
                Span::styled(" ", Style::default().bg(pal.panel_bg)),
                Span::styled(
                    hline_rule(w.saturating_sub(2)),
                    Style::default().fg(pal.border).bg(pal.panel_bg),
                ),
            ]),
            pal.panel_bg,
        );
        y = y.saturating_add(1);
    }
    draw_sidebar_workspaces_block(frame, area, y, state, hit_map, pal)
}

fn draw_sidebar_workspaces_block(
    frame: &mut Frame<'_>,
    area: Rect,
    mut y: u16,
    state: &MuxAppState,
    hit_map: &mut MuxHitMap,
    pal: &MuxPalette,
) -> u16 {
    let y_end = area.y.saturating_add(area.height);
    if y >= y_end {
        return y;
    }
    let w = usize::from(area.width);
    let spaces_pad = w.saturating_sub(15);
    render_row(
        frame,
        Rect::new(area.x, y, area.width, 1),
        Line::from(vec![
            Span::styled(
                " WORKSPACES",
                Style::default()
                    .fg(pal.muted)
                    .bg(pal.panel_bg)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(pad_spaces(spaces_pad), Style::default().bg(pal.panel_bg)),
            Span::styled(
                "[+]",
                Style::default()
                    .fg(pal.accent)
                    .bg(pal.panel_bg)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(" ", Style::default().bg(pal.panel_bg)),
        ]),
        pal.panel_bg,
    );
    hit_map.spaces_add_rect = Some(Rect::new(
        area.x.saturating_add(area.width.saturating_sub(4)),
        y,
        4,
        1,
    ));
    y = y.saturating_add(1);

    if state.workspaces.is_empty() && y < y_end {
        render_row(
            frame,
            Rect::new(area.x, y, area.width, 1),
            Line::styled(
                "  (press W to add space)",
                Style::default().fg(pal.muted).bg(pal.panel_bg),
            ),
            pal.panel_bg,
        );
        return y.saturating_add(1);
    }
    for ws in &state.workspaces {
        if y.saturating_add(1) >= y_end {
            break;
        }
        let row_rect = Rect::new(area.x, y, area.width, 2);
        draw_workspace_item(frame, row_rect, ws, state, pal);
        hit_map.workspace_rects.push((row_rect, ws.id.clone()));
        y = y.saturating_add(2);
    }
    y
}

fn draw_sidebar_monitor_row(
    frame: &mut Frame<'_>,
    rect: Rect,
    state: &MuxAppState,
    pal: &MuxPalette,
) {
    let is_selected = state.is_monitor_selected();
    let bg = if is_selected {
        pal.active_bg
    } else {
        pal.panel_bg
    };
    let bar = if is_selected {
        Span::styled("▎", Style::default().fg(pal.accent).bg(bg))
    } else {
        Span::styled(" ", Style::default().bg(bg))
    };
    let label = "◉ Monitor";
    let key = "[m]";
    let pad = usize::from(rect.width).saturating_sub(2 + label.chars().count() + key.len() + 1);
    render_row(
        frame,
        rect,
        Line::from(vec![
            bar,
            Span::styled(" ", Style::default().bg(bg)),
            Span::styled(
                label,
                Style::default()
                    .fg(if is_selected { pal.text } else { pal.subtext })
                    .bg(bg)
                    .add_modifier(if is_selected {
                        Modifier::BOLD
                    } else {
                        Modifier::empty()
                    }),
            ),
            Span::styled(pad_spaces(pad), Style::default().bg(bg)),
            Span::styled(key, Style::default().fg(pal.muted).bg(bg)),
            Span::styled(" ", Style::default().bg(bg)),
        ]),
        bg,
    );
}

fn draw_sidebar_director_row(
    frame: &mut Frame<'_>,
    rect: Rect,
    state: &MuxAppState,
    pal: &MuxPalette,
) {
    let director = state.director_tab();
    let is_displayed =
        director.is_some_and(|d| state.displayed_tab().is_some_and(|cur| cur.id == d.id));
    let is_cursor =
        state.mode == MuxMode::Nav && matches!(state.selected_entry(), Some(NavEntry::Director));
    let bg = if is_cursor || is_displayed {
        pal.active_bg
    } else {
        pal.panel_bg
    };
    let bar = if is_displayed {
        Span::styled("▎", Style::default().fg(pal.warning).bg(bg))
    } else if is_cursor {
        Span::styled("▎", Style::default().fg(pal.border_focus).bg(bg))
    } else {
        Span::styled(" ", Style::default().bg(bg))
    };
    let (dot, dot_color, suffix) = match director {
        Some(tab) => {
            let (g, c) = pal.tab_status_style(tab.status);
            (g, c, driver_tag(tab.driver))
        }
        None => ("○", pal.muted, "[d]"),
    };
    let label = "★ Director";
    let pad = usize::from(rect.width).saturating_sub(3 + label.chars().count() + suffix.len() + 1);
    render_row(
        frame,
        rect,
        Line::from(vec![
            bar,
            Span::styled(format!("{dot} "), Style::default().fg(dot_color).bg(bg)),
            Span::styled(
                label,
                Style::default()
                    .fg(if director.is_some() || is_cursor {
                        pal.warning
                    } else {
                        pal.muted
                    })
                    .bg(bg)
                    .add_modifier(if is_displayed || is_cursor {
                        Modifier::BOLD
                    } else {
                        Modifier::empty()
                    }),
            ),
            Span::styled(pad_spaces(pad), Style::default().bg(bg)),
            Span::styled(suffix, Style::default().fg(pal.muted).bg(bg)),
            Span::styled(" ", Style::default().bg(bg)),
        ]),
        bg,
    );
}

fn draw_sidebar_sessions(
    frame: &mut Frame<'_>,
    area: Rect,
    mut y: u16,
    state: &MuxAppState,
    hit_map: &mut MuxHitMap,
    pal: &MuxPalette,
) {
    let y_end = area.y.saturating_add(area.height);
    let w = usize::from(area.width);
    if y < y_end {
        render_row(
            frame,
            Rect::new(area.x, y, area.width, 1),
            Line::from(vec![
                Span::styled(" ", Style::default().bg(pal.panel_bg)),
                Span::styled(
                    hline_rule(w.saturating_sub(2)),
                    Style::default().fg(pal.border).bg(pal.panel_bg),
                ),
            ]),
            pal.panel_bg,
        );
        y = y.saturating_add(1);
    }
    if y < y_end {
        let ws_hint = state
            .active_workspace()
            .map(|ws| clip_chars(&ws.name, w.saturating_sub(12)))
            .unwrap_or_default();
        let pad = w.saturating_sub(10 + ws_hint.chars().count() + 1);
        render_row(
            frame,
            Rect::new(area.x, y, area.width, 1),
            Line::from(vec![
                Span::styled(
                    " SESSIONS",
                    Style::default()
                        .fg(pal.muted)
                        .bg(pal.panel_bg)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::styled(pad_spaces(pad), Style::default().bg(pal.panel_bg)),
                Span::styled(ws_hint, Style::default().fg(pal.muted).bg(pal.panel_bg)),
                Span::styled(" ", Style::default().bg(pal.panel_bg)),
            ]),
            pal.panel_bg,
        );
        y = y.saturating_add(1);
    }

    if let Some(ws_id) = state.active_workspace_id.as_deref()
        && y < y_end
    {
        let sd_rect = Rect::new(area.x, y, area.width, 1);
        draw_sidebar_subdirector_row(frame, sd_rect, ws_id, state, pal);
        hit_map.subdirector_rect = Some((sd_rect, ws_id.to_owned()));
        y = y.saturating_add(1);
    }

    let ws_tabs = state.active_workspace_sessions();
    if ws_tabs.is_empty() {
        if y < y_end {
            render_row(
                frame,
                Rect::new(area.x, y, area.width, 1),
                Line::styled(
                    "  [a] session  [t] shell",
                    Style::default().fg(pal.muted).bg(pal.panel_bg),
                ),
                pal.panel_bg,
            );
        }
        return;
    }
    for tab in ws_tabs {
        if y >= y_end {
            break;
        }
        let row_rect = Rect::new(area.x, y, area.width, 1);
        draw_sidebar_tab_row(frame, row_rect, tab, state, pal);
        hit_map.tab_sidebar_rects.push((
            row_rect,
            NavEntry::Tab {
                tab_id: tab.id.clone(),
            },
        ));
        y = y.saturating_add(1);

        if state.expanded_tabs.contains(&tab.id) {
            for sub in &tab.subagents {
                if y >= y_end {
                    break;
                }
                let sub_rect = Rect::new(area.x, y, area.width, 1);
                draw_sidebar_sub_row(frame, sub_rect, &tab.id, sub, state, pal);
                hit_map.tab_sidebar_rects.push((
                    sub_rect,
                    NavEntry::Subagent {
                        tab_id: tab.id.clone(),
                        sub_id: sub.id.clone(),
                    },
                ));
                y = y.saturating_add(1);
            }
        }
    }
}

fn draw_sidebar_subdirector_row(
    frame: &mut Frame<'_>,
    rect: Rect,
    ws_id: &str,
    state: &MuxAppState,
    pal: &MuxPalette,
) {
    let subdirector = state.workspace_subdirector(ws_id);
    let is_displayed =
        subdirector.is_some_and(|sd| state.displayed_tab().is_some_and(|cur| cur.id == sd.id));
    let is_cursor = state.mode == MuxMode::Nav
        && matches!(
            state.selected_entry(),
            Some(NavEntry::Subdirector { workspace_id }) if workspace_id == ws_id
        );
    let bg = if is_cursor || is_displayed {
        pal.active_bg
    } else {
        pal.panel_bg
    };
    let bar = if is_displayed {
        Span::styled("▎", Style::default().fg(pal.info).bg(bg))
    } else if is_cursor {
        Span::styled("▎", Style::default().fg(pal.border_focus).bg(bg))
    } else {
        Span::styled(" ", Style::default().bg(bg))
    };
    let (dot, dot_color, suffix) = match subdirector {
        Some(tab) => {
            let (g, c) = pal.tab_status_style(tab.status);
            (g, c, driver_tag(tab.driver))
        }
        None => ("○", pal.muted, "[s]"),
    };
    let label = "◆ Sub-dir";
    let pad = usize::from(rect.width).saturating_sub(3 + label.chars().count() + suffix.len() + 1);
    render_row(
        frame,
        rect,
        Line::from(vec![
            bar,
            Span::styled(format!("{dot} "), Style::default().fg(dot_color).bg(bg)),
            Span::styled(
                label,
                Style::default()
                    .fg(if subdirector.is_some() || is_cursor {
                        pal.info
                    } else {
                        pal.muted
                    })
                    .bg(bg)
                    .add_modifier(if is_displayed || is_cursor {
                        Modifier::BOLD
                    } else {
                        Modifier::empty()
                    }),
            ),
            Span::styled(pad_spaces(pad), Style::default().bg(bg)),
            Span::styled(suffix, Style::default().fg(pal.muted).bg(bg)),
            Span::styled(" ", Style::default().bg(bg)),
        ]),
        bg,
    );
}

fn draw_workspace_item(
    frame: &mut Frame<'_>,
    rect: Rect,
    ws: &WorkspaceDto,
    state: &MuxAppState,
    pal: &MuxPalette,
) {
    let ws_tabs = state.workspace_all_tabs(&ws.id);
    let sess_count = state.workspace_sessions(&ws.id).len();
    let is_active = state.active_workspace_id.as_deref() == Some(ws.id.as_str());
    let is_cursor = state.mode == MuxMode::Nav
        && matches!(
            state.selected_entry(),
            Some(NavEntry::Workspace { workspace_id }) if workspace_id == &ws.id
        );
    let bg = if is_cursor || is_active {
        pal.active_bg
    } else {
        pal.panel_bg
    };
    let bar = if is_active {
        Span::styled("▎", Style::default().fg(pal.accent).bg(bg))
    } else if is_cursor {
        Span::styled("▎", Style::default().fg(pal.border_focus).bg(bg))
    } else {
        Span::styled(" ", Style::default().bg(bg))
    };

    let (glyph, dot_color) = pal.workspace_rollup(&ws_tabs);
    let count_str = format!("{sess_count}");
    let w = usize::from(rect.width);
    let max_name = w.saturating_sub(5 + count_str.len());
    let name = clip_chars(&ws.name, max_name);
    let name_len = name.chars().count();
    let pad = w.saturating_sub(3 + name_len + count_str.len() + 1);
    let name_style = Style::default()
        .fg(if is_active || is_cursor {
            pal.text
        } else {
            pal.subtext
        })
        .bg(bg)
        .add_modifier(if is_active || is_cursor {
            Modifier::BOLD
        } else {
            Modifier::empty()
        });

    render_row(
        frame,
        Rect::new(rect.x, rect.y, rect.width, 1),
        Line::from(vec![
            bar.clone(),
            Span::styled(format!("{glyph} "), Style::default().fg(dot_color).bg(bg)),
            Span::styled(name, name_style),
            Span::styled(pad_spaces(pad), Style::default().bg(bg)),
            Span::styled(count_str, Style::default().fg(pal.muted).bg(bg)),
            Span::styled(" ", Style::default().bg(bg)),
        ]),
        bg,
    );

    let sub_line = match &ws.git_branch {
        Some(branch) => format!("  ⎇ {}", clip_chars(branch, w.saturating_sub(6))),
        None => format!("  {}", clip_chars(&ws.cwd, w.saturating_sub(4))),
    };
    render_row(
        frame,
        Rect::new(rect.x, rect.y.saturating_add(1), rect.width, 1),
        Line::from(vec![
            bar,
            Span::styled(sub_line, Style::default().fg(pal.muted).bg(bg)),
        ]),
        bg,
    );
}

fn draw_sidebar_tab_row(
    frame: &mut Frame<'_>,
    rect: Rect,
    tab: &TabDto,
    state: &MuxAppState,
    pal: &MuxPalette,
) {
    let is_displayed = state.displayed_tab().is_some_and(|t| t.id == tab.id);
    let is_cursor = state.mode == MuxMode::Nav
        && matches!(
            state.selected_entry(),
            Some(NavEntry::Tab { tab_id }) if tab_id == &tab.id
        );
    let bg = if is_cursor || is_displayed {
        pal.active_bg
    } else {
        pal.panel_bg
    };
    let bar = if is_displayed {
        Span::styled("▎", Style::default().fg(pal.accent).bg(bg))
    } else if is_cursor {
        Span::styled("▎", Style::default().fg(pal.border_focus).bg(bg))
    } else {
        Span::styled(" ", Style::default().bg(bg))
    };
    let tree_mark = if tab.subagents.is_empty() {
        " "
    } else if state.expanded_tabs.contains(&tab.id) {
        "▾"
    } else {
        "▸"
    };
    let (glyph, dot_color) = pal.tab_status_style(tab.status);
    let tag: Cow<'_, str> = if tab.transport.is_acp() {
        Cow::Owned(tab.display_badge())
    } else {
        Cow::Borrowed(driver_tag(tab.driver))
    };
    let tag_color = pal.driver_color(tab.driver);
    let tag_chars = tag.chars().count();
    let w = usize::from(rect.width);
    let max_title = w.saturating_sub(6 + tag_chars);
    let title = clip_chars(&tab.title, max_title);
    let pad = w.saturating_sub(4 + title.chars().count() + tag_chars + 1);
    let title_style = Style::default()
        .fg(if is_displayed || is_cursor {
            pal.text
        } else {
            pal.subtext
        })
        .bg(bg)
        .add_modifier(if is_displayed || is_cursor {
            Modifier::BOLD
        } else {
            Modifier::empty()
        });

    render_row(
        frame,
        rect,
        Line::from(vec![
            bar,
            Span::styled(tree_mark, Style::default().fg(pal.muted).bg(bg)),
            Span::styled(format!("{glyph} "), Style::default().fg(dot_color).bg(bg)),
            Span::styled(title, title_style),
            Span::styled(pad_spaces(pad), Style::default().bg(bg)),
            Span::styled(tag, Style::default().fg(tag_color).bg(bg)),
            Span::styled(" ", Style::default().bg(bg)),
        ]),
        bg,
    );
}

fn draw_sidebar_sub_row(
    frame: &mut Frame<'_>,
    rect: Rect,
    tab_id: &str,
    sub: &SubagentPaneDto,
    state: &MuxAppState,
    pal: &MuxPalette,
) {
    let is_cursor = state.mode == MuxMode::Nav
        && matches!(
            state.selected_entry(),
            Some(NavEntry::Subagent { tab_id: tid, sub_id: sid })
                if tid == tab_id && sid == &sub.id
        );
    let bg = if is_cursor {
        pal.active_bg
    } else {
        pal.panel_bg
    };
    let (glyph, dot_color) = pal.sub_status_style(sub.status);
    let tier = match sub.tier {
        SubagentTier::TierA => "A",
        SubagentTier::TierB => "B",
        SubagentTier::TierC => "C",
    };
    let w = usize::from(rect.width);
    let role = clip_chars(&sub.role, w.saturating_sub(10));
    render_row(
        frame,
        rect,
        Line::from(vec![
            Span::styled("  └ ", Style::default().fg(pal.border).bg(bg)),
            Span::styled(format!("{glyph} "), Style::default().fg(dot_color).bg(bg)),
            Span::styled(
                format!("{role} "),
                Style::default()
                    .fg(if is_cursor { pal.text } else { pal.subtext })
                    .bg(bg),
            ),
            Span::styled(format!("[{tier}]"), Style::default().fg(pal.info).bg(bg)),
        ]),
        bg,
    );
}

fn draw_sidebar_utility_bar(
    frame: &mut Frame<'_>,
    area: Rect,
    hit_map: &mut MuxHitMap,
    pal: &MuxPalette,
) {
    if area.height < 2 {
        return;
    }
    let w = usize::from(area.width);
    render_row(
        frame,
        Rect::new(area.x, area.y, area.width, 1),
        Line::from(vec![
            Span::styled(" ", Style::default().bg(pal.panel_bg)),
            Span::styled(
                hline_rule(w.saturating_sub(2)),
                Style::default().fg(pal.border).bg(pal.panel_bg),
            ),
        ]),
        pal.panel_bg,
    );

    let y = area.y.saturating_add(1);
    let row_rect = Rect::new(area.x, y, area.width, 1);
    render_row(
        frame,
        row_rect,
        Line::from(vec![
            Span::styled(" ", Style::default().bg(pal.panel_bg)),
            Span::styled("[c]", Style::default().fg(pal.accent).bg(pal.panel_bg)),
            Span::styled("Cfg ", Style::default().fg(pal.muted).bg(pal.panel_bg)),
            Span::styled("[?]", Style::default().fg(pal.accent).bg(pal.panel_bg)),
            Span::styled("Help ", Style::default().fg(pal.muted).bg(pal.panel_bg)),
            Span::styled("[q]", Style::default().fg(pal.accent).bg(pal.panel_bg)),
            Span::styled("Quit", Style::default().fg(pal.muted).bg(pal.panel_bg)),
        ]),
        pal.panel_bg,
    );
    hit_map.config_btn_rect = Some(Rect::new(area.x.saturating_add(1), y, 6, 1));
    hit_map.help_btn_rect = Some(Rect::new(area.x.saturating_add(8), y, 7, 1));
    hit_map.quit_btn_rect = Some(Rect::new(area.x.saturating_add(16), y, 7, 1));
}

fn draw_compact_sidebar(
    frame: &mut Frame<'_>,
    area: Rect,
    state: &MuxAppState,
    hit_map: &mut MuxHitMap,
    pal: &MuxPalette,
) {
    let block = Block::default()
        .borders(Borders::RIGHT)
        .border_style(
            Style::default()
                .fg(sidebar_border_color(state, pal))
                .bg(pal.panel_bg),
        )
        .style(Style::default().bg(pal.panel_bg));
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width < 2 || inner.height < 4 {
        return;
    }

    let mon_rect = Rect::new(inner.x, inner.y, inner.width, 1);
    hit_map.monitor_rect = Some(mon_rect);
    let mon_bg = if state.is_monitor_selected() {
        pal.active_bg
    } else {
        pal.panel_bg
    };
    render_row(
        frame,
        mon_rect,
        Line::styled(
            " ◉",
            Style::default()
                .fg(pal.text)
                .bg(mon_bg)
                .add_modifier(Modifier::BOLD),
        ),
        mon_bg,
    );

    let dir_rect = Rect::new(inner.x, inner.y.saturating_add(1), inner.width, 1);
    hit_map.director_rect = Some(dir_rect);
    render_row(
        frame,
        dir_rect,
        Line::styled(" ★", Style::default().fg(pal.warning).bg(pal.panel_bg)),
        pal.panel_bg,
    );

    let mut y = inner.y.saturating_add(3);
    let y_limit = inner.y.saturating_add(inner.height.saturating_sub(1));
    for (idx, ws) in state.workspaces.iter().enumerate() {
        if y >= y_limit {
            break;
        }
        let is_active = state.active_workspace_id.as_deref() == Some(ws.id.as_str());
        let bg = if is_active {
            pal.active_bg
        } else {
            pal.panel_bg
        };
        let (dot, color) = pal.workspace_rollup(&state.workspace_all_tabs(&ws.id));
        let row_rect = Rect::new(inner.x, y, inner.width, 1);
        render_row(
            frame,
            row_rect,
            Line::from(vec![
                Span::styled(
                    if is_active { "▎" } else { " " },
                    Style::default().fg(pal.accent).bg(bg),
                ),
                Span::styled(format!("{}", idx + 1), Style::default().fg(pal.text).bg(bg)),
                Span::styled(dot, Style::default().fg(color).bg(bg)),
            ]),
            bg,
        );
        hit_map.workspace_rects.push((row_rect, ws.id.clone()));
        y = y.saturating_add(1);
    }

    let cfg_rect = Rect::new(inner.x, y_limit, inner.width, 1);
    hit_map.config_btn_rect = Some(cfg_rect);
    render_row(
        frame,
        cfg_rect,
        Line::styled(" c", Style::default().fg(pal.muted).bg(pal.panel_bg)),
        pal.panel_bg,
    );
}

fn draw_tab_bar(
    frame: &mut Frame<'_>,
    area: Rect,
    state: &MuxAppState,
    hit_map: &mut MuxHitMap,
    pal: &MuxPalette,
) {
    render_row(frame, area, Line::raw(""), pal.panel_bg);
    if area.width < 12 {
        return;
    }

    let right_x = draw_tab_bar_status_and_pill(frame, area, state, hit_map, pal);
    let mut x = area.x;
    let max_x = right_x.saturating_sub(1);

    if state.is_monitor_selected() {
        let banner = " ◉ Monitor  ·  Director (L3) → Sub-director (L2) → Session (L1) → Task (L0)";
        let avail = usize::from(max_x.saturating_sub(x));
        render_row(
            frame,
            Rect::new(x, area.y, max_x.saturating_sub(x), 1),
            Line::styled(
                clip_chars(banner, avail),
                Style::default().fg(pal.muted).bg(pal.panel_bg),
            ),
            pal.panel_bg,
        );
        return;
    }

    // Leftmost clickable breadcrumb returning to the Daemon Monitor Dashboard.
    let mon_label = if area.width >= 76 {
        " [m] Monitor "
    } else {
        " [m] "
    };
    let mon_w = u16::try_from(mon_label.chars().count()).unwrap_or(5);
    if x.saturating_add(mon_w) <= max_x {
        let mon_rect = Rect::new(x, area.y, mon_w, 1);
        render_row(
            frame,
            mon_rect,
            Line::styled(
                mon_label,
                Style::default()
                    .fg(pal.muted)
                    .bg(pal.panel_bg)
                    .add_modifier(Modifier::BOLD),
            ),
            pal.panel_bg,
        );
        hit_map.monitor_pill_rect = Some(mon_rect);
        x = x.saturating_add(mon_w);
    }

    let displayed_id = state.displayed_tab().map(|t| t.id.as_str());
    let mut chips: Vec<(Cow<'static, str>, &TabDto)> = Vec::new();
    if let Some(dir) = state.director_tab()
        && displayed_id == Some(dir.id.as_str())
    {
        chips.push((Cow::Borrowed("★"), dir));
    } else {
        if let Some(ws_id) = state.active_workspace_id.as_deref()
            && let Some(sd) = state.workspace_subdirector(ws_id)
        {
            chips.push((Cow::Borrowed("◆"), sd));
        }
        for (pos, tab) in state.active_workspace_sessions().into_iter().enumerate() {
            chips.push((Cow::Owned(format!("{}", pos + 1)), tab));
        }
    }

    for (num, tab) in chips {
        let Some(chip_w) = draw_tab_bar_chip(
            frame,
            x,
            area.y,
            max_x,
            &num,
            tab,
            displayed_id == Some(tab.id.as_str()),
            hit_map,
            pal,
        ) else {
            break;
        };
        x = x.saturating_add(chip_w);
    }

    if x.saturating_add(3) <= max_x {
        let add_rect = Rect::new(x, area.y, 3, 1);
        render_row(
            frame,
            add_rect,
            Line::styled(
                " + ",
                Style::default()
                    .fg(pal.muted)
                    .bg(pal.panel_bg)
                    .add_modifier(Modifier::BOLD),
            ),
            pal.panel_bg,
        );
        hit_map.tab_bar_add_rect = Some(add_rect);
    }
}

#[expect(clippy::too_many_arguments, reason = "internal tab-bar chip renderer")]
fn draw_tab_bar_chip(
    frame: &mut Frame<'_>,
    x: u16,
    y: u16,
    max_x: u16,
    num: &str,
    tab: &TabDto,
    is_active: bool,
    hit_map: &mut MuxHitMap,
    pal: &MuxPalette,
) -> Option<u16> {
    let (dot, dot_color) = pal.tab_status_style(tab.status);
    let title = clip_chars(&tab.title, 16);
    let badge = tab.display_badge();
    let bg = if is_active {
        pal.active_bg
    } else {
        pal.panel_bg
    };
    let fg = match tab.effective_role() {
        TabRole::Director if is_active => pal.warning,
        TabRole::Subdirector if is_active => pal.info,
        _ if is_active => pal.text,
        _ => pal.muted,
    };
    let chip_chars =
        3 + num.chars().count() + 1 + title.chars().count() + 2 + badge.chars().count() + 2;
    let chip_w = u16::try_from(chip_chars).unwrap_or(20);
    if x.saturating_add(chip_w) > max_x {
        return None;
    }
    let chip_rect = Rect::new(x, y, chip_w, 1);
    render_row(
        frame,
        chip_rect,
        Line::from(vec![
            Span::styled(
                if is_active { "▎" } else { " " },
                Style::default().fg(pal.accent).bg(bg),
            ),
            Span::styled(format!("{dot} "), Style::default().fg(dot_color).bg(bg)),
            Span::styled(
                format!("{num} {title} "),
                Style::default().fg(fg).bg(bg).add_modifier(if is_active {
                    Modifier::BOLD
                } else {
                    Modifier::empty()
                }),
            ),
            Span::styled(
                format!("[{badge}] "),
                Style::default().fg(pal.driver_color(tab.driver)).bg(bg),
            ),
        ]),
        bg,
    );
    hit_map.tab_bar_rects.push((chip_rect, tab.id.clone()));
    Some(chip_w)
}

fn tab_bar_status_chip(
    state: &MuxAppState,
    wide: bool,
    pal: &MuxPalette,
) -> Option<(String, Color)> {
    if !state.is_monitor_selected() && state.active_pane_id.is_some() {
        let offset = state.parser.screen().scrollback();
        if offset > 0 {
            let label = if wide {
                format!(" [↑{offset} · End] ")
            } else {
                format!(" [↑{offset}] ")
            };
            return Some((label, pal.warning));
        }
    }
    (!state.is_monitor_selected())
        .then(|| {
            state.displayed_tab().map(|t| {
                let label = tab_status_label(t.status, t.exit_code);
                let (_, color) = pal.tab_status_style(t.status);
                (format!(" [{label}] "), color)
            })
        })
        .flatten()
}

fn draw_tab_bar_status_and_pill(
    frame: &mut Frame<'_>,
    area: Rect,
    state: &MuxAppState,
    hit_map: &mut MuxHitMap,
    pal: &MuxPalette,
) -> u16 {
    let wide = area.width >= 78;
    let status_chip = tab_bar_status_chip(state, wide, pal);
    let (pill_spans, pill_w) = if state.is_monitor_selected() {
        let label = " ◉ MONITOR ";
        (
            vec![Span::styled(
                label,
                Style::default()
                    .fg(pal.pill_fg)
                    .bg(pal.accent)
                    .add_modifier(Modifier::BOLD),
            )],
            label.chars().count(),
        )
    } else if state.mode == MuxMode::Attached && state.prefix_active {
        let label = " ^B PREFIX ";
        (
            vec![Span::styled(
                label,
                Style::default()
                    .fg(pal.pill_fg)
                    .bg(pal.warning)
                    .add_modifier(Modifier::BOLD),
            )],
            label.chars().count(),
        )
    } else if state.mode == MuxMode::Attached {
        let txt = if wide { "PTY · F12→Nav " } else { "PTY " };
        (
            vec![
                Span::styled(" ● ", Style::default().fg(pal.success).bg(pal.active_bg)),
                Span::styled(
                    txt,
                    Style::default()
                        .fg(pal.text)
                        .bg(pal.active_bg)
                        .add_modifier(Modifier::BOLD),
                ),
            ],
            3 + txt.chars().count(),
        )
    } else {
        let label = if state.is_displayed_tab_acp() {
            if wide {
                " ACP · [p]→Prompt "
            } else {
                " ACP "
            }
        } else if wide && state.active_pane_id.is_some() {
            " NAV · Enter→PTY "
        } else {
            " NAV "
        };
        (
            vec![Span::styled(
                label,
                Style::default()
                    .fg(pal.pill_fg)
                    .bg(pal.accent)
                    .add_modifier(Modifier::BOLD),
            )],
            label.chars().count(),
        )
    };

    let status_w = status_chip.as_ref().map_or(0, |(s, _)| s.chars().count());
    let right_w = u16::try_from(status_w + pill_w)
        .unwrap_or(16)
        .min(area.width);
    let right_x = area.x.saturating_add(area.width.saturating_sub(right_w));

    let mut right_spans = Vec::new();
    if let Some((text, color)) = status_chip {
        right_spans.push(Span::styled(
            text,
            Style::default().fg(color).bg(pal.panel_bg),
        ));
    }
    right_spans.extend(pill_spans);
    frame.render_widget(
        Paragraph::new(Line::from(right_spans)).style(Style::default().bg(pal.panel_bg)),
        Rect::new(right_x, area.y, right_w, 1),
    );
    let pill_cols = u16::try_from(pill_w).unwrap_or(5);
    hit_map.mode_pill_rect = Some(Rect::new(
        area.x.saturating_add(area.width.saturating_sub(pill_cols)),
        area.y,
        pill_cols,
        1,
    ));
    right_x
}

fn draw_main_pane(
    frame: &mut Frame<'_>,
    area: Rect,
    state: &MuxAppState,
    hit_map: &mut MuxHitMap,
    pal: &MuxPalette,
) {
    if state.is_monitor_selected() {
        draw_monitor_dashboard(frame, area, state, hit_map, pal);
        return;
    }
    if state.active_pane_id.is_some() {
        render_vt100_screen(
            frame,
            area,
            state.parser.screen(),
            state.mode == MuxMode::Attached
                && !state.prefix_active
                && state.modal.is_none()
                && state.parser.screen().scrollback() == 0,
        );
        return;
    }
    if let Some((tab, sub)) = state.selected_subagent() {
        draw_subagent_detail(frame, area, tab, sub, state, hit_map, pal);
        return;
    }
    draw_welcome(frame, area, state, pal);
}

/// Blit live `vt100::Screen` cells (text + fg/bg + SGR modifiers) into the Ratatui buffer.
pub(crate) fn render_vt100_screen(
    frame: &mut Frame<'_>,
    area: Rect,
    screen: &vt100::Screen,
    show_cursor: bool,
) {
    let (screen_rows, screen_cols) = screen.size();
    let (screen_rows, screen_cols) = (screen_rows.get(), screen_cols.get());
    let buf = frame.buffer_mut();
    let max_rows = area
        .height
        .min(screen_rows)
        .min(buf.area.bottom().saturating_sub(area.y));
    let max_cols = area
        .width
        .min(screen_cols)
        .min(buf.area.right().saturating_sub(area.x));
    let buf_w = usize::from(buf.area.width);
    let base_x = usize::from(area.x.saturating_sub(buf.area.x));

    for row in 0..max_rows {
        let y = area.y.saturating_add(row);
        if y < buf.area.y || area.x < buf.area.x {
            continue;
        }
        let row_start = usize::from(y - buf.area.y) * buf_w + base_x;
        let Some(dst_row) = buf
            .content
            .get_mut(row_start..row_start + usize::from(max_cols))
        else {
            continue;
        };
        for (col_idx, dst) in dst_row.iter_mut().enumerate() {
            let Ok(col) = u16::try_from(col_idx) else {
                break;
            };
            let Some(vcell) = screen.cell(row, col) else {
                continue;
            };
            if vcell.is_wide_continuation() {
                continue;
            }
            let is_default_attrs = vcell.fgcolor() == vt100::Color::Default
                && vcell.bgcolor() == vt100::Color::Default
                && !vcell.inverse()
                && !vcell.bold()
                && !vcell.italic()
                && !vcell.underline();
            if !vcell.has_contents() {
                if is_default_attrs {
                    if dst.symbol() != " "
                        || dst.fg != Color::Reset
                        || dst.bg != Color::Reset
                        || !dst.modifier.is_empty()
                    {
                        dst.reset();
                    }
                } else {
                    dst.set_symbol(" ");
                    apply_vt_attrs(dst, vcell);
                }
                continue;
            }
            let text = vcell.contents();
            dst.set_symbol(if text.is_empty() { " " } else { text });
            if is_default_attrs {
                dst.fg = Color::Reset;
                dst.bg = Color::Reset;
                dst.modifier = Modifier::empty();
            } else {
                apply_vt_attrs(dst, vcell);
            }
        }
    }

    if show_cursor && !screen.hide_cursor() {
        let (crow, ccol) = screen.cursor_position();
        if crow < max_rows && ccol < max_cols {
            frame.set_cursor_position((area.x.saturating_add(ccol), area.y.saturating_add(crow)));
        }
    }
}

#[inline]
fn apply_vt_attrs(dst: &mut ratatui::buffer::Cell, vcell: &vt100::Cell) {
    dst.fg = map_vt_color(vcell.fgcolor());
    dst.bg = map_vt_color(vcell.bgcolor());
    let mut modifier = Modifier::empty();
    if vcell.inverse() {
        modifier |= Modifier::REVERSED;
    }
    if vcell.bold() {
        modifier |= Modifier::BOLD;
    }
    if vcell.italic() {
        modifier |= Modifier::ITALIC;
    }
    if vcell.underline() {
        modifier |= Modifier::UNDERLINED;
    }
    dst.modifier = modifier;
}

fn draw_subagent_detail(
    frame: &mut Frame<'_>,
    area: Rect,
    tab: &TabDto,
    sub: &SubagentPaneDto,
    state: &MuxAppState,
    hit_map: &mut MuxHitMap,
    pal: &MuxPalette,
) {
    let mut lines = vec![
        Line::styled(
            format!(
                "Subagent `{}` under #{} {} ({})",
                sub.id, tab.index, tab.title, sub.runtime
            ),
            Style::default().fg(pal.text).add_modifier(Modifier::BOLD),
        ),
        Line::styled(
            format!(
                "Role: {} · Tier: {:?} · Status: {:?}",
                sub.role, sub.tier, sub.status
            ),
            Style::default().fg(pal.muted),
        ),
    ];
    if let Some(wt) = &sub.worktree_path {
        lines.push(Line::styled(
            format!("Worktree: {wt}"),
            Style::default().fg(pal.muted),
        ));
    }
    if let Some(err) = &sub.error {
        lines.push(Line::styled(
            format!("Error: {err}"),
            Style::default().fg(pal.danger),
        ));
    }
    lines.push(Line::raw(""));
    let body = state
        .inspected_sub_result
        .as_ref()
        .and_then(|r| r.artifact_content.as_deref())
        .or(sub.summary.as_deref())
        .unwrap_or(&sub.prompt_preview);
    for l in body.lines() {
        lines.push(Line::styled(l.to_owned(), Style::default().fg(pal.subtext)));
    }
    let inner_w = usize::from(area.width.saturating_sub(4)).max(1);
    let inner_h = usize::from(area.height.saturating_sub(2));
    let wrapped_rows: usize = lines
        .iter()
        .map(|line| line.width().div_ceil(inner_w).max(1))
        .sum();
    let max_scroll = u16::try_from(wrapped_rows.saturating_sub(inner_h)).unwrap_or(u16::MAX);
    hit_map.artifact_max_scroll = max_scroll;
    let clamped_scroll = state.artifact_scroll.min(max_scroll);

    let block = Block::default()
        .title(Span::styled(
            " Leaf Subagent Output (Wheel/PgUp/PgDn to scroll) ",
            Style::default().fg(pal.text),
        ))
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(Style::default().fg(pal.border))
        .padding(Padding::new(1, 1, 0, 0));
    frame.render_widget(
        Paragraph::new(lines)
            .block(block)
            .wrap(Wrap { trim: false })
            .scroll((clamped_scroll, 0)),
        area,
    );
}

fn draw_welcome(frame: &mut Frame<'_>, area: Rect, state: &MuxAppState, pal: &MuxPalette) {
    let heading = match state.selected_entry() {
        Some(NavEntry::Director) => "Global Director (L3) is not running",
        Some(NavEntry::Subdirector { .. }) => "Workspace Sub-director (L2) is not running",
        _ => "No open sessions in this workspace",
    };
    let mut lines = vec![
        Line::raw(""),
        Line::from(vec![
            Span::styled(
                "  ◈ hrn",
                Style::default().fg(pal.text).add_modifier(Modifier::BOLD),
            ),
            Span::styled(format!("  ·  {heading}"), Style::default().fg(pal.muted)),
        ]),
    ];

    if let Some(ws) = state.active_workspace() {
        let branch = ws
            .git_branch
            .as_deref()
            .map_or_else(String::new, |b| format!("  ⎇ {b}"));
        lines.push(Line::raw(""));
        lines.push(Line::from(vec![
            Span::styled("  Workspace  ", Style::default().fg(pal.muted)),
            Span::styled(
                ws.name.clone(),
                Style::default().fg(pal.text).add_modifier(Modifier::BOLD),
            ),
            Span::styled(branch, Style::default().fg(pal.info)),
        ]));
        lines.push(Line::styled(
            format!("             {}", ws.cwd),
            Style::default().fg(pal.muted),
        ));
    }

    lines.push(Line::raw(""));
    let hint = |key: &'static str, desc: &'static str| {
        Line::from(vec![
            Span::styled("  ", Style::default()),
            Span::styled(
                format!(" {key} "),
                Style::default()
                    .fg(pal.text)
                    .bg(pal.active_bg)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(format!("  {desc}"), Style::default().fg(pal.subtext)),
        ])
    };
    lines.push(hint("m", "Open Daemon Monitor Dashboard"));
    lines.push(hint(
        "d",
        "Start or attach L3 Global Director (all workspaces)",
    ));
    lines.push(hint(
        "s",
        "Start or attach L2 Workspace Sub-director (scoped)",
    ));
    lines.push(hint("a", "Start a new default session in this workspace"));
    lines.push(hint("t", "Open a Shell terminal in this workspace"));
    lines.push(hint(
        "n",
        "Choose session driver (hrn / shell / claude / codex / agy)",
    ));
    lines.push(hint("c", "Configure daemon drivers, models & auto-start"));
    lines.push(hint("W", "Create a new workspace"));
    lines.push(hint("?", "Show all shortcuts & Ctrl+b prefix commands"));

    frame.render_widget(
        Paragraph::new(lines).style(Style::default().bg(pal.panel_bg)),
        area,
    );
}

const FOOTER_PREFIX_PAIRS: &[(&str, &str)] = &[
    ("m", "monitor"),
    ("0/D", "director"),
    ("s", "sub-dir"),
    ("a", "session"),
    ("t", "shell"),
    ("c", "new"),
    ("R", "restart"),
    ("W", "space"),
    ("C", "config"),
    ("b", "sidebar"),
    ("d", "detach"),
    ("?", "help"),
];

const FOOTER_ATTACHED_PAIRS: &[(&str, &str)] = &[
    ("^B", "prefix"),
    ("^B m", "monitor"),
    ("^B a", "session"),
    ("^B R", "restart"),
    ("F12", "nav"),
    ("S-drag", "copy"),
    ("^B d", "detach"),
];

const FOOTER_MONITOR_PAIRS: &[(&str, &str)] = &[
    ("d", "director"),
    ("s", "sub-dir"),
    ("W", "+space"),
    ("a", "+session"),
    ("t", "shell"),
    ("n", "pick"),
    ("R", "restart"),
    ("c", "config"),
    ("?", "help"),
    ("q", "detach"),
    ("Q", "stop"),
];

const FOOTER_EXITED_PAIRS: &[(&str, &str)] = &[
    ("R", "resume"),
    ("x", "close"),
    ("m", "monitor"),
    ("d", "dir"),
    ("s", "sub"),
    ("a", "+sess"),
    ("?", "help"),
    ("q", "detach"),
];

fn draw_footer(frame: &mut Frame<'_>, area: Rect, state: &MuxAppState, pal: &MuxPalette) {
    draw_footer_hints(frame, area, state, pal);
    if state.status_notice.is_none() && state.mode != MuxMode::Attached {
        draw_update_badge(frame, area, state, pal);
    }
}

/// Right-aligned `hrn vX available` on the footer row; dropped on narrow terminals.
fn draw_update_badge(frame: &mut Frame<'_>, area: Rect, state: &MuxAppState, pal: &MuxPalette) {
    let Some(version) = &state.update_badge else {
        return;
    };
    let text = format!(" hrn v{version} available ");
    let Ok(width) = u16::try_from(text.chars().count()) else {
        return;
    };
    if area.width < width.saturating_add(UPDATE_BADGE_MIN_HINTS) {
        return;
    }
    let badge = Rect {
        x: area.x + area.width - width,
        width,
        ..area
    };
    let line = Line::from(Span::styled(
        text,
        Style::default()
            .fg(pal.pill_fg)
            .bg(pal.accent)
            .add_modifier(Modifier::BOLD),
    ));
    render_row(frame, badge, line, pal.panel_bg);
}

const UPDATE_BADGE_MIN_HINTS: u16 = 80;

fn draw_footer_hints(frame: &mut Frame<'_>, area: Rect, state: &MuxAppState, pal: &MuxPalette) {
    if let Some(notice) = &state.status_notice {
        let line = Line::from(vec![
            Span::styled(
                " ! ",
                Style::default()
                    .fg(pal.pill_fg)
                    .bg(pal.warning)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                format!(" {notice}"),
                Style::default().fg(pal.text).bg(pal.panel_bg),
            ),
        ]);
        render_row(frame, area, line, pal.panel_bg);
        return;
    }

    if state.active_pane_id.is_some() && state.parser.screen().scrollback() > 0 {
        return render_footer_pairs(
            frame,
            area,
            &[
                ("Wheel/PgUp/PgDn", "scroll history"),
                ("Home", "top"),
                ("End/Esc", "back to live"),
            ],
            pal,
        );
    }

    let pairs: &[(&str, &str)] = if state.mode == MuxMode::Attached && state.prefix_active {
        FOOTER_PREFIX_PAIRS
    } else if state.mode == MuxMode::Attached {
        FOOTER_ATTACHED_PAIRS
    } else if state.is_monitor_selected() {
        FOOTER_MONITOR_PAIRS
    } else if state.displayed_tab().is_some_and(|t| !is_tab_alive(t)) {
        FOOTER_EXITED_PAIRS
    } else {
        let sidebar_label = match state.sidebar_view {
            SidebarView::Full => "compact",
            SidebarView::Compact => "hide",
            SidebarView::Hidden => "sidebar",
        };
        return render_footer_pairs(
            frame,
            area,
            &[
                ("m", "monitor"),
                ("Enter", "pty"),
                ("d", "dir"),
                ("s", "sub"),
                ("a", "+sess"),
                ("t", "sh"),
                ("r", "ren"),
                ("R", "restart"),
                ("x", "close"),
                ("b", sidebar_label),
                ("?", "help"),
                ("q", "detach"),
            ],
            pal,
        );
    };
    render_footer_pairs(frame, area, pairs, pal);
}

fn render_footer_pairs(
    frame: &mut Frame<'_>,
    area: Rect,
    pairs: &[(&str, &str)],
    pal: &MuxPalette,
) {
    let mut spans = vec![Span::styled(" ", Style::default().bg(pal.panel_bg))];
    for (idx, (key, label)) in pairs.iter().enumerate() {
        if idx > 0 {
            spans.push(Span::styled(
                " · ",
                Style::default().fg(pal.border).bg(pal.panel_bg),
            ));
        }
        spans.push(Span::styled(
            *key,
            Style::default()
                .fg(pal.subtext)
                .bg(pal.panel_bg)
                .add_modifier(Modifier::BOLD),
        ));
        spans.push(Span::styled(
            format!(" {label}"),
            Style::default().fg(pal.muted).bg(pal.panel_bg),
        ));
    }
    render_row(frame, area, Line::from(spans), pal.panel_bg);
}

pub(crate) fn render_row(frame: &mut Frame<'_>, area: Rect, line: Line<'_>, bg: Color) {
    frame.render_widget(Paragraph::new(line).style(Style::default().bg(bg)), area);
}

fn map_vt_color(color: vt100::Color) -> Color {
    match color {
        vt100::Color::Default => Color::Reset,
        vt100::Color::Idx(i) => Color::Indexed(i),
        vt100::Color::Rgb(r, g, b) => Color::Rgb(r, g, b),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    #[test]
    fn renders_colored_and_inverse_vt100_screen_into_ratatui_buffer() {
        let mut parser = crate::vt::parser(10, 40, 0);
        parser.process(b"\x1b[32mhello\x1b[0m\x1b[7m!\x1b[0m");
        let backend = TestBackend::new(40, 10);
        let mut term = Terminal::new(backend).expect("test terminal");
        term.draw(|f| {
            let area = f.area();
            render_vt100_screen(f, area, parser.screen(), true);
        })
        .expect("draw");
        let buf = term.backend().buffer();
        assert_eq!(buf.cell((0, 0)).expect("c0").symbol(), "h");
        assert_eq!(buf.cell((0, 0)).expect("c0").fg, Color::Indexed(2));
        assert_eq!(buf.cell((5, 0)).expect("c5").symbol(), "!");
        assert!(
            buf.cell((5, 0))
                .expect("c5")
                .modifier
                .contains(Modifier::REVERSED)
        );
    }

    fn footer_text(state: &MuxAppState, cols: u16) -> String {
        let mut term = Terminal::new(TestBackend::new(cols, 1)).expect("test terminal");
        term.draw(|f| draw_footer(f, f.area(), state, &state.palette))
            .expect("draw");
        let buf = term.backend().buffer();
        (0..cols)
            .map(|x| buf.cell((x, 0)).expect("cell").symbol().to_owned())
            .collect()
    }

    #[test]
    fn update_badge_shows_in_nav_footer_only() {
        let mut state = MuxAppState::new(std::path::PathBuf::from("."), 160, 40);
        assert!(!footer_text(&state, 160).contains("available"));

        state.update_badge = Some("0.1.5".to_owned());
        assert!(footer_text(&state, 160).ends_with(" hrn v0.1.5 available "));
        assert!(
            !footer_text(&state, 60).contains("available"),
            "narrow terminals keep the key hints"
        );

        state.mode = MuxMode::Attached;
        assert!(!footer_text(&state, 160).contains("available"));
        state.mode = MuxMode::Nav;
        state.status_notice = Some("daemon disconnected".to_owned());
        assert!(!footer_text(&state, 160).contains("available"));
    }
}
