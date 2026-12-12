//! Keyboard input. Priority: `ctrl+c`, the session picker, a pending approval, global
//! keys, the completion popup, and finally the editor.

use super::{App, ESC_DOUBLE_WINDOW, Overlay, QUIT_WINDOW};
use crate::ask::AskAction;
use crate::imgview;
use crate::picker::Action;
use crate::port::DoubleEscapeAction;
use crate::slash::{self, Choice};
use crate::transcript::Level;
use crate::tree::TreeMode;
use crate::vim::{VimAction, VimMode};
use crossterm::event::{
    Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEventKind,
};
use std::time::Instant;

fn is_press(event: &Event) -> bool {
    matches!(event, Event::Key(key) if key.kind != KeyEventKind::Release)
}

/// Match `Ctrl+C` across terminals and Windows `ConPTY` layouts: raw ETX (`\x03`) regardless of
/// modifiers, or `Ctrl` (without `Alt`) + Latin `c`/`C` or Cyrillic `с`/`С` (physical `VK_C`).
fn is_ctrl_c(key: KeyEvent) -> bool {
    if matches!(key.code, KeyCode::Char('\x03')) {
        return true;
    }
    let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
    let alt = key.modifiers.contains(KeyModifiers::ALT);
    ctrl && !alt && matches!(key.code, KeyCode::Char('c' | 'C' | '\u{0441}' | '\u{0421}'))
}

/// Match `Ctrl+D` across terminals and Windows `ConPTY` layouts: raw EOT (`\x04`) regardless of
/// modifiers, or `Ctrl` (without `Alt`) + Latin `d`/`D` or Cyrillic `в`/`В` (physical `VK_D`).
fn is_ctrl_d(key: KeyEvent) -> bool {
    if matches!(key.code, KeyCode::Char('\x04')) {
        return true;
    }
    let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
    let alt = key.modifiers.contains(KeyModifiers::ALT);
    ctrl && !alt && matches!(key.code, KeyCode::Char('d' | 'D' | '\u{0432}' | '\u{0412}'))
}

fn burst_plain_text(events: &[Event]) -> Option<String> {
    if events.len() < 4 {
        return None;
    }
    let mut out = String::with_capacity(events.len());
    for event in events {
        let Event::Key(key) = event else {
            return None;
        };
        if key.kind == KeyEventKind::Release {
            continue;
        }
        let mods = key.modifiers - KeyModifiers::SHIFT;
        if !mods.is_empty() {
            return None;
        }
        let KeyCode::Char(c) = key.code else {
            return None;
        };
        out.push(c);
    }
    Some(out)
}

impl App {
    pub(super) fn on_terminal(&mut self, events: Vec<Event>) {
        // On Windows consoles without bracketed paste, dragging or pasting an image file path
        // arrives as a single burst of character keys: attach it as `[Image #N]` automatically.
        if self.overlay.is_none()
            && self.approvals.is_empty()
            && self.active_ask.is_none()
            && let Some(burst_text) = burst_plain_text(&events)
            && let Some(path) = imgview::unquote_image_path(&burst_text, &self.cwd)
        {
            self.attach_image_path(&path);
            return;
        }
        let mut events = events.into_iter().peekable();
        while let Some(event) = events.next() {
            match event {
                Event::Key(key) if key.kind != KeyEventKind::Release => {
                    // Without bracketed paste (the Windows console), a paste arrives as a burst
                    // of keys: an Enter followed by more keys in the same read is a newline.
                    let burst = events.peek().is_some_and(is_press);
                    self.on_key(key, burst);
                    self.sync_pending_images();
                }
                Event::Mouse(ev) if matches!(ev.kind, MouseEventKind::Down(MouseButton::Left)) => {
                    self.on_mouse_click(ev.row);
                }
                Event::FocusGained => self.notify.set_focused(true),
                Event::FocusLost => self.notify.set_focused(false),
                Event::Paste(text) => {
                    match &mut self.overlay {
                        Some(Overlay::Login { view, .. }) => view.paste(&text),
                        None if self.approvals.is_empty() && self.active_ask.is_none() => {
                            if text.is_empty() {
                                self.paste_clipboard();
                            } else if let Some(path) = imgview::unquote_image_path(&text, &self.cwd)
                            {
                                self.attach_image_path(&path);
                            } else {
                                self.vim.paste_text_raw(&mut self.editor, &text);
                            }
                        }
                        Some(_) | None => {}
                    }
                    self.sync_pending_images();
                }
                _ => {}
            }
        }
    }

    fn on_key(&mut self, key: KeyEvent, burst: bool) {
        if is_ctrl_c(key) {
            self.ctrl_c();
            return;
        }
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        if self.quit_armed.take().is_some() {
            self.flash = None;
        }
        if key.code != KeyCode::Esc && self.esc_armed.take().is_some() {
            self.flash = None;
        }
        if key.code != KeyCode::Left && self.left_armed.take().is_some() {
            self.flash = None;
        }
        if self.overlay_key(key, burst) {
            return;
        }
        if !self.approvals.is_empty() {
            if !self.on_approval_key(key) {
                // Never allow mode cycling or plan toggling while an approval dock is open (blocks
                // bypassing the 500 ms guard or accidentally switching to yolo via Ctrl+Y).
                if matches!(
                    self.keymap.action(key),
                    Some("app.mode.cycle" | "app.plan.toggle")
                ) {
                    self.flash("answer the pending approval before switching mode");
                } else {
                    self.global_key(key);
                }
            }
            return;
        }
        if let Some((panel, _)) = &mut self.active_ask {
            match panel.key(key, Instant::now()) {
                AskAction::Stay => {}
                AskAction::Submit(submission) => {
                    if let Some((_, prompt)) = self.active_ask.take() {
                        prompt.answer(Some(submission));
                    }
                    self.advance_ask();
                }
                AskAction::Cancel => {
                    if let Some((_, prompt)) = self.active_ask.take() {
                        prompt.answer(None);
                    }
                    self.advance_ask();
                }
            }
            return;
        }
        // Escape precedence: popup dismiss -> Vim Insert/Visual/Replace->Normal -> cancel pending
        // Vim operator/count -> app Escape behavior (interrupt or double-Esc).
        if key.code == KeyCode::Esc {
            if !self.completions().is_empty() {
                self.popup.dismissed_for = Some(self.editor.text());
                return;
            }
            if self.vim.handle_key(key, &mut self.editor) == VimAction::Consumed {
                return;
            }
        }
        // In Vim Normal mode, Ctrl+R performs Vim redo instead of app.history.search.
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        if ctrl
            && !alt
            && self.vim.is_enabled()
            && self.vim.mode() == VimMode::Normal
            && matches!(key.code, KeyCode::Char('r' | 'R'))
            && self.vim.handle_key(key, &mut self.editor) == VimAction::Consumed
        {
            return;
        }
        // Ctrl chords, Enter, and Tab always cancel pending Vim operators/counts and run normally.
        if (ctrl && !alt)
            || is_ctrl_d(key)
            || matches!(key.code, KeyCode::Enter | KeyCode::Tab | KeyCode::BackTab)
        {
            self.vim.cancel_pending();
        }
        if self.global_key(key) || self.popup_key(key) {
            return;
        }
        self.editor_key(key, burst);
    }

    /// Keys the overlays answer to before the prompt sees anything: a slash-command view, the
    /// history search, the login form, the image modal, the session picker, the tree, etc.
    /// Returns `true` when an overlay consumed the key.
    fn overlay_key(&mut self, key: KeyEvent, burst: bool) -> bool {
        match &self.overlay {
            None => return false,
            Some(Overlay::CommitModal(_)) => self.commit_modal_key(key),
            Some(Overlay::GitUi(_)) => self.git_ui_key(key),
            Some(Overlay::AgentHub(_)) => self.agent_hub_key(key),
            Some(Overlay::AgentsHub(_)) => self.agents_hub_key(key),
            Some(Overlay::ModelHub(_)) => self.model_hub_key(key),
            Some(Overlay::SettingsUi(_)) => self.settings_ui_key(key),
            Some(Overlay::LocalPicker(_)) => self.local_picker_key(key),
            Some(Overlay::LinkHints(_)) => self.link_hints_key(key),
            Some(Overlay::RemoteQr(_)) => self.remote_qr_key(key),
            Some(Overlay::View(_)) => self.view_key(key),
            Some(Overlay::History(_)) => self.history_key(key),
            Some(Overlay::Login { .. }) => self.login_key(key, burst),
            Some(Overlay::Logout(_)) => self.logout_key(key),
            Some(Overlay::Setup(_)) => self.setup_key(key),
            Some(Overlay::ImageModal(_)) => {
                if imgview::ImageModal::closes_on(key) {
                    self.close_overlay();
                }
            }
            Some(Overlay::Btw(_)) => self.btw_key(key),
            Some(Overlay::Picker(_)) => self.picker_key(key),
            Some(Overlay::Tree(_)) => self.handle_tree_key(key),
        }
        true
    }

    fn view_key(&mut self, key: KeyEvent) {
        let Some(Overlay::View(view)) = &mut self.overlay else {
            return;
        };
        match view.key(key, self.overlay_area) {
            crate::views::ViewAction::Stay => {}
            crate::views::ViewAction::Close => self.close_overlay(),
        }
    }

    fn history_key(&mut self, key: KeyEvent) {
        let Some(Overlay::History(search)) = &mut self.overlay else {
            return;
        };
        match search.key(key) {
            crate::history::Action::Stay => {}
            crate::history::Action::Close => self.close_overlay(),
            crate::history::Action::Use(prompt) => {
                self.close_overlay();
                self.editor.set(&prompt);
            }
        }
    }

    /// The session picker: navigation plus the pin/delete/import chords.
    fn picker_key(&mut self, key: KeyEvent) {
        let Some(Overlay::Picker(picker)) = &mut self.overlay else {
            return;
        };
        if !picker.in_import_view() {
            if self.keymap.is("app.session.pin", key) {
                if let Some(id) = picker.selected_id() {
                    self.toggle_pin(Some(&id), true);
                }
                return;
            }
            if self.keymap.is("app.session.unpin", key) {
                if let Some(id) = picker.selected_id() {
                    self.toggle_pin(Some(&id), false);
                }
                return;
            }
            if self.keymap.is("app.session.delete", key) {
                if let Some(id) = picker.selected_id() {
                    self.delete_session_prompt(Some(&id));
                }
                return;
            }
        }
        match picker.key(key) {
            Action::Stay => {}
            Action::Close => self.close_overlay(),
            Action::Resume(id) => {
                self.close_overlay();
                self.resume(&id);
            }
            Action::OpenImport => self.open_import_picker(),
            Action::Import { source, id } => self.import_external_session(&source, &id),
        }
    }

    fn ctrl_c(&mut self) {
        let now = self.now();
        if self
            .quit_armed
            .is_some_and(|at| now.duration_since(at) < QUIT_WINDOW)
        {
            self.quit = true;
            return;
        }
        self.close_overlay();
        self.esc_armed = None;
        self.left_armed = None;
        self.vim.reset_for_new_draft();
        if self.editor.is_blank() {
            self.flash("press ctrl+c again to quit");
        } else {
            self.editor
                .clear_draft(self.appearance.recall_cleared_drafts);
            self.flash("input cleared · ctrl+c again to quit");
        }
        self.quit_armed = Some(now);
    }

    fn global_key(&mut self, key: KeyEvent) -> bool {
        if let Some(action) = self.keymap.global_action(key) {
            self.dispatch_global_action(action);
            return true;
        }
        if key.code == KeyCode::Esc {
            if !self.completions().is_empty() {
                self.popup.dismissed_for = Some(self.editor.text());
            } else if self.focused_agent.is_some() {
                if key.modifiers.contains(KeyModifiers::SHIFT) {
                    if self.is_busy() {
                        self.interrupt();
                    } else {
                        self.flash("subagent is not running · press esc for agent hub");
                    }
                } else {
                    self.unfocus_agent();
                    self.open_agent_hub();
                }
            } else if self.suspend_loop_on_esc() {
            } else if self.is_busy() {
                self.interrupt();
            } else {
                self.on_idle_escape();
            }
            return true;
        }
        false
    }

    fn on_idle_escape(&mut self) {
        let now = Instant::now();
        let has_input = !self.editor.is_blank() || self.images.has_pending();
        if self.focused_agent.is_some() && !has_input {
            self.unfocus_agent();
            return;
        }
        if self
            .esc_armed
            .take()
            .is_some_and(|at| now.duration_since(at) < ESC_DOUBLE_WINDOW)
        {
            self.flash = None;
            if has_input {
                self.editor.set("");
                self.images.clear_pending();
                self.vim.reset_for_new_draft();
                self.flash("input cleared");
            } else {
                match self.double_escape_action {
                    DoubleEscapeAction::Tree => self.open_tree(),
                    DoubleEscapeAction::Rewind => self.open_tree_mode(TreeMode::Branch),
                    DoubleEscapeAction::None => {}
                }
            }
            return;
        }
        self.esc_armed = Some(now);
        if has_input {
            self.flash("press esc again to clear input");
        } else {
            match self.double_escape_action {
                DoubleEscapeAction::Tree => {
                    self.flash("press esc again to open session tree (rewind/fork)");
                }
                DoubleEscapeAction::Rewind => {
                    self.flash("press esc again to rewind / branch");
                }
                DoubleEscapeAction::None => {}
            }
        }
    }

    /// Completions for the current input, unless the popup was dismissed for exactly this text.
    pub(super) fn completions(&self) -> Vec<Choice> {
        let text = self.editor.text();
        if !text.starts_with('/') || self.popup.dismissed_for.as_deref() == Some(text.as_str()) {
            return Vec::new();
        }
        let loop_help = self.loop_autocomplete_help();
        slash::complete_with_loop(
            &text,
            &self.backend.model_aliases(),
            &self.backend.custom_commands(),
            Some(&loop_help),
        )
    }

    fn popup_key(&mut self, key: KeyEvent) -> bool {
        let choices = self.completions();
        let count = choices.len();
        if count == 0 {
            return false;
        }
        let selected = self.popup.selected.min(count - 1);
        match key.code {
            KeyCode::Up => self.popup.selected = (selected + count - 1) % count,
            KeyCode::Down => self.popup.selected = (selected + 1) % count,
            KeyCode::Tab | KeyCode::Enter if key.modifiers.is_empty() => {
                let Some(choice) = choices.get(selected) else {
                    return false;
                };
                if key.code == KeyCode::Enter
                    && choice.text.trim_end() == self.editor.text().trim_end()
                {
                    return false;
                }
                self.editor.set(&choice.text);
                self.popup.selected = 0;
                if key.code == KeyCode::Enter && choice.complete {
                    self.submit();
                }
            }
            _ => return false,
        }
        true
    }

    fn editor_key(&mut self, key: KeyEvent, burst: bool) {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        let shift = key.modifiers.contains(KeyModifiers::SHIFT);
        if self.keymap.is("app.message.followUp", key) && self.is_busy() {
            self.vim.cancel_pending();
            self.queue_follow_up();
            return;
        }
        if self.keymap.is("app.message.dequeue", key) && self.dequeue_follow_up() {
            self.vim.cancel_pending();
            return;
        }
        if self.keymap.is("app.clipboard.pasteTextRaw", key) {
            self.paste_clipboard_text_raw();
            return;
        }
        if self.keymap.is("app.clipboard.pasteImage", key) {
            self.vim.cancel_pending();
            self.paste_clipboard();
            return;
        }
        if self.vim.handle_key(key, &mut self.editor) == VimAction::Consumed {
            return;
        }
        if is_ctrl_d(key) {
            if !self.is_busy() && self.editor.is_blank() && !self.images.has_pending() {
                self.quit = true;
            } else if !self.editor.is_blank() {
                self.editor.delete();
            }
            return;
        }
        if self.keymap.is("app.editor.newline", key)
            || matches!(key.code, KeyCode::Char('\n'))
            || (matches!(key.code, KeyCode::Enter | KeyCode::Char('\r'))
                && (shift || ctrl || alt || burst))
        {
            self.editor.insert_char('\n');
            return;
        }
        let recall = self.appearance.recall_cleared_drafts;
        let e = &mut self.editor;
        match key.code {
            KeyCode::Enter => {
                if self.editor.cursor() > 0
                    && self.editor.chars().get(self.editor.cursor() - 1) == Some(&'\\')
                {
                    self.editor.backspace();
                    self.editor.insert_char('\n');
                } else if self.is_busy() && self.editor.is_blank() && !self.images.has_pending() {
                    self.promote_followup_to_steer();
                } else {
                    self.submit();
                }
            }
            // AltGr arrives as ctrl+alt on Windows: it types a character.
            KeyCode::Char(c) if ctrl && alt => e.insert_char(c),
            KeyCode::Char('j') if ctrl => e.insert_char('\n'),
            KeyCode::Char('a') if ctrl => e.home(),
            KeyCode::Char('e') if ctrl => e.end(),
            KeyCode::Char('u') if ctrl => e.kill_to_start(),
            KeyCode::Char('k') if ctrl => e.kill_to_end(),
            KeyCode::Char('w') if ctrl => e.delete_word(),
            KeyCode::Char('b') if alt => e.word_left(),
            KeyCode::Char('f') if alt => e.word_right(),
            KeyCode::Char(c) if !ctrl && !alt => e.insert_char(c),
            KeyCode::Backspace if ctrl || alt => e.delete_word(),
            KeyCode::Backspace => e.backspace(),
            KeyCode::Delete => e.delete(),
            KeyCode::Left if ctrl || alt => e.word_left(),
            KeyCode::Left => {
                if self.editor.is_blank() && !self.images.has_pending() {
                    self.on_empty_left_key();
                } else {
                    self.editor.left();
                }
            }
            KeyCode::Right if ctrl || alt => e.word_right(),
            KeyCode::Right => e.right(),
            KeyCode::Home => e.home(),
            KeyCode::End => e.end(),
            // At the first or last row the arrows browse cleared drafts (first) then prompt history.
            KeyCode::Up if !e.up() => e.history_prev_with(recall),
            KeyCode::Down if !e.down() => e.history_next(),
            _ => {}
        }
    }

    /// Send the input: a slash command (built-in or custom), a steer while a turn runs, or a new turn.
    pub(super) fn submit(&mut self) {
        self.sync_pending_images();
        let raw = self.editor.text();
        if raw.trim().is_empty() && !self.images.has_pending() {
            return;
        }
        if self.todo_editing && !raw.trim_start().starts_with('/') {
            self.todo_editing = false;
            let markdown = raw.clone();
            match self.apply_todo_edit(&markdown) {
                Ok(()) => self.flash("todo list updated"),
                Err(err) => {
                    self.notice(Level::Error, err);
                    self.editor.set(&markdown);
                }
            }
            return;
        }
        if let Some(parsed) = slash::parse(&raw) {
            self.editor.take();
            self.popup.dismissed_for = None;
            self.vim.reset_for_new_draft();
            match parsed {
                Ok(command) => self.run_command(command),
                Err(message) => {
                    if let Some((name, args)) = slash::split_command(&raw)
                        && let Some(expanded) = self.backend.expand_custom_command(name, args)
                    {
                        self.send_prompt(&expanded, Some(raw.trim().to_owned()));
                    } else {
                        self.notice(Level::Warn, message);
                    }
                }
            }
            return;
        }
        let text = self.editor.take();
        self.vim.reset_for_new_draft();
        // `//text` sends a literal leading slash.
        let prompt = if text.trim().is_empty() {
            self.images.pending_labels().join(" ")
        } else {
            match text.strip_prefix('/') {
                Some(rest) if rest.starts_with('/') => rest.to_owned(),
                _ => text,
            }
        };
        self.send_prompt(&prompt, None);
    }

    pub(crate) fn send_prompt(&mut self, prompt: &str, display: Option<String>) {
        self.dispatch_prompt(prompt, display, true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::{Options, Task};
    use crate::commit_modal::CommitModal;
    use crate::git_ui::GitWorkbench;
    use crate::history::HistorySearch;
    use crate::links::{HintedLink, LinkHintsOverlay};
    use crate::local_picker::{LocalArtifact, LocalPicker};
    use crate::login::LoginView;
    use crate::port::{
        Backend, CommitPreview, LoginOutcome, LoginProviderChoice, LoginSubmission,
        PinnedAgentsMode, Settings,
    };
    use crate::port_theme::AppearanceConfig;
    use crate::term::{BracketedPasteAssembler, FakeEventSource, read_batch_with};
    use crate::views::TextView;
    use hrn_kernel::{DagNode, HrnError, PermissionMode, Result, SessionMeta, ThinkingLevel, Tier};
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    struct FakeBackend {
        submitted: Arc<Mutex<Vec<String>>>,
        login_submissions: Arc<Mutex<Vec<LoginSubmission>>>,
    }

    impl Backend for FakeBackend {
        fn model_aliases(&self) -> Vec<String> {
            vec!["mock".to_owned()]
        }
        fn pull_goal(&self, _settings: &mut Settings) {}
        fn goal_command(&mut self, _arg: Option<&str>) -> Result<String> {
            Ok(String::new())
        }
        fn modelpreset_command(&mut self, _arg: Option<&str>) -> Result<String> {
            Ok(String::new())
        }
        fn resolve_model(&self, alias: &str) -> Result<String> {
            Ok(alias.to_owned())
        }
        fn apply_settings(&mut self, _settings: &Settings) {}
        fn submit(&mut self, prompt: &str) -> Result {
            if let Ok(mut guard) = self.submitted.lock() {
                guard.push(prompt.to_owned());
            }
            Ok(())
        }
        fn steer(&mut self, _text: &str) {}
        fn interrupt(&mut self) {}
        fn compact(&mut self, _instructions: Option<&str>) -> Result<bool> {
            Ok(false)
        }
        fn new_session(&mut self) {}
        fn sessions(&self) -> Result<Vec<SessionMeta>> {
            Ok(Vec::new())
        }
        fn resume(&mut self, _session_id: &str) -> Result<(SessionMeta, Vec<DagNode>)> {
            Err(HrnError::Config("unused".to_owned()))
        }
        fn start_key_login(&mut self, submission: LoginSubmission) -> Result<Option<LoginOutcome>> {
            if let Ok(mut guard) = self.login_submissions.lock() {
                guard.push(submission.clone());
            }
            Ok(Some(LoginOutcome {
                provider: submission.provider_id,
                summary: "ok".to_owned(),
                aliases: vec!["mock".to_owned()],
            }))
        }
    }

    type SubmittedLog = Arc<Mutex<Vec<String>>>;
    type LoginLog = Arc<Mutex<Vec<LoginSubmission>>>;

    fn make_app() -> (App, SubmittedLog, LoginLog) {
        let submitted = Arc::new(Mutex::new(Vec::new()));
        let login_submissions = Arc::new(Mutex::new(Vec::new()));
        let backend = FakeBackend {
            submitted: Arc::clone(&submitted),
            login_submissions: Arc::clone(&login_submissions),
        };
        let options = Options {
            settings: Settings {
                model: "mock".to_owned(),
                thinking: ThinkingLevel::Off,
                mode: PermissionMode::Default,
                advisor: false,
                advisor_model: None,
                hide_thinking: false,
                goal: None,
                service_tier: Tier::default(),
            },
            cwd: PathBuf::from("."),
            resumed: None,
            recent_sessions: Vec::new(),
            ask_timeout: None,
            theme: None,
            appearance: AppearanceConfig::default(),
            initial_prompt: None,
            initial_flash: None,
            initial_notices: Vec::new(),
            start_restore: false,
            branch_summary: false,
            double_escape_action: DoubleEscapeAction::Tree,
            btw_inject: false,
            pinned_agents: PinnedAgentsMode::default(),
            subagent_live_preview: false,
            mouse: false,
        };
        (
            App::new(Box::new(backend), options),
            submitted,
            login_submissions,
        )
    }

    fn plain_key(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::NONE)
    }

    fn ctrl_key(c: char) -> KeyEvent {
        KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL)
    }

    fn sample_commit_modal() -> CommitModal {
        CommitModal::new(CommitPreview {
            files: vec!["src/lib.rs".to_owned()],
            hunks_kept: 1,
            hunks_skipped: 0,
            diff_preview: String::new(),
            suggested_message: "feat: test".to_owned(),
            changelog_enabled: false,
            has_changelog_file: false,
        })
    }

    #[test]
    fn paste_is_blocked_for_overlays_and_routed_to_login() {
        let (mut app, _, login_submissions) = make_app();

        let blocking_overlays: Vec<(&str, Overlay)> = vec![
            (
                "history",
                Overlay::History(Box::new(HistorySearch::new(vec!["prev".to_owned()]))),
            ),
            (
                "view",
                Overlay::View(Box::new(TextView::new("info".to_owned(), "body"))),
            ),
            (
                "commit_modal",
                Overlay::CommitModal(Box::new(sample_commit_modal())),
            ),
            (
                "git_ui",
                Overlay::GitUi(Box::new(GitWorkbench::empty_for_test())),
            ),
            (
                "local_picker",
                Overlay::LocalPicker(Box::new(LocalPicker::new(
                    PathBuf::from("."),
                    vec![LocalArtifact {
                        rel: "a.txt".to_owned(),
                        path: PathBuf::from("a.txt"),
                        bytes: 4,
                    }],
                ))),
            ),
            (
                "link_hints",
                Overlay::LinkHints(Box::new(LinkHintsOverlay::new(vec![HintedLink {
                    hint: 'a',
                    url: "https://example.com".to_owned(),
                    label: None,
                }]))),
            ),
        ];

        for (label, overlay) in blocking_overlays {
            app.open_overlay(overlay);
            app.paste("should-not-leak");
            assert!(
                app.editor.text().is_empty(),
                "Event::Paste leaked into hidden editor while `{label}` overlay was open"
            );
        }

        // Login overlay still receives Event::Paste cleanly.
        let choice = LoginProviderChoice {
            id: "openai".to_owned(),
            name: "OpenAI".to_owned(),
            hint: "API key".to_owned(),
            configured: false,
            needs_custom_fields: false,
            default_base_url: String::new(),
            default_model: String::new(),
            key_optional: false,
            is_oauth: false,
        };
        app.open_overlay(Overlay::Login {
            view: Box::new(LoginView::for_provider(vec![choice.clone()], choice)),
            return_to_setup: None,
        });
        app.paste("sk-test-12345");
        let text = app.editor.text();
        assert!(text.is_empty(), "{text:?}");
        app.press(plain_key(KeyCode::Enter));
        let received = login_submissions
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();
        assert_eq!(received.len(), 1);
        assert_eq!(
            received.first().map(|s| s.api_key.as_str()),
            Some("sk-test-12345")
        );
    }

    #[test]
    fn ctrl_c_closes_history_and_view_overlays() {
        let (mut app, _, _) = make_app();
        app.open_overlay(Overlay::History(Box::new(HistorySearch::new(vec![
            "cmd".to_owned(),
        ]))));
        app.press(ctrl_key('c'));
        assert!(app.overlay.is_none());
        assert!(!app.should_quit());

        let (mut app, _, _) = make_app();
        app.open_overlay(Overlay::View(Box::new(TextView::new(
            "hotkeys".to_owned(),
            "help",
        ))));
        app.press(ctrl_key('c'));
        assert!(app.overlay.is_none());
        assert!(!app.should_quit());
    }

    #[test]
    fn ctrl_c_works_with_latin_raw_etx_and_cyrillic() {
        let variants = [
            ctrl_key('c'),
            ctrl_key('C'),
            plain_key(KeyCode::Char('\x03')),
            ctrl_key('\u{0441}'), // Cyrillic 'с' on physical VK_C
            ctrl_key('\u{0421}'), // Cyrillic 'С' on physical VK_C
        ];
        for chord in variants {
            let (mut app, _, _) = make_app();
            app.editor.set("draft");
            app.open_overlay(Overlay::View(Box::new(TextView::new(
                "title".to_owned(),
                "body",
            ))));

            app.press(chord);
            assert!(app.overlay.is_none());
            assert!(app.editor.is_blank());
            assert!(!app.should_quit());

            app.press(chord);
            assert!(app.should_quit());
        }
    }

    #[test]
    fn ctrl_d_exits_cleanly_on_blank_idle_editor_and_respects_guards() {
        let variants = [
            ctrl_key('d'),
            ctrl_key('D'),
            plain_key(KeyCode::Char('\x04')),
            ctrl_key('\u{0432}'), // Cyrillic 'в' on physical VK_D
            ctrl_key('\u{0412}'), // Cyrillic 'В' on physical VK_D
        ];
        for chord in variants {
            // Blank idle editor -> immediate clean quit.
            let (mut app, _, _) = make_app();
            app.press(chord);
            assert!(app.should_quit(), "expected clean exit for {chord:?}");

            // Busy -> must NOT quit.
            let (mut app, _, _) = make_app();
            app.task = Task::Turn {
                awaiting_start: false,
            };
            app.press(chord);
            assert!(!app.should_quit(), "must not quit while busy for {chord:?}");

            // Open overlay -> must NOT quit.
            let (mut app, _, _) = make_app();
            app.open_overlay(Overlay::View(Box::new(TextView::new(
                "info".to_owned(),
                "body",
            ))));
            app.press(chord);
            assert!(
                !app.should_quit(),
                "must not quit with overlay open for {chord:?}"
            );

            // Non-blank editor -> deletes char under cursor instead of quitting.
            let (mut app, _, _) = make_app();
            app.editor.set("abc");
            app.editor.home();
            app.press(chord);
            assert!(!app.should_quit());
            assert_eq!(app.editor.text(), "bc");
        }
    }

    #[test]
    fn unbracketed_multiline_burst_keeps_single_buffer_and_enter_submits_once() {
        let (mut app, submitted, _) = make_app();
        let mut stream = FakeEventSource::new(vec![
            (
                Duration::ZERO,
                vec![
                    Event::Key(plain_key(KeyCode::Char('l'))),
                    Event::Key(plain_key(KeyCode::Char('1'))),
                    Event::Key(plain_key(KeyCode::Enter)),
                ],
            ),
            (
                Duration::from_millis(5),
                vec![
                    Event::Key(plain_key(KeyCode::Char('\n'))),
                    Event::Key(plain_key(KeyCode::Char('l'))),
                    Event::Key(plain_key(KeyCode::Char('2'))),
                    Event::Key(plain_key(KeyCode::Enter)),
                ],
            ),
            (
                Duration::from_millis(5),
                vec![
                    Event::Key(plain_key(KeyCode::Char('\n'))),
                    Event::Key(plain_key(KeyCode::Char('l'))),
                    Event::Key(plain_key(KeyCode::Char('3'))),
                ],
            ),
        ]);

        let mut assembler = BracketedPasteAssembler::default();
        let batch = read_batch_with(&mut assembler, false, true, &mut stream);
        let Some(events) = batch else {
            assert!(batch.is_some(), "expected coalesced burst batch");
            return;
        };

        app.on_terminal(events);
        assert_eq!(app.editor.text(), "l1\nl2\nl3");
        let before = submitted.lock().map(|g| g.clone()).unwrap_or_default();
        assert!(before.is_empty(), "burst must not prematurely submit");

        app.press(plain_key(KeyCode::Enter));
        let after = submitted.lock().map(|g| g.clone()).unwrap_or_default();
        assert_eq!(after, vec!["l1\nl2\nl3".to_owned()]);
    }
}
