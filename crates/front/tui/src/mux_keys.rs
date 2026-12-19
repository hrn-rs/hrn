//! Key-event to VT100/xterm byte-sequence encoder and mux shortcut classifier for `hrn-mux`.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

/// Special shortcut intercepted while attached directly to a live PTY pane.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AttachedShortcut {
    /// `F12`, `Alt+Esc`, or `Ctrl+]` (including Cyrillic `Ctrl+ъ`) returns focus to Navigation mode.
    DetachToNav,
    /// `Ctrl+b` (including Cyrillic `Ctrl+и`) arms one-shot Herdr/tmux prefix mode.
    EnterPrefix,
    /// `Alt+0`..`Alt+9` switches directly to the corresponding tab index (or Conductor for `0`).
    SwitchTabIndex(usize),
    /// `Alt+n` opens the New Tab modal directly from Attached mode.
    NewTab,
    /// `Alt+q` detaches the fullscreen TUI cleanly while keeping the daemon alive.
    DetachTui,
}

/// One-shot action dispatched on the key immediately following `Ctrl+b` in Attached mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PrefixAction {
    /// Return to the live Daemon Monitor Dashboard (`m`).
    Monitor,
    /// Focus or launch the L3 Global Director (`0` / `D`).
    Director,
    /// Focus or launch the active workspace's L2 Sub-director (`s`).
    Subdirector,
    /// Open the live Daemon Config modal (`C`).
    Config,
    /// Open New Session modal (`c` / `n`).
    NewTab,
    /// Instantly open a session with the configured default driver (`a`).
    QuickDefaultAgent,
    /// Instantly open a Shell terminal in the active workspace (`t`).
    QuickShell,
    /// Open New Workspace modal (`W`).
    NewWorkspace,
    /// Return to Nav mode with cursor on the active workspace (`w`).
    FocusSpaces,
    /// Return to Nav mode (`Enter` / `Tab` / `Space`).
    DetachToNav,
    /// Cycle to the next tab in the active workspace (`]` / `l` / `Right`).
    NextTab,
    /// Cycle to the previous tab in the active workspace (`[` / `h` / `Left` / `p`).
    PrevTab,
    /// Switch directly to the 1-based tab within the active workspace (`1`..`9`).
    SwitchWorkspaceTab(usize),
    /// Open inline Rename modal for the active tab (`r`).
    RenameActive,
    /// Restart or resume the active tab (or driver group) (`R`).
    RestartTab,
    /// Close the active tab (`x`).
    CloseActiveTab,
    /// Cycle sidebar mode Full -> Compact -> Hidden (`b`).
    ToggleSidebar,
    /// Detach the TUI cleanly (`d` / `q`).
    DetachTui,
    /// Show the keyboard shortcuts help modal (`?`).
    ShowHelp,
    /// Forward a literal `Ctrl+b` (`0x02`) byte to the attached PTY (`Ctrl+b Ctrl+b`).
    SendLiteralCtrlB,
    /// Cancel prefix mode without side effects (`Esc` or unmapped key).
    Cancel,
}

/// Check whether `key` is a reserved multiplexer shortcut in Attached PTY mode.
pub(crate) fn classify_attached_shortcut(key: KeyEvent) -> Option<AttachedShortcut> {
    let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
    let alt = key.modifiers.contains(KeyModifiers::ALT);
    if !ctrl && !alt && key.code == KeyCode::F(12) {
        return Some(AttachedShortcut::DetachToNav);
    }
    if alt && !ctrl && key.code == KeyCode::Esc {
        return Some(AttachedShortcut::DetachToNav);
    }
    if ctrl && !alt && matches!(key.code, KeyCode::Char(']' | '\x1d' | 'ъ' | 'Ъ')) {
        return Some(AttachedShortcut::DetachToNav);
    }
    if !ctrl && !alt && matches!(key.code, KeyCode::Char('\x1d')) {
        return Some(AttachedShortcut::DetachToNav);
    }
    if ctrl && !alt && matches!(key.code, KeyCode::Char('b' | 'B' | '\x02' | 'и' | 'И')) {
        return Some(AttachedShortcut::EnterPrefix);
    }
    if !ctrl && !alt && matches!(key.code, KeyCode::Char('\x02')) {
        return Some(AttachedShortcut::EnterPrefix);
    }
    if alt && !ctrl {
        match key.code {
            KeyCode::Char(ch @ '0'..='9') => {
                let idx = usize::from(u8::try_from(ch as u32 - '0' as u32).unwrap_or(0));
                return Some(AttachedShortcut::SwitchTabIndex(idx));
            }
            KeyCode::Char('n' | 'N' | 'т' | 'Т') => return Some(AttachedShortcut::NewTab),
            KeyCode::Char('q' | 'Q' | 'й' | 'Й') => return Some(AttachedShortcut::DetachTui),
            _ => {}
        }
    }
    None
}

/// Classify the follow-up key pressed after `Ctrl+b` armed prefix mode.
pub(crate) fn classify_prefix_key(key: KeyEvent) -> PrefixAction {
    let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
    let alt = key.modifiers.contains(KeyModifiers::ALT);
    if ctrl && !alt && matches!(key.code, KeyCode::Char('b' | 'B' | '\x02' | 'и' | 'И')) {
        return PrefixAction::SendLiteralCtrlB;
    }
    if !ctrl && !alt && matches!(key.code, KeyCode::Char('\x02')) {
        return PrefixAction::SendLiteralCtrlB;
    }
    if ctrl || alt {
        return PrefixAction::Cancel;
    }
    match key.code {
        KeyCode::Char('m' | 'M' | 'ь' | 'Ь') => PrefixAction::Monitor,
        KeyCode::Char('0' | 'D' | 'В') => PrefixAction::Director,
        KeyCode::Char('s' | 'ы') => PrefixAction::Subdirector,
        KeyCode::Char('C' | 'С') => PrefixAction::Config,
        KeyCode::Char('c' | 'n' | 'с' | 'т') => PrefixAction::NewTab,
        KeyCode::Char('a' | 'ф') => PrefixAction::QuickDefaultAgent,
        KeyCode::Char('t' | 'е') => PrefixAction::QuickShell,
        KeyCode::Char('W' | 'Ц') => PrefixAction::NewWorkspace,
        KeyCode::Char('w' | 'ц') => PrefixAction::FocusSpaces,
        KeyCode::Char(']' | 'l' | 'ъ' | 'д') | KeyCode::Right => PrefixAction::NextTab,
        KeyCode::Char('[' | 'h' | 'p' | 'х' | 'р' | 'з') | KeyCode::Left => {
            PrefixAction::PrevTab
        }
        KeyCode::Char(ch @ '1'..='9') => {
            let idx = usize::from(u8::try_from(ch as u32 - '0' as u32).unwrap_or(1));
            PrefixAction::SwitchWorkspaceTab(idx)
        }
        KeyCode::Char('r' | 'к') => PrefixAction::RenameActive,
        KeyCode::Char('R' | 'К') => PrefixAction::RestartTab,
        KeyCode::Char('x' | 'ч') => PrefixAction::CloseActiveTab,
        KeyCode::Char('b' | 'и') => PrefixAction::ToggleSidebar,
        KeyCode::Char('d' | 'q' | 'в' | 'й') => PrefixAction::DetachTui,
        KeyCode::Char('?') => PrefixAction::ShowHelp,
        KeyCode::Enter | KeyCode::Tab | KeyCode::Char(' ') => PrefixAction::DetachToNav,
        _ => PrefixAction::Cancel,
    }
}

/// Encode a crossterm [`KeyEvent`] into raw VT100/xterm bytes suitable for writing to a PTY.
pub(crate) fn encode_key_for_pty(key: KeyEvent) -> Vec<u8> {
    let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
    let alt = key.modifiers.contains(KeyModifiers::ALT);
    let shift = key.modifiers.contains(KeyModifiers::SHIFT);

    let mut out = Vec::new();
    match key.code {
        KeyCode::Enter => {
            if alt {
                out.push(0x1b);
            }
            out.push(b'\r');
        }
        KeyCode::Tab => {
            if shift {
                out.extend_from_slice(b"\x1b[Z");
            } else {
                out.push(b'\t');
            }
        }
        KeyCode::BackTab => out.extend_from_slice(b"\x1b[Z"),
        KeyCode::Backspace => {
            if alt {
                out.push(0x1b);
            }
            out.push(if ctrl { 0x08 } else { 0x7f });
        }
        KeyCode::Esc => out.push(0x1b),
        KeyCode::Up => encode_csi_cursor(&mut out, b'A', shift, alt, ctrl),
        KeyCode::Down => encode_csi_cursor(&mut out, b'B', shift, alt, ctrl),
        KeyCode::Right => encode_csi_cursor(&mut out, b'C', shift, alt, ctrl),
        KeyCode::Left => encode_csi_cursor(&mut out, b'D', shift, alt, ctrl),
        KeyCode::Home => encode_csi_cursor(&mut out, b'H', shift, alt, ctrl),
        KeyCode::End => encode_csi_cursor(&mut out, b'F', shift, alt, ctrl),
        KeyCode::Insert => encode_csi_tilde(&mut out, 2, shift, alt, ctrl),
        KeyCode::Delete => encode_csi_tilde(&mut out, 3, shift, alt, ctrl),
        KeyCode::PageUp => encode_csi_tilde(&mut out, 5, shift, alt, ctrl),
        KeyCode::PageDown => encode_csi_tilde(&mut out, 6, shift, alt, ctrl),
        KeyCode::F(n) => encode_fn_key(&mut out, n, shift, alt, ctrl),
        KeyCode::Char(c) => encode_char(&mut out, c, ctrl, alt),
        _ => {}
    }
    out
}

/// Encode pasted text wrapped in ANSI bracketed-paste delimiters (`\x1b[200~`..`\x1b[201~`).
///
/// Raw ESC (`0x1b`) bytes inside `text` are dropped so embedded `\x1b[201~` sequences cannot
/// close bracketed paste early.
pub(crate) fn encode_bracketed_paste(text: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(text.len() + 12);
    out.extend_from_slice(b"\x1b[200~");
    out.extend(text.bytes().filter(|&b| b != 0x1b));
    out.extend_from_slice(b"\x1b[201~");
    out
}

/// Encode a vertical mouse wheel event for a PTY whose child enabled VT mouse reporting.
///
/// `col_1based` and `row_1based` are 1-based coordinates relative to the PTY viewport.
pub(crate) fn encode_mouse_wheel_for_pty(
    up: bool,
    col_1based: u16,
    row_1based: u16,
    modifiers: KeyModifiers,
    encoding: vt100::MouseProtocolEncoding,
) -> Vec<u8> {
    let mut cb: u8 = if up { 64 } else { 65 };
    if modifiers.contains(KeyModifiers::SHIFT) {
        cb |= 4;
    }
    if modifiers.contains(KeyModifiers::ALT) {
        cb |= 8;
    }
    if modifiers.contains(KeyModifiers::CONTROL) {
        cb |= 16;
    }
    let col = col_1based.max(1);
    let row = row_1based.max(1);
    match encoding {
        vt100::MouseProtocolEncoding::Sgr => format!("\x1b[<{cb};{col};{row}M").into_bytes(),
        vt100::MouseProtocolEncoding::Utf8 => {
            let mut out = vec![0x1b, b'[', b'M'];
            let mut buf = [0u8; 4];
            for code in [
                u32::from(cb) + 32,
                u32::from(col.min(2015)) + 32,
                u32::from(row.min(2015)) + 32,
            ] {
                if let Some(ch) = char::from_u32(code) {
                    out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                }
            }
            out
        }
        vt100::MouseProtocolEncoding::Default => {
            let x = u8::try_from(col.min(223)).unwrap_or(223).saturating_add(32);
            let y = u8::try_from(row.min(223)).unwrap_or(223).saturating_add(32);
            vec![0x1b, b'[', b'M', cb.saturating_add(32), x, y]
        }
    }
}

/// Encode synthetic Up/Down cursor arrow sequences for alternate-screen apps that do not enable
/// VT mouse reporting (e.g., `less` or `man`).
pub(crate) fn encode_alt_scroll_arrows(
    up: bool,
    lines: usize,
    application_cursor: bool,
) -> Vec<u8> {
    let seq: &[u8] = match (up, application_cursor) {
        (true, true) => b"\x1bOA",
        (true, false) => b"\x1b[A",
        (false, true) => b"\x1bOB",
        (false, false) => b"\x1b[B",
    };
    let count = lines.clamp(1, 20);
    let mut out = Vec::with_capacity(seq.len() * count);
    for _ in 0..count {
        out.extend_from_slice(seq);
    }
    out
}

fn encode_char(out: &mut Vec<u8>, c: char, ctrl: bool, alt: bool) {
    // Windows AltGr arrives as `CONTROL | ALT` — pass the produced Unicode character verbatim.
    if ctrl && alt {
        let mut buf = [0u8; 4];
        out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
        return;
    }
    if alt {
        out.push(0x1b);
    }
    if ctrl && let Some(byte) = ctrl_byte(c) {
        out.push(byte);
        return;
    }
    let mut buf = [0u8; 4];
    out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
}

fn ctrl_byte(c: char) -> Option<u8> {
    match c {
        'a'..='z' => Some((c as u8) - b'a' + 1),
        'A'..='Z' => Some((c as u8) - b'A' + 1),
        '@' | ' ' | '2' => Some(0x00),
        '[' | '3' => Some(0x1b),
        '\\' | '4' => Some(0x1c),
        ']' | '5' => Some(0x1d),
        '^' | '6' => Some(0x1e),
        '_' | '7' | '/' => Some(0x1f),
        '?' | '8' => Some(0x7f),
        _ => None,
    }
}

fn xterm_modifier(shift: bool, alt: bool, ctrl: bool) -> u8 {
    1 + u8::from(shift) + (u8::from(alt) << 1) + (u8::from(ctrl) << 2)
}

fn encode_csi_cursor(out: &mut Vec<u8>, suffix: u8, shift: bool, alt: bool, ctrl: bool) {
    let m = xterm_modifier(shift, alt, ctrl);
    if m == 1 {
        out.extend_from_slice(&[0x1b, b'[', suffix]);
    } else {
        out.extend_from_slice(format!("\x1b[1;{m}{}", char::from(suffix)).as_bytes());
    }
}

fn encode_csi_tilde(out: &mut Vec<u8>, code: u8, shift: bool, alt: bool, ctrl: bool) {
    let m = xterm_modifier(shift, alt, ctrl);
    if m == 1 {
        out.extend_from_slice(format!("\x1b[{code}~").as_bytes());
    } else {
        out.extend_from_slice(format!("\x1b[{code};{m}~").as_bytes());
    }
}

fn encode_fn_key(out: &mut Vec<u8>, n: u8, shift: bool, alt: bool, ctrl: bool) {
    let m = xterm_modifier(shift, alt, ctrl);
    match n {
        1..=4 => {
            let suffix = b'P' + (n - 1);
            if m == 1 {
                out.extend_from_slice(&[0x1b, b'O', suffix]);
            } else {
                out.extend_from_slice(format!("\x1b[1;{m}{}", char::from(suffix)).as_bytes());
            }
        }
        5 => encode_csi_tilde(out, 15, shift, alt, ctrl),
        6 => encode_csi_tilde(out, 17, shift, alt, ctrl),
        7 => encode_csi_tilde(out, 18, shift, alt, ctrl),
        8 => encode_csi_tilde(out, 19, shift, alt, ctrl),
        9 => encode_csi_tilde(out, 20, shift, alt, ctrl),
        10 => encode_csi_tilde(out, 21, shift, alt, ctrl),
        11 => encode_csi_tilde(out, 23, shift, alt, ctrl),
        12 => encode_csi_tilde(out, 24, shift, alt, ctrl),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(code: KeyCode, mods: KeyModifiers) -> KeyEvent {
        KeyEvent::new(code, mods)
    }

    #[test]
    fn attached_shortcuts_detect_ctrl_bracket_and_alt_digits() {
        assert_eq!(
            classify_attached_shortcut(key(KeyCode::Char(']'), KeyModifiers::CONTROL)),
            Some(AttachedShortcut::DetachToNav)
        );
        assert_eq!(
            classify_attached_shortcut(key(KeyCode::F(12), KeyModifiers::NONE)),
            Some(AttachedShortcut::DetachToNav)
        );
        assert_eq!(
            classify_attached_shortcut(key(KeyCode::Esc, KeyModifiers::ALT)),
            Some(AttachedShortcut::DetachToNav)
        );
        assert_eq!(
            classify_attached_shortcut(key(KeyCode::Char('ъ'), KeyModifiers::CONTROL)),
            Some(AttachedShortcut::DetachToNav)
        );
        assert_eq!(
            classify_attached_shortcut(key(KeyCode::Char('\x1d'), KeyModifiers::NONE)),
            Some(AttachedShortcut::DetachToNav)
        );
        assert_eq!(
            classify_attached_shortcut(key(KeyCode::Char('0'), KeyModifiers::ALT)),
            Some(AttachedShortcut::SwitchTabIndex(0))
        );
        assert_eq!(
            classify_attached_shortcut(key(KeyCode::Char('3'), KeyModifiers::ALT)),
            Some(AttachedShortcut::SwitchTabIndex(3))
        );
        assert_eq!(
            classify_attached_shortcut(key(KeyCode::Char('n'), KeyModifiers::ALT)),
            Some(AttachedShortcut::NewTab)
        );
        assert_eq!(
            classify_attached_shortcut(key(KeyCode::Char('q'), KeyModifiers::ALT)),
            Some(AttachedShortcut::DetachTui)
        );
        assert_eq!(
            classify_attached_shortcut(key(KeyCode::Char('b'), KeyModifiers::CONTROL)),
            Some(AttachedShortcut::EnterPrefix)
        );
        assert_eq!(
            classify_attached_shortcut(key(KeyCode::Char('и'), KeyModifiers::CONTROL)),
            Some(AttachedShortcut::EnterPrefix)
        );
        assert_eq!(
            classify_attached_shortcut(key(KeyCode::Char('\x02'), KeyModifiers::NONE)),
            Some(AttachedShortcut::EnterPrefix)
        );
        assert_eq!(
            classify_attached_shortcut(key(KeyCode::Char('c'), KeyModifiers::CONTROL)),
            None
        );
    }

    #[test]
    fn prefix_keys_map_tmux_and_herdr_actions() {
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('m'), KeyModifiers::NONE)),
            PrefixAction::Monitor
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('s'), KeyModifiers::NONE)),
            PrefixAction::Subdirector
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('C'), KeyModifiers::SHIFT)),
            PrefixAction::Config
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('a'), KeyModifiers::NONE)),
            PrefixAction::QuickDefaultAgent
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('ф'), KeyModifiers::NONE)),
            PrefixAction::QuickDefaultAgent
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('t'), KeyModifiers::NONE)),
            PrefixAction::QuickShell
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('c'), KeyModifiers::NONE)),
            PrefixAction::NewTab
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('W'), KeyModifiers::SHIFT)),
            PrefixAction::NewWorkspace
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('w'), KeyModifiers::NONE)),
            PrefixAction::FocusSpaces
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char(']'), KeyModifiers::NONE)),
            PrefixAction::NextTab
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('['), KeyModifiers::NONE)),
            PrefixAction::PrevTab
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('3'), KeyModifiers::NONE)),
            PrefixAction::SwitchWorkspaceTab(3)
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('0'), KeyModifiers::NONE)),
            PrefixAction::Director
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('D'), KeyModifiers::SHIFT)),
            PrefixAction::Director
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('r'), KeyModifiers::NONE)),
            PrefixAction::RenameActive
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('d'), KeyModifiers::NONE)),
            PrefixAction::DetachTui
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('R'), KeyModifiers::SHIFT)),
            PrefixAction::RestartTab
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('К'), KeyModifiers::SHIFT)),
            PrefixAction::RestartTab
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Char('b'), KeyModifiers::CONTROL)),
            PrefixAction::SendLiteralCtrlB
        );
        assert_eq!(
            classify_prefix_key(key(KeyCode::Esc, KeyModifiers::NONE)),
            PrefixAction::Cancel
        );
    }

    #[test]
    fn encodes_common_keys_ctrl_sequences_and_bracketed_paste() {
        assert_eq!(
            encode_key_for_pty(key(KeyCode::Enter, KeyModifiers::NONE)),
            b"\r"
        );
        assert_eq!(
            encode_key_for_pty(key(KeyCode::Enter, KeyModifiers::SHIFT)),
            b"\r"
        );
        assert_eq!(
            encode_key_for_pty(key(KeyCode::Enter, KeyModifiers::ALT)),
            b"\x1b\r"
        );
        assert_eq!(
            encode_key_for_pty(key(KeyCode::Char('c'), KeyModifiers::CONTROL)),
            vec![0x03]
        );
        assert_eq!(
            encode_key_for_pty(key(KeyCode::Up, KeyModifiers::NONE)),
            b"\x1b[A"
        );
        assert_eq!(
            encode_key_for_pty(key(KeyCode::Right, KeyModifiers::CONTROL)),
            b"\x1b[1;5C"
        );
        assert_eq!(
            encode_key_for_pty(key(KeyCode::BackTab, KeyModifiers::SHIFT)),
            b"\x1b[Z"
        );
        assert_eq!(
            encode_key_for_pty(key(KeyCode::Char('ж'), KeyModifiers::NONE)),
            "ж".as_bytes()
        );
        assert_eq!(
            encode_bracketed_paste("hi\nthere"),
            b"\x1b[200~hi\nthere\x1b[201~"
        );
        assert_eq!(
            encode_bracketed_paste("hi\x1b[201~there\x1b[200~!"),
            b"\x1b[200~hi[201~there[200~!\x1b[201~"
        );
    }

    #[test]
    fn mouse_wheel_and_alt_scroll_encoders_format_vt_sequences() {
        assert_eq!(
            encode_mouse_wheel_for_pty(
                true,
                12,
                5,
                KeyModifiers::NONE,
                vt100::MouseProtocolEncoding::Sgr,
            ),
            b"\x1b[<64;12;5M"
        );
        assert_eq!(
            encode_mouse_wheel_for_pty(
                false,
                12,
                5,
                KeyModifiers::CONTROL,
                vt100::MouseProtocolEncoding::Sgr,
            ),
            b"\x1b[<81;12;5M"
        );
        assert_eq!(
            encode_mouse_wheel_for_pty(
                true,
                1,
                2,
                KeyModifiers::NONE,
                vt100::MouseProtocolEncoding::Default,
            ),
            vec![0x1b, b'[', b'M', 96, 33, 34]
        );
        assert_eq!(
            encode_alt_scroll_arrows(true, 3, false),
            b"\x1b[A\x1b[A\x1b[A"
        );
        assert_eq!(encode_alt_scroll_arrows(false, 2, true), b"\x1bOB\x1bOB");
    }
}
