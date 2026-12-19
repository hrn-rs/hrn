//! `Alt+O` (`app.links.hint`): OSC-8 hyperlink and URL extractor plus hint picker overlay for
//! links visible in the current transcript.

use crate::theme;
use crate::transcript::{Entry, Transcript};
use crate::wrap;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::Modifier;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Clear, Widget};
use std::collections::HashSet;
use std::process::{Command, Stdio};

const HINT_CHARS: &str = "asdfghjklqwertyuiopzxcvbnm1234567890";

/// One discovered hyperlink in the transcript with its assigned single-char hint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct HintedLink {
    pub(crate) hint: char,
    pub(crate) url: String,
    pub(crate) label: Option<String>,
}

/// Outcome of routing a key to [`LinkHintsOverlay`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LinkAction {
    Stay,
    Close,
    Open(String),
    Copy(String),
}

/// Extract unique OSC-8, Markdown `[label](url)`, and bare URLs from `transcript` (newest first).
pub(crate) fn extract_transcript_links(transcript: &Transcript) -> Vec<HintedLink> {
    let mut raw: Vec<(String, Option<String>)> = Vec::new();
    for i in (0..transcript.len()).rev() {
        let Some(entry) = transcript.entry(i) else {
            continue;
        };
        match entry {
            Entry::Assistant(text)
            | Entry::User(text)
            | Entry::Steer { text, .. }
            | Entry::Notice(_, text)
            | Entry::Reasoning { text, .. } => extract_from_text(text, &mut raw),
            Entry::Compacted { summary, .. } => extract_from_text(summary, &mut raw),
            Entry::ToolGroup(group) => {
                for card in group.cards.iter().rev() {
                    extract_from_text(&card.output, &mut raw);
                    extract_from_text(&card.live, &mut raw);
                }
            }
            Entry::Footer(_) => {}
        }
    }
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for (url, label) in raw {
        if !seen.insert(url.clone()) {
            continue;
        }
        let Some(hint) = HINT_CHARS.chars().nth(out.len()) else {
            break;
        };
        out.push(HintedLink { hint, url, label });
    }
    out
}

fn extract_from_text(text: &str, out: &mut Vec<(String, Option<String>)>) {
    extract_osc8(text, out);
    extract_markdown_links(text, out);
    extract_bare_urls(text, out);
}

fn extract_osc8(text: &str, out: &mut Vec<(String, Option<String>)>) {
    let mut rest = text;
    while let Some(pos) = rest.find("\x1b]8;") {
        let after = rest.get(pos + 4..).unwrap_or_default();
        let Some(semi) = after.find(';') else {
            break;
        };
        let url_part = after.get(semi + 1..).unwrap_or_default();
        let (url, tail) = if let Some(bel) = url_part.find('\x07') {
            (
                url_part.get(..bel).unwrap_or_default(),
                url_part.get(bel + 1..).unwrap_or_default(),
            )
        } else if let Some(st) = url_part.find("\x1b\\") {
            (
                url_part.get(..st).unwrap_or_default(),
                url_part.get(st + 2..).unwrap_or_default(),
            )
        } else {
            break;
        };
        let url = url.trim();
        let label = tail
            .find("\x1b]8;")
            .and_then(|end| tail.get(..end))
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != url)
            .map(str::to_owned);
        if is_extractable_url(url) {
            out.push((url.to_owned(), label));
        }
        rest = tail;
    }
}

fn extract_markdown_links(text: &str, out: &mut Vec<(String, Option<String>)>) {
    let mut rest = text;
    while let Some(open_b) = rest.find('[') {
        let after_b = rest.get(open_b + 1..).unwrap_or_default();
        let Some(mid) = after_b.find("](") else {
            rest = after_b;
            continue;
        };
        let label = after_b.get(..mid).unwrap_or_default();
        let after_p = after_b.get(mid + 2..).unwrap_or_default();
        let Some(close_p) = after_p.find(')') else {
            rest = after_p;
            continue;
        };
        let url = after_p.get(..close_p).unwrap_or_default().trim();
        if !label.contains('\n') && !url.contains(char::is_whitespace) && is_extractable_url(url) {
            let lbl =
                (!label.trim().is_empty() && label.trim() != url).then(|| label.trim().to_owned());
            out.push((url.to_owned(), lbl));
        }
        rest = after_p.get(close_p + 1..).unwrap_or_default();
    }
}

fn extract_bare_urls(text: &str, out: &mut Vec<(String, Option<String>)>) {
    for raw_tok in text.split_whitespace() {
        let tok = raw_tok.trim_start_matches(['(', '[', '<', '"', '\'', '`']);
        for scheme in ["https://", "http://", "file://", "local://"] {
            if let Some(pos) = tok.find(scheme) {
                let candidate = tok
                    .get(pos..)
                    .unwrap_or_default()
                    .trim_end_matches(['.', ',', ';', ':', ')', ']', '>', '"', '\'', '`', '!']);
                if candidate.len() > scheme.len() && is_extractable_url(candidate) {
                    out.push((candidate.to_owned(), None));
                }
            }
        }
    }
}

fn is_extractable_url(url: &str) -> bool {
    !url.is_empty()
        && !url.chars().any(char::is_control)
        && (url.starts_with("https://")
            || url.starts_with("http://")
            || url.starts_with("file://")
            || url.starts_with("local://")
            || url.starts_with("mailto:"))
}

/// Validate a URL before handing it to the OS handler: case-insensitive `http://` or `https://`
/// only, rejecting control characters, whitespace, quotes, backslashes, and angle brackets.
fn validate_open_url(url: &str) -> Result<(), String> {
    let scheme_ok = url
        .get(..8)
        .is_some_and(|p| p.eq_ignore_ascii_case("https://"))
        || url
            .get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case("http://"));
    let unsafe_char = url
        .chars()
        .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '"' | '\'' | '\\' | '<' | '>'));
    if !scheme_ok || unsafe_char {
        return Err(format!(
            "refusing to open non-http(s) or unsafe URL `{url}`"
        ));
    }
    Ok(())
}

/// Build the platform browser launcher command without invoking a shell.
fn launcher_command(url: &str) -> Command {
    #[cfg(windows)]
    let mut cmd = {
        let mut c = Command::new("rundll32.exe");
        c.args(["url.dll,FileProtocolHandler", url]);
        c
    };
    #[cfg(target_os = "macos")]
    let mut cmd = {
        let mut c = Command::new("open");
        c.arg(url);
        c
    };
    #[cfg(all(unix, not(target_os = "macos")))]
    let mut cmd = {
        let mut c = Command::new("xdg-open");
        c.arg(url);
        c
    };
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    cmd
}

/// Open `url` using the platform's default handler.
pub(crate) fn open_url(url: &str) -> Result<(), String> {
    validate_open_url(url)?;
    #[cfg(windows)]
    let res = {
        use std::os::windows::process::CommandExt;
        // Win32 `CREATE_BREAKAWAY_FROM_JOB` (mirrors `hrn_edge_proc::CREATE_BREAKAWAY_FROM_JOB`).
        const CREATE_BREAKAWAY_FROM_JOB: u32 = 0x0100_0000;
        let open = |flags: u32| {
            let mut cmd = launcher_command(url);
            cmd.creation_flags(flags).spawn()
        };
        // The browser must outlive hrn, which runs inside a kill-on-close job; a parent job that
        // forbids breakaway makes the flagged spawn fail, then the browser stays in the job.
        open(CREATE_BREAKAWAY_FROM_JOB).or_else(|_| open(0))
    };
    #[cfg(not(windows))]
    let res = launcher_command(url).spawn();
    res.map(drop)
        .map_err(|e| format!("cannot open `{url}`: {e}"))
}

/// Full-window overlay presenting hinted transcript links.
pub(crate) struct LinkHintsOverlay {
    links: Vec<HintedLink>,
    selected: usize,
}

impl LinkHintsOverlay {
    pub(crate) fn new(links: Vec<HintedLink>) -> Self {
        Self { links, selected: 0 }
    }

    pub(crate) fn key(&mut self, key: KeyEvent) -> LinkAction {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let shift = key.modifiers.contains(KeyModifiers::SHIFT);
        if ctrl && matches!(key.code, KeyCode::Char('c' | 'C')) {
            return LinkAction::Close;
        }
        match key.code {
            KeyCode::Esc => LinkAction::Close,
            KeyCode::Up => {
                self.selected = self.selected.saturating_sub(1);
                LinkAction::Stay
            }
            KeyCode::Down => {
                self.selected = (self.selected + 1).min(self.links.len().saturating_sub(1));
                LinkAction::Stay
            }
            KeyCode::Enter => self
                .links
                .get(self.selected)
                .map_or(LinkAction::Close, |l| {
                    if shift {
                        LinkAction::Copy(l.url.clone())
                    } else {
                        LinkAction::Open(l.url.clone())
                    }
                }),
            KeyCode::Char(c) if !ctrl => {
                let low = c.to_ascii_lowercase();
                if let Some(link) = self.links.iter().find(|l| l.hint == low) {
                    if shift || c.is_ascii_uppercase() {
                        LinkAction::Copy(link.url.clone())
                    } else {
                        LinkAction::Open(link.url.clone())
                    }
                } else {
                    LinkAction::Stay
                }
            }
            _ => LinkAction::Stay,
        }
    }

    pub(crate) fn draw(&self, area: Rect, buf: &mut Buffer) {
        if area.width < 16 || area.height < 5 {
            return;
        }
        Clear.render(area, buf);
        let block = Block::bordered()
            .border_type(BorderType::Rounded)
            .border_style(theme::border())
            .title(Span::styled(
                format!(" Links ({}) ", self.links.len()),
                theme::bold(),
            ))
            .title_bottom(Span::styled(
                " [key]/enter open | Shift+[key] copy | esc close ",
                theme::muted(),
            ));
        let inner = block.inner(area);
        block.render(area, buf);
        let rows = usize::from(inner.height);
        let first = (self.selected + 1).saturating_sub(rows);
        for (i, link) in self.links.iter().enumerate().skip(first).take(rows) {
            let on = i == self.selected;
            let badge = format!("[{}] ", link.hint);
            let label = link
                .label
                .as_deref()
                .map(|l| format!("{l} - "))
                .unwrap_or_default();
            let room = usize::from(inner.width).saturating_sub(badge.len() + label.len() + 2);
            let mut spans = vec![
                Span::raw(if on { "> " } else { "  " }),
                Span::styled(badge, theme::accent().add_modifier(Modifier::BOLD)),
            ];
            if !label.is_empty() {
                spans.push(Span::styled(label, theme::plain()));
            }
            spans.push(Span::styled(
                wrap::truncate(&link.url, room).into_owned(),
                theme::link_url(),
            ));
            let mut line = Line::from(spans);
            if on {
                line = line.style(theme::focus().add_modifier(Modifier::BOLD));
            }
            let y = inner.y + u16::try_from(i - first).unwrap_or(0);
            buf.set_line(inner.x, y, &line, inner.width);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_osc8_markdown_and_bare_links_deduplicated() {
        let mut t = Transcript::default();
        t.push(Entry::Assistant(
            "See [Docs](https://docs.example.com/guide) and \x1b]8;;https://osc8.example.com\x07OSC link\x1b]8;;\x07 or local://1.log and https://docs.example.com/guide."
                .into(),
        ));
        let links = extract_transcript_links(&t);
        let urls: Vec<&str> = links.iter().map(|l| l.url.as_str()).collect();
        assert_eq!(
            urls,
            vec![
                "https://osc8.example.com",
                "https://docs.example.com/guide",
                "local://1.log",
            ]
        );
        assert_eq!(links[0].hint, 'a');
        assert_eq!(links[0].label.as_deref(), Some("OSC link"));
        assert_eq!(links[1].hint, 's');
        assert_eq!(links[1].label.as_deref(), Some("Docs"));
        assert_eq!(links[2].hint, 'd');
    }

    #[test]
    fn validate_open_url_rejects_non_http_and_injection_chars() {
        assert!(validate_open_url("https://example.com/a?x=1&y=2").is_ok());
        assert!(validate_open_url("http://127.0.0.1:8080/path").is_ok());
        assert!(validate_open_url("HTTPS://Example.COM/Mixed").is_ok());
        assert!(validate_open_url("HTTP://example.com").is_ok());
        for bad in [
            "",
            "file:///etc/passwd",
            "local://1.log",
            "mailto:user@example.com",
            "javascript:alert(1)",
            "https://example.com/a b",
            "https://example.com/\tbad",
            "https://example.com/\nwhoami",
            "https://example.com/\x00",
            "https://example.com/\"&calc",
            "https://example.com/'foo",
            r"https://example.com/a\b",
            "https://example.com/<tag>",
        ] {
            assert!(validate_open_url(bad).is_err(), "must reject `{bad}`");
        }
    }

    #[test]
    fn launcher_command_never_invokes_cmd_shell() {
        let url = "https://example.com/docs?a=1&b=2";
        let cmd = launcher_command(url);
        let prog = cmd.get_program().to_string_lossy().to_ascii_lowercase();
        let args: Vec<String> = cmd
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert!(!matches!(
            prog.as_str(),
            "cmd" | "cmd.exe" | "sh" | "bash" | "powershell" | "powershell.exe"
        ));
        #[cfg(windows)]
        assert_eq!(
            (prog.as_str(), args.as_slice()),
            (
                "rundll32.exe",
                &["url.dll,FileProtocolHandler".to_owned(), url.to_owned()][..]
            )
        );
        #[cfg(target_os = "macos")]
        assert_eq!(
            (prog.as_str(), args.as_slice()),
            ("open", &[url.to_owned()][..])
        );
        #[cfg(all(unix, not(target_os = "macos")))]
        assert_eq!(
            (prog.as_str(), args.as_slice()),
            ("xdg-open", &[url.to_owned()][..])
        );
    }

    #[test]
    fn open_url_rejects_file_and_local_schemes_before_spawn() {
        for bad in ["file:///etc/passwd", "local://1.log", "mailto:a@b.com"] {
            let err = open_url(bad).expect_err("scheme must be rejected before spawn");
            assert!(
                err.contains("refusing to open"),
                "unexpected error for `{bad}`: {err}"
            );
        }
    }
}
