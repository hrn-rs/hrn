//! Pass-through ANSI/VT terminal query scanner for PTY and `ConPTY` streams.
//!
//! Synchronously answers queries that terminal hosts (`OpenConsole.exe` / `ConPTY`) and full-screen
//! TUIs block on at startup, without mutating or stripping the raw byte stream:
//!
//! - `ESC [ 6 n` (DSR CPR) -> `ESC [ {row} ; {col} R` using a live 1-based cursor callback
//!   (defaulting to `(1, 1)`).
//! - `ESC [ c` / `ESC [ 0 c` (DA1) -> `ESC [ ? 61 ; 6 ; 7 ; 21 ; 22 ; 23 ; 24 ; 28 ; 32 ; 42 c`.
//! - `ESC [ ? 2026 $ p` (DECRQM synchronized output) -> `ESC [ ? 2026 ; 2 $ y`.
//!
//! **Critical invariant:** `OSC 10;?` and `OSC 11;?` color queries MUST NEVER be answered.
//! Empirical `ConPTY` testing showed asynchronous `rgb:...` replies leak into child CLI prompts.

use std::fmt::Write as _;

/// VT220 primary device attributes (DA1) reply emitted for `ESC [ c` and `ESC [ 0 c`.
pub const DA1_REPLY: &[u8] = b"\x1b[?61;6;7;21;22;23;24;28;32;42c";

/// DECRQM reply for synchronized output (`ESC [ ? 2026 $ p`): mode recognized, currently reset.
pub const DECRQM_SYNC_OUTPUT_REPLY: &[u8] = b"\x1b[?2026;2$y";

/// Longest CSI parameter + intermediate sequence we need to buffer (`?2026$` is 6 bytes).
const MAX_QUERY_PARAMS: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Ground,
    /// Saw `ESC`.
    Escape,
    /// Saw `ESC` followed by intermediate byte(s) (`0x20..=0x2F`).
    Intermediate,
    /// Inside `ESC [ ... <final>`.
    Csi,
    /// Inside a string sequence (`OSC`, `DCS`, `APC`, `PM`, `SOS`) terminated by `BEL` or `ESC \`.
    Str,
    /// Saw `ESC` inside a string sequence (`\` completes `ST`).
    StrEscape,
}

/// Incremental pass-through scanner that detects terminal queries across arbitrary chunk
/// boundaries without altering the raw PTY byte stream.
#[derive(Clone, Debug)]
pub struct TerminalQueryScanner {
    state: State,
    params: [u8; MAX_QUERY_PARAMS],
    params_len: usize,
    replies: Vec<u8>,
}

impl Default for TerminalQueryScanner {
    fn default() -> Self {
        Self::new()
    }
}

impl TerminalQueryScanner {
    /// Create a fresh scanner starting in ground state.
    pub const fn new() -> Self {
        Self {
            state: State::Ground,
            params: [0; MAX_QUERY_PARAMS],
            params_len: 0,
            replies: Vec::new(),
        }
    }

    /// Whether the scanner is currently mid-escape sequence (useful for fast-path chunking).
    pub const fn in_escape(&self) -> bool {
        !matches!(self.state, State::Ground)
    }

    /// Observe raw PTY bytes using the fallback cursor position `(1, 1)` for DSR CPR queries.
    pub fn feed(&mut self, bytes: &[u8]) {
        self.feed_with_cursor(bytes, || (1, 1));
    }

    /// Observe raw PTY bytes without modifying them, calling `cursor` whenever `ESC [ 6 n`
    /// completes to obtain the current 1-based `(row, col)` cursor position.
    pub fn feed_with_cursor(&mut self, bytes: &[u8], mut cursor: impl FnMut() -> (u16, u16)) {
        for &byte in bytes {
            self.feed_byte_with_cursor(byte, &mut cursor);
        }
    }

    /// Observe raw PTY bytes and immediately drain all reply bytes generated for this chunk.
    pub fn scan_with_cursor(
        &mut self,
        bytes: &[u8],
        cursor: impl FnMut() -> (u16, u16),
    ) -> Vec<u8> {
        self.feed_with_cursor(bytes, cursor);
        self.take_replies()
    }

    /// Observe a raw PTY chunk, forwarding slices to `process_slice` in bulk and flushing only
    /// immediately before `ESC [ 6 n` (DSR CPR) queries so `cursor(ctx)` sees the exact cursor
    /// position at the query point. Returns all reply bytes generated for this chunk.
    pub fn scan_chunk_with_processor<Ctx>(
        &mut self,
        chunk: &[u8],
        ctx: &mut Ctx,
        mut process_slice: impl FnMut(&mut Ctx, &[u8]),
        mut cursor: impl FnMut(&Ctx) -> (u16, u16),
    ) -> Vec<u8> {
        let mut processed = 0usize;
        let mut idx = 0usize;
        while let Some(&byte) = chunk.get(idx) {
            if self.state == State::Ground && byte != 0x1B {
                // Fast-skip plain bytes until the next ESC without running the state machine.
                match chunk
                    .get(idx + 1..)
                    .and_then(|tail| tail.iter().position(|&b| b == 0x1B))
                {
                    Some(offset) => {
                        idx = idx + 1 + offset;
                        continue;
                    }
                    None => break,
                }
            }
            let needs_cursor = self.state == State::Csi
                && byte == b'n'
                && self.params_len == 1
                && self.params.first() == Some(&b'6');
            if needs_cursor {
                if let Some(slice) = chunk.get(processed..=idx) {
                    process_slice(ctx, slice);
                }
                processed = idx + 1;
            }
            self.feed_byte_with_cursor(byte, || cursor(ctx));
            idx += 1;
        }
        if let Some(tail) = chunk.get(processed..)
            && !tail.is_empty()
        {
            process_slice(ctx, tail);
        }
        self.take_replies()
    }

    /// Observe a single raw byte, invoking `cursor` if this byte finishes `ESC [ 6 n`.
    pub fn feed_byte_with_cursor(&mut self, byte: u8, cursor: impl FnMut() -> (u16, u16)) {
        match self.state {
            State::Ground => {
                if byte == 0x1B {
                    self.state = State::Escape;
                }
            }
            State::Escape => match byte {
                b'[' => {
                    self.params_len = 0;
                    self.state = State::Csi;
                }
                b']' | b'P' | b'X' | b'^' | b'_' => self.state = State::Str,
                0x20..=0x2F => self.state = State::Intermediate,
                0x1B => self.state = State::Escape,
                _ => self.state = State::Ground,
            },
            State::Intermediate => match byte {
                0x20..=0x2F => {}
                0x1B => self.state = State::Escape,
                _ => self.state = State::Ground,
            },
            State::Csi => match byte {
                0x40..=0x7E => {
                    self.answer(byte, cursor);
                    self.state = State::Ground;
                }
                0x1B => self.state = State::Escape,
                0x18 | 0x1A => self.state = State::Ground,
                0x20..=0x3F => {
                    if let Some(slot) = self.params.get_mut(self.params_len) {
                        *slot = byte;
                    }
                    self.params_len = self.params_len.saturating_add(1);
                }
                // C0 controls embedded in CSI do not append parameters or abort the sequence.
                _ => {}
            },
            // OSC / DCS / APC / PM / SOS strings are strictly ignored (NEVER reply to OSC 10/11).
            State::Str => match byte {
                0x07 => self.state = State::Ground,
                0x1B => self.state = State::StrEscape,
                _ => {}
            },
            State::StrEscape => match byte {
                b'\\' => self.state = State::Ground,
                0x1B => self.state = State::StrEscape,
                _ => self.state = State::Str,
            },
        }
    }

    /// Drain all queued reply bytes in FIFO order; each reply is returned once.
    pub fn take_replies(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.replies)
    }

    fn answer(&mut self, final_byte: u8, mut cursor: impl FnMut() -> (u16, u16)) {
        if self.params_len > MAX_QUERY_PARAMS {
            return;
        }
        let params = self.params.get(..self.params_len).unwrap_or_default();
        match (final_byte, params) {
            (b'n', b"6") => {
                let (row, col) = cursor();
                let mut reply = String::with_capacity(16);
                let _ = write!(reply, "\x1b[{};{}R", row.max(1), col.max(1));
                self.replies.extend_from_slice(reply.as_bytes());
            }
            (b'c', b"" | b"0") => {
                self.replies.extend_from_slice(DA1_REPLY);
            }
            (b'p', b"?2026$") => {
                self.replies.extend_from_slice(DECRQM_SYNC_OUTPUT_REPLY);
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn answers_dsr_cpr_with_live_cursor_and_fallback() {
        let mut scanner = TerminalQueryScanner::new();
        let replies = scanner.scan_with_cursor(b"hello\x1b[6nworld", || (12, 34));
        assert_eq!(replies, b"\x1b[12;34R");
        let replies = scanner.take_replies();
        assert!(replies.is_empty(), "{replies:?}");

        // Zero coordinates clamp to valid 1-based ANSI coordinates.
        let clamped = scanner.scan_with_cursor(b"\x1b[6n", || (0, 0));
        assert_eq!(clamped, b"\x1b[1;1R");

        // Fallback `feed` reports `(1, 1)`.
        scanner.feed(b"\x1b[6n");
        assert_eq!(scanner.take_replies(), b"\x1b[1;1R");
    }

    #[test]
    fn answers_da1_and_decrqm_synchronized_output() {
        let mut scanner = TerminalQueryScanner::new();
        scanner.feed(b"\x1b[c\x1b[0c\x1b[?2026$p");
        let mut expected = Vec::new();
        expected.extend_from_slice(DA1_REPLY);
        expected.extend_from_slice(DA1_REPLY);
        expected.extend_from_slice(DECRQM_SYNC_OUTPUT_REPLY);
        assert_eq!(scanner.take_replies(), expected);
    }

    #[test]
    fn handles_split_chunk_escape_sequences_byte_by_byte() {
        let stream = b"prefix\x1b[6nmid\x1b[0cnext\x1b[?2026$psuffix";
        let mut scanner = TerminalQueryScanner::new();
        let mut collected = Vec::new();
        for &byte in stream {
            let chunk = [byte];
            collected.extend_from_slice(&scanner.scan_with_cursor(&chunk, || (5, 9)));
        }
        let mut expected = Vec::new();
        expected.extend_from_slice(b"\x1b[5;9R");
        expected.extend_from_slice(DA1_REPLY);
        expected.extend_from_slice(DECRQM_SYNC_OUTPUT_REPLY);
        assert_eq!(collected, expected);
    }

    #[test]
    fn never_replies_to_osc_10_or_osc_11_color_queries() {
        let mut scanner = TerminalQueryScanner::new();
        // Both BEL-terminated and ST-terminated OSC 10 / OSC 11 queries, including split chunks.
        let chunks: &[&[u8]] = &[
            b"\x1b]10;?\x07",
            b"\x1b]11;?\x07",
            b"\x1b]10;?\x1b\\",
            b"\x1b]11;?\x1b\\",
            b"\x1b]10;",
            b"?\x1b",
            b"\\\x1b]11;?\x07",
        ];
        for chunk in chunks {
            assert!(
                scanner.scan_with_cursor(chunk, || (2, 3)).is_empty(),
                "OSC 10/11 must NEVER produce reply bytes"
            );
        }
        // Subsequent valid query after OSC still works.
        assert_eq!(
            scanner.scan_with_cursor(b"\x1b[6n", || (2, 3)),
            b"\x1b[2;3R"
        );
    }

    #[test]
    fn ignores_non_matching_and_overlong_csi_queries() {
        let mut scanner = TerminalQueryScanner::new();
        scanner.feed(b"\x1b[16n\x1b[?6n\x1b[5n\x1b[>c\x1b[=c\x1b[?2025$p\x1b[?2026p");
        scanner.feed(b"\x1b[00000000000000000000c");
        let replies = scanner.take_replies();
        assert!(replies.is_empty(), "{replies:?}");
    }

    #[test]
    fn bulk_scan_matches_byte_by_byte_cursor_across_split_chunks() {
        let chunks: &[&[u8]] = &[
            b"\x1b[32mhello\x1b[0m \x1b[6n world\x1b[0c\r\n",
            b"line2 \x1b[6",
            b"n tail\x1b[?2026$p\x1b]10;?\x07done",
        ];

        let mut bulk_parser = crate::vt::parser(24, 80, 0);
        let mut bulk_scanner = TerminalQueryScanner::new();
        let mut bulk_replies = Vec::new();
        let mut slice_calls = 0usize;
        for chunk in chunks {
            bulk_replies.extend_from_slice(&bulk_scanner.scan_chunk_with_processor(
                chunk,
                &mut bulk_parser,
                |parser, slice| {
                    slice_calls += 1;
                    parser.process(slice);
                },
                |parser| {
                    let (r, c) = parser.screen().cursor_position();
                    (r.saturating_add(1), c.saturating_add(1))
                },
            ));
        }

        let mut byte_parser = crate::vt::parser(24, 80, 0);
        let mut byte_scanner = TerminalQueryScanner::new();
        let mut byte_replies = Vec::new();
        for chunk in chunks {
            for &b in *chunk {
                byte_parser.process(&[b]);
                byte_scanner.feed_byte_with_cursor(b, || {
                    let (r, c) = byte_parser.screen().cursor_position();
                    (r.saturating_add(1), c.saturating_add(1))
                });
            }
            byte_replies.extend_from_slice(&byte_scanner.take_replies());
        }

        assert_eq!(bulk_replies, byte_replies);
        assert_eq!(
            bulk_parser.screen().contents(),
            byte_parser.screen().contents()
        );
        // Only splits on the two DSR CPR queries plus chunk boundaries (far fewer than total bytes).
        assert!(slice_calls <= 6, "expected bulk slicing, got {slice_calls}");
    }
}
