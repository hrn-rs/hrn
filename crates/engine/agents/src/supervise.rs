//! Process supervision helpers for structured agent backends: stream idle watchdogs,
//! RSS memory limit monitors, and stderr ring-buffer batching.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Default stream idle stall threshold for `agy acp` (tracks upstream stall issue `#2390`).
pub const DEFAULT_AGY_IDLE_WATCHDOG: Duration = Duration::from_secs(90);

/// Default RSS memory warning threshold for `agy acp` (4 GiB, tracks upstream memory issue `#2443`).
pub const DEFAULT_AGY_RSS_LIMIT_BYTES: u64 = 4 * 1024 * 1024 * 1024;

/// Tracks stream activity during an active agent turn and fires once when a stream goes silent
/// longer than `threshold`.
#[derive(Debug, Clone)]
pub struct IdleWatchdog {
    threshold: Duration,
    active_since: Option<Instant>,
    last_activity: Option<Instant>,
    alerted: bool,
}

impl IdleWatchdog {
    /// Create a new idle watchdog with the given silence threshold.
    #[must_use]
    pub const fn new(threshold: Duration) -> Self {
        Self {
            threshold,
            active_since: None,
            last_activity: None,
            alerted: false,
        }
    }

    /// Mark the start of an active agent turn at `now`.
    pub fn on_turn_start(&mut self, now: Instant) {
        self.active_since = Some(now);
        self.last_activity = Some(now);
        self.alerted = false;
    }

    /// Record stream progress (token chunk, tool call, approval resolution) at `now`.
    pub fn on_activity(&mut self, now: Instant) {
        if self.active_since.is_some() {
            self.last_activity = Some(now);
            self.alerted = false;
        }
    }

    /// Mark turn completion and disarm the watchdog.
    pub fn on_turn_end(&mut self) {
        self.active_since = None;
        self.last_activity = None;
        self.alerted = false;
    }

    /// Poll at `now`; returns `Some(silent_duration)` once per stall episode past `threshold`.
    pub fn poll_stalled(&mut self, now: Instant) -> Option<Duration> {
        let last = self.last_activity?;
        if self.alerted {
            return None;
        }
        let elapsed = now.saturating_duration_since(last);
        if elapsed >= self.threshold {
            self.alerted = true;
            Some(elapsed)
        } else {
            None
        }
    }
}

/// Monitors child process RSS against a byte threshold with cooldown between repeated alerts.
#[derive(Debug, Clone)]
pub struct RssWatchdog {
    limit_bytes: u64,
    cooldown: Duration,
    last_alert: Option<Instant>,
}

impl RssWatchdog {
    /// Create a new RSS watchdog alerting when usage exceeds `limit_bytes`.
    #[must_use]
    pub const fn new(limit_bytes: u64, cooldown: Duration) -> Self {
        Self {
            limit_bytes,
            cooldown,
            last_alert: None,
        }
    }

    /// Evaluate a fresh RSS sample at `now`; returns `Some(rss_bytes)` when threshold is exceeded
    /// and cooldown has elapsed.
    pub fn check(&mut self, rss_bytes: u64, now: Instant) -> Option<u64> {
        if rss_bytes < self.limit_bytes {
            return None;
        }
        if let Some(prev) = self.last_alert
            && now.saturating_duration_since(prev) < self.cooldown
        {
            return None;
        }
        self.last_alert = Some(now);
        Some(rss_bytes)
    }

    /// Configured threshold in bytes.
    #[must_use]
    pub const fn limit_bytes(&self) -> u64 {
        self.limit_bytes
    }
}

/// Bounded ring buffer of child stderr lines so diagnostic bursts never spam `tab_events.sqlite`
/// row-by-row.
#[derive(Debug, Clone)]
pub struct StderrRing {
    max_lines: usize,
    max_line_chars: usize,
    lines: VecDeque<String>,
}

impl StderrRing {
    /// Create a bounded stderr ring retaining at most `max_lines` lines.
    #[must_use]
    pub fn new(max_lines: usize, max_line_chars: usize) -> Self {
        Self {
            max_lines: max_lines.max(1),
            max_line_chars: max_line_chars.max(32),
            lines: VecDeque::new(),
        }
    }

    /// Push one line into the ring, clamping overly long lines and evicting the oldest entry.
    pub fn push(&mut self, line: &str) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return;
        }
        let clamped: String = trimmed.chars().take(self.max_line_chars).collect();
        while self.lines.len() >= self.max_lines {
            self.lines.pop_front();
        }
        self.lines.push_back(clamped);
    }

    /// Drain all buffered lines joined by `\n`, returning `None` if empty.
    pub fn drain_joined(&mut self) -> Option<String> {
        if self.lines.is_empty() {
            return None;
        }
        let joined = self.lines.drain(..).collect::<Vec<String>>().join("\n");
        Some(joined)
    }

    /// Snapshot current buffered lines without draining.
    #[must_use]
    pub fn snapshot(&self) -> Vec<String> {
        self.lines.iter().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_watchdog_fires_once_per_stall_and_resets_on_activity() {
        let t0 = Instant::now();
        let mut wd = IdleWatchdog::new(Duration::from_secs(90));
        assert!(wd.poll_stalled(t0 + Duration::from_mins(2)).is_none());

        wd.on_turn_start(t0);
        assert!(wd.poll_stalled(t0 + Duration::from_secs(89)).is_none());
        let first = wd.poll_stalled(t0 + Duration::from_secs(90));
        assert_eq!(first, Some(Duration::from_secs(90)));
        assert!(wd.poll_stalled(t0 + Duration::from_mins(2)).is_none());

        wd.on_activity(t0 + Duration::from_secs(121));
        assert!(wd.poll_stalled(t0 + Duration::from_secs(200)).is_none());
        assert!(wd.poll_stalled(t0 + Duration::from_secs(212)).is_some());

        wd.on_turn_end();
        assert!(wd.poll_stalled(t0 + Duration::from_secs(500)).is_none());
    }

    #[test]
    fn rss_watchdog_respects_threshold_and_cooldown() {
        let t0 = Instant::now();
        let mut wd = RssWatchdog::new(1000, Duration::from_mins(1));
        assert!(wd.check(999, t0).is_none());
        assert_eq!(wd.check(1500, t0), Some(1500));
        assert!(wd.check(1600, t0 + Duration::from_secs(30)).is_none());
        assert_eq!(wd.check(1700, t0 + Duration::from_mins(1)), Some(1700));
    }

    #[test]
    fn stderr_ring_bounds_lines_and_drains() {
        let mut ring = StderrRing::new(2, 64);
        ring.push("line 1");
        ring.push("line 2");
        ring.push("line 3");
        assert_eq!(ring.snapshot(), vec!["line 2", "line 3"]);
        assert_eq!(ring.drain_joined().as_deref(), Some("line 2\nline 3"));
        assert!(ring.drain_joined().is_none());
    }
}
