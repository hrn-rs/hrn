//! Security policy guard enforcing fail-closed `workspace_allowlist`, anti-loop defenses,
//! per-thread cooldowns, global rate limits, and mandatory read-only `side-query` constraints.

use crate::config::SourceConfig;
use crate::source::IncomingChatEvent;
use crate::store::ThreadReplyStats;
use hrn_edge_ipc::{SideQueryRequest, TabDto, TabRole, TabStatus};

/// Hard ceiling on read-only local tool calls allowed for any external chat relay query.
const MAX_RELAY_TOOL_CALLS: usize = 4;

/// Decision produced by [`PolicyGuard::check_incoming_event`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PolicyDecision {
    /// Event is permitted to proceed through routing and `side-query`.
    Allow,
    /// Event must be silently ignored (self-authored, bot, empty, or marker loop).
    Ignore(String),
    /// Event is blocked by reply budget, thread cooldown, or rolling global rate limit.
    RateLimited(String),
}

/// Deterministic security & reliability policy guard bound to one [`SourceConfig`].
#[derive(Clone, Debug)]
pub struct PolicyGuard {
    source: SourceConfig,
}

impl PolicyGuard {
    /// Construct a guard enforcing `source`'s allowlist and anti-loop rules.
    #[must_use]
    pub const fn new(source: SourceConfig) -> Self {
        Self { source }
    }

    /// Underlying source configuration.
    #[must_use]
    pub const fn source(&self) -> &SourceConfig {
        &self.source
    }

    /// Returns `true` when `workspace_id` is explicitly present in `workspace_allowlist`.
    /// An empty allowlist ALWAYS returns `false` (fail-closed).
    #[must_use]
    pub fn is_workspace_allowed(&self, workspace_id: &str) -> bool {
        if self.source.workspace_allowlist.is_empty() {
            return false;
        }
        self.source
            .workspace_allowlist
            .iter()
            .any(|allowed| allowed.trim() == workspace_id)
    }

    /// Returns `true` when `tab` is alive (not `Exited`/`Error`) and permitted for this source.
    #[must_use]
    pub fn is_tab_allowed(&self, tab: &TabDto) -> bool {
        if matches!(tab.status, TabStatus::Exited | TabStatus::Error) {
            return false;
        }
        if tab.effective_role() == TabRole::Director {
            return self.source.allow_director_fallback;
        }
        tab.workspace_id
            .as_deref()
            .is_some_and(|ws| self.is_workspace_allowed(ws))
    }

    /// Filter `tabs` down to strictly eligible, live, allowlisted targets.
    #[must_use]
    pub fn filter_allowed_tabs(&self, tabs: &[TabDto]) -> Vec<TabDto> {
        tabs.iter()
            .filter(|tab| self.is_tab_allowed(tab))
            .cloned()
            .collect()
    }

    /// Collect filesystem paths of workspaces OUTSIDE this source's allowlist so [`crate::dlp::DlpRedactor`]
    /// can scrub any accidental cross-workspace path references.
    #[must_use]
    pub fn disallowed_workspace_paths(
        &self,
        workspaces: &[hrn_edge_ipc::WorkspaceDto],
    ) -> Vec<String> {
        workspaces
            .iter()
            .filter(|ws| !self.is_workspace_allowed(&ws.id))
            .map(|ws| ws.cwd.clone())
            .collect()
    }

    /// Evaluate anti-loop, bot-filter, reply-cap, cooldown, and global rate-limit rules on `event`.
    #[must_use]
    pub fn check_incoming_event(
        &self,
        event: &IncomingChatEvent,
        stats: &ThreadReplyStats,
        recent_global_replies: u32,
        now_ms: u64,
    ) -> PolicyDecision {
        if event.body.trim().is_empty() {
            return PolicyDecision::Ignore("empty message body".to_owned());
        }
        let author = event.author_id.trim();
        if !self.source.bot_author_id.trim().is_empty()
            && author.eq_ignore_ascii_case(self.source.bot_author_id.trim())
        {
            return PolicyDecision::Ignore("self-authored message".to_owned());
        }
        if self.source.ignore_bots && event.author_is_bot {
            return PolicyDecision::Ignore("bot-authored message".to_owned());
        }
        if self
            .source
            .ignore_authors
            .iter()
            .any(|ignored| ignored.trim().eq_ignore_ascii_case(author))
        {
            return PolicyDecision::Ignore(format!("ignored author `{author}`"));
        }
        let marker = self.source.self_marker.trim();
        if !marker.is_empty() && event.body.contains(marker) {
            return PolicyDecision::Ignore("contains relay self-marker".to_owned());
        }
        if self.source.max_replies_per_thread > 0
            && stats.reply_count >= self.source.max_replies_per_thread
        {
            return PolicyDecision::RateLimited(format!(
                "thread `{}` reached max_replies_per_thread ({})",
                event.thread_id, self.source.max_replies_per_thread
            ));
        }
        if self.source.thread_cooldown_secs > 0
            && let Some(last_ms) = stats.last_reply_at_ms
        {
            let cooldown_ms = self.source.thread_cooldown_secs.saturating_mul(1000);
            if now_ms.saturating_sub(last_ms) < cooldown_ms {
                return PolicyDecision::RateLimited(format!(
                    "thread `{}` is within {}s cooldown",
                    event.thread_id, self.source.thread_cooldown_secs
                ));
            }
        }
        if self.source.max_replies_per_minute > 0
            && recent_global_replies >= self.source.max_replies_per_minute
        {
            return PolicyDecision::RateLimited(format!(
                "source `{}` exceeded max_replies_per_minute ({})",
                self.source.id, self.source.max_replies_per_minute
            ));
        }
        PolicyDecision::Allow
    }

    /// Mechanically enforce read-only invariants on every outgoing [`SideQueryRequest`].
    pub fn enforce_side_query_request(&self, req: &mut SideQueryRequest) {
        req.read_only = true;
        let allowed_tools = self.source.max_tool_calls.min(MAX_RELAY_TOOL_CALLS);
        let requested = req.max_tool_calls.unwrap_or(allowed_tools);
        req.max_tool_calls = Some(requested.min(allowed_tools));
        if req.provider_override.is_none() {
            req.provider_override
                .clone_from(&self.source.provider_override);
        }
    }
}
