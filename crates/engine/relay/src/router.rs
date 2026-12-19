//! Deterministic 4-level router across L3 Director (`#0`) -> L2 Sub-directors -> L1 Workers,
//! strictly bounded by [`PolicyGuard`]'s `workspace_allowlist` and `allow_director_fallback`.

use crate::config::{SkillRouteRule, SourceConfig};
use crate::policy::PolicyGuard;
use crate::source::{IncomingChatEvent, ThreadContext};
use crate::store::RelayStore;
use hrn_edge_ipc::{TabDto, TabRole, TabStatus, WorkspaceDto};
use hrn_kernel::Result;
use serde::{Deserialize, Serialize};
use std::path::Path;

/// Which of the 4 deterministic routing tiers selected the target tab.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RouteLevel {
    /// Level 1: explicit persisted thread/issue binding in `relay_routes`.
    ThreadBinding,
    /// Level 2: `parent_message_id` reply-to-agent binding in `relay_message_routes`.
    ParentMessage,
    /// Level 3: deterministic workspace/skill/keyword/title match to an allowlisted L1 worker.
    WorkspaceSkillMatch,
    /// Level 4a: fallback to an allowlisted workspace's L2 Sub-director.
    SubdirectorFallback,
    /// Level 4b: fallback to L3 Global Director (`#0`), ONLY when `allow_director_fallback = true`.
    DirectorFallback,
}

impl RouteLevel {
    /// Canonical lowercase label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ThreadBinding => "L1:thread_binding",
            Self::ParentMessage => "L2:parent_message",
            Self::WorkspaceSkillMatch => "L3:workspace_skill_match",
            Self::SubdirectorFallback => "L4:subdirector_fallback",
            Self::DirectorFallback => "L4:director_fallback",
        }
    }
}

/// Output of [`Router::route`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteDecision {
    /// Selected live, allowlisted target tab.
    pub tab: TabDto,
    /// Routing level that produced this selection.
    pub level: RouteLevel,
    /// Optional skill identifier to load during `side-query`.
    pub matched_skill: Option<String>,
    /// Concise human-readable explanation for observability/auditing.
    pub reason: String,
}

/// Stateless 4-level deterministic router reading persisted bindings from [`RelayStore`].
#[derive(Clone, Copy, Debug, Default)]
pub struct Router;

impl Router {
    /// Route `event` deterministically to an allowlisted live tab, or `Ok(None)` when no eligible
    /// target exists under `source`'s `workspace_allowlist` and `allow_director_fallback` policy.
    pub fn route(
        &self,
        source: &SourceConfig,
        event: &IncomingChatEvent,
        thread: Option<&ThreadContext>,
        live_tabs: &[TabDto],
        workspaces: &[WorkspaceDto],
        store: &RelayStore,
    ) -> Result<Option<RouteDecision>> {
        let guard = PolicyGuard::new(source.clone());
        let allowed_tabs = guard.filter_allowed_tabs(live_tabs);
        if allowed_tabs.is_empty() {
            return Ok(None);
        }

        // Level 1: Persisted thread/issue binding (`relay_routes`).
        if let Some(binding) = store.get_thread_route(&source.id, &event.thread_id)?
            && let Some(tab) = find_tab_by_id(&allowed_tabs, &binding.tab_id)
            && guard.is_tab_allowed(tab)
        {
            return Ok(Some(RouteDecision {
                tab: tab.clone(),
                level: RouteLevel::ThreadBinding,
                matched_skill: event.skill_hint.clone().or(binding.skill),
                reason: format!(
                    "persisted thread binding `{}` -> `{}`",
                    event.thread_id, tab.id
                ),
            }));
        }

        // Level 2: `parent_message_id` reply-to-agent binding (`relay_message_routes`).
        if let Some(parent_id) = event
            .parent_message_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && let Some(msg_route) = store.get_message_route(&source.id, parent_id)?
            && let Some(tab) = find_tab_by_id(&allowed_tabs, &msg_route.tab_id)
            && guard.is_tab_allowed(tab)
        {
            return Ok(Some(RouteDecision {
                tab: tab.clone(),
                level: RouteLevel::ParentMessage,
                matched_skill: event.skill_hint.clone(),
                reason: format!("reply to agent message `{parent_id}` -> `{}`", tab.id),
            }));
        }

        // Prepare combined search corpus for Level 3 & Level 4 workspace preference.
        let corpus = build_match_corpus(event, thread);
        let all_labels = collect_labels(event, thread);
        let matched_rule = match_skill_rule(&source.skill_routes, &corpus, &all_labels, &guard);
        let matched_workspace =
            resolve_preferred_workspace(event, matched_rule, &corpus, workspaces, &guard);
        let matched_skill = event
            .skill_hint
            .clone()
            .or_else(|| matched_rule.and_then(|r| r.skill.clone()));

        // Level 3: Deterministic workspace/skill/keyword/title match across allowlisted L1 workers.
        if let Some((tab, score, why)) = select_best_worker(
            &allowed_tabs,
            workspaces,
            &corpus,
            matched_workspace.as_deref(),
            matched_rule,
            matched_skill.as_deref(),
        ) && score > 0
            && guard.is_tab_allowed(tab)
        {
            return Ok(Some(RouteDecision {
                tab: tab.clone(),
                level: RouteLevel::WorkspaceSkillMatch,
                matched_skill,
                reason: why,
            }));
        }

        // Level 4a: L2 Workspace Sub-director in matched workspace (or first allowlisted workspace).
        if let Some(sd) = select_subdirector(&allowed_tabs, matched_workspace.as_deref(), source)
            && guard.is_tab_allowed(sd)
        {
            return Ok(Some(RouteDecision {
                tab: sd.clone(),
                level: RouteLevel::SubdirectorFallback,
                matched_skill,
                reason: format!(
                    "L2 sub-director fallback in workspace `{}`",
                    sd.workspace_id.as_deref().unwrap_or("unknown")
                ),
            }));
        }

        // Level 4b: L3 Global Director `#0` ONLY if explicitly opted in (`allow_director_fallback`).
        if source.allow_director_fallback
            && let Some(director) = allowed_tabs
                .iter()
                .find(|t| t.effective_role() == TabRole::Director)
            && guard.is_tab_allowed(director)
        {
            return Ok(Some(RouteDecision {
                tab: director.clone(),
                level: RouteLevel::DirectorFallback,
                matched_skill,
                reason: "L3 Global Director `#0` fallback (allow_director_fallback=true)"
                    .to_owned(),
            }));
        }

        Ok(None)
    }
}

fn find_tab_by_id<'a>(tabs: &'a [TabDto], id: &str) -> Option<&'a TabDto> {
    tabs.iter().find(|t| t.id == id)
}

fn build_match_corpus(event: &IncomingChatEvent, thread: Option<&ThreadContext>) -> String {
    let mut parts = Vec::new();
    if let Some(t) = event.title.as_deref() {
        parts.push(t);
    }
    if let Some(ctx) = thread
        && let Some(t) = ctx.title.as_deref()
    {
        parts.push(t);
    }
    parts.push(event.body.as_str());
    parts.join("\n").to_ascii_lowercase()
}

fn collect_labels(event: &IncomingChatEvent, thread: Option<&ThreadContext>) -> Vec<String> {
    let mut out: Vec<String> = event
        .labels
        .iter()
        .map(|l| l.trim().to_ascii_lowercase())
        .filter(|l| !l.is_empty())
        .collect();
    if let Some(ctx) = thread {
        for l in &ctx.labels {
            let norm = l.trim().to_ascii_lowercase();
            if !norm.is_empty() && !out.contains(&norm) {
                out.push(norm);
            }
        }
    }
    out
}

fn match_skill_rule<'a>(
    rules: &'a [SkillRouteRule],
    corpus: &str,
    labels: &[String],
    guard: &PolicyGuard,
) -> Option<&'a SkillRouteRule> {
    for rule in rules {
        if let Some(ws) = rule.workspace_id.as_deref()
            && !guard.is_workspace_allowed(ws)
        {
            continue;
        }
        let label_hit = rule.labels.iter().any(|want| {
            labels
                .iter()
                .any(|l| l == &want.trim().to_ascii_lowercase())
        });
        let keyword_hit = rule.keywords.iter().any(|kw| {
            let k = kw.trim().to_ascii_lowercase();
            !k.is_empty() && corpus.contains(&k)
        });
        if label_hit || keyword_hit {
            return Some(rule);
        }
    }
    None
}

fn resolve_preferred_workspace(
    event: &IncomingChatEvent,
    rule: Option<&SkillRouteRule>,
    corpus: &str,
    workspaces: &[WorkspaceDto],
    guard: &PolicyGuard,
) -> Option<String> {
    if let Some(hint) = event
        .workspace_hint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if guard.is_workspace_allowed(hint) {
            return Some(hint.to_owned());
        }
        if let Some(ws) = workspaces
            .iter()
            .find(|w| w.name.eq_ignore_ascii_case(hint) && guard.is_workspace_allowed(&w.id))
        {
            return Some(ws.id.clone());
        }
    }
    if let Some(ws) = rule
        .and_then(|r| r.workspace_id.as_deref())
        .filter(|ws| guard.is_workspace_allowed(ws))
    {
        return Some(ws.to_owned());
    }
    for ws in workspaces {
        if !guard.is_workspace_allowed(&ws.id) {
            continue;
        }
        let id_lc = ws.id.to_ascii_lowercase();
        let name_lc = ws.name.to_ascii_lowercase();
        if corpus.contains(&id_lc) || (name_lc.len() >= 3 && corpus.contains(&name_lc)) {
            return Some(ws.id.clone());
        }
    }
    None
}

fn select_best_worker<'a>(
    allowed_tabs: &'a [TabDto],
    workspaces: &[WorkspaceDto],
    corpus: &str,
    preferred_ws: Option<&str>,
    rule: Option<&SkillRouteRule>,
    skill: Option<&str>,
) -> Option<(&'a TabDto, u32, String)> {
    let mut best: Option<(&'a TabDto, u32, bool, String)> = None;
    for tab in allowed_tabs {
        if tab.effective_role() != TabRole::Session {
            continue;
        }
        let mut score = 0u32;
        let mut reasons = Vec::new();

        // Direct explicit mention of tab id (`tab_2`) or `#2`.
        let id_lc = tab.id.to_ascii_lowercase();
        let hash_tag = format!("#{}", tab.index);
        if corpus.contains(&id_lc) || contains_token(corpus, &hash_tag) {
            score = score.saturating_add(100);
            reasons.push(format!("explicit tab mention `{}`", tab.id));
        }

        // Skill route rule title match.
        if let Some(substr) = rule
            .and_then(|r| r.tab_title_contains.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && tab
                .title
                .to_ascii_lowercase()
                .contains(&substr.to_ascii_lowercase())
        {
            score = score.saturating_add(60);
            reasons.push(format!("skill_route title `{substr}`"));
        }

        // Tab title token overlap.
        let title_lc = tab.title.to_ascii_lowercase();
        if title_lc.len() >= 3 && corpus.contains(&title_lc) {
            score = score.saturating_add(50);
            reasons.push(format!("tab title `{}`", tab.title));
        } else {
            let token_hits = title_lc
                .split(|c: char| !c.is_ascii_alphanumeric())
                .filter(|tok| tok.len() >= 3 && corpus.contains(*tok))
                .count();
            if token_hits > 0 {
                score = score.saturating_add(u32::try_from(token_hits).unwrap_or(4) * 20);
                reasons.push(format!("title tokens ({token_hits})"));
            }
        }

        // Skill hint matching tab title or cwd basename.
        if let Some(sk) = skill.map(str::trim).filter(|s| !s.is_empty()) {
            let sk_lc = sk.to_ascii_lowercase();
            if title_lc.contains(&sk_lc) {
                score = score.saturating_add(35);
                reasons.push(format!("skill `{sk}`"));
            }
        }

        // Directory basename match.
        if let Some(base) = Path::new(&tab.cwd)
            .file_name()
            .and_then(|s| s.to_str())
            .map(str::to_ascii_lowercase)
            && base.len() >= 3
            && corpus.contains(&base)
        {
            score = score.saturating_add(25);
            reasons.push(format!("cwd `{base}`"));
        }

        // Workspace match bonus (only if workspace was explicitly resolved or matched).
        if let Some(ws) = preferred_ws
            && tab.workspace_id.as_deref() == Some(ws)
        {
            score = score.saturating_add(30);
            let ws_label = workspaces
                .iter()
                .find(|w| w.id == ws)
                .map_or(ws, |w| w.name.as_str());
            reasons.push(format!("workspace `{ws_label}`"));
        }

        if score == 0 {
            continue;
        }
        let prefer_idle = tab.status == TabStatus::Idle;
        let replace = match &best {
            None => true,
            Some((cur_tab, cur_score, cur_idle, _)) => {
                (score, prefer_idle, std::cmp::Reverse(tab.index))
                    > (*cur_score, *cur_idle, std::cmp::Reverse(cur_tab.index))
            }
        };
        if replace {
            best = Some((tab, score, prefer_idle, reasons.join(", ")));
        }
    }
    best.map(|(tab, score, _, why)| (tab, score, why))
}

fn select_subdirector<'a>(
    allowed_tabs: &'a [TabDto],
    preferred_ws: Option<&str>,
    source: &SourceConfig,
) -> Option<&'a TabDto> {
    if let Some(ws) = preferred_ws
        && let Some(sd) = allowed_tabs
            .iter()
            .filter(|t| {
                t.effective_role() == TabRole::Subdirector && t.workspace_id.as_deref() == Some(ws)
            })
            .min_by_key(|t| t.index)
    {
        return Some(sd);
    }
    for ws in &source.workspace_allowlist {
        let ws = ws.trim();
        if let Some(sd) = allowed_tabs
            .iter()
            .filter(|t| {
                t.effective_role() == TabRole::Subdirector && t.workspace_id.as_deref() == Some(ws)
            })
            .min_by_key(|t| t.index)
        {
            return Some(sd);
        }
    }
    allowed_tabs
        .iter()
        .filter(|t| t.effective_role() == TabRole::Subdirector)
        .min_by_key(|t| t.index)
}

fn contains_token(haystack: &str, needle: &str) -> bool {
    let mut start = 0;
    while let Some(rel) = haystack.get(start..).and_then(|s| s.find(needle)) {
        let pos = start + rel;
        let left_ok = pos == 0
            || haystack
                .get(..pos)
                .and_then(|s| s.chars().next_back())
                .is_none_or(|c| !c.is_ascii_alphanumeric());
        let after = pos + needle.len();
        let right_ok = haystack
            .get(after..)
            .and_then(|s| s.chars().next())
            .is_none_or(|c| !c.is_ascii_alphanumeric());
        if left_ok && right_ok {
            return true;
        }
        start = after;
    }
    false
}
