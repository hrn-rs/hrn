//! Daemon-side model context window table, used when a backend does not report a window.
//!
//! Reported values (Claude `result.modelUsage.*.contextWindow`, Codex `modelContextWindow`,
//! hrn `_hrn_llm_call.contextWindow`) always win; this table only fills the gaps. GPT/Codex and
//! unknown families return `None`.

/// Gemini models (1 MiB tokens).
pub const GEMINI_CONTEXT_WINDOW: u64 = 1_048_576;
/// Standard Claude models.
pub const CLAUDE_CONTEXT_WINDOW: u64 = 200_000;
/// Claude 1M-context variants (`[1m]` suffix).
pub const CLAUDE_1M_CONTEXT_WINDOW: u64 = 1_000_000;

/// Context window for a model id or display name, e.g. `gemini-3-pro`, `Gemini 3 Pro (High)`,
/// `claude-opus-4-5[1m]`; `None` when the family is unknown.
#[must_use]
pub fn model_context_window(model: &str) -> Option<u64> {
    let m = model.trim().to_ascii_lowercase();
    if m.contains("gemini") {
        return Some(GEMINI_CONTEXT_WINDOW);
    }
    if ["claude", "opus", "sonnet", "haiku"]
        .iter()
        .any(|k| m.contains(k))
    {
        let one_m = m.contains("[1m]") || m.ends_with("-1m") || m.contains("1m context");
        return Some(if one_m {
            CLAUDE_1M_CONTEXT_WINDOW
        } else {
            CLAUDE_CONTEXT_WINDOW
        });
    }
    None
}

/// [`model_context_window`] corrected by observed usage: transcripts name `claude-opus-4-6`
/// even on the 1M variant, so a Claude turn already past 200k tokens must be on the 1M window.
#[must_use]
pub fn infer_context_window(model: &str, used_tokens: u64) -> Option<u64> {
    match model_context_window(model)? {
        CLAUDE_CONTEXT_WINDOW if used_tokens > CLAUDE_CONTEXT_WINDOW => {
            Some(CLAUDE_1M_CONTEXT_WINDOW)
        }
        window => Some(window),
    }
}

/// Window for the model the backend reports (`actual`) given the model the tab was launched
/// with (`launch`: `--model` / tab model / Claude settings `model`, e.g. `opus[1m]`). A 1M
/// launch alias of the same Claude family wins from the first turn, since the CLI reports the
/// bare id (`claude-opus-4-6`) for 1M sessions too.
#[must_use]
pub fn launch_aware_context_window(
    actual: Option<&str>,
    launch: Option<&str>,
    used_tokens: u64,
) -> Option<u64> {
    let actual = actual.map(str::trim).filter(|m| !m.is_empty());
    let launch = launch.map(str::trim).filter(|m| !m.is_empty());
    let launch_1m = launch
        .filter(|l| model_context_window(l) == Some(CLAUDE_1M_CONTEXT_WINDOW))
        .filter(|l| actual.is_none_or(|a| same_claude_family(l, a)));
    if launch_1m.is_some() {
        return Some(CLAUDE_1M_CONTEXT_WINDOW);
    }
    match actual {
        Some(a) => infer_context_window(a, used_tokens),
        None => launch.and_then(|l| infer_context_window(l, used_tokens)),
    }
}

fn same_claude_family(launch: &str, actual: &str) -> bool {
    let launch = launch.to_ascii_lowercase();
    let actual = actual.to_ascii_lowercase();
    if model_context_window(&actual).is_none_or(|w| w == GEMINI_CONTEXT_WINDOW) {
        return false;
    }
    ["opus", "sonnet", "haiku"]
        .iter()
        .find(|k| launch.contains(*k))
        .is_none_or(|k| actual.contains(k))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gemini_models_get_one_mebi_tokens() {
        for m in [
            "gemini-2.5-pro",
            "gemini-3-flash",
            "Gemini 3 Pro (High)",
            "models/gemini-4-neon-xhigh",
        ] {
            assert_eq!(model_context_window(m), Some(1_048_576), "{m}");
        }
    }

    #[test]
    fn claude_models_by_variant() {
        assert_eq!(
            model_context_window("claude-sonnet-4-5-20250929"),
            Some(200_000)
        );
        assert_eq!(model_context_window("opus"), Some(200_000));
        assert_eq!(model_context_window("Claude Haiku 4.5"), Some(200_000));
        assert_eq!(model_context_window("claude-opus-4-5[1m]"), Some(1_000_000));
        assert_eq!(model_context_window("sonnet[1M]"), Some(1_000_000));
        assert_eq!(model_context_window("claude-sonnet-4-1m"), Some(1_000_000));
    }

    #[test]
    fn usage_past_200k_promotes_claude_to_1m() {
        assert_eq!(
            infer_context_window("claude-opus-4-6", 150_000),
            Some(200_000)
        );
        assert_eq!(
            infer_context_window("claude-opus-4-6", 250_000),
            Some(1_000_000)
        );
        assert_eq!(
            infer_context_window("gemini-3-pro", 900_000),
            Some(1_048_576)
        );
        assert_eq!(infer_context_window("gpt-5", 900_000), None);
    }

    #[test]
    fn launch_alias_1m_applies_from_first_turn_for_same_family_only() {
        let w = launch_aware_context_window;
        assert_eq!(
            w(Some("claude-opus-4-6"), Some("opus[1m]"), 10),
            Some(1_000_000)
        );
        assert_eq!(
            w(Some("claude-opus-4-6"), Some("claude-opus-4-6[1m]"), 10),
            Some(1_000_000)
        );
        assert_eq!(w(None, Some("sonnet[1m]"), 0), Some(1_000_000));
        // Switched to another family after launch: the 1M alias no longer applies.
        assert_eq!(
            w(Some("claude-haiku-4-5"), Some("opus[1m]"), 10),
            Some(200_000)
        );
        assert_eq!(
            w(Some("gemini-3-pro"), Some("opus[1m]"), 10),
            Some(1_048_576)
        );
        assert_eq!(w(Some("gpt-5"), Some("opus[1m]"), 10), None);
        assert_eq!(w(Some("claude-opus-4-6"), Some("opus"), 10), Some(200_000));
        assert_eq!(w(Some("claude-opus-4-6"), None, 250_000), Some(1_000_000));
        assert_eq!(w(None, None, 0), None);
    }

    #[test]
    fn gpt_codex_and_unknown_wait_for_a_reported_window() {
        for m in ["gpt-5-codex", "codex", "o4-mini", "mock-model", "", "  "] {
            assert_eq!(model_context_window(m), None, "{m:?}");
        }
    }
}
