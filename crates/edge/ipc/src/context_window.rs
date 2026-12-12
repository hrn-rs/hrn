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
    fn gpt_codex_and_unknown_wait_for_a_reported_window() {
        for m in ["gpt-5-codex", "codex", "o4-mini", "mock-model", "", "  "] {
            assert_eq!(model_context_window(m), None, "{m:?}");
        }
    }
}
