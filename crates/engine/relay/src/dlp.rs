//! Data Loss Prevention (DLP) redactor layering `hrn_edge_http::redact_text`, custom regex
//! rules, sensitive local path scrubbing, and non-allowlisted workspace path masking.

use crate::config::DlpConfig;
use grep_matcher::Matcher as _;
use grep_regex::{RegexMatcher, RegexMatcherBuilder};
use hrn_edge_http::redact_text;
use hrn_kernel::{HrnError, Result};

struct CustomRule {
    label: String,
    matcher: RegexMatcher,
}

/// Outcome of running [`DlpRedactor::redact`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DlpReport {
    /// Redacted output text safe for external delivery.
    pub text: String,
    /// `true` if any secret, custom pattern, or private path was masked.
    pub redacted: bool,
    /// Distinct labels describing which redaction rules fired.
    pub findings: Vec<String>,
}

/// Multi-layer DLP redactor applied before storing drafts and again immediately before posting.
#[derive(Default)]
pub struct DlpRedactor {
    custom_rules: Vec<CustomRule>,
    redact_paths: Vec<String>,
}

impl DlpRedactor {
    /// Construct a redactor from [`DlpConfig`].
    pub fn from_config(cfg: &DlpConfig) -> Result<Self> {
        let mut custom_rules = Vec::with_capacity(cfg.extra_patterns.len());
        for (label, pattern) in &cfg.extra_patterns {
            let matcher = RegexMatcherBuilder::new()
                .multi_line(true)
                .dot_matches_new_line(false)
                .build(pattern.trim())
                .map_err(|e| HrnError::Config(format!("invalid dlp regex `{label}`: {e}")))?;
            custom_rules.push(CustomRule {
                label: label.trim().to_owned(),
                matcher,
            });
        }
        let mut redact_paths: Vec<String> = cfg
            .redact_paths
            .iter()
            .map(|p| normalize_path_prefix(p))
            .filter(|p| !p.is_empty())
            .collect();
        redact_paths.sort_by_key(|p| std::cmp::Reverse(p.len()));
        Ok(Self {
            custom_rules,
            redact_paths,
        })
    }

    /// Redact secrets, custom regex patterns, sensitive dotfiles, and any `disallowed_paths`
    /// (such as workspaces outside a source's `workspace_allowlist`).
    #[must_use]
    pub fn redact(&self, input: &str, disallowed_paths: &[String]) -> DlpReport {
        let mut findings = Vec::new();
        let mut current = redact_text(input);
        if current != input {
            findings.push("BUILTIN_SECRET".to_owned());
        }

        for rule in &self.custom_rules {
            let next = apply_custom_rule(&current, rule);
            if next != current {
                push_unique(&mut findings, &rule.label);
                current = next;
            }
        }

        let mut all_paths: Vec<String> = self.redact_paths.clone();
        for p in disallowed_paths {
            let norm = normalize_path_prefix(p);
            if !norm.is_empty() {
                all_paths.push(norm);
            }
        }
        all_paths.sort_by_key(|p| std::cmp::Reverse(p.len()));
        all_paths.dedup();

        for prefix in &all_paths {
            if current.contains(prefix.as_str()) {
                current = current.replace(prefix.as_str(), "[REDACTED:WORKSPACE_PATH]");
                push_unique(&mut findings, "WORKSPACE_PATH");
            }
            let backslash = prefix.replace('/', "\\");
            if backslash != *prefix && current.contains(backslash.as_str()) {
                current = current.replace(backslash.as_str(), "[REDACTED:WORKSPACE_PATH]");
                push_unique(&mut findings, "WORKSPACE_PATH");
            }
        }

        let scrubbed = scrub_sensitive_dot_paths(&current);
        if scrubbed != current {
            push_unique(&mut findings, "SENSITIVE_PATH");
            current = scrubbed;
        }

        let redacted = !findings.is_empty() || current != input;
        DlpReport {
            text: current,
            redacted,
            findings,
        }
    }
}

fn push_unique(list: &mut Vec<String>, label: &str) {
    if !list.iter().any(|x| x == label) {
        list.push(label.to_owned());
    }
}

fn normalize_path_prefix(raw: &str) -> String {
    raw.trim().trim_end_matches(['/', '\\']).to_owned()
}

fn apply_custom_rule(text: &str, rule: &CustomRule) -> String {
    let bytes = text.as_bytes();
    let mut spans = Vec::new();
    let _ = rule.matcher.find_iter(bytes, |mat| {
        spans.push((mat.start(), mat.end()));
        true
    });
    if spans.is_empty() {
        return text.to_owned();
    }
    let replacement = format!("[REDACTED:{}]", rule.label);
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0usize;
    for (start, end) in spans {
        if start < cursor || end > text.len() {
            continue;
        }
        if let Some(prefix) = text.get(cursor..start) {
            out.push_str(prefix);
        }
        out.push_str(&replacement);
        cursor = end;
    }
    if let Some(tail) = text.get(cursor..) {
        out.push_str(tail);
    }
    out
}

fn scrub_sensitive_dot_paths(input: &str) -> String {
    const MARKERS: &[&str] = &[
        "/.ssh/",
        "/.aws/",
        "/.gnupg/",
        "/.harness/tokens/",
        "/.harness/auth.json",
        "\\.ssh\\",
        "\\.aws\\",
        "\\.harness\\tokens\\",
    ];
    let mut out = input.to_owned();
    for marker in MARKERS {
        while let Some(pos) = out.find(marker) {
            let start = out
                .get(..pos)
                .and_then(|prefix| {
                    prefix.rfind(|c: char| {
                        c.is_whitespace() || matches!(c, '"' | '\'' | '(' | '[' | '<' | '`')
                    })
                })
                .map_or(0, |idx| idx + 1);
            let end = out
                .get(pos..)
                .and_then(|tail| {
                    tail.find(|c: char| {
                        c.is_whitespace() || matches!(c, '"' | '\'' | ')' | ']' | '>' | '`' | ',')
                    })
                })
                .map_or(out.len(), |rel| pos + rel);
            let mut next = String::with_capacity(out.len());
            next.push_str(out.get(..start).unwrap_or_default());
            next.push_str("[REDACTED:SENSITIVE_PATH]");
            next.push_str(out.get(end..).unwrap_or_default());
            out = next;
        }
    }
    out
}
