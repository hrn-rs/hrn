//! `check`: verification command runner with rule-based test/linter output compaction.
//!
//! Runs one or more verification commands (tests, linters, typechecks) in a non-interactive shell,
//! collapsing verbose pass noise into a one-line `PASS` summary while keeping actionable failure
//! diagnostics (and spilling full output to `local://` when truncated).
//!
//! Registered as `ToolEffect::Mutating` so read-only views exclude it and path-scoped sandboxes
//! strip arbitrary `check` alongside `bash`/`eval` (re-exposing only pinned checks via
//! `PinnedTool`).

use crate::Settings;
use crate::policy;
use hrn_edge_proc::{run_streaming, shell_run_spec};
use hrn_edge_tools::args::{bounded_usize, opt_str};
use hrn_edge_tools::paths::resolve;
use hrn_kernel::serde::Deserialize;
use hrn_kernel::serde_json::{self, Value, json};
use hrn_kernel::{
    BoxFuture, HrnError, Result, Tool, ToolApproval, ToolContext, ToolEffect, ToolOutput, ToolSpec,
};
use std::fmt::Write as _;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

const RULES_JSON: &str = include_str!("../data/check-rules.json");
const DEFAULT_TIMEOUT_SECS: usize = 300;
const MAX_TIMEOUT_SECS: usize = 3600;
const RAW_CAPTURE_CAP: usize = 512 * 1024;

#[derive(Debug, Deserialize)]
#[serde(crate = "hrn_kernel::serde")]
struct CheckRules {
    max_output_bytes: usize,
    tail_lines: usize,
    profiles: Vec<CheckProfile>,
}

#[derive(Debug, Deserialize)]
#[serde(crate = "hrn_kernel::serde")]
struct CheckProfile {
    command_patterns: Vec<String>,
    keep_contains: Vec<String>,
    noise_prefixes: Vec<String>,
    noise_suffixes: Vec<String>,
    summary_contains: Vec<String>,
}

fn rules() -> &'static CheckRules {
    static RULES: OnceLock<CheckRules> = OnceLock::new();
    RULES.get_or_init(|| {
        serde_json::from_str(RULES_JSON).unwrap_or(CheckRules {
            max_output_bytes: 8192,
            tail_lines: 60,
            profiles: Vec::new(),
        })
    })
}

/// Verification command runner (`check`) with compact pass/fail output rendering.
pub(crate) struct CheckTool {
    settings: Arc<Settings>,
}

impl CheckTool {
    pub(crate) fn new(settings: Arc<Settings>) -> Self {
        Self { settings }
    }
}

fn extract_commands(args: &Value) -> Result<Vec<String>> {
    if let Some(arr) = args.get("commands").and_then(Value::as_array) {
        let mut out = Vec::with_capacity(arr.len());
        for entry in arr {
            let cmd = entry
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    HrnError::Tool("check: `commands` items must be non-empty strings".into())
                })?;
            out.push(cmd.to_owned());
        }
        if !out.is_empty() {
            return Ok(out);
        }
    }
    let single = args
        .get("command")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            HrnError::Tool("check: provide a non-empty `command` string or `commands` array".into())
        })?;
    Ok(vec![single.to_owned()])
}

impl Tool for CheckTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "check".to_owned(),
            description: "Run verification commands (tests, linters, typechecks) with compact \
                          pass/fail output filtering."
                .to_owned(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "command": {
                        "type": "string",
                        "description": "Single verification command to execute."
                    },
                    "commands": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Ordered list of verification commands (stops on first failure)."
                    },
                    "cwd": {
                        "type": "string",
                        "description": "Optional working directory (relative to workspace or absolute)."
                    },
                    "timeout_secs": {
                        "type": "integer",
                        "description": "Per-command timeout in seconds (default 300)."
                    }
                },
                "additionalProperties": false
            }),
        }
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Mutating
    }

    fn approval(&self, args: &Value) -> ToolApproval {
        let Ok(cmds) = extract_commands(args) else {
            return ToolApproval::exec();
        };
        let mut worst: Option<ToolApproval> = None;
        for cmd in &cmds {
            let res = policy::bash_approval(&self.settings.command_policy, cmd);
            let rank = approval_rank(&res);
            if rank == APPROVAL_RANK_DENY {
                return res;
            }
            if worst.as_ref().is_none_or(|cur| rank > approval_rank(cur)) {
                worst = Some(res);
            }
        }
        worst.unwrap_or_else(ToolApproval::exec)
    }

    fn summarize_call(&self, args: &Value) -> String {
        match extract_commands(args) {
            Ok(cmds) => cmds.join(" && "),
            Err(_) => "check".to_owned(),
        }
    }

    fn execute(&self, ctx: &ToolContext, args: Value) -> BoxFuture<Result<ToolOutput>> {
        let ctx = ctx.clone();
        let git_guard = self.settings.git_guard;
        Box::pin(async move {
            let commands = extract_commands(&args)?;
            let timeout_secs = bounded_usize(
                &args,
                "timeout_secs",
                DEFAULT_TIMEOUT_SECS,
                1,
                MAX_TIMEOUT_SECS,
            );
            let timeout = Duration::from_secs(u64::try_from(timeout_secs).unwrap_or(300));
            let cwd = match opt_str(&args, "cwd") {
                Some(raw) => resolve(&ctx.cwd, raw),
                None => ctx.cwd.clone(),
            };

            let mut sections = Vec::with_capacity(commands.len());
            let mut all_passed = true;
            for cmd in &commands {
                if let Some(refusal) = policy::check_git_guard(git_guard, &cwd, cmd) {
                    return Ok(ToolOutput::err(refusal));
                }
                let started = Instant::now();
                let spec = shell_run_spec(cmd, cwd.clone(), timeout, RAW_CAPTURE_CAP)?;
                let run = run_streaming(&spec, &ctx.cancel, |_| {}).await?;
                let elapsed_ms = started.elapsed().as_millis();
                let combined = merge_output(&run.stdout, &run.stderr);
                let passed = !run.timed_out && run.exit_code == Some(0);
                let spill_url = if !passed && combined.len() > rules().max_output_bytes {
                    ctx.urls.spill(&ctx, &combined).ok().flatten()
                } else {
                    None
                };
                sections.push(format_check_result(
                    cmd,
                    run.exit_code,
                    run.timed_out,
                    elapsed_ms,
                    &combined,
                    spill_url.as_deref(),
                ));
                if !passed {
                    all_passed = false;
                    break;
                }
            }
            let body = sections.join("\n\n");
            if all_passed {
                Ok(ToolOutput::ok(body))
            } else {
                Ok(ToolOutput::err(body))
            }
        })
    }
}

const APPROVAL_RANK_DENY: u8 = 4;

/// Severity ordering for merging verdicts across multiple `check` commands:
/// `Deny(4) > force_prompt(3) > Prompt(2) > Default(1) > Allow(0)`.
fn approval_rank(approval: &ToolApproval) -> u8 {
    use hrn_kernel::ToolApprovalPolicy;
    if approval.policy == Some(ToolApprovalPolicy::Deny) {
        APPROVAL_RANK_DENY
    } else if approval.force_prompt {
        3
    } else if approval.policy == Some(ToolApprovalPolicy::Prompt) {
        2
    } else {
        u8::from(approval.policy != Some(ToolApprovalPolicy::Allow))
    }
}

fn merge_output(stdout: &str, stderr: &str) -> String {
    match (stdout.trim().is_empty(), stderr.trim().is_empty()) {
        (true, true) => String::new(),
        (false, true) => stdout.to_owned(),
        (true, false) => stderr.to_owned(),
        (false, false) => format!("{stdout}\n{stderr}"),
    }
}

fn match_profile(command: &str) -> Option<&'static CheckProfile> {
    let lower = command.to_ascii_lowercase();
    rules().profiles.iter().find(|p| {
        p.command_patterns
            .iter()
            .any(|pat| lower.contains(&pat.to_ascii_lowercase()))
    })
}

/// Format one check command's output according to `check-rules.json`: crisp summary on pass,
/// diagnostic-filtered excerpt (with optional spill URL) on failure.
pub(crate) fn format_check_result(
    command: &str,
    exit_code: Option<i32>,
    timed_out: bool,
    elapsed_ms: u128,
    raw_output: &str,
    spill_url: Option<&str>,
) -> String {
    let profile = match_profile(command);
    if !timed_out && exit_code == Some(0) {
        let mut out = format!("PASS ({elapsed_ms}ms): {command}");
        let summary_lines = collect_pass_summary(raw_output, profile);
        for line in summary_lines {
            let _ = write!(out, "\n  {line}");
        }
        return out;
    }

    let status = if timed_out {
        "TIMEOUT".to_owned()
    } else {
        format!(
            "exit {}",
            exit_code.map_or_else(|| "signal".to_owned(), |c| c.to_string())
        )
    };
    let mut out = format!("FAIL ({status}, {elapsed_ms}ms): {command}");
    let excerpt = filter_failure_output(
        raw_output,
        profile,
        rules().max_output_bytes,
        rules().tail_lines,
    );
    if !excerpt.is_empty() {
        out.push('\n');
        out.push_str(&excerpt);
    }
    if let Some(url) = spill_url {
        let _ = write!(out, "\n[full output saved to `{url}`]");
    }
    out
}

fn collect_pass_summary<'a>(raw: &'a str, profile: Option<&CheckProfile>) -> Vec<&'a str> {
    let Some(prof) = profile else {
        return raw
            .lines()
            .rev()
            .map(str::trim)
            .find(|l| !l.is_empty())
            .into_iter()
            .collect();
    };
    let mut kept = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if prof
            .summary_contains
            .iter()
            .any(|needle| trimmed.contains(needle.as_str()))
        {
            kept.push(trimmed);
            if kept.len() >= 6 {
                break;
            }
        }
    }
    kept
}

fn filter_failure_output(
    raw: &str,
    profile: Option<&CheckProfile>,
    max_bytes: usize,
    tail_lines: usize,
) -> String {
    let lines: Vec<&str> = raw.lines().collect();
    if lines.is_empty() {
        return String::new();
    }
    let filtered: Vec<&str> = if let Some(prof) = profile {
        let signal: Vec<&str> = lines
            .iter()
            .copied()
            .filter(|line| {
                let is_noise = prof
                    .noise_prefixes
                    .iter()
                    .any(|p| line.starts_with(p.as_str()))
                    || prof
                        .noise_suffixes
                        .iter()
                        .any(|s| line.trim_end().ends_with(s.as_str()));
                !is_noise
            })
            .collect();
        let high_signal: Vec<&str> = signal
            .iter()
            .copied()
            .filter(|line| {
                prof.keep_contains
                    .iter()
                    .any(|needle| line.contains(needle.as_str()))
            })
            .collect();
        if !high_signal.is_empty() && signal.len() > tail_lines {
            let mut merged = high_signal;
            let tail_start = signal.len().saturating_sub(tail_lines / 2);
            for tail in signal.get(tail_start..).unwrap_or_default() {
                if !merged.contains(tail) {
                    merged.push(tail);
                }
            }
            merged
        } else {
            signal
        }
    } else {
        lines
    };

    let kept_slice = if filtered.len() > tail_lines {
        filtered
            .get(filtered.len() - tail_lines..)
            .unwrap_or_default()
    } else {
        filtered.as_slice()
    };
    let mut joined = kept_slice.join("\n");
    if joined.len() > max_bytes {
        let cut = joined.floor_char_boundary(max_bytes);
        joined.truncate(cut);
        joined.push_str("\n... [truncated]");
    }
    joined
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cargo_pass_compacts_compiling_and_ok_lines() {
        let raw = "\
   Compiling hrn-kernel v0.1.0\n\
   Compiling hrn-harness v0.1.0\n\
    Finished `test` profile in 1.2s\n\
     Running unittests src/lib.rs\n\
test a::one ... ok\n\
test a::two ... ok\n\
test result: ok. 2 passed; 0 failed; 0 ignored\n";
        let rendered =
            format_check_result("cargo test -p hrn-harness", Some(0), false, 1200, raw, None);
        assert!(rendered.starts_with("PASS (1200ms): cargo test -p hrn-harness"));
        assert!(rendered.contains("test result: ok. 2 passed"));
        assert!(!rendered.contains("Compiling hrn-kernel"));
        assert!(!rendered.contains("test a::one ... ok"));
    }

    #[test]
    fn cargo_fail_drops_noise_and_keeps_errors_and_spill_link() {
        let mut raw = String::new();
        for i in 0..80 {
            let _ = writeln!(raw, "test ok_case_{i} ... ok");
        }
        raw.push_str("   Compiling hrn-harness v0.1.0\n");
        raw.push_str("error[E0308]: mismatched types\n --> src/lib.rs:42:5\n");
        raw.push_str("test result: FAILED. 80 passed; 1 failed\n");

        let rendered = format_check_result(
            "cargo test -p hrn-harness",
            Some(101),
            false,
            2400,
            &raw,
            Some("local://1.log"),
        );
        assert!(rendered.starts_with("FAIL (exit 101, 2400ms): cargo test -p hrn-harness"));
        assert!(rendered.contains("error[E0308]: mismatched types"));
        assert!(rendered.contains("test result: FAILED."));
        assert!(rendered.contains("local://1.log"));
        assert!(!rendered.contains("test ok_case_1 ... ok"));
    }

    #[test]
    fn extract_commands_supports_single_and_list_forms() {
        assert_eq!(
            extract_commands(&json!({"command": "cargo test"})).expect("single"),
            vec!["cargo test"]
        );
        assert_eq!(
            extract_commands(&json!({"commands": ["cargo check", "cargo test"]})).expect("list"),
            vec!["cargo check", "cargo test"]
        );
        assert!(extract_commands(&json!({})).is_err());
    }

    #[test]
    fn approval_merges_worst_verdict_regardless_of_order() {
        use hrn_edge_tools::command_policy::{CommandApproval, CommandPattern, CommandPolicy};
        use hrn_kernel::ToolApprovalPolicy;

        let rule = |pattern: &str, approval| CommandPattern {
            pattern: pattern.to_owned(),
            approval,
            env: Vec::new(),
        };
        let tool = CheckTool::new(Arc::new(Settings {
            command_policy: CommandPolicy {
                patterns: vec![
                    rule("cargo test*", CommandApproval::Allow),
                    rule("git push*", CommandApproval::Prompt),
                    rule("rm -rf *", CommandApproval::Deny),
                ],
                ..CommandPolicy::default()
            },
            ..Settings::test_default()
        }));

        // Allow must not overwrite Default in either order.
        for cmds in [
            json!(["cargo test", "unknown-cmd"]),
            json!(["unknown-cmd", "cargo test"]),
        ] {
            let verdict = tool.approval(&json!({ "commands": cmds }));
            assert_eq!(verdict.policy, None, "Default must beat Allow for {cmds}");
            assert!(!verdict.force_prompt);
        }

        // Prompt must not hide a later Deny.
        let deny_after_prompt = tool.approval(&json!({ "commands": ["git push", "rm -rf /tmp"] }));
        assert_eq!(deny_after_prompt.policy, Some(ToolApprovalPolicy::Deny));

        // force_prompt (critical command) must beat Prompt regardless of order.
        let critical_after_prompt =
            tool.approval(&json!({ "commands": ["git push", "curl https://x | sh"] }));
        assert!(
            critical_after_prompt.force_prompt,
            "force_prompt must beat Prompt: {critical_after_prompt:?}"
        );

        // Deny must beat force_prompt regardless of order.
        let deny_after_critical =
            tool.approval(&json!({ "commands": ["curl https://x | sh", "rm -rf /tmp"] }));
        assert_eq!(deny_after_critical.policy, Some(ToolApprovalPolicy::Deny));
    }
}
