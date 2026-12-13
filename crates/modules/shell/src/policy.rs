//! Shell approval policy, critical-command rules (`data/bash-critical.toml`), `[shell] git_guard`,
//! and `[shell.interceptor]` post-approval tool redirection.

use hrn_edge_tools::command_policy::{
    CommandPolicy, CommandVerdict, SegmentSep, evaluate, extract_subshell_commands,
    peel_env_prefixes, shell_words, shell_words_quoted, skip_command_wrappers, split_segments,
};
use hrn_edge_tools::notify::OutputRegex;
use hrn_kernel::serde::Deserialize;
use hrn_kernel::{ToolApproval, ToolApprovalPolicy, ToolTier};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

/// Embedded critical-command rules table (parsed without external TOML crate to preserve
/// `Layer::Module`'s zero-external-dep invariant).
const CRITICAL_TOML: &str = include_str!("../data/bash-critical.toml");

/// What a critical rule's pattern is tested against; see the header of `data/bash-critical.toml`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RuleScope {
    Command,
    Pipe,
    Raw,
}

/// One parsed rule from `data/bash-critical.toml`.
pub(crate) struct CriticalRule {
    pub id: String,
    pub reason: String,
    scope: RuleScope,
    regex: OutputRegex,
    pipe_to: Option<OutputRegex>,
}

impl CriticalRule {
    fn matches(&self, scan: &CriticalScan) -> bool {
        let hit = |re: &OutputRegex, text: &str| re.is_match(text).unwrap_or(false);
        match self.scope {
            RuleScope::Raw => scan.raw.iter().any(|text| hit(&self.regex, text)),
            RuleScope::Command => scan.commands.iter().any(|text| hit(&self.regex, text)),
            RuleScope::Pipe => {
                let Some(to) = &self.pipe_to else {
                    return false;
                };
                scan.pipelines.iter().any(|cmds| {
                    cmds.iter()
                        .position(|text| hit(&self.regex, text))
                        .is_some_and(|from| cmds.iter().skip(from + 1).any(|text| hit(to, text)))
                })
            }
        }
    }
}

static CRITICAL_RULES: OnceLock<Vec<CriticalRule>> = OnceLock::new();

fn critical_rules() -> &'static [CriticalRule] {
    CRITICAL_RULES
        .get_or_init(|| parse_critical_rules(CRITICAL_TOML))
        .as_slice()
}

#[derive(Default)]
struct RawRule {
    id: Option<String>,
    pattern: Option<String>,
    reason: Option<String>,
    scope: Option<String>,
    pipe_to: Option<String>,
}

impl RawRule {
    fn build(self) -> Option<CriticalRule> {
        let scope = match self.scope.as_deref() {
            None | Some("command") => RuleScope::Command,
            Some("pipe") => RuleScope::Pipe,
            Some("raw") => RuleScope::Raw,
            Some(_) => return None,
        };
        let pipe_to = match self.pipe_to {
            Some(pat) => Some(OutputRegex::per_line(&pat, "bash-critical").ok()?),
            None if scope == RuleScope::Pipe => return None,
            None => None,
        };
        Some(CriticalRule {
            id: self.id?,
            reason: self.reason?,
            scope,
            regex: OutputRegex::per_line(&self.pattern?, "bash-critical").ok()?,
            pipe_to,
        })
    }
}

/// Zero-dependency parser for `[[rule]]` rows with `id`, `pattern`, `reason`, and the optional
/// `scope` / `pipe_to`.
fn parse_critical_rules(raw: &str) -> Vec<CriticalRule> {
    let mut out = Vec::new();
    let mut cur = RawRule::default();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if trimmed == "[[rule]]" {
            out.extend(std::mem::take(&mut cur).build());
            continue;
        }
        let Some((key, val)) = trimmed.split_once('=') else {
            continue;
        };
        let Some(parsed) = parse_toml_string(val.trim()) else {
            continue;
        };
        match key.trim() {
            "id" => cur.id = Some(parsed),
            "pattern" => cur.pattern = Some(parsed),
            "reason" => cur.reason = Some(parsed),
            "scope" => cur.scope = Some(parsed),
            "pipe_to" => cur.pipe_to = Some(parsed),
            _ => {}
        }
    }
    out.extend(cur.build());
    out
}

fn parse_toml_string(raw: &str) -> Option<String> {
    if let Some(inner) = raw.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
        return Some(inner.to_owned());
    }
    if let Some(inner) = raw.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(c) = chars.next() {
            if c == '\\' {
                match chars.next()? {
                    '\\' => out.push('\\'),
                    '"' => out.push('"'),
                    'n' => out.push('\n'),
                    't' => out.push('\t'),
                    'r' => out.push('\r'),
                    other => {
                        out.push('\\');
                        out.push(other);
                    }
                }
            } else {
                out.push(c);
            }
        }
        return Some(out);
    }
    None
}

/// Everything one command line expands to for critical-rule matching.
#[derive(Default)]
struct CriticalScan {
    raw: Vec<String>,
    commands: Vec<String>,
    pipelines: Vec<Vec<String>>,
}

/// First critical rule matching `command`. Command-scoped rules see each simple command from its
/// real command word on (after wrappers), including commands nested in `( ... )`, `{ ... ; }`,
/// `$(...)`, backticks, and `bash -c` / `cmd /c` / `powershell -Command` scripts; text inside
/// quoted arguments never counts as a command.
#[must_use]
pub(crate) fn match_critical(command: &str) -> Option<&'static CriticalRule> {
    let mut scan = CriticalScan::default();
    scan_command(command, 0, &mut scan);
    critical_rules().iter().find(|rule| rule.matches(&scan))
}

const MAX_CRITICAL_DEPTH: usize = 8;

fn scan_command(command: &str, depth: usize, scan: &mut CriticalScan) {
    push_unique(&mut scan.raw, command);
    let single = command.replace("\\\r\n", "").replace("\\\n", "");
    push_unique(&mut scan.raw, &single);
    if depth >= MAX_CRITICAL_DEPTH {
        return;
    }
    for sub in extract_subshell_commands(&single) {
        if sub != single.trim() {
            scan_command(&sub, depth + 1, scan);
        }
    }

    let mut pipeline: Vec<String> = Vec::new();
    for seg in split_segments(&single) {
        if seg.sep_before != Some(SegmentSep::Pipe) && !pipeline.is_empty() {
            scan.pipelines.push(std::mem::take(&mut pipeline));
        }
        for sub in extract_subshell_commands(&seg.text) {
            if sub != seg.text.trim() {
                scan_command(&sub, depth + 1, scan);
            }
        }
        let Some(argv) = command_argv(&seg.text) else {
            continue;
        };
        let rendered = render_argv(&argv);
        push_unique(&mut scan.commands, &rendered);
        pipeline.push(rendered);
        if let Some(script) = launcher_script(&argv) {
            scan_command(&script, depth + 1, scan);
        }
    }
    if !pipeline.is_empty() {
        scan.pipelines.push(pipeline);
    }
}

fn push_unique(out: &mut Vec<String>, text: &str) {
    let trimmed = text.trim();
    if !trimmed.is_empty() && !out.iter().any(|s| s == trimmed) {
        out.push(trimmed.to_owned());
    }
}

/// Words of one segment from the real command word on, with `KEY=VAL` prefixes, wrapper
/// commands, and `exec` removed. Each word carries whether it was quoted or escaped.
fn command_argv(segment: &str) -> Option<Vec<(String, bool)>> {
    let (_, bare) = peel_env_prefixes(segment);
    let words = shell_words_quoted(&bare);
    let plain: Vec<String> = words.iter().map(|(w, _)| w.clone()).collect();
    let mut idx = skip_command_wrappers(&plain);
    while plain.get(idx).is_some_and(|w| command_name(w) == "exec") {
        idx += 1;
        while let Some(flag) = plain.get(idx).filter(|w| w.starts_with('-')) {
            idx += if flag == "-a" { 2 } else { 1 };
        }
        idx += skip_command_wrappers(plain.get(idx..).unwrap_or_default());
    }
    let argv = words.get(idx..)?;
    (!argv.is_empty()).then(|| argv.to_vec())
}

/// File name of a command word without directory or `.exe` / `.com` suffix.
fn command_name(word: &str) -> &str {
    let base = word.rsplit(['/', '\\']).next().unwrap_or(word);
    match base.rsplit_once('.') {
        Some((stem, ext))
            if !stem.is_empty()
                && (ext.eq_ignore_ascii_case("exe") || ext.eq_ignore_ascii_case("com")) =>
        {
            stem
        }
        _ => base,
    }
}

fn render_argv(argv: &[(String, bool)]) -> String {
    let mut out = String::new();
    for (i, (word, quoted)) in argv.iter().enumerate() {
        if i > 0 {
            out.push(' ');
        }
        let word = if i == 0 {
            command_name(word)
        } else {
            word.as_str()
        };
        let special = |c: char| c.is_whitespace() || matches!(c, ';' | '&' | '|' | '<' | '>');
        if *quoted && word.contains(special) {
            out.push('\'');
            out.extend(word.chars().map(|c| if special(c) { '_' } else { c }));
            out.push('\'');
        } else {
            out.push_str(word);
        }
    }
    out
}

/// Script text handed to a nested interpreter: `sh -c SCRIPT`, `cmd /c ...`, or
/// `powershell -Command ...`.
fn launcher_script(argv: &[(String, bool)]) -> Option<String> {
    let name = command_name(&argv.first()?.0).to_ascii_lowercase();
    let rest = argv.get(1..).unwrap_or_default();
    let rest_from = |i: usize| {
        rest.get(i..)
            .unwrap_or_default()
            .iter()
            .map(|(w, _)| w.as_str())
            .collect::<Vec<_>>()
            .join(" ")
    };
    match name.as_str() {
        "sh" | "bash" | "zsh" | "dash" | "ksh" | "ash" | "mksh" => {
            let c_at = rest
                .iter()
                .position(|(w, _)| w.starts_with('-') && !w.starts_with("--") && w.contains('c'))?;
            rest.iter()
                .skip(c_at + 1)
                .find(|(w, _)| !w.starts_with('-'))
                .map(|(w, _)| w.clone())
        }
        "cmd" => {
            let at = rest
                .iter()
                .position(|(w, _)| w.eq_ignore_ascii_case("/c") || w.eq_ignore_ascii_case("/k"))?;
            Some(rest_from(at + 1))
        }
        "powershell" | "pwsh" => {
            let at = rest.iter().position(|(w, _)| {
                let lower = w.to_ascii_lowercase();
                lower.len() >= 2 && "-command".starts_with(&lower)
            })?;
            Some(rest_from(at + 1))
        }
        _ => None,
    }
}

/// Compute the [`ToolApproval`] descriptor for one `bash` invocation by combining `[shell] patterns`
/// with `data/bash-critical.toml`.
#[must_use]
pub(crate) fn bash_approval(policy: &CommandPolicy, command: &str) -> ToolApproval {
    let verdict = evaluate(policy, command);
    if let CommandVerdict::Deny { reason } = verdict {
        return ToolApproval {
            tier: ToolTier::Exec,
            policy: Some(ToolApprovalPolicy::Deny),
            reason: Some(reason),
            force_prompt: false,
        };
    }
    if let Some(rule) = match_critical(command) {
        return ToolApproval {
            tier: ToolTier::Exec,
            policy: None,
            reason: Some(format!("critical command ({}): {}", rule.id, rule.reason)),
            force_prompt: true,
        };
    }
    match verdict {
        CommandVerdict::Allow => ToolApproval {
            tier: ToolTier::Exec,
            policy: Some(ToolApprovalPolicy::Allow),
            reason: None,
            force_prompt: false,
        },
        CommandVerdict::Prompt { reason } => ToolApproval {
            tier: ToolTier::Exec,
            policy: Some(ToolApprovalPolicy::Prompt),
            reason: Some(reason),
            force_prompt: false,
        },
        CommandVerdict::Default => ToolApproval::exec(),
        CommandVerdict::Deny { .. } => unreachable!("handled above"),
    }
}

/// One `[shell.interceptor] patterns` rule.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(crate = "hrn_kernel::serde", deny_unknown_fields)]
pub(crate) struct InterceptorRule {
    /// Rust regex tested against the trimmed bash command line.
    pub pattern: String,
    /// Target tool name that must be registered for this rule to be active.
    pub tool: String,
    /// Guidance returned to the model when the command is intercepted.
    pub message: String,
}

/// Effective `[shell.interceptor]` settings.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct InterceptorConfig {
    pub enabled: bool,
    pub patterns: Vec<InterceptorRule>,
}

/// Run the post-approval shell interceptor against `command`. Returns `Some(refusal_message)` when
/// a rule matches and its target tool is registered in `registered_tools`.
#[must_use]
pub(crate) fn check_interceptor(
    cfg: &InterceptorConfig,
    registered_tools: &[String],
    command: &str,
) -> Option<String> {
    if !cfg.enabled {
        return None;
    }
    let trimmed = command.trim();
    if trimmed.is_empty() {
        return None;
    }
    for rule in &cfg.patterns {
        if !registered_tools.iter().any(|t| t == &rule.tool) {
            continue;
        }
        let Ok(re) = OutputRegex::per_line(&rule.pattern, "shell.interceptor") else {
            continue;
        };
        if re.is_match(trimmed).unwrap_or(false) {
            return Some(format!(
                "blocked by shell interceptor (use `{}` tool): {}",
                rule.tool, rule.message
            ));
        }
    }
    None
}

/// Enforce `[shell] git_guard`: in the main git checkout (where `.git` is a directory, not a
/// linked-worktree `.git` file), refuse `git stash` mutations, `git reset --hard`, and branch
/// switch/checkout/restore (except conflict resolution `--ours`/`--theirs`).
#[must_use]
pub(crate) fn check_git_guard(enabled: bool, cwd: &Path, command: &str) -> Option<String> {
    if !enabled {
        return None;
    }
    for seg in split_segments(command) {
        let stripped = strip_subshell_wrappers(&seg.text);
        if stripped != seg.text
            && let Some(reason) = check_git_guard(true, cwd, stripped)
        {
            return Some(reason);
        }
        let (_, bare) = peel_env_prefixes(stripped);
        let words = shell_words(&bare);
        if let Some(reason) = check_git_segment(cwd, &words) {
            return Some(reason);
        }
    }
    None
}

fn strip_subshell_wrappers(text: &str) -> &str {
    let mut s = text.trim();
    loop {
        if let Some(inner) = s.strip_prefix('(').and_then(|t| t.strip_suffix(')')) {
            s = inner.trim();
            continue;
        }
        if let Some(inner) = s.strip_prefix('{').and_then(|t| t.strip_suffix('}')) {
            s = inner.trim().trim_end_matches(';').trim();
            continue;
        }
        break;
    }
    s
}

fn check_git_segment(cwd: &Path, words: &[String]) -> Option<String> {
    let mut idx = skip_command_wrappers(words);
    let bin = words.get(idx)?;
    let exe = Path::new(bin)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(bin);
    if !exe.eq_ignore_ascii_case("git") && !exe.eq_ignore_ascii_case("git.exe") {
        return None;
    }
    idx += 1;

    let mut target_dir = cwd.to_path_buf();
    let mut explicit_git_dir: Option<PathBuf> = None;
    let mut explicit_work_tree: Option<PathBuf> = None;
    while let Some(flag) = words.get(idx).map(String::as_str) {
        if flag == "-C" {
            if let Some(dir) = words.get(idx + 1) {
                target_dir = join_dir(&target_dir, dir);
                idx += 2;
                continue;
            }
            break;
        }
        if let Some(dir) = flag.strip_prefix("-C").filter(|d| !d.is_empty()) {
            target_dir = join_dir(&target_dir, dir);
            idx += 1;
            continue;
        }
        if flag == "--git-dir" {
            if let Some(dir) = words.get(idx + 1) {
                explicit_git_dir = Some(join_dir(&target_dir, dir));
                idx += 2;
                continue;
            }
            break;
        }
        if let Some(dir) = flag.strip_prefix("--git-dir=").filter(|d| !d.is_empty()) {
            explicit_git_dir = Some(join_dir(&target_dir, dir));
            idx += 1;
            continue;
        }
        if flag == "--work-tree" {
            if let Some(dir) = words.get(idx + 1) {
                explicit_work_tree = Some(join_dir(&target_dir, dir));
                idx += 2;
                continue;
            }
            break;
        }
        if let Some(dir) = flag.strip_prefix("--work-tree=").filter(|d| !d.is_empty()) {
            explicit_work_tree = Some(join_dir(&target_dir, dir));
            idx += 1;
            continue;
        }
        if matches!(flag, "-c" | "--namespace" | "--exec-path") {
            idx += 2;
            continue;
        }
        if flag.starts_with('-') {
            idx += 1;
            continue;
        }
        break;
    }
    let in_main = is_main_git_checkout(&target_dir)
        || explicit_work_tree
            .as_deref()
            .is_some_and(is_main_git_checkout)
        || explicit_git_dir.as_deref().is_some_and(is_main_git_dir);
    if !in_main {
        return None;
    }
    let sub = words.get(idx).map(String::as_str)?;
    let rest = words.get(idx + 1..).unwrap_or_default();
    check_git_subcommand(sub, rest)
}

fn join_dir(base: &Path, raw: &str) -> PathBuf {
    let p = Path::new(raw);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        base.join(p)
    }
}

fn is_main_git_dir(git_dir: &Path) -> bool {
    if !git_dir.is_dir() {
        return false;
    }
    let norm = git_dir.to_string_lossy().replace('\\', "/");
    !norm.contains("/worktrees/")
}

fn check_git_subcommand(sub: &str, rest: &[String]) -> Option<String> {
    match sub {
        "stash" => {
            // Allow ONLY read-only `git stash list`, `git stash show`, and `--help`/`-h`.
            let first = rest.first().map(String::as_str);
            if matches!(first, Some("list" | "show" | "--help" | "-h")) {
                None
            } else {
                Some(
                    "blocked by [shell] git_guard: `git stash` mutations are refused in the \
                     main checkout (use a linked worktree)"
                        .to_owned(),
                )
            }
        }
        "reset" => {
            if rest.iter().any(|a| a == "--hard") {
                Some(
                    "blocked by [shell] git_guard: `git reset --hard` is refused in the main \
                     checkout (use a linked worktree)"
                        .to_owned(),
                )
            } else {
                None
            }
        }
        "switch" => Some(
            "blocked by [shell] git_guard: `git switch` is refused in the main checkout \
             (use a linked worktree)"
                .to_owned(),
        ),
        "checkout" | "restore" => {
            let is_conflict = rest.iter().any(|a| a == "--ours" || a == "--theirs");
            if is_conflict {
                None
            } else {
                Some(format!(
                    "blocked by [shell] git_guard: `git {sub}` is refused in the main checkout \
                     (only `--ours`/`--theirs` conflict resolution is allowed)"
                ))
            }
        }
        _ => None,
    }
}

/// `true` iff `dir` is inside a main git checkout (`.git` directory), `false` for a linked
/// worktree (`.git` file) or outside any git repository.
pub(crate) fn is_main_git_checkout(dir: &Path) -> bool {
    let mut cur: Option<&Path> = Some(dir);
    while let Some(d) = cur {
        let dot_git = d.join(".git");
        if dot_git.is_dir() {
            return true;
        }
        if dot_git.is_file() {
            return false;
        }
        cur = d.parent();
    }
    false
}
