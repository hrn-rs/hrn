//! Verified Windows 11 `ConPTY` launch drivers for `claude`, `codex`, `agy`, `hrn`, and `shell`,
//! including refcounted multi-tab hook-file injection/restoration, bracketed-paste submission,
//! `codex queue` Turn 2+ injection, and graceful exit sequences.

use hrn_edge_ipc::AgentDriverKind;
use hrn_edge_proc::{
    ProcessJob, PtyPane, PtyPaneConfig, RunSpec, TempFileGuard, resolve_on_path, run_streaming,
};
use hrn_edge_rt::lock_unpoisoned;
use hrn_edge_tools::StdWorkspaceFs;
use hrn_kernel::{CancelFlag, HrnError, Result, WorkspaceFs};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

/// Base delay between bracketed-paste end (`\x1b[201~`) and `\r` submission so interactive
/// TUI input editors commit pasted text before evaluating Enter.
pub(crate) const PASTE_ENTER_DELAY: Duration = Duration::from_millis(200);
/// Upper bound on adaptive bracketed-paste submit delay for long/multiline prompts.
const PASTE_ENTER_MAX_DELAY: Duration = Duration::from_millis(1200);

fn count_line_breaks(text: &str) -> u64 {
    let bytes = text.as_bytes();
    let mut count = 0u64;
    let mut i = 0;
    while let Some(&b) = bytes.get(i) {
        match b {
            b'\r' => {
                count = count.saturating_add(1);
                if bytes.get(i + 1) == Some(&b'\n') {
                    i += 1;
                }
            }
            b'\n' => count = count.saturating_add(1),
            _ => {}
        }
        i += 1;
    }
    count
}

/// Compute the adaptive delay between bracketed-paste end (`\x1b[201~`) and `\r` submission so
/// `claude`/`agy`/`codex` TUIs finish closing paste mode before evaluating Enter.
pub(crate) fn paste_enter_delay_for(text: &str) -> Duration {
    let line_bonus_ms = count_line_breaks(text).saturating_mul(20);
    let size_bonus_ms = u64::try_from(text.len() / 64).unwrap_or(u64::MAX);
    PASTE_ENTER_DELAY
        .saturating_add(Duration::from_millis(line_bonus_ms))
        .saturating_add(Duration::from_millis(size_bonus_ms))
        .min(PASTE_ENTER_MAX_DELAY)
}
const CLAUDE_TRUST_SETTLE_DELAY: Duration = Duration::from_millis(350);
const CLAUDE_TRUST_ARROW_DELAY: Duration = Duration::from_millis(250);
const CLAUDE_TRUST_CONFIRM_DELAY: Duration = Duration::from_millis(150);
const CLAUDE_TRUST_POLL_INTERVAL: Duration = Duration::from_millis(150);
const CLAUDE_TRUST_WATCH_TIMEOUT: Duration = Duration::from_secs(12);
const CODEX_QUEUE_TIMEOUT: Duration = Duration::from_secs(20);
const HRN_MUX_HOOK_TAG: &str = "hrn-mux";
const CODEX_STATUS_LINE_TOML: &str = r#"tui.status_line=["model-with-reasoning","context-used","git-branch","five-hour-limit","weekly-limit"]"#;
const CODEX_STATUS_LINE_COLORS_TOML: &str = "tui.status_line_use_colors=true";

static TEMP_JSON_SEQ: AtomicU64 = AtomicU64::new(1);

struct HookFileSlot {
    refcount: usize,
    original_bytes: Option<Vec<u8>>,
    created_parent_dir: bool,
    /// Bytes of the last merge written to the file.
    written: Vec<u8>,
    /// Strips the `hrn-mux` entries from edited contents; `None` when they do not parse.
    unmerge: fn(&[u8]) -> Option<Vec<u8>>,
}

static SHARED_HOOK_FILES: LazyLock<Mutex<HashMap<PathBuf, HookFileSlot>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Refcounted RAII guard that merges `hrn-mux` hooks into a shared project file (such as
/// `.codex/hooks.json` or `.agents/hooks.json`) and restores exact original bytes (or deletes the
/// file and newly created parent dir) once the last referencing tab/leaf closes. If the file was
/// changed after the last merge, only the `hrn-mux` entries are removed from it.
#[derive(Debug)]
pub(crate) struct SharedFileRestoreGuard {
    path: PathBuf,
}

impl SharedFileRestoreGuard {
    /// Acquire a refcounted merge guard on `path`, preserving existing user contents on first
    /// acquisition and writing the merged bytes returned by `merge_fn`.
    pub(crate) fn acquire_merged(
        path: PathBuf,
        merge_fn: impl FnOnce(Option<&[u8]>) -> Result<Vec<u8>>,
        unmerge: fn(&[u8]) -> Option<Vec<u8>>,
    ) -> Result<Self> {
        let mut table = lock_unpoisoned(&SHARED_HOOK_FILES);
        let existing_bytes = if path.is_file() {
            Some(std::fs::read(&path)?)
        } else {
            None
        };
        let merged = merge_fn(existing_bytes.as_deref())?;
        let mut created_parent_dir = false;
        if let Some(parent) = path.parent()
            && !parent.exists()
        {
            std::fs::create_dir_all(parent)?;
            created_parent_dir = true;
        }
        std::fs::write(&path, &merged)?;

        if let Some(slot) = table.get_mut(&path) {
            slot.refcount = slot.refcount.saturating_add(1);
            if existing_bytes.as_ref() != Some(&slot.written) {
                slot.original_bytes = existing_bytes
                    .as_deref()
                    .map(|b| unmerge(b).unwrap_or_else(|| b.to_vec()));
                slot.created_parent_dir = false;
            }
            slot.written = merged;
        } else {
            table.insert(
                path.clone(),
                HookFileSlot {
                    refcount: 1,
                    original_bytes: existing_bytes,
                    created_parent_dir,
                    written: merged,
                    unmerge,
                },
            );
        }
        Ok(Self { path })
    }
}

impl Drop for SharedFileRestoreGuard {
    fn drop(&mut self) {
        let mut table = lock_unpoisoned(&SHARED_HOOK_FILES);
        let should_restore = if let Some(slot) = table.get_mut(&self.path) {
            slot.refcount = slot.refcount.saturating_sub(1);
            slot.refcount == 0
        } else {
            false
        };
        if !should_restore {
            return;
        }
        let Some(slot) = table.remove(&self.path) else {
            return;
        };
        if let Ok(current) = std::fs::read(&self.path)
            && current != slot.written
        {
            if let Some(stripped) = (slot.unmerge)(&current) {
                let _ = std::fs::write(&self.path, stripped);
            }
            return;
        }
        if let Some(bytes) = slot.original_bytes {
            let _ = std::fs::write(&self.path, bytes);
        } else {
            let _ = std::fs::remove_file(&self.path);
            if slot.created_parent_dir
                && let Some(parent) = self.path.parent()
            {
                let _ = std::fs::remove_dir(parent);
            }
        }
    }
}

/// Ephemeral filesystem cleanup guard tied to the lifetime of a `ConPTY` tab or Tier C leaf.
#[derive(Debug)]
pub(crate) enum CleanupGuard {
    /// Per-tab temporary file (e.g. Claude `--settings` JSON) removed on drop.
    TempFile(#[expect(dead_code, reason = "RAII guard held for Drop cleanup")] TempFileGuard),
    /// Shared project hook file restored when the last referencing pane closes.
    RestoreFile(
        #[expect(dead_code, reason = "RAII guard held for Drop cleanup")] SharedFileRestoreGuard,
    ),
}

/// Privilege and isolation role of a launched `ConPTY` pane across the 4-tier hierarchy:
/// `Director` (L3 global) -> `Subdirector` (L2 workspace) -> `Main` (L1 session) -> `LeafSubagent` (L0 task).
#[derive(Clone, Debug)]
pub(crate) enum TabLaunchRole {
    /// L1 isolated session (Main Agent): `HRN_TAB_TOKEN` scoped exclusively to `tab_id`.
    Main {
        tab_id: String,
        tab_token: String,
        workspace_id: Option<String>,
        mux_url: String,
    },
    /// L2 workspace-scoped Sub-director: `HRN_WS_TOKEN` + `HRN_WORKSPACE_ID` scoped strictly to
    /// one workspace. NEVER receives `HRN_HUB_ADMIN` or `HRN_MUX_ADMIN_TOKEN`.
    Subdirector {
        tab_id: String,
        tab_token: String,
        workspace_id: String,
        workspace_name: String,
        ws_token: String,
        mux_url: String,
    },
    /// L3 Global Director (`tab_0`): granted `HRN_HUB_ADMIN=1` + admin token across all workspaces.
    Director {
        tab_id: String,
        tab_token: String,
        mux_url: String,
        admin_token: String,
    },
    /// L0 flat (`depth = 1`) leaf subagent: receives `HRN_SUB_LEAF=1`, NEVER receives
    /// `HRN_TAB_TOKEN`, `HRN_TAB_ID`, `HRN_WS_TOKEN`, `HRN_HUB_ADMIN`, or `HRN_MUX_ADMIN_TOKEN`.
    LeafSubagent {
        sub_id: String,
        role: String,
        instructions: String,
        read_only: bool,
        return_file: Option<PathBuf>,
    },
}

/// Complete launch parameters needed to construct a driver-specific [`PtyPaneConfig`].
pub(crate) struct TabLaunchContext {
    pub(crate) driver: AgentDriverKind,
    pub(crate) cwd: PathBuf,
    pub(crate) model: Option<String>,
    pub(crate) auto_approve: bool,
    pub(crate) resume_session_id: Option<String>,
    pub(crate) cols: u16,
    pub(crate) rows: u16,
    pub(crate) hook_url: String,
    pub(crate) hook_token: String,
    pub(crate) tool_sock: Option<String>,
    pub(crate) job: Arc<ProcessJob>,
    pub(crate) role: TabLaunchRole,
}

/// Prepared `ConPTY` launch spec and associated RAII cleanup guards.
pub(crate) struct DriverLaunchSpec {
    pub(crate) pty_config: PtyPaneConfig,
    pub(crate) cleanup_guards: Vec<CleanupGuard>,
}

/// Build the verified [`DriverLaunchSpec`] for a `claude`, `codex`, `agy`, `hrn`, or `shell` pane.
pub(crate) fn build_launch_spec(ctx: &TabLaunchContext) -> Result<DriverLaunchSpec> {
    let hrn_exe = resolve_hrn_binary()?;
    let env = build_common_env(ctx);
    let system_prompt = system_prompt_for_role(&ctx.role);
    let is_leaf = matches!(ctx.role, TabLaunchRole::LeafSubagent { .. });

    let (program, args, cleanup_guards) = match ctx.driver {
        AgentDriverKind::Claude => build_claude_spec(&hrn_exe, ctx, &system_prompt, is_leaf)?,
        AgentDriverKind::Codex => build_codex_spec(&hrn_exe, ctx, &system_prompt, is_leaf)?,
        AgentDriverKind::Agy => build_agy_spec(&hrn_exe, ctx, is_leaf)?,
        AgentDriverKind::Hrn => build_hrn_spec(&hrn_exe, ctx, &system_prompt, is_leaf)?,
        AgentDriverKind::Shell => build_shell_spec(),
    };

    let mut pty_config = PtyPaneConfig::new(program, ctx.cwd.clone());
    pty_config.args = args;
    pty_config.env = env;
    pty_config.cols = ctx.cols.max(20);
    pty_config.rows = ctx.rows.max(6);
    pty_config.job = Some(Arc::clone(&ctx.job));
    pty_config.reply_queries = true;

    Ok(DriverLaunchSpec {
        pty_config,
        cleanup_guards,
    })
}

/// Build the role-scoped environment variable list for a daemon-managed `Structured` tab
/// (sharing exact L1/L2/L3 isolation guarantees with [`build_common_env`]).
pub(crate) fn build_structured_tab_env(
    driver: AgentDriverKind,
    role: &TabLaunchRole,
    tool_sock: Option<&str>,
    artifacts_dir: &Path,
) -> Vec<(String, String)> {
    let mut env = BTreeMap::new();
    if let Some(sock) = tool_sock {
        env.insert(hrn_edge_ipc::bridge::SOCK_VAR.to_owned(), sock.to_owned());
    }
    env.insert("HRN_MUX_DRIVER".to_owned(), driver.as_str().to_owned());
    env.insert("HRN_MUX_NATIVE_HOOKS".to_owned(), "0".to_owned());
    env.insert(
        "HRN_ARTIFACTS_DIR".to_owned(),
        artifacts_dir.to_string_lossy().into_owned(),
    );
    insert_role_env(&mut env, role);
    env.into_iter().collect()
}

fn build_common_env(ctx: &TabLaunchContext) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    env.insert("TERM".to_owned(), "xterm-256color".to_owned());
    env.insert("COLORTERM".to_owned(), "truecolor".to_owned());
    env.insert("HRN_HOOK_URL".to_owned(), ctx.hook_url.clone());
    env.insert("HRN_HOOK_TOKEN".to_owned(), ctx.hook_token.clone());
    if let Some(sock) = &ctx.tool_sock {
        env.insert(hrn_edge_ipc::bridge::SOCK_VAR.to_owned(), sock.clone());
    }
    env.insert("HRN_MUX_DRIVER".to_owned(), ctx.driver.as_str().to_owned());
    let enable_native_mux_hooks = ctx.driver == AgentDriverKind::Hrn
        && !matches!(ctx.role, TabLaunchRole::LeafSubagent { .. });
    env.insert(
        "HRN_MUX_NATIVE_HOOKS".to_owned(),
        if enable_native_mux_hooks { "1" } else { "0" }.to_owned(),
    );
    insert_role_env(&mut env, &ctx.role);
    env
}

fn insert_role_env(env: &mut BTreeMap<String, String>, role: &TabLaunchRole) {
    match role {
        TabLaunchRole::Main {
            tab_id,
            tab_token,
            workspace_id,
            mux_url,
        } => {
            env.insert("HRN_ROLE".to_owned(), "session".to_owned());
            env.insert("HRN_MUX_URL".to_owned(), mux_url.clone());
            env.insert("HRN_TAB_ID".to_owned(), tab_id.clone());
            env.insert("HRN_TAB_TOKEN".to_owned(), tab_token.clone());
            if let Some(ws_id) = workspace_id {
                env.insert("HRN_WORKSPACE_ID".to_owned(), ws_id.clone());
            }
        }
        TabLaunchRole::Subdirector {
            tab_id,
            tab_token,
            workspace_id,
            ws_token,
            mux_url,
            ..
        } => {
            env.insert("HRN_ROLE".to_owned(), "subdirector".to_owned());
            env.insert("HRN_MUX_URL".to_owned(), mux_url.clone());
            env.insert("HRN_TAB_ID".to_owned(), tab_id.clone());
            env.insert("HRN_TAB_TOKEN".to_owned(), tab_token.clone());
            env.insert("HRN_WORKSPACE_ID".to_owned(), workspace_id.clone());
            env.insert("HRN_WS_TOKEN".to_owned(), ws_token.clone());
        }
        TabLaunchRole::Director {
            tab_id,
            tab_token,
            mux_url,
            admin_token,
        } => {
            env.insert("HRN_ROLE".to_owned(), "director".to_owned());
            env.insert("HRN_MUX_URL".to_owned(), mux_url.clone());
            env.insert("HRN_TAB_ID".to_owned(), tab_id.clone());
            env.insert("HRN_TAB_TOKEN".to_owned(), tab_token.clone());
            env.insert("HRN_HUB_ADMIN".to_owned(), "1".to_owned());
            env.insert("HRN_MUX_ADMIN_TOKEN".to_owned(), admin_token.clone());
        }
        TabLaunchRole::LeafSubagent {
            sub_id,
            role,
            return_file,
            ..
        } => {
            env.insert("HRN_ROLE".to_owned(), "subagent".to_owned());
            env.insert("HRN_SUB_LEAF".to_owned(), "1".to_owned());
            env.insert("HRN_SUB_ID".to_owned(), sub_id.clone());
            env.insert("HRN_SUB_ROLE".to_owned(), role.clone());
            if let Some(path) = return_file {
                env.insert(
                    "HRN_SUB_RETURN".to_owned(),
                    path.to_string_lossy().into_owned(),
                );
            }
        }
    }
}

pub(crate) fn system_prompt_for_role(role: &TabLaunchRole) -> String {
    match role {
        TabLaunchRole::Main { tab_id, .. } => format!(
            "You are a Main Agent (L1 Session `{tab_id}`) strictly isolated from sibling sessions \
             and other workspaces. Delegate flat (depth = 1) subagents via `hrn sub --help`, and \
             run workspace read/AST/LSP/check tools via `hrn tool`."
        ),
        TabLaunchRole::Subdirector {
            workspace_id,
            workspace_name,
            ..
        } => format!(
            "You are the Workspace Sub-director (L2) strictly isolated to workspace `{workspace_name}` \
             (`{workspace_id}`). Prefer `hrn sub --help` one-shot leaves over persistent tabs; manage \
             sessions via `hrn mux --help` and inspect via `hrn tool`. After delegating, end your \
             turn to sleep at 0 tokens (auto `[hrn-event #N | ...]` wakeup) or use `hrn mux wait`; \
             never busy-poll with `sleep`. Inspect with `hrn mux screen <tab>` / `hrn mux ls` and \
             close finished temporary sessions with `hrn mux close <tab>`."
        ),
        TabLaunchRole::Director { .. } => {
            "You are the Global Director (L3, Tab #0, `HRN_HUB_ADMIN=1`) coordinating across \
             workspaces; avoid editing code directly unless asked. Prefer `hrn sub --help` leaves \
             for quick work, manage workspaces/sessions via `hrn mux --help`, and inspect via \
             `hrn tool`. After delegating, end your turn to sleep at 0 tokens (auto \
             `[hrn-event #N | ...]` wakeup) or use `hrn mux wait`; never busy-poll with `sleep`. \
             Inspect with `hrn mux screen <tab>` / `hrn mux ls` and close finished tabs with \
             `hrn mux close <tab>`."
                .to_owned()
        }
        TabLaunchRole::LeafSubagent {
            role,
            instructions,
            return_file,
            ..
        } => {
            let ret = if return_file.is_some() {
                " Write your final summary to `$HRN_SUB_RETURN` when possible."
            } else {
                ""
            };
            format!(
                "You are a flat (depth = 1) Task subagent (L0, role `{role}`). NEVER spawn nested \
                 subagents or invoke `hrn sub` / `hrn mux`. Use `hrn tool` for workspace helpers if \
                 needed. {instructions}{ret}"
            )
        }
    }
}

fn clean_resume_session_id(ctx: &TabLaunchContext, is_leaf: bool) -> Option<&str> {
    if is_leaf {
        return None;
    }
    ctx.resume_session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Trim and validate an optional model override, rejecting CLI flags (values starting with `-`)
/// so flags like `--dangerously-skip-permissions` can never be swallowed as `--model <flag>`.
pub(crate) fn clean_model_arg(model: Option<&str>) -> Result<Option<&str>> {
    let Some(trimmed) = model.map(str::trim).filter(|m| !m.is_empty()) else {
        return Ok(None);
    };
    if trimmed.starts_with('-') {
        return Err(HrnError::Config(format!(
            "invalid model `{trimmed}`: CLI flags cannot be passed as model names; \
             use the `auto_approve` option instead"
        )));
    }
    Ok(Some(trimmed))
}

fn build_claude_spec(
    hrn_exe: &Path,
    ctx: &TabLaunchContext,
    system_prompt: &str,
    is_leaf: bool,
) -> Result<(String, Vec<String>, Vec<CleanupGuard>)> {
    let inject_statusline =
        !is_leaf && !statusline_disabled_by_env() && !claude_has_user_statusline(&ctx.cwd);
    let settings_json = build_claude_settings_json_with_statusline(hrn_exe, inject_statusline);
    let seq = TEMP_JSON_SEQ.fetch_add(1, Ordering::Relaxed);
    let settings_path =
        std::env::temp_dir().join(format!("hrn-mux-claude-{}-{seq}.json", std::process::id()));
    let guard = TempFileGuard::new(settings_path);
    std::fs::write(guard.path(), serde_json::to_vec_pretty(&settings_json)?)?;

    let mut args = vec![
        "--settings".to_owned(),
        guard.path().to_string_lossy().into_owned(),
        "--append-system-prompt".to_owned(),
        system_prompt.to_owned(),
    ];
    if is_leaf {
        let leaf_read_only = matches!(
            ctx.role,
            TabLaunchRole::LeafSubagent {
                read_only: true,
                ..
            }
        );
        args.push("--disallowedTools".to_owned());
        args.push(if leaf_read_only {
            "Agent,Task,Edit,Write,MultiEdit,NotebookEdit,Bash".to_owned()
        } else {
            "Agent,Task".to_owned()
        });
    }
    if ctx.auto_approve && !is_leaf {
        args.push("--dangerously-skip-permissions".to_owned());
    }
    if let Some(model) = clean_model_arg(ctx.model.as_deref())? {
        args.push("--model".to_owned());
        args.push(model.to_owned());
    }
    if let Some(sid) = clean_resume_session_id(ctx, is_leaf) {
        args.push("--resume".to_owned());
        args.push(sid.to_owned());
    }
    Ok((
        resolve_claude_binary(),
        args,
        vec![CleanupGuard::TempFile(guard)],
    ))
}

fn build_codex_args(
    ctx: &TabLaunchContext,
    system_prompt: &str,
    is_leaf: bool,
) -> Result<Vec<String>> {
    let inject_statusline =
        !is_leaf && !statusline_disabled_by_env() && !codex_has_user_statusline(&ctx.cwd);
    build_codex_args_with_statusline(ctx, system_prompt, is_leaf, inject_statusline)
}

fn build_codex_args_with_statusline(
    ctx: &TabLaunchContext,
    system_prompt: &str,
    is_leaf: bool,
    inject_statusline: bool,
) -> Result<Vec<String>> {
    let resume_id = clean_resume_session_id(ctx, is_leaf);
    let mut args = Vec::with_capacity(18);
    if resume_id.is_some() {
        args.push("resume".to_owned());
    }
    args.extend([
        "-c".to_owned(),
        "check_for_update_on_startup=false".to_owned(),
        "--dangerously-bypass-hook-trust".to_owned(),
        "-c".to_owned(),
        build_codex_trust_projects_toml(&ctx.cwd),
        "-c".to_owned(),
        format!(
            "developer_instructions={}",
            toml_basic_string(system_prompt)
        ),
    ]);
    if inject_statusline && !is_leaf {
        args.push("-c".to_owned());
        args.push(CODEX_STATUS_LINE_TOML.to_owned());
        args.push("-c".to_owned());
        args.push(CODEX_STATUS_LINE_COLORS_TOML.to_owned());
    }
    if is_leaf {
        args.push("-c".to_owned());
        args.push("features.multi_agent=false".to_owned());
        if matches!(
            ctx.role,
            TabLaunchRole::LeafSubagent {
                read_only: true,
                ..
            }
        ) {
            args.push("-s".to_owned());
            args.push("read-only".to_owned());
        }
    }
    if ctx.auto_approve && !is_leaf {
        args.push("--ask-for-approval".to_owned());
        args.push("never".to_owned());
    }
    if let Some(model) = clean_model_arg(ctx.model.as_deref())? {
        args.push("-m".to_owned());
        args.push(model.to_owned());
    }
    if let Some(sid) = resume_id {
        args.push(sid.to_owned());
    }
    Ok(args)
}

fn build_codex_spec(
    hrn_exe: &Path,
    ctx: &TabLaunchContext,
    system_prompt: &str,
    is_leaf: bool,
) -> Result<(String, Vec<String>, Vec<CleanupGuard>)> {
    let codex_bin = resolve_native_codex_binary()?;
    let hooks_path = ctx.cwd.join(".codex").join("hooks.json");
    let exe_owned = hrn_exe.to_path_buf();
    let guard = SharedFileRestoreGuard::acquire_merged(
        hooks_path,
        |existing| merge_codex_hooks_json(existing, &exe_owned),
        unmerge_codex_hooks_json,
    )?;
    let args = build_codex_args(ctx, system_prompt, is_leaf)?;
    Ok((codex_bin, args, vec![CleanupGuard::RestoreFile(guard)]))
}

fn build_agy_args(hrn_exe: &Path, ctx: &TabLaunchContext, is_leaf: bool) -> Result<Vec<String>> {
    let inject_statusline =
        !is_leaf && !statusline_disabled_by_env() && !agy_has_user_statusline(&ctx.cwd);
    build_agy_args_with_statusline(hrn_exe, ctx, is_leaf, inject_statusline)
}

fn build_agy_args_with_statusline(
    hrn_exe: &Path,
    ctx: &TabLaunchContext,
    is_leaf: bool,
    inject_statusline: bool,
) -> Result<Vec<String>> {
    let canonical = std::fs::canonicalize(&ctx.cwd).unwrap_or_else(|_| ctx.cwd.clone());
    let clean_path = strip_verbatim_prefix(&canonical);
    let mut settings_obj = serde_json::Map::new();
    settings_obj.insert("trustedWorkspaces".to_owned(), json!([clean_path]));
    if inject_statusline && !is_leaf {
        settings_obj.insert(
            "statusLine".to_owned(),
            json!({
                "type": "command",
                "command": statusline_command(hrn_exe, "agy"),
                "enabled": true
            }),
        );
    }
    let settings = serde_json::to_string(&Value::Object(settings_obj))?;
    let mut args = vec!["--settings".to_owned(), settings];
    if ctx.auto_approve && !is_leaf {
        args.push("--dangerously-skip-permissions".to_owned());
    }
    if let Some(model) = clean_model_arg(ctx.model.as_deref())? {
        args.push("--model".to_owned());
        args.push(model.to_owned());
    }
    if let Some(sid) = clean_resume_session_id(ctx, is_leaf) {
        args.push("--resume".to_owned());
        args.push(sid.to_owned());
    }
    Ok(args)
}

fn build_agy_spec(
    hrn_exe: &Path,
    ctx: &TabLaunchContext,
    is_leaf: bool,
) -> Result<(String, Vec<String>, Vec<CleanupGuard>)> {
    let agy_bin = resolve_agy_binary()?;
    let hooks_path = ctx.cwd.join(".agents").join("hooks.json");
    let exe_owned = hrn_exe.to_path_buf();
    let guard = SharedFileRestoreGuard::acquire_merged(
        hooks_path,
        |existing| merge_agy_hooks_json(existing, &exe_owned),
        unmerge_agy_hooks_json,
    )?;
    let args = build_agy_args(hrn_exe, ctx, is_leaf)?;
    Ok((agy_bin, args, vec![CleanupGuard::RestoreFile(guard)]))
}

fn build_hrn_spec(
    hrn_exe: &Path,
    ctx: &TabLaunchContext,
    system_prompt: &str,
    is_leaf: bool,
) -> Result<(String, Vec<String>, Vec<CleanupGuard>)> {
    let mut args = vec![
        "chat".to_owned(),
        "--append-system-prompt".to_owned(),
        system_prompt.to_owned(),
    ];
    if let Some(model) = clean_model_arg(ctx.model.as_deref())? {
        args.push("--model".to_owned());
        args.push(model.to_owned());
    }
    if let Some(sid) = clean_resume_session_id(ctx, is_leaf) {
        args.push("--resume".to_owned());
        args.push(sid.to_owned());
    }
    if is_leaf {
        args.push("--no-session".to_owned());
        if matches!(
            ctx.role,
            TabLaunchRole::LeafSubagent {
                read_only: true,
                ..
            }
        ) {
            args.push("--permission-mode".to_owned());
            args.push("plan".to_owned());
        }
        args.push("--hook".to_owned());
        args.push(format!(
            "{} hook-sink --driver hrn --event turn_end",
            quote_shell_arg(&hook_exe_path_for_shell(hrn_exe))
        ));
    }
    Ok((hrn_exe.to_string_lossy().into_owned(), args, Vec::new()))
}

fn build_shell_spec() -> (String, Vec<String>, Vec<CleanupGuard>) {
    if let Ok(explicit) = std::env::var("HRN_SHELL_BIN")
        && !explicit.trim().is_empty()
    {
        return (explicit.trim().to_owned(), Vec::new(), Vec::new());
    }
    #[cfg(windows)]
    {
        if let Some(pwsh) = resolve_on_path("pwsh.exe").or_else(|| resolve_on_path("pwsh")) {
            return (
                pwsh.to_string_lossy().into_owned(),
                vec!["-NoLogo".to_owned()],
                Vec::new(),
            );
        }
        if let Some(ps) =
            resolve_on_path("powershell.exe").or_else(|| resolve_on_path("powershell"))
        {
            return (
                ps.to_string_lossy().into_owned(),
                vec!["-NoLogo".to_owned()],
                Vec::new(),
            );
        }
        ("cmd.exe".to_owned(), Vec::new(), Vec::new())
    }
    #[cfg(not(windows))]
    {
        let shell = std::env::var("SHELL")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "/bin/sh".to_owned());
        (shell, Vec::new(), Vec::new())
    }
}

/// Resolve the currently running `hrn` executable path.
pub fn resolve_hrn_binary() -> Result<PathBuf> {
    std::env::current_exe()
        .map(strip_deleted_suffix)
        .map_err(|e| HrnError::Io(format!("failed to resolve current `hrn` executable: {e}")))
}

/// Linux reports `<path> (deleted)` once the binary was replaced under a running daemon;
/// hooks spawned later must run the new file at the same path.
fn strip_deleted_suffix(exe: PathBuf) -> PathBuf {
    match exe.to_str().and_then(|s| s.strip_suffix(" (deleted)")) {
        Some(live) if Path::new(live).is_file() => PathBuf::from(live),
        _ => exe,
    }
}

/// Resolve the `claude` CLI binary (`HRN_CLAUDE_BIN` override or `PATH`).
pub(crate) fn resolve_claude_binary() -> String {
    if let Ok(explicit) = std::env::var("HRN_CLAUDE_BIN")
        && !explicit.trim().is_empty()
    {
        return explicit.trim().to_owned();
    }
    resolve_on_path("claude")
        .map_or_else(|| "claude".to_owned(), |p| p.to_string_lossy().into_owned())
}

/// Resolve the native `codex` binary. On Windows this STRICTLY resolves native `codex.exe` (never
/// `codex.cmd`, whose `cmd.exe` wrapper drops `ConPTY` interactive state).
pub(crate) fn resolve_native_codex_binary() -> Result<String> {
    if let Ok(explicit) = std::env::var("HRN_CODEX_BIN")
        && !explicit.trim().is_empty()
    {
        return Ok(explicit.trim().to_owned());
    }
    #[cfg(windows)]
    {
        if let Some(found) = find_windows_native_codex() {
            return Ok(found.to_string_lossy().into_owned());
        }
        Err(HrnError::Config(
            "native `codex.exe` not found (refusing `codex.cmd` wrapper in ConPTY). \
             Install `@openai/codex` or set `HRN_CODEX_BIN` to the native `codex.exe` path."
                .to_owned(),
        ))
    }
    #[cfg(not(windows))]
    {
        if let Some(found) = resolve_on_path("codex") {
            return Ok(found.to_string_lossy().into_owned());
        }
        Err(HrnError::Config(
            "`codex` binary not found on PATH; install `@openai/codex` or set `HRN_CODEX_BIN`."
                .to_owned(),
        ))
    }
}

#[cfg(any(windows, test))]
fn codex_windows_candidate_paths(appdata: &Path) -> Vec<PathBuf> {
    let npm_openai = appdata.join("npm").join("node_modules").join("@openai");
    let roots = [
        npm_openai
            .join("codex")
            .join("node_modules")
            .join("@openai"),
        npm_openai,
    ];
    let mut out = Vec::with_capacity(8);
    for root in roots {
        for (pkg, triple) in [
            ("codex-win32-x64", "x86_64-pc-windows-msvc"),
            ("codex-win32-arm64", "aarch64-pc-windows-msvc"),
        ] {
            let vendor = root.join(pkg).join("vendor").join(triple);
            // `@openai/codex-win32-*` packages ship the native binary under `vendor/<triple>/bin/`
            // (and older layouts used `vendor/<triple>/codex/`).
            out.push(vendor.join("bin").join("codex.exe"));
            out.push(vendor.join("codex").join("codex.exe"));
        }
    }
    out
}

#[cfg(windows)]
fn find_windows_native_codex() -> Option<PathBuf> {
    if let Ok(appdata) = std::env::var("APPDATA")
        && !appdata.trim().is_empty()
    {
        for candidate in codex_windows_candidate_paths(Path::new(appdata.trim())) {
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    if let Ok(path_env) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_env) {
            let candidate = dir.join("codex.exe");
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

/// Resolve the `agy` Antigravity CLI binary (`HRN_AGY_BIN`, `discover_agy_binary`, or `PATH`).
pub(crate) fn resolve_agy_binary() -> Result<String> {
    if let Ok(explicit) = std::env::var("HRN_AGY_BIN")
        && !explicit.trim().is_empty()
    {
        return Ok(explicit.trim().to_owned());
    }
    if let Some(found) = hrn_edge_llm::discover_agy_binary(None) {
        return Ok(found.to_string_lossy().into_owned());
    }
    if let Some(found) = resolve_on_path("agy") {
        return Ok(found.to_string_lossy().into_owned());
    }
    Err(HrnError::Config(
        "Antigravity CLI (`agy`) not found on PATH; install `agy` or set `HRN_AGY_BIN`".to_owned(),
    ))
}

/// Build the per-tab Claude `--settings` JSON wiring `SessionStart`, `UserPromptSubmit`, `Stop`,
/// `Notification`, `SubagentStart`, and `SubagentStop` to `hrn hook-sink`.
#[cfg(test)]
pub(crate) fn build_claude_settings_json(hrn_exe: &Path) -> Value {
    build_claude_settings_json_with_statusline(hrn_exe, false)
}

/// Build the per-tab Claude `--settings` JSON with hooks and an optional native `statusLine`
/// wired to `hrn statusline --driver claude`.
pub(crate) fn build_claude_settings_json_with_statusline(
    hrn_exe: &Path,
    inject_statusline: bool,
) -> Value {
    let exe = quote_shell_arg(&hook_exe_path_for_shell(hrn_exe));
    let make_event = |event: &str| {
        let cmd = format!("{exe} hook-sink --driver claude --event {event}");
        json!([
            {
                "hooks": [
                    {
                        "type": "command",
                        "command": cmd,
                        "timeout": 5
                    }
                ]
            }
        ])
    };
    let mut root = serde_json::Map::new();
    root.insert(
        "hooks".to_owned(),
        json!({
            "SessionStart": make_event("SessionStart"),
            "UserPromptSubmit": make_event("UserPromptSubmit"),
            "Stop": make_event("Stop"),
            "Notification": make_event("Notification"),
            "SubagentStart": make_event("SubagentStart"),
            "SubagentStop": make_event("SubagentStop")
        }),
    );
    if inject_statusline {
        root.insert(
            "statusLine".to_owned(),
            json!({
                "type": "command",
                "command": statusline_command(hrn_exe, "claude")
            }),
        );
    }
    Value::Object(root)
}

fn statusline_command(hrn_exe: &Path, driver: &str) -> String {
    let exe = quote_shell_arg(&hook_exe_path_for_shell(hrn_exe));
    format!("{exe} statusline --driver {driver}")
}

fn statusline_disabled_by_env() -> bool {
    std::env::var("HRN_NO_STATUSLINE")
        .is_ok_and(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "yes" | "YES"))
}

fn env_dir_path(key: &str) -> Option<PathBuf> {
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
}

/// `model` from Claude Code settings, highest precedence first: project `settings.local.json`,
/// project `settings.json`, then user settings (`$CLAUDE_CONFIG_DIR` or `~/.claude`).
pub(crate) fn claude_settings_model(cwd: &Path) -> Option<String> {
    claude_settings_model_in(
        cwd,
        StdWorkspaceFs.home_dir().as_deref(),
        env_dir_path("CLAUDE_CONFIG_DIR").as_deref(),
    )
}

fn claude_settings_model_in(
    cwd: &Path,
    home: Option<&Path>,
    config_dir_override: Option<&Path>,
) -> Option<String> {
    let user = config_dir_override
        .map(|d| d.join("settings.json"))
        .or_else(|| home.map(|h| h.join(".claude").join("settings.json")));
    [
        Some(cwd.join(".claude").join("settings.local.json")),
        Some(cwd.join(".claude").join("settings.json")),
        user,
    ]
    .into_iter()
    .flatten()
    .find_map(|path| {
        let val = serde_json::from_slice::<Value>(&std::fs::read(path).ok()?).ok()?;
        val.get("model")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|m| !m.is_empty())
            .map(str::to_owned)
    })
}

fn json_file_has_statusline(path: &Path) -> bool {
    let Ok(bytes) = std::fs::read(path) else {
        return false;
    };
    let Ok(val) = serde_json::from_slice::<Value>(&bytes) else {
        return false;
    };
    val.get("statusLine").is_some_and(|v| !v.is_null())
}

fn toml_file_has_codex_statusline(path: &Path) -> bool {
    let Ok(text) = std::fs::read_to_string(path) else {
        return false;
    };
    let Ok(val) = toml::from_str::<toml::Value>(&text) else {
        return false;
    };
    val.get("tui")
        .and_then(toml::Value::as_table)
        .is_some_and(|t| t.contains_key("status_line"))
}

fn claude_has_user_statusline(cwd: &Path) -> bool {
    claude_has_user_statusline_in(
        cwd,
        StdWorkspaceFs.home_dir().as_deref(),
        env_dir_path("CLAUDE_CONFIG_DIR").as_deref(),
    )
}

fn claude_has_user_statusline_in(
    cwd: &Path,
    home: Option<&Path>,
    config_dir_override: Option<&Path>,
) -> bool {
    let global = config_dir_override
        .map(|d| d.join("settings.json"))
        .or_else(|| home.map(|h| h.join(".claude").join("settings.json")));
    if global.as_deref().is_some_and(json_file_has_statusline) {
        return true;
    }
    json_file_has_statusline(&cwd.join(".claude").join("settings.json"))
        || json_file_has_statusline(&cwd.join(".claude").join("settings.local.json"))
}

fn codex_has_user_statusline(cwd: &Path) -> bool {
    codex_has_user_statusline_in(
        cwd,
        StdWorkspaceFs.home_dir().as_deref(),
        env_dir_path("CODEX_HOME").as_deref(),
    )
}

fn codex_has_user_statusline_in(
    cwd: &Path,
    home: Option<&Path>,
    codex_home_override: Option<&Path>,
) -> bool {
    let global = codex_home_override
        .map(|d| d.join("config.toml"))
        .or_else(|| home.map(|h| h.join(".codex").join("config.toml")));
    if global
        .as_deref()
        .is_some_and(toml_file_has_codex_statusline)
    {
        return true;
    }
    toml_file_has_codex_statusline(&cwd.join(".codex").join("config.toml"))
}

fn agy_has_user_statusline(cwd: &Path) -> bool {
    agy_has_user_statusline_in(cwd, StdWorkspaceFs.home_dir().as_deref())
}

fn agy_has_user_statusline_in(cwd: &Path, home: Option<&Path>) -> bool {
    let global = home.map(|h| {
        h.join(".gemini")
            .join("antigravity-cli")
            .join("settings.json")
    });
    if global.as_deref().is_some_and(json_file_has_statusline) {
        return true;
    }
    json_file_has_statusline(&cwd.join(".agents").join("settings.json"))
        || json_file_has_statusline(&cwd.join(".gemini").join("settings.json"))
}

/// Merge `hrn-mux` hook entries into `.codex/hooks.json`, preserving any existing user hooks.
pub(crate) fn merge_codex_hooks_json(existing: Option<&[u8]>, hrn_exe: &Path) -> Result<Vec<u8>> {
    let mut root: Value = existing
        .and_then(|b| serde_json::from_slice(b).ok())
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}));
    if let Some(map) = root.as_object_mut()
        && !map.get("hooks").is_some_and(Value::is_object)
    {
        map.insert("hooks".to_owned(), json!({}));
    }
    let Some(hooks_obj) = root.get_mut("hooks").and_then(Value::as_object_mut) else {
        return Err(HrnError::Internal(
            "codex hooks root is not an object".to_owned(),
        ));
    };
    for event in ["SessionStart", "UserPromptSubmit", "Stop"] {
        let cmd = codex_hook_command(hrn_exe, event);
        let entry = json!({
            "hooks": [
                {
                    "type": "command",
                    "command": cmd,
                    "statusMessage": HRN_MUX_HOOK_TAG,
                    "timeout": 5
                }
            ]
        });
        upsert_hook_array(hooks_obj, event, entry, HRN_MUX_HOOK_TAG);
    }
    Ok(serde_json::to_vec_pretty(&root)?)
}

/// Merge `hrn-mux` hook entries into `.agents/hooks.json` using the official Antigravity
/// top-level named-hook schema (`{"hrn-mux": {"SessionStart": [...], ...}}`), preserving any
/// existing user named hooks.
pub(crate) fn merge_agy_hooks_json(existing: Option<&[u8]>, hrn_exe: &Path) -> Result<Vec<u8>> {
    let mut root: Value = existing
        .and_then(|b| serde_json::from_slice(b).ok())
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}));
    let Some(map) = root.as_object_mut() else {
        return Err(HrnError::Internal(
            "agy hooks root is not an object".to_owned(),
        ));
    };
    let exe = quote_shell_arg(&hook_exe_path_for_shell(hrn_exe));
    let mut mux_events = serde_json::Map::new();
    for event in ["SessionStart", "PreInvocation", "PostInvocation", "Stop"] {
        let cmd = format!("{exe} hook-sink --driver agy --event {event}");
        mux_events.insert(
            event.to_owned(),
            json!([
                {
                    "type": "command",
                    "command": cmd,
                    "timeout": 5
                }
            ]),
        );
    }
    map.insert(HRN_MUX_HOOK_TAG.to_owned(), Value::Object(mux_events));
    Ok(serde_json::to_vec_pretty(&root)?)
}

/// Remove the `hrn-mux` entries [`merge_codex_hooks_json`] adds, keeping everything else.
pub(crate) fn unmerge_codex_hooks_json(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut root: Value = serde_json::from_slice(bytes).ok()?;
    if let Some(hooks) = root.get_mut("hooks").and_then(Value::as_object_mut) {
        for list in hooks.values_mut().filter_map(Value::as_array_mut) {
            list.retain(|item| !item_has_mux_tag(item, HRN_MUX_HOOK_TAG));
        }
        hooks.retain(|_, list| list.as_array().is_none_or(|l| !l.is_empty()));
    }
    serde_json::to_vec_pretty(&root).ok()
}

/// Remove the `hrn-mux` named hook [`merge_agy_hooks_json`] adds, keeping everything else.
pub(crate) fn unmerge_agy_hooks_json(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut root: Value = serde_json::from_slice(bytes).ok()?;
    root.as_object_mut()?.remove(HRN_MUX_HOOK_TAG);
    serde_json::to_vec_pretty(&root).ok()
}

fn upsert_hook_array(
    hooks_obj: &mut serde_json::Map<String, Value>,
    event: &str,
    entry: Value,
    tag: &str,
) {
    let arr = hooks_obj
        .entry(event.to_owned())
        .or_insert_with(|| Value::Array(Vec::new()));
    if !arr.is_array() {
        *arr = Value::Array(Vec::new());
    }
    if let Some(list) = arr.as_array_mut() {
        list.retain(|item| !item_has_mux_tag(item, tag));
        list.push(entry);
    }
}

fn item_has_mux_tag(item: &Value, tag: &str) -> bool {
    item.get("hooks")
        .and_then(Value::as_array)
        .is_some_and(|hooks| {
            hooks.iter().any(|h| {
                h.get("statusMessage").and_then(Value::as_str) == Some(tag)
                    || h.get("tag").and_then(Value::as_str) == Some(tag)
                    || h.get("command")
                        .and_then(Value::as_str)
                        .is_some_and(is_hook_sink_command)
            })
        })
}

/// An `hrn ... hook-sink --driver ...` command written by this or an older daemon, which may
/// predate the `statusMessage` tag.
fn is_hook_sink_command(command: &str) -> bool {
    let words: Vec<&str> = command.split_whitespace().collect();
    words
        .windows(2)
        .any(|pair| pair == ["hook-sink", "--driver"])
}

fn codex_hook_command(hrn_exe: &Path, event: &str) -> String {
    let exe = hook_exe_path_for_shell(hrn_exe);
    #[cfg(windows)]
    {
        let escaped = exe.replace('"', "`\"");
        format!("& \"{escaped}\" hook-sink --driver codex --event {event}")
    }
    #[cfg(not(windows))]
    {
        format!(
            "{} hook-sink --driver codex --event {event}",
            quote_shell_arg(&exe)
        )
    }
}

/// Normalize the `hrn` executable path for POSIX (`bash.exe`/`sh`) and Windows hook shells:
/// strip any `\\?\` verbatim prefix and convert backslashes to forward slashes so Git Bash
/// (invoked by Claude Code hooks on Windows) never strips path separators (`exit 127`).
fn hook_exe_path_for_shell(hrn_exe: &Path) -> String {
    strip_verbatim_prefix(hrn_exe).replace('\\', "/")
}

/// Build the `-c projects={...}` TOML inline table trusting all normalized path forms of `cwd`
/// so Codex skips its interactive workspace-trust modal on Windows and Unix.
pub(crate) fn build_codex_trust_projects_toml(cwd: &Path) -> String {
    let canonical = std::fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf());
    let plain = strip_verbatim_prefix(&canonical);
    let mut forms = Vec::new();
    let push_unique = |list: &mut Vec<String>, s: String| {
        if !s.is_empty() && !list.contains(&s) {
            list.push(s);
        }
    };
    push_unique(&mut forms, plain.clone());
    let forward = plain.replace('\\', "/");
    push_unique(&mut forms, forward);
    if cfg!(windows) {
        let backslash = plain.replace('/', "\\");
        push_unique(&mut forms, backslash.clone());
        if !backslash.starts_with(r"\\?\") {
            push_unique(&mut forms, format!(r"\\?\{backslash}"));
        }
    }
    let entries: Vec<String> = forms
        .into_iter()
        .map(|p| format!("{}={{trust_level=\"trusted\"}}", toml_basic_string(&p)))
        .collect();
    format!("projects={{{}}}", entries.join(","))
}

fn strip_verbatim_prefix(path: &Path) -> String {
    let raw = path.to_string_lossy();
    raw.strip_prefix(r"\\?\").unwrap_or(&raw).to_owned()
}

fn toml_basic_string(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 2);
    out.push('"');
    for ch in raw.chars() {
        match ch {
            '\\' => out.push_str(r"\\"),
            '"' => out.push_str(r#"\""#),
            '\n' => out.push_str(r"\n"),
            '\r' => out.push_str(r"\r"),
            '\t' => out.push_str(r"\t"),
            c if c.is_control() => {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{:04X}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn quote_shell_arg(raw: &str) -> String {
    let escaped = raw.replace('"', r#"\""#);
    format!("\"{escaped}\"")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ClaudeTrustChoice {
    /// Cursor is currently positioned on the `Yes, I trust...` option.
    Yes,
    /// Cursor is currently positioned on `No, exit`, with `Yes, I trust...` above or below it.
    No { yes_is_below: bool },
    /// Both lines are visible, but the active selection marker could not be conclusively read.
    Ambiguous,
}

fn line_has_selection_cursor(line: &str, option_needle: &str) -> bool {
    let Some(pos) = line.find(option_needle) else {
        return false;
    };
    let prefix = line.get(..pos).unwrap_or_default();
    prefix.contains('❯')
        || prefix.contains('>')
        || prefix.contains('▸')
        || prefix.contains('›')
        || prefix.contains('●')
}

fn parse_claude_trust_dialog(screen: &str) -> Option<ClaudeTrustChoice> {
    let mut yes_line: Option<(usize, &str)> = None;
    let mut no_line: Option<(usize, &str)> = None;
    for (idx, line) in screen.lines().enumerate() {
        if yes_line.is_none() && line.contains("Yes, I trust") {
            yes_line = Some((idx, line));
        }
        if no_line.is_none() && line.contains("No, exit") {
            no_line = Some((idx, line));
        }
    }
    let (yes_idx, yes_text) = yes_line?;
    let (no_idx, no_text) = no_line?;
    let yes_sel = line_has_selection_cursor(yes_text, "Yes, I trust");
    let no_sel = line_has_selection_cursor(no_text, "No, exit");
    match (yes_sel, no_sel) {
        (true, false) => Some(ClaudeTrustChoice::Yes),
        (false, true) => Some(ClaudeTrustChoice::No {
            yes_is_below: yes_idx > no_idx,
        }),
        _ => Some(ClaudeTrustChoice::Ambiguous),
    }
}

/// Spawn the closed-loop Claude workspace-trust confirmation watcher.
///
/// Inspects the live `vt100` screen to locate the selection cursor (`❯`/`>`) on `"Yes, I trust"`
/// vs `"No, exit"`, moves the cursor onto `"Yes, I trust"` when `"No, exit"` is selected, and
/// NEVER sends `\r` until the screen confirms `"Yes, I trust"` is highlighted.
pub(crate) fn spawn_claude_trust_watcher(pane: Arc<PtyPane>) {
    tokio::spawn(async move {
        let deadline = Instant::now() + CLAUDE_TRUST_WATCH_TIMEOUT;
        let mut seen_dialog = false;
        let mut nav_attempt: usize = 0;
        while Instant::now() < deadline {
            if !pane.is_alive() {
                return;
            }
            let screen = pane.screen_text();
            match parse_claude_trust_dialog(&screen) {
                None => {
                    if seen_dialog {
                        return;
                    }
                    tokio::time::sleep(CLAUDE_TRUST_POLL_INTERVAL).await;
                }
                Some(choice) => {
                    if !seen_dialog {
                        seen_dialog = true;
                        // Give Ink's raw stdin listener time to mount after initial paint.
                        tokio::time::sleep(CLAUDE_TRUST_SETTLE_DELAY).await;
                        continue;
                    }
                    match choice {
                        ClaudeTrustChoice::Yes => {
                            tokio::time::sleep(CLAUDE_TRUST_CONFIRM_DELAY).await;
                            if !pane.is_alive() {
                                return;
                            }
                            if parse_claude_trust_dialog(&pane.screen_text())
                                == Some(ClaudeTrustChoice::Yes)
                            {
                                let _ = pane.write_input(b"\r");
                                tokio::time::sleep(CLAUDE_TRUST_SETTLE_DELAY).await;
                            }
                        }
                        ClaudeTrustChoice::No { yes_is_below } => {
                            let keys: [&[u8]; 4] = if yes_is_below {
                                [b"\x1b[B", b"\x1bOB", b"j", b"2"]
                            } else {
                                [b"\x1b[A", b"\x1bOA", b"k", b"1"]
                            };
                            if let Some(seq) = keys.get(nav_attempt % keys.len()) {
                                nav_attempt = nav_attempt.saturating_add(1);
                                let _ = pane.write_input(seq);
                            }
                            tokio::time::sleep(CLAUDE_TRUST_ARROW_DELAY).await;
                        }
                        ClaudeTrustChoice::Ambiguous => {
                            tokio::time::sleep(CLAUDE_TRUST_POLL_INTERVAL).await;
                        }
                    }
                }
            }
        }
    });
}

/// Submit a prompt to a running agent `PtyPane` using the verified driver protocol:
/// - Codex Turn 2+ (when `cli_session_id` is known and `use_codex_queue` is true): tries
///   `<native_codex.exe> queue --thread <id> --message <prompt>`, falling back to bracketed paste.
/// - All others: `write_bracketed_paste` + 200 ms `PASTE_ENTER_DELAY` + `\r`.
pub(crate) async fn submit_prompt_to_pane(
    driver: AgentDriverKind,
    cwd: &Path,
    pane: &PtyPane,
    cli_session_id: Option<&str>,
    use_codex_queue: bool,
    prompt: &str,
) -> Result<()> {
    if driver == AgentDriverKind::Shell {
        pane.write_input(prompt.as_bytes())?;
        return pane.write_input(b"\r");
    }
    if driver == AgentDriverKind::Codex
        && use_codex_queue
        && let Some(thread_id) = cli_session_id.filter(|s| !s.trim().is_empty())
        && try_codex_queue(cwd, thread_id, prompt).await
    {
        return Ok(());
    }
    pane.write_bracketed_paste(prompt)?;
    tokio::time::sleep(paste_enter_delay_for(prompt)).await;
    pane.write_input(b"\r")
}

async fn try_codex_queue(cwd: &Path, thread_id: &str, prompt: &str) -> bool {
    let Ok(program) = resolve_native_codex_binary() else {
        return false;
    };
    let spec = RunSpec {
        program,
        args: vec![
            "queue".to_owned(),
            "--thread".to_owned(),
            thread_id.to_owned(),
            "--message".to_owned(),
            prompt.to_owned(),
        ],
        cwd: cwd.to_path_buf(),
        env: BTreeMap::new(),
        timeout: CODEX_QUEUE_TIMEOUT,
        max_output_bytes: 16 * 1024,
    };
    matches!(
        run_streaming(&spec, &CancelFlag::new(), |_| {}).await,
        Ok(out) if out.exit_code == Some(0) && !out.timed_out
    )
}

/// Send the driver's verified graceful shutdown sequence prior to `ProcessJob` termination.
pub(crate) async fn graceful_exit_pane(driver: AgentDriverKind, pane: &PtyPane) {
    if !pane.is_alive() {
        return;
    }
    match driver {
        AgentDriverKind::Claude | AgentDriverKind::Hrn => {
            let _ = pane.write_input(b"/exit\r");
        }
        AgentDriverKind::Shell => {
            let _ = pane.write_input(b"exit\r");
        }
        AgentDriverKind::Agy => {
            let _ = pane.write_input(b"\x03");
            tokio::time::sleep(Duration::from_millis(500)).await;
            if pane.is_alive() {
                let _ = pane.write_input(b"\x03");
            }
        }
        AgentDriverKind::Codex => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codex_trust_projects_toml_escapes_and_includes_forward_slashes() {
        let dir = PathBuf::from(r"C:\Users\dev\proj");
        let toml = build_codex_trust_projects_toml(&dir);
        assert!(toml.starts_with("projects={"), "{toml}");
        assert!(toml.contains("trust_level=\"trusted\""), "{toml}");
        assert!(toml.contains("C:/Users/dev/proj"), "{toml}");
    }

    #[test]
    fn claude_settings_json_contains_all_lifecycle_hooks() {
        let val = build_claude_settings_json(Path::new(r"C:\bin\hrn.exe"));
        let hooks = val
            .get("hooks")
            .and_then(Value::as_object)
            .expect("hooks obj");
        for ev in [
            "SessionStart",
            "UserPromptSubmit",
            "Stop",
            "Notification",
            "SubagentStart",
            "SubagentStop",
        ] {
            assert!(hooks.contains_key(ev), "missing {ev}");
        }
        let stop_cmd = hooks["Stop"][0]["hooks"][0]["command"]
            .as_str()
            .expect("stop cmd");
        assert_eq!(
            stop_cmd,
            "\"C:/bin/hrn.exe\" hook-sink --driver claude --event Stop"
        );
    }

    #[test]
    fn hook_commands_normalize_windows_backslashes_and_verbatim_prefixes() {
        let verbatim = Path::new(r"\\?\C:\Users\dev\.cargo\bin\hrn.exe");
        assert_eq!(
            hook_exe_path_for_shell(verbatim),
            "C:/Users/dev/.cargo/bin/hrn.exe"
        );

        let claude = build_claude_settings_json(verbatim);
        let claude_cmd = claude["hooks"]["Stop"][0]["hooks"][0]["command"]
            .as_str()
            .expect("claude cmd");
        assert!(
            claude_cmd.contains("\"C:/Users/dev/.cargo/bin/hrn.exe\""),
            "unexpected claude cmd: {claude_cmd}"
        );
        assert!(
            !claude_cmd.contains('\\'),
            "claude cmd must not contain raw backslashes: {claude_cmd}"
        );

        let agy_raw = merge_agy_hooks_json(None, verbatim).expect("agy merge");
        let agy: Value = serde_json::from_slice(&agy_raw).expect("agy json");
        let agy_cmd = agy[HRN_MUX_HOOK_TAG]["Stop"][0]["command"]
            .as_str()
            .expect("agy cmd");
        assert!(
            agy_cmd.contains("\"C:/Users/dev/.cargo/bin/hrn.exe\""),
            "unexpected agy cmd: {agy_cmd}"
        );
        assert!(!agy_cmd.contains('\\'), "unexpected backslash: {agy_cmd}");

        let codex_cmd = codex_hook_command(verbatim, "Stop");
        assert!(
            codex_cmd.contains("C:/Users/dev/.cargo/bin/hrn.exe"),
            "unexpected codex cmd: {codex_cmd}"
        );
        assert!(
            !codex_cmd.contains('\\'),
            "unexpected backslash: {codex_cmd}"
        );

        let job = Arc::new(ProcessJob::new().expect("job"));
        let ctx = TabLaunchContext {
            driver: AgentDriverKind::Hrn,
            cwd: PathBuf::from("."),
            model: None,
            auto_approve: false,
            resume_session_id: None,
            cols: 80,
            rows: 24,
            hook_url: "http://127.0.0.1:9999/api/hooks/tab_1".to_owned(),
            hook_token: "tok".to_owned(),
            tool_sock: None,
            job,
            role: TabLaunchRole::LeafSubagent {
                sub_id: "sub_01".to_owned(),
                role: "scout".to_owned(),
                instructions: String::new(),
                read_only: false,
                return_file: None,
            },
        };
        let (_, hrn_args, _) = build_hrn_spec(verbatim, &ctx, "sys", true).expect("hrn spec");
        let hrn_hook = hrn_args.last().expect("hook arg");
        assert!(
            hrn_hook.contains("\"C:/Users/dev/.cargo/bin/hrn.exe\""),
            "unexpected hrn hook: {hrn_hook}"
        );
        assert!(!hrn_hook.contains('\\'), "unexpected backslash: {hrn_hook}");
    }

    #[test]
    fn shared_file_restore_guard_refcounts_and_preserves_user_hooks() {
        let dir = std::env::temp_dir().join(format!(
            "hrn-mux-guard-test-{}-{}",
            std::process::id(),
            TEMP_JSON_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let hooks_file = dir.join(".codex").join("hooks.json");
        std::fs::create_dir_all(hooks_file.parent().expect("parent")).expect("mkdir");
        let original =
            br#"{"hooks":{"Stop":[{"hooks":[{"type":"command","command":"echo user"}]}]}}"#;
        std::fs::write(&hooks_file, original).expect("seed");

        {
            let g1 = SharedFileRestoreGuard::acquire_merged(
                hooks_file.clone(),
                |ex| merge_codex_hooks_json(ex, Path::new("/bin/hrn")),
                unmerge_codex_hooks_json,
            )
            .expect("g1");
            let g2 = SharedFileRestoreGuard::acquire_merged(
                hooks_file.clone(),
                |ex| merge_codex_hooks_json(ex, Path::new("/bin/hrn")),
                unmerge_codex_hooks_json,
            )
            .expect("g2");

            let during: Value =
                serde_json::from_slice(&std::fs::read(&hooks_file).expect("read")).expect("json");
            let stop = during["hooks"]["Stop"].as_array().expect("stop array");
            assert_eq!(
                stop.len(),
                2,
                "must preserve user hook + single hrn-mux hook"
            );

            drop(g1);
            assert!(hooks_file.is_file());
            let still_merged: Value =
                serde_json::from_slice(&std::fs::read(&hooks_file).expect("read")).expect("json");
            assert_eq!(
                still_merged["hooks"]["Stop"].as_array().expect("arr").len(),
                2
            );
            drop(g2);
        }

        let restored = std::fs::read(&hooks_file).expect("read restored");
        assert_eq!(restored, original);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn shared_file_restore_guard_removes_created_file_and_dir_when_absent_before() {
        let dir = std::env::temp_dir().join(format!(
            "hrn-mux-guard-new-{}-{}",
            std::process::id(),
            TEMP_JSON_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("mkdir");
        let hooks_file = dir.join(".agents").join("hooks.json");
        {
            let _g = SharedFileRestoreGuard::acquire_merged(
                hooks_file.clone(),
                |ex| merge_agy_hooks_json(ex, Path::new("/bin/hrn")),
                unmerge_agy_hooks_json,
            )
            .expect("acquire");
            assert!(hooks_file.is_file());
        }
        assert!(!hooks_file.exists());
        assert!(!dir.join(".agents").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn codex_hook_merge_keeps_user_hooks_that_mention_hook_sink() {
        let existing = br#"{"hooks":{"Stop":[
            {"hooks":[{"type":"command","command":"my-hook-sink.sh run"}]},
            {"hooks":[{"type":"command","command":"observability-hook-sink --flush"}]},
            {"hooks":[{"type":"command","command":"\"/old/hrn\" hook-sink --driver codex --event Stop"}]}
        ]}}"#;
        let merged = merge_codex_hooks_json(Some(existing), Path::new("/bin/hrn")).expect("merge");
        let parsed: Value = serde_json::from_slice(&merged).expect("json");
        let commands: Vec<&str> = parsed["hooks"]["Stop"]
            .as_array()
            .expect("stop")
            .iter()
            .map(|item| item["hooks"][0]["command"].as_str().expect("cmd"))
            .collect();
        assert_eq!(commands.len(), 3, "{commands:?}");
        assert_eq!(commands[0], "my-hook-sink.sh run");
        assert_eq!(commands[1], "observability-hook-sink --flush");
        assert!(commands[2].contains("/bin/hrn"), "{commands:?}");
    }

    #[test]
    fn shared_file_restore_guard_keeps_edits_made_while_merged() {
        let dir = std::env::temp_dir().join(format!(
            "hrn-mux-guard-edit-{}-{}",
            std::process::id(),
            TEMP_JSON_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let user_edit = |path: &Path| {
            let mut v: Value =
                serde_json::from_slice(&std::fs::read(path).expect("read")).expect("json");
            v["hooks"]["Stop"]
                .as_array_mut()
                .expect("stop")
                .push(json!({"hooks":[{"type":"command","command":"echo added"}]}));
            std::fs::write(path, serde_json::to_vec(&v).expect("ser")).expect("write");
        };
        let stop_commands = |path: &Path| -> Vec<String> {
            let v: Value =
                serde_json::from_slice(&std::fs::read(path).expect("read")).expect("json");
            v["hooks"]["Stop"]
                .as_array()
                .expect("stop")
                .iter()
                .map(|i| i["hooks"][0]["command"].as_str().unwrap_or("").to_owned())
                .collect()
        };

        let existed = dir.join("a").join(".codex").join("hooks.json");
        std::fs::create_dir_all(existed.parent().expect("parent")).expect("mkdir");
        std::fs::write(
            &existed,
            br#"{"hooks":{"Stop":[{"hooks":[{"type":"command","command":"echo user"}]}]}}"#,
        )
        .expect("seed");
        let fresh = dir.join("b").join(".codex").join("hooks.json");
        std::fs::create_dir_all(dir.join("b")).expect("mkdir");
        for path in [&existed, &fresh] {
            let guard = SharedFileRestoreGuard::acquire_merged(
                path.clone(),
                |ex| merge_codex_hooks_json(ex, Path::new("/bin/hrn")),
                unmerge_codex_hooks_json,
            )
            .expect("acquire");
            user_edit(path);
            drop(guard);
            assert!(path.is_file(), "{}", path.display());
            let commands = stop_commands(path);
            assert!(commands.iter().any(|c| c == "echo added"), "{commands:?}");
            assert!(
                !commands.iter().any(|c| c.contains("hook-sink")),
                "{commands:?}"
            );
        }
        assert_eq!(stop_commands(&existed), vec!["echo user", "echo added"]);

        let acquire = |path: &Path| {
            SharedFileRestoreGuard::acquire_merged(
                path.to_path_buf(),
                |ex| merge_codex_hooks_json(ex, Path::new("/bin/hrn")),
                unmerge_codex_hooks_json,
            )
            .expect("acquire")
        };
        let g1 = acquire(&existed);
        user_edit(&existed);
        let g2 = acquire(&existed);
        drop(g1);
        drop(g2);
        assert_eq!(
            stop_commands(&existed),
            vec!["echo user", "echo added", "echo added"]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn agy_hooks_json_uses_named_top_level_key_and_preserves_user_hooks() {
        let existing = br#"{"user-guard":{"PreToolUse":[{"type":"command","command":"echo ok"}]}}"#;
        let merged = merge_agy_hooks_json(Some(existing), Path::new(r"C:\bin\hrn.exe"))
            .expect("merge agy hooks");
        let parsed: Value = serde_json::from_slice(&merged).expect("json");
        assert!(parsed.get("user-guard").is_some(), "must keep user hooks");
        assert!(parsed.get("hooks").is_none(), "agy uses named root keys");
        let mux = parsed
            .get(HRN_MUX_HOOK_TAG)
            .and_then(Value::as_object)
            .expect("hrn-mux key");
        for ev in ["SessionStart", "PreInvocation", "PostInvocation", "Stop"] {
            let handlers = mux.get(ev).and_then(Value::as_array).expect("event array");
            assert_eq!(handlers.len(), 1);
            assert_eq!(handlers[0]["type"], "command");
            assert!(
                handlers[0]["command"]
                    .as_str()
                    .expect("cmd")
                    .contains("hook-sink --driver agy")
            );
        }
    }

    #[test]
    fn codex_windows_candidates_check_bin_and_hoisted_layouts() {
        let candidates = codex_windows_candidate_paths(Path::new(r"C:\Users\dev\AppData\Roaming"));
        let joined: Vec<String> = candidates
            .iter()
            .map(|p| p.to_string_lossy().replace('/', "\\"))
            .collect();
        assert!(
            joined[0].ends_with(
                r"npm\node_modules\@openai\codex\node_modules\@openai\codex-win32-x64\vendor\x86_64-pc-windows-msvc\bin\codex.exe"
            ),
            "expected vendor/<triple>/bin/codex.exe first, got {}",
            joined[0]
        );
        assert!(joined.iter().any(|p| p.ends_with(
            r"npm\node_modules\@openai\codex-win32-x64\vendor\x86_64-pc-windows-msvc\bin\codex.exe"
        )));
    }

    #[test]
    fn parse_claude_trust_dialog_detects_cursor_on_no_or_yes() {
        let no_first =
            "Do you trust the files in this folder?\n\n ❯ No, exit\n   Yes, I trust this folder\n";
        assert_eq!(
            parse_claude_trust_dialog(no_first),
            Some(ClaudeTrustChoice::No { yes_is_below: true })
        );

        let yes_moved =
            "Do you trust the files in this folder?\n\n   No, exit\n ❯ Yes, I trust this folder\n";
        assert_eq!(
            parse_claude_trust_dialog(yes_moved),
            Some(ClaudeTrustChoice::Yes)
        );

        let yes_above_no = "  1. Yes, I trust this folder\n❯ 2. No, exit\n";
        assert_eq!(
            parse_claude_trust_dialog(yes_above_no),
            Some(ClaudeTrustChoice::No {
                yes_is_below: false
            })
        );

        let no_cursor = "  No, exit\n  Yes, I trust this folder\n";
        assert_eq!(
            parse_claude_trust_dialog(no_cursor),
            Some(ClaudeTrustChoice::Ambiguous)
        );

        assert_eq!(
            parse_claude_trust_dialog("Welcome to Claude Code\n❯ "),
            None
        );
    }

    #[test]
    fn common_env_enforces_four_tier_token_isolation() {
        let job = Arc::new(ProcessJob::new().expect("job"));
        let make_ctx = |role: TabLaunchRole| {
            let mut ctx = sample_resume_ctx(&job, AgentDriverKind::Hrn, None, role);
            ctx.model = None;
            ctx
        };

        let director = build_common_env(&make_ctx(TabLaunchRole::Director {
            tab_id: "tab_0".to_owned(),
            tab_token: "t0".to_owned(),
            mux_url: "http://127.0.0.1:9999".to_owned(),
            admin_token: "admin_secret".to_owned(),
        }));
        assert_eq!(
            director.get("HRN_ROLE").map(String::as_str),
            Some("director")
        );
        assert_eq!(director.get("HRN_HUB_ADMIN").map(String::as_str), Some("1"));
        assert_eq!(
            director.get("HRN_MUX_ADMIN_TOKEN").map(String::as_str),
            Some("admin_secret")
        );
        assert!(!director.contains_key("HRN_WS_TOKEN"));

        let subdirector = build_common_env(&make_ctx(TabLaunchRole::Subdirector {
            tab_id: "tab_1".to_owned(),
            tab_token: "t1".to_owned(),
            workspace_id: "ws_1".to_owned(),
            workspace_name: "api".to_owned(),
            ws_token: "ws_secret_1".to_owned(),
            mux_url: "http://127.0.0.1:9999".to_owned(),
        }));
        assert_eq!(
            subdirector.get("HRN_ROLE").map(String::as_str),
            Some("subdirector")
        );
        assert_eq!(
            subdirector.get("HRN_WORKSPACE_ID").map(String::as_str),
            Some("ws_1")
        );
        assert_eq!(
            subdirector.get("HRN_WS_TOKEN").map(String::as_str),
            Some("ws_secret_1")
        );
        assert!(!subdirector.contains_key("HRN_HUB_ADMIN"));
        assert!(!subdirector.contains_key("HRN_MUX_ADMIN_TOKEN"));

        let session = build_common_env(&make_ctx(TabLaunchRole::Main {
            tab_id: "tab_2".to_owned(),
            tab_token: "t2".to_owned(),
            workspace_id: Some("ws_1".to_owned()),
            mux_url: "http://127.0.0.1:9999".to_owned(),
        }));
        assert_eq!(session.get("HRN_ROLE").map(String::as_str), Some("session"));
        assert_eq!(session.get("HRN_TAB_TOKEN").map(String::as_str), Some("t2"));
        assert!(!session.contains_key("HRN_WS_TOKEN"));
        assert!(!session.contains_key("HRN_HUB_ADMIN"));
        assert!(!session.contains_key("HRN_MUX_ADMIN_TOKEN"));

        let leaf = build_common_env(&make_ctx(TabLaunchRole::LeafSubagent {
            sub_id: "sub_01".to_owned(),
            role: "scout".to_owned(),
            instructions: String::new(),
            read_only: true,
            return_file: Some(PathBuf::from("/tmp/sub_01.return.md")),
        }));
        assert_eq!(leaf.get("HRN_ROLE").map(String::as_str), Some("subagent"));
        assert_eq!(leaf.get("HRN_SUB_LEAF").map(String::as_str), Some("1"));
        assert_eq!(
            leaf.get("HRN_SUB_RETURN").map(String::as_str),
            Some("/tmp/sub_01.return.md")
        );
        assert_eq!(
            leaf.get("HRN_MUX_NATIVE_HOOKS").map(String::as_str),
            Some("0")
        );
        assert_eq!(
            session.get("HRN_MUX_NATIVE_HOOKS").map(String::as_str),
            Some("1")
        );
        let mut agy_ctx = make_ctx(TabLaunchRole::Main {
            tab_id: "tab_3".to_owned(),
            tab_token: "t3".to_owned(),
            workspace_id: Some("ws_1".to_owned()),
            mux_url: "http://127.0.0.1:9999".to_owned(),
        });
        agy_ctx.driver = AgentDriverKind::Agy;
        let agy_env = build_common_env(&agy_ctx);
        assert_eq!(
            agy_env.get("HRN_MUX_NATIVE_HOOKS").map(String::as_str),
            Some("0")
        );
        assert!(!leaf.contains_key("HRN_TAB_TOKEN"));
        assert!(!leaf.contains_key("HRN_WS_TOKEN"));
        assert!(!leaf.contains_key("HRN_HUB_ADMIN"));
        assert!(!leaf.contains_key("HRN_MUX_ADMIN_TOKEN"));
    }

    fn sample_resume_ctx(
        job: &Arc<ProcessJob>,
        driver: AgentDriverKind,
        resume_session_id: Option<&str>,
        role: TabLaunchRole,
    ) -> TabLaunchContext {
        TabLaunchContext {
            driver,
            cwd: PathBuf::from("."),
            model: Some("test-model".to_owned()),
            auto_approve: false,
            resume_session_id: resume_session_id.map(str::to_owned),
            cols: 120,
            rows: 36,
            hook_url: "http://127.0.0.1:9999/hook".to_owned(),
            hook_token: "hook_tok".to_owned(),
            tool_sock: None,
            job: Arc::clone(job),
            role,
        }
    }

    #[test]
    fn common_env_exports_tool_sock_when_published() {
        let job = Arc::new(ProcessJob::new().expect("job"));
        let mut ctx = sample_resume_ctx(
            &job,
            AgentDriverKind::Claude,
            None,
            TabLaunchRole::Main {
                tab_id: "tab_1".to_owned(),
                tab_token: "t1".to_owned(),
                workspace_id: Some("ws_1".to_owned()),
                mux_url: "http://127.0.0.1:9999".to_owned(),
            },
        );
        assert!(!build_common_env(&ctx).contains_key("HRN_TOOL_SOCK"));
        ctx.tool_sock = Some("12345:tok_bridge:tab_1".to_owned());
        assert_eq!(
            build_common_env(&ctx)
                .get("HRN_TOOL_SOCK")
                .map(String::as_str),
            Some("12345:tok_bridge:tab_1")
        );
    }

    #[test]
    fn native_resume_flags_formatted_per_driver() {
        let job = Arc::new(ProcessJob::new().expect("job"));
        let main_role = || TabLaunchRole::Main {
            tab_id: "tab_1".to_owned(),
            tab_token: "t1".to_owned(),
            workspace_id: Some("ws_1".to_owned()),
            mux_url: "http://127.0.0.1:9999".to_owned(),
        };
        let hrn_exe = Path::new("/bin/hrn");

        let (_, claude_args, _) = build_claude_spec(
            hrn_exe,
            &sample_resume_ctx(
                &job,
                AgentDriverKind::Claude,
                Some("sess-claude-1"),
                main_role(),
            ),
            "sys",
            false,
        )
        .expect("claude spec");
        let idx = claude_args
            .iter()
            .position(|a| a == "--resume")
            .expect("claude --resume");
        assert_eq!(
            claude_args.get(idx + 1).map(String::as_str),
            Some("sess-claude-1")
        );

        let codex_resume = build_codex_args(
            &sample_resume_ctx(
                &job,
                AgentDriverKind::Codex,
                Some("sess-codex-2"),
                main_role(),
            ),
            "sys",
            false,
        )
        .expect("codex resume args");
        assert_eq!(codex_resume.first().map(String::as_str), Some("resume"));
        assert_eq!(
            codex_resume.last().map(String::as_str),
            Some("sess-codex-2")
        );
        assert!(
            codex_resume
                .iter()
                .any(|a| a == "--dangerously-bypass-hook-trust")
        );

        let codex_fresh = build_codex_args(
            &sample_resume_ctx(&job, AgentDriverKind::Codex, None, main_role()),
            "sys",
            false,
        )
        .expect("codex fresh args");
        assert_ne!(codex_fresh.first().map(String::as_str), Some("resume"));

        let agy_resume = build_agy_args(
            hrn_exe,
            &sample_resume_ctx(&job, AgentDriverKind::Agy, Some("conv-agy-3"), main_role()),
            false,
        )
        .expect("agy args");
        let idx = agy_resume
            .iter()
            .position(|a| a == "--resume")
            .expect("agy --resume");
        assert_eq!(
            agy_resume.get(idx + 1).map(String::as_str),
            Some("conv-agy-3")
        );

        let (_, hrn_resume, _) = build_hrn_spec(
            hrn_exe,
            &sample_resume_ctx(&job, AgentDriverKind::Hrn, Some("hrn-4"), main_role()),
            "sys",
            false,
        )
        .expect("hrn resume spec");
        assert_eq!(hrn_resume.first().map(String::as_str), Some("chat"));
        let idx = hrn_resume
            .iter()
            .position(|a| a == "--resume")
            .expect("hrn --resume");
        assert_eq!(hrn_resume.get(idx + 1).map(String::as_str), Some("hrn-4"));
    }

    #[test]
    fn native_resume_flags_blocked_for_leaf_subagents() {
        let job = Arc::new(ProcessJob::new().expect("job"));
        let leaf_role = || TabLaunchRole::LeafSubagent {
            sub_id: "sub_1".to_owned(),
            role: "scout".to_owned(),
            instructions: String::new(),
            read_only: true,
            return_file: None,
        };
        let hrn_exe = Path::new("/bin/hrn");

        let (_, claude_leaf, _) = build_claude_spec(
            hrn_exe,
            &sample_resume_ctx(
                &job,
                AgentDriverKind::Claude,
                Some("sess-claude-1"),
                leaf_role(),
            ),
            "sys",
            true,
        )
        .expect("claude leaf spec");
        assert!(!claude_leaf.iter().any(|a| a == "--resume"));
        assert!(
            claude_leaf.windows(2).any(|w| w[0] == "--disallowedTools"
                && w[1].contains("Edit,Write")
                && w[1].contains("Bash")),
            "read-only Claude leaf must disallow mutating tools: {claude_leaf:?}"
        );

        let codex_leaf = build_codex_args(
            &sample_resume_ctx(
                &job,
                AgentDriverKind::Codex,
                Some("sess-codex-2"),
                leaf_role(),
            ),
            "sys",
            true,
        )
        .expect("codex leaf args");
        assert_ne!(codex_leaf.first().map(String::as_str), Some("resume"));
        assert!(!codex_leaf.iter().any(|a| a == "sess-codex-2"));
        assert!(
            codex_leaf
                .windows(2)
                .any(|w| w[0] == "-s" && w[1] == "read-only"),
            "read-only Codex leaf must set `-s read-only`: {codex_leaf:?}"
        );

        let agy_leaf = build_agy_args(
            hrn_exe,
            &sample_resume_ctx(&job, AgentDriverKind::Agy, Some("conv-agy-3"), leaf_role()),
            true,
        )
        .expect("agy leaf args");
        assert!(!agy_leaf.iter().any(|a| a == "--resume"));

        let (_, hrn_leaf, _) = build_hrn_spec(
            hrn_exe,
            &sample_resume_ctx(&job, AgentDriverKind::Hrn, Some("hrn-4"), leaf_role()),
            "sys",
            true,
        )
        .expect("hrn leaf spec");
        assert!(!hrn_leaf.iter().any(|a| a == "--resume"));
        assert!(hrn_leaf.iter().any(|a| a == "--no-session"));
    }

    #[test]
    fn provider_statuslines_injected_when_enabled_and_skipped_for_leaf() {
        let verbatim = Path::new(r"\\?\C:\Users\dev\.cargo\bin\hrn.exe");

        // Claude
        let claude_on = build_claude_settings_json_with_statusline(verbatim, true);
        assert_eq!(claude_on["statusLine"]["type"], "command");
        let claude_cmd = claude_on["statusLine"]["command"]
            .as_str()
            .expect("claude statusline cmd");
        assert_eq!(
            claude_cmd,
            "\"C:/Users/dev/.cargo/bin/hrn.exe\" statusline --driver claude"
        );
        assert!(!claude_cmd.contains('\\'), "{claude_cmd}");

        let claude_off = build_claude_settings_json_with_statusline(verbatim, false);
        assert!(claude_off.get("statusLine").is_none());

        // Codex
        let job = Arc::new(ProcessJob::new().expect("job"));
        let main_role = TabLaunchRole::Main {
            tab_id: "tab_1".to_owned(),
            tab_token: "t1".to_owned(),
            workspace_id: Some("ws_1".to_owned()),
            mux_url: "http://127.0.0.1:9999".to_owned(),
        };
        let codex_ctx = sample_resume_ctx(&job, AgentDriverKind::Codex, Some("sid-42"), main_role);
        let codex_on =
            build_codex_args_with_statusline(&codex_ctx, "sys", false, true).expect("codex on");
        let status_pos = codex_on
            .iter()
            .position(|a| a == CODEX_STATUS_LINE_TOML)
            .expect("codex status_line flag");
        let colors_pos = codex_on
            .iter()
            .position(|a| a == CODEX_STATUS_LINE_COLORS_TOML)
            .expect("codex colors flag");
        let sid_pos = codex_on
            .iter()
            .position(|a| a == "sid-42")
            .expect("codex resume id");
        assert!(status_pos < sid_pos && colors_pos < sid_pos);

        let codex_off =
            build_codex_args_with_statusline(&codex_ctx, "sys", false, false).expect("codex off");
        assert!(!codex_off.iter().any(|a| a.contains("tui.status_line")));

        let codex_leaf =
            build_codex_args_with_statusline(&codex_ctx, "sys", true, true).expect("codex leaf");
        assert!(!codex_leaf.iter().any(|a| a.contains("tui.status_line")));

        // AGY
        let agy_role = TabLaunchRole::Main {
            tab_id: "tab_2".to_owned(),
            tab_token: "t2".to_owned(),
            workspace_id: None,
            mux_url: "http://127.0.0.1:9999".to_owned(),
        };
        let agy_ctx = sample_resume_ctx(&job, AgentDriverKind::Agy, None, agy_role);
        let agy_on = build_agy_args_with_statusline(verbatim, &agy_ctx, false, true).expect("agy");
        let settings_idx = agy_on
            .iter()
            .position(|a| a == "--settings")
            .expect("--settings");
        let parsed: Value =
            serde_json::from_str(&agy_on[settings_idx + 1]).expect("agy settings json");
        assert!(parsed["trustedWorkspaces"].is_array());
        assert_eq!(parsed["statusLine"]["type"], "command");
        assert_eq!(parsed["statusLine"]["enabled"], true);
        assert_eq!(
            parsed["statusLine"]["command"].as_str(),
            Some("\"C:/Users/dev/.cargo/bin/hrn.exe\" statusline --driver agy")
        );

        let agy_off =
            build_agy_args_with_statusline(verbatim, &agy_ctx, false, false).expect("off");
        let parsed_off: Value = serde_json::from_str(&agy_off[1]).expect("agy off json");
        assert!(parsed_off.get("statusLine").is_none());

        let agy_leaf =
            build_agy_args_with_statusline(verbatim, &agy_ctx, true, true).expect("leaf");
        let parsed_leaf: Value = serde_json::from_str(&agy_leaf[1]).expect("agy leaf json");
        assert!(parsed_leaf.get("statusLine").is_none());
    }

    #[test]
    fn auto_approve_flags_and_model_flag_rejection() {
        let job = Arc::new(ProcessJob::new().expect("job"));
        let hrn_exe = Path::new("/bin/hrn");
        let main_role = || TabLaunchRole::Main {
            tab_id: "tab_7".to_owned(),
            tab_token: "t7".to_owned(),
            workspace_id: None,
            mux_url: "http://127.0.0.1:9999".to_owned(),
        };

        // auto_approve = false (default) omits skip-permissions / ask-for-approval.
        let mut agy_ctx = sample_resume_ctx(&job, AgentDriverKind::Agy, None, main_role());
        let agy_off = build_agy_args_with_statusline(hrn_exe, &agy_ctx, false, false).expect("off");
        assert!(
            !agy_off
                .iter()
                .any(|a| a == "--dangerously-skip-permissions")
        );

        // auto_approve = true adds --dangerously-skip-permissions for agy and claude,
        // and --ask-for-approval never for codex (not for leaf subagents).
        agy_ctx.auto_approve = true;
        let agy_on = build_agy_args_with_statusline(hrn_exe, &agy_ctx, false, false).expect("on");
        assert!(agy_on.iter().any(|a| a == "--dangerously-skip-permissions"));
        let agy_leaf =
            build_agy_args_with_statusline(hrn_exe, &agy_ctx, true, false).expect("leaf");
        assert!(
            !agy_leaf
                .iter()
                .any(|a| a == "--dangerously-skip-permissions")
        );

        let mut claude_ctx = sample_resume_ctx(&job, AgentDriverKind::Claude, None, main_role());
        claude_ctx.auto_approve = true;
        let (_, claude_on, _) =
            build_claude_spec(hrn_exe, &claude_ctx, "sys", false).expect("claude on");
        assert!(
            claude_on
                .iter()
                .any(|a| a == "--dangerously-skip-permissions")
        );

        let mut codex_ctx = sample_resume_ctx(&job, AgentDriverKind::Codex, None, main_role());
        codex_ctx.auto_approve = true;
        let codex_on =
            build_codex_args_with_statusline(&codex_ctx, "sys", false, false).expect("codex on");
        assert!(
            codex_on
                .windows(2)
                .any(|w| w[0] == "--ask-for-approval" && w[1] == "never")
        );

        // CLI flags passed as model names must be rejected across all drivers.
        for bad_model in ["--dangerously-skip-permissions", "-m", "  --yolo  "] {
            let mut bad_agy = sample_resume_ctx(&job, AgentDriverKind::Agy, None, main_role());
            bad_agy.model = Some(bad_model.to_owned());
            let err = build_agy_args_with_statusline(hrn_exe, &bad_agy, false, false)
                .expect_err("flag model must fail for agy");
            assert!(err.to_string().contains("auto_approve"), "{err}");

            let mut bad_claude =
                sample_resume_ctx(&job, AgentDriverKind::Claude, None, main_role());
            bad_claude.model = Some(bad_model.to_owned());
            assert!(build_claude_spec(hrn_exe, &bad_claude, "sys", false).is_err());

            let mut bad_codex = sample_resume_ctx(&job, AgentDriverKind::Codex, None, main_role());
            bad_codex.model = Some(bad_model.to_owned());
            assert!(build_codex_args_with_statusline(&bad_codex, "sys", false, false).is_err());

            let mut bad_hrn = sample_resume_ctx(&job, AgentDriverKind::Hrn, None, main_role());
            bad_hrn.model = Some(bad_model.to_owned());
            assert!(build_hrn_spec(hrn_exe, &bad_hrn, "sys", false).is_err());
        }
    }

    #[test]
    fn claude_settings_model_prefers_local_then_project_then_user() {
        let base = std::env::temp_dir().join(format!(
            "hrn-mux-settings-model-{}-{}",
            std::process::id(),
            TEMP_JSON_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let home = base.join("home");
        let cwd = base.join("project");
        std::fs::create_dir_all(home.join(".claude")).expect("home");
        std::fs::create_dir_all(cwd.join(".claude")).expect("cwd");
        assert_eq!(claude_settings_model_in(&cwd, Some(&home), None), None);

        let write = |path: PathBuf, body: &str| std::fs::write(path, body).expect("write");
        write(
            home.join(".claude").join("settings.json"),
            r#"{"model": "opus[1m]"}"#,
        );
        assert_eq!(
            claude_settings_model_in(&cwd, Some(&home), None).as_deref(),
            Some("opus[1m]")
        );
        write(
            cwd.join(".claude").join("settings.json"),
            r#"{"model": "sonnet"}"#,
        );
        assert_eq!(
            claude_settings_model_in(&cwd, Some(&home), None).as_deref(),
            Some("sonnet")
        );
        write(
            cwd.join(".claude").join("settings.local.json"),
            r#"{"model": " haiku "}"#,
        );
        assert_eq!(
            claude_settings_model_in(&cwd, Some(&home), None).as_deref(),
            Some("haiku")
        );
        let cfg = base.join("cfg");
        std::fs::create_dir_all(&cfg).expect("cfg");
        write(cfg.join("settings.json"), r#"{"model": "sonnet[1m]"}"#);
        std::fs::remove_file(cwd.join(".claude").join("settings.local.json")).expect("rm");
        std::fs::remove_file(cwd.join(".claude").join("settings.json")).expect("rm");
        assert_eq!(
            claude_settings_model_in(&cwd, Some(&home), Some(&cfg)).as_deref(),
            Some("sonnet[1m]")
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn user_statusline_detection_respects_global_and_project_overrides() {
        let base = std::env::temp_dir().join(format!(
            "hrn-mux-statusline-detect-{}-{}",
            std::process::id(),
            TEMP_JSON_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let home = base.join("home");
        let cwd = base.join("project");
        std::fs::create_dir_all(&home).expect("home");
        std::fs::create_dir_all(&cwd).expect("cwd");

        // Clean slate: none configured
        assert!(!claude_has_user_statusline_in(&cwd, Some(&home), None));
        assert!(!codex_has_user_statusline_in(&cwd, Some(&home), None));
        assert!(!agy_has_user_statusline_in(&cwd, Some(&home)));

        // Claude null value does not count; real statusLine in home does
        std::fs::create_dir_all(home.join(".claude")).expect("mkdir");
        std::fs::write(
            home.join(".claude").join("settings.json"),
            r#"{"statusLine": null}"#,
        )
        .expect("write");
        assert!(!claude_has_user_statusline_in(&cwd, Some(&home), None));
        std::fs::write(
            home.join(".claude").join("settings.json"),
            r#"{"statusLine": {"type": "command", "command": "custom-sl"}}"#,
        )
        .expect("write");
        assert!(claude_has_user_statusline_in(&cwd, Some(&home), None));

        // Codex TOML [tui] status_line in project overrides
        std::fs::create_dir_all(cwd.join(".codex")).expect("mkdir");
        std::fs::write(
            cwd.join(".codex").join("config.toml"),
            "[tui]\nstatus_line = [\"model-with-reasoning\"]\n",
        )
        .expect("write");
        assert!(codex_has_user_statusline_in(&cwd, Some(&home), None));

        // AGY statusLine in ~/.gemini/antigravity-cli/settings.json (like agy-kit)
        let agy_cfg_dir = home.join(".gemini").join("antigravity-cli");
        std::fs::create_dir_all(&agy_cfg_dir).expect("mkdir");
        std::fs::write(
            agy_cfg_dir.join("settings.json"),
            r#"{"statusLine": {"type": "command", "command": "agy-kit.exe statusline", "enabled": true}}"#,
        )
        .expect("write");
        assert!(agy_has_user_statusline_in(&cwd, Some(&home)));

        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn deleted_suffix_is_stripped_only_when_the_live_file_exists() {
        let dir = std::env::temp_dir().join(format!("hrn-del-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let live = dir.join("hrn");
        std::fs::write(&live, b"x").expect("write");
        let deleted = PathBuf::from(format!("{} (deleted)", live.display()));
        assert_eq!(strip_deleted_suffix(deleted), live);
        let gone = PathBuf::from(format!("{} (deleted)", dir.join("nope").display()));
        assert_eq!(strip_deleted_suffix(gone.clone()), gone);
        assert_eq!(strip_deleted_suffix(live.clone()), live);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn paste_enter_delay_scales_with_lines_and_size_and_caps() {
        assert_eq!(paste_enter_delay_for(""), PASTE_ENTER_DELAY);
        assert_eq!(paste_enter_delay_for("hello"), PASTE_ENTER_DELAY);
        // CRLF counts as one line break, not two.
        assert_eq!(
            paste_enter_delay_for("a\r\nb\r\nc"),
            PASTE_ENTER_DELAY + Duration::from_millis(40)
        );
        let multiline = (0..10)
            .map(|i| format!("line-{i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let delay = paste_enter_delay_for(&multiline);
        assert!(delay > PASTE_ENTER_DELAY);
        assert!(delay < PASTE_ENTER_MAX_DELAY);
        let huge = "x".repeat(64 * 1024);
        assert_eq!(paste_enter_delay_for(&huge), PASTE_ENTER_MAX_DELAY);
    }
}
