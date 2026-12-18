//! Subcommand definitions split out of `cli.rs` to keep every CLI file concise.

use clap::{Args, Subcommand, ValueEnum};
use std::path::PathBuf;

/// `hrn usage <command>`.
#[derive(Debug, Subcommand)]
pub(crate) enum UsageCommand {
    /// Print `<provider>/<account_id>` for every stored subscription account (offline).
    Accounts,
}

/// Arguments of `hrn dry-balance`.
#[derive(Debug, Args)]
pub(crate) struct DryBalanceArgs {
    /// Optional subscription provider to simulate (`claude`, `chatgpt`, or `kimi-code`); omit for all stored.
    pub(crate) provider: Option<String>,
    /// Number of synthetic sessions to distribute through the account pool (default 100).
    #[arg(long, default_value_t = 100, value_name = "N")]
    pub(crate) sessions: usize,
}

/// `hrn worktree <command>`.
#[derive(Debug, Subcommand)]
pub(crate) enum WorktreeCommand {
    /// Create a new git worktree at `<repo>/.harness/wt/<slug>` on branch `agent/<slug>`.
    Add {
        /// Short ASCII slug for the worktree and branch.
        slug: String,
        /// Optional base commit/branch (default: current HEAD).
        #[arg(long)]
        base: Option<String>,
    },
    /// List git worktrees in the current repository.
    List,
    /// Remove a worktree by slug or path.
    Rm {
        /// Worktree slug or path.
        target: String,
        /// Pass `--force` to `git worktree remove`.
        #[arg(long)]
        force: bool,
    },
}

/// `hrn relay <command>`: chat/issue-tracker sidecar relay over read-only daemon `side-query`.
#[derive(Debug, Subcommand)]
pub(crate) enum RelayCommand {
    /// Show configured relay sources, SSE cursors, route counts, and pending drafts.
    Status {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// List pending (or all) `assisted`-mode drafts from the SQLite outbox.
    Drafts {
        /// Include already approved, rejected, and failed drafts.
        #[arg(long)]
        all: bool,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Approve and publish one pending draft (atomic CAS + DLP re-check + `post_reply`).
    Approve {
        /// Draft identifier (`drf_...`).
        id: String,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Edit the response text of one pending draft (re-runs DLP redaction).
    Edit {
        /// Draft identifier (`drf_...`).
        id: String,
        /// Replacement draft answer text.
        #[arg(long, conflicts_with = "stdin")]
        answer: Option<String>,
        /// Read replacement draft answer text from stdin.
        #[arg(long, conflicts_with = "answer")]
        stdin: bool,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Reject one pending draft without publishing.
    Reject {
        /// Draft identifier (`drf_...`).
        id: String,
        /// Optional rejection reason recorded in SQLite.
        #[arg(long)]
        reason: Option<String>,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Run the chat relay sidecar (`--once` drains currently queued events and exits).
    Run {
        /// Process available events once and exit instead of holding SSE streams open.
        #[arg(long)]
        once: bool,
        /// Output machine-readable JSON (used with `--once`).
        #[arg(long)]
        json: bool,
    },
}

/// `hrn remote <command>`.
#[derive(Debug, Subcommand)]
pub(crate) enum RemoteCommand {
    /// Run the loopback daemon ready for SSH-tunneled clients.
    Serve {
        /// Loopback listen address (default `127.0.0.1:0`).
        #[arg(long, default_value = "127.0.0.1:0")]
        listen: String,
    },
    /// Print this machine's persistent daemon host-key fingerprint (`SHA256:...`).
    HostKey,
    /// Print the active daemon `run.json` to stdout (used internally over SSH stdout).
    #[command(hide = true)]
    PrintRunFile,
    /// Pin a remote daemon's `SHA256:...` host-key fingerprint.
    Trust {
        /// Remote host (`host` or `host:ssh_port`).
        host: String,
        /// Daemon fingerprint (`SHA256:<64 hex chars>`).
        fingerprint: String,
    },
    /// List all pinned remote daemon hosts.
    Hosts,
    /// Query a remote host's daemon fingerprint over SSH and pin it locally.
    Setup {
        /// Remote SSH destination (`[user@]host[:ssh_port]`).
        host: String,
    },
    /// Diagnose SSH connectivity, remote `hrn`, trust pin, and daemon status.
    Doctor {
        /// Remote SSH destination (`[user@]host[:ssh_port]`).
        host: String,
    },
    /// Remove a host from the local trust store.
    Forget {
        /// Remote host (`host` or `host:ssh_port`).
        host: String,
    },
    /// Serve the phone PWA for daemon tabs in the foreground, on TCP or behind a proxy socket.
    #[command(visible_alias = "web")]
    Pair {
        /// Role for the phone: `control` (default) or `view`.
        #[arg(long, value_parser = ["view", "control"], conflicts_with_all = ["control", "view"])]
        role: Option<String>,
        /// Pair with full interactive control (default unless `--view` is set).
        #[arg(long, conflicts_with = "view")]
        control: bool,
        /// Pair in read-only monitoring mode (cannot send prompts, approve tools, or interrupt).
        #[arg(long, visible_alias = "read-only")]
        view: bool,
        /// Run the older foreground bearer server on this address (`0.0.0.0:0` for
        /// LAN/Tailscale) instead of pairing through the daemon.
        #[arg(long)]
        bind: Option<String>,
        /// Optional fixed TCP port (overrides the port in `--bind`).
        #[arg(long)]
        port: Option<u16>,
        /// Public base URL (e.g. Tailscale Serve or Cloudflare Tunnel URL) embedded in the QR code.
        #[arg(long, value_name = "URL")]
        public_url: Option<String>,
        /// Pairing QR code lifetime in minutes (default 10).
        #[arg(long, default_value_t = 10)]
        ttl_mins: u64,
        /// Serve on a Unix socket (mode 0660) instead of TCP, for a local reverse proxy.
        #[arg(long, value_name = "PATH", conflicts_with = "port")]
        listen_unix: Option<std::path::PathBuf>,
        /// Write each pairing URL to this file (mode 0600); `SIGUSR1` mints a new code.
        #[arg(long, value_name = "PATH")]
        pair_file: Option<std::path::PathBuf>,
        /// With `--listen-unix`: trust `HEADER=user[,user]` set by the authenticating proxy and
        /// give those users a control session without pairing.
        #[arg(long, value_name = "HEADER=USERS", requires = "listen_unix")]
        trust_user_header: Option<String>,
        /// Lifetime in minutes of sessions minted from the trusted proxy header.
        #[arg(long, default_value_t = 480)]
        proxy_session_mins: u64,
    },
}

/// `hrn mcp <command>`.
#[derive(Debug, Subcommand)]
pub(crate) enum McpCommand {
    /// List all configured and auto-discovered MCP servers.
    List,
    /// Connect to one or all enabled MCP servers, measure latency, and list tools.
    Ping {
        /// Optional server name to test (default: all enabled servers).
        server: Option<String>,
    },
    /// Run `hrn` as a strict stdio MCP JSON-RPC 2.0 server.
    Serve {
        /// Server profile (`default` or `agy`).
        #[arg(long, default_value = "default")]
        profile: String,
    },
}

/// Arguments of `hrn share`.
#[cfg(feature = "collab")]
#[derive(Debug, Args)]
pub(crate) struct ShareArgs {
    /// Session id or unique id prefix (omit to share the latest session in cwd).
    pub(crate) session: Option<String>,
    /// Skip automatic secret redaction before sealing and uploading.
    #[arg(long)]
    pub(crate) no_redact: bool,
}

/// Arguments of `hrn join`.
#[cfg(feature = "collab")]
#[derive(Debug, Args)]
pub(crate) struct JoinArgs {
    /// Collab room link (`<relay>/r/<room>#<key>[.<write_token>]` or `<room>.<key>[.<write_token>]`).
    pub(crate) link: String,
    /// Optional display name shown in `[guest:<name>]` badges on the host.
    #[arg(long)]
    pub(crate) name: Option<String>,
}

/// Arguments of `hrn gc [--apply]`.
#[derive(Debug, Default, Args)]
pub(crate) struct GcArgs {
    /// Apply deletions, orphan artifact pruning, stale lock removal, and VACUUM (default is dry-run).
    #[arg(long)]
    pub(crate) apply: bool,
}

/// External session transcript source for `hrn sessions import`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum ImportSourceArg {
    /// Claude Code (`~/.claude`).
    Claude,
    /// Codex CLI (`~/.codex`).
    Codex,
}

/// Arguments of `hrn sessions import <claude|codex>`.
#[derive(Debug, Args)]
pub(crate) struct ImportArgs {
    /// Source harness (`claude` or `codex`).
    #[arg(value_enum)]
    pub(crate) source: ImportSourceArg,
    /// Import the most recently updated session from the source.
    #[arg(long, conflicts_with = "id")]
    pub(crate) latest: bool,
    /// Source session id or unique prefix to import.
    #[arg(long, value_name = "SOURCE_ID", conflicts_with = "latest")]
    pub(crate) id: Option<String>,
    /// Override source root directory (defaults to `~/.claude` or `~/.codex`).
    #[arg(long, value_name = "PATH")]
    pub(crate) dir: Option<PathBuf>,
}

/// Arguments of `hrn sessions export`.
#[derive(Debug, Args)]
pub(crate) struct ExportArgs {
    /// Session id or unique id prefix (see `hrn sessions`).
    pub(crate) session: String,
    /// File to write, `-` for stdout (default: `hrn-session-<id>.<ext>` in the current directory).
    #[arg(short, long, value_name = "PATH")]
    pub(crate) output: Option<PathBuf>,
    /// Format (default: by the file extension, else markdown).
    #[arg(long, value_enum)]
    pub(crate) format: Option<ExportFormat>,
}

/// Session export formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum ExportFormat {
    /// Markdown.
    Md,
    /// One self-contained html file.
    Html,
}

/// Arguments of `hrn commit [--yes] [--dry-run] [--changelog] [--session <id>]`.
#[derive(Debug, Default, Args)]
pub(crate) struct CommitArgs {
    /// Stage attributed hunks and commit without prompting for confirmation.
    #[arg(long, short = 'y')]
    pub(crate) yes: bool,
    /// Preview attributed files/hunks and generated commit message without staging or committing.
    #[arg(long)]
    pub(crate) dry_run: bool,
    /// Also add a changelog bullet under `[Unreleased]` in `CHANGELOG.md` if present.
    #[arg(long)]
    pub(crate) changelog: bool,
    /// Session id or unique prefix whose edits to attribute (default: latest session in cwd).
    #[arg(long, value_name = "SESSION")]
    pub(crate) session: Option<String>,
}

/// Arguments of `hrn git [revision]`.
#[derive(Debug, Default, Args)]
pub(crate) struct GitArgs {
    /// Optional git revision to inspect in read-only mode (e.g. `HEAD`, `HEAD~1`).
    pub(crate) revision: Option<String>,
}

/// Arguments of `hrn update [--check] [--canary|--stable]`.
#[derive(Debug, Default, Args)]
pub(crate) struct UpdateArgs {
    /// Check for a newer release without downloading or replacing binaries.
    #[arg(long)]
    pub(crate) check: bool,
    /// Query the prerelease/canary release channel.
    #[arg(long, conflicts_with = "stable")]
    pub(crate) canary: bool,
    /// Query the stable release channel.
    #[arg(long, conflicts_with = "canary")]
    pub(crate) stable: bool,
}

/// Target shell for `hrn completions <shell>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum CompletionShell {
    /// Bash shell.
    Bash,
    /// Z shell.
    Zsh,
    /// Fish shell.
    Fish,
    /// PowerShell (`pwsh` / Windows PowerShell).
    Powershell,
}

/// `hrn mux <command>`: control the multi-agent `ConPTY` multiplexer daemon.
#[derive(Debug, Subcommand)]
pub(crate) enum MuxCommand {
    /// Manage project workspaces that group terminals and agent tabs.
    #[command(visible_alias = "workspace")]
    Ws {
        #[command(subcommand)]
        command: MuxWorkspaceCommand,
    },
    /// List active top-level mux tabs and their subagent counts.
    Ls {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Spawn a new top-level tab (`claude`, `codex`, `agy`, `hrn`, or `shell`).
    New(Box<MuxNewArgs>),
    /// Rename an existing tab (`1`, `tab_1`, or title).
    Rename {
        /// Tab index, id, `conductor`, or unique prefix.
        tab: String,
        /// New tab title.
        title: String,
    },
    /// Send a prompt to an existing tab (`#0`/`conductor`, `1`, `tab_1`, or title).
    Send {
        /// Tab index, id, `conductor`, or unique prefix.
        tab: String,
        /// Prompt text to submit.
        prompt: String,
        /// Wake the calling Director/Sub-director when this turn finishes or the tab exits
        /// (enabled by default when invoked from a Director or Sub-director).
        #[arg(long, conflicts_with = "no_notify")]
        notify: bool,
        /// Do not register an automatic wakeup notification for this turn.
        #[arg(long, conflicts_with = "notify")]
        no_notify: bool,
        /// On a busy structured tab, interrupt the running turn and send this prompt next
        /// (otherwise it waits behind the turn and any earlier queued prompts).
        #[arg(long)]
        steer: bool,
    },
    /// Sleep at 0 API tokens until one or more tabs finish their turn, change state, or exit.
    Wait {
        /// Target tab selectors (`1`, `tab_1`, or title). Empty = all L1 sessions in scope.
        #[arg(value_name = "TAB")]
        tabs: Vec<String>,
        /// Wake as soon as any single target tab matches (default: wait for all targets).
        #[arg(long)]
        any: bool,
        /// Wait condition: `idle` (default), `exit`, or `change`.
        #[arg(long, value_name = "MODE")]
        on: Option<String>,
        /// Maximum seconds to sleep before returning with `timed_out = true` (default: 300).
        #[arg(long, value_name = "SECS")]
        timeout: Option<u64>,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Capture the current virtual terminal screen of a tab.
    Screen {
        /// Tab index, id, `conductor`, or unique prefix.
        tab: String,
        /// Emit ANSI SGR escape sequences instead of plain text.
        #[arg(long)]
        ansi: bool,
    },
    /// Run a strictly read-only side-query against a tab's live snapshot without interrupting it.
    Ask(Box<MuxAskArgs>),
    /// Close a tab and terminate its entire `ProcessJob` tree.
    Close {
        /// Tab index, id, `conductor`, or unique prefix.
        tab: String,
    },
    /// Restart one tab or a filtered group of tabs in place (resumes saved CLI sessions by default).
    Restart(Box<MuxRestartArgs>),
    /// Close all exited or errored non-orchestrator sessions in scope.
    Prune {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Spawn, resume, or restart the L3 Global Director (Tab `#0`, `HRN_HUB_ADMIN=1`, all workspaces).
    #[command(visible_alias = "conductor")]
    Director(Box<MuxDirectorArgs>),
    /// Spawn, resume, or restart a workspace-scoped L2 Sub-director (`HRN_WS_TOKEN`, isolated to one workspace).
    #[command(visible_aliases = ["sub-director", "sd"])]
    Subdirector(Box<MuxSubdirectorArgs>),
    /// Inspect or update the persistent `[mux]` daemon configuration.
    Config(Box<MuxConfigArgs>),
    /// Gracefully shut down the local `hrn` daemon and all active tabs.
    Stop,
}

/// Arguments of `hrn mux ask <tab> "<question>"`.
#[derive(Debug, Default, Args)]
pub(crate) struct MuxAskArgs {
    /// Target tab selector (`0`, `#0`, `director`, `1`, `tab_1`, or title).
    pub(crate) tab: String,
    /// Question to ask against the tab's read-only snapshot.
    pub(crate) question: String,
    /// Optional `SKILL.md` name discovered in the tab's workspace to load into the query.
    #[arg(long, value_name = "NAME")]
    pub(crate) skill: Option<String>,
    /// Optional thread digest providing external context.
    #[arg(long, value_name = "TEXT")]
    pub(crate) digest: Option<String>,
    /// Optional cap on local read-only tool calls (default: `0` = pure completion, no tools).
    #[arg(long, value_name = "N")]
    pub(crate) max_tool_calls: Option<usize>,
    /// Optional provider or model alias override for the isolated side-runner.
    #[arg(long, value_name = "PROVIDER")]
    pub(crate) provider: Option<String>,
    /// Output machine-readable JSON (`SideQueryResponse`).
    #[arg(long)]
    pub(crate) json: bool,
}

/// Arguments of `hrn mux new`.
#[derive(Debug, Default, Args)]
pub(crate) struct MuxNewArgs {
    /// Optional positional driver alias (`claude`, `codex`, `agy`, `hrn`, `shell`).
    #[arg(value_name = "DRIVER")]
    pub(crate) driver_pos: Option<String>,
    /// Driver (`claude`, `codex`, `agy`, `hrn`, `shell`).
    #[arg(long)]
    pub(crate) driver: Option<String>,
    /// Working directory for the tab (default: workspace dir or current directory).
    #[arg(long, value_name = "DIR")]
    pub(crate) cwd: Option<PathBuf>,
    /// Target workspace id, index, or name (default: match/create by `cwd`).
    #[arg(long, value_name = "WS")]
    pub(crate) workspace: Option<String>,
    /// Optional tab title.
    #[arg(long)]
    pub(crate) title: Option<String>,
    /// Optional model alias or override passed to the agent CLI.
    #[arg(long)]
    pub(crate) model: Option<String>,
    /// Optional transport override (`auto`, `pty`, or `structured`).
    #[arg(long, value_name = "MODE")]
    pub(crate) transport: Option<String>,
    /// Optional native CLI session/conversation ID to resume (`--resume` / `codex resume`).
    #[arg(long, value_name = "SESSION_ID")]
    pub(crate) resume: Option<String>,
    /// Optional initial prompt submitted once the tab is ready.
    #[arg(long)]
    pub(crate) prompt: Option<String>,
    /// Wake the calling Director/Sub-director automatically when this session finishes or exits
    /// (enabled by default when invoked from a Director or Sub-director).
    #[arg(long, conflicts_with = "no_notify")]
    pub(crate) notify: bool,
    /// Do not register an automatic wakeup notification on the calling orchestrator.
    #[arg(long, conflicts_with = "notify")]
    pub(crate) no_notify: bool,
    /// Output machine-readable JSON.
    #[arg(long)]
    pub(crate) json: bool,
}

/// Arguments of `hrn mux restart`.
#[expect(
    clippy::struct_excessive_bools,
    reason = "MuxRestartArgs mirrors independent CLI filter/output flags"
)]
#[derive(Debug, Default, Args)]
pub(crate) struct MuxRestartArgs {
    /// Target tab selector (`0`, `#0`, `director`, `subdirector`, `1`, `tab_1`, or title).
    #[arg(value_name = "TAB")]
    pub(crate) tab: Option<String>,
    /// Filter by driver in bulk mode, or override the driver when restarting a single `TAB`.
    #[arg(long)]
    pub(crate) driver: Option<String>,
    /// Filter by workspace id, index, or name (bulk mode).
    #[arg(long, value_name = "WS", conflicts_with = "tab")]
    pub(crate) workspace: Option<String>,
    /// Restart only tabs currently in `Exited` or `Error` state (bulk mode).
    #[arg(long, conflicts_with = "tab")]
    pub(crate) exited: bool,
    /// Restart all eligible tabs in scope (bulk mode).
    #[arg(long, conflicts_with = "tab")]
    pub(crate) all: bool,
    /// Start a clean session instead of resuming the saved `cli_session_id`.
    #[arg(long, conflicts_with = "resume")]
    pub(crate) fresh: bool,
    /// Explicit native CLI session/conversation ID to resume (single-tab mode).
    #[arg(
        long,
        value_name = "SESSION_ID",
        requires = "tab",
        conflicts_with = "fresh"
    )]
    pub(crate) resume: Option<String>,
    /// Optional model alias or override (single-tab mode).
    #[arg(long, requires = "tab")]
    pub(crate) model: Option<String>,
    /// Output machine-readable JSON.
    #[arg(long)]
    pub(crate) json: bool,
}

/// Arguments of `hrn mux director`.
#[derive(Debug, Default, Args)]
pub(crate) struct MuxDirectorArgs {
    /// Agent driver override (`hrn`, `claude`, `codex`, `agy`); defaults to `[mux.director].driver`.
    #[arg(long)]
    pub(crate) driver: Option<String>,
    /// Working directory for the Global Director (default: last Director cwd or current directory).
    #[arg(long, value_name = "DIR")]
    pub(crate) cwd: Option<PathBuf>,
    /// Optional model alias or override (defaults to `[mux.director].model`).
    #[arg(long)]
    pub(crate) model: Option<String>,
    /// Explicit native CLI session/conversation ID to resume.
    #[arg(long, value_name = "SESSION_ID", conflicts_with = "fresh")]
    pub(crate) resume: Option<String>,
    /// Start a fresh Director session instead of auto-resuming the last saved one.
    #[arg(long, conflicts_with = "resume")]
    pub(crate) fresh: bool,
    /// Force an in-place restart even if the Director is already running.
    #[arg(long)]
    pub(crate) restart: bool,
    /// Optional initial prompt for the Director.
    #[arg(long)]
    pub(crate) prompt: Option<String>,
    /// Output machine-readable JSON.
    #[arg(long)]
    pub(crate) json: bool,
}

/// Arguments of `hrn mux subdirector`.
#[derive(Debug, Default, Args)]
pub(crate) struct MuxSubdirectorArgs {
    /// Target workspace id, index, or name (default: match/create by `--cwd` or current dir).
    #[arg(long, value_name = "WS")]
    pub(crate) workspace: Option<String>,
    /// Working directory if creating/matching a workspace (default: workspace dir or cwd).
    #[arg(long, value_name = "DIR")]
    pub(crate) cwd: Option<PathBuf>,
    /// Agent driver override (`hrn`, `claude`, `codex`, `agy`); defaults to `[mux.subdirector].driver`.
    #[arg(long)]
    pub(crate) driver: Option<String>,
    /// Optional model alias or override (defaults to `[mux.subdirector].model`).
    #[arg(long)]
    pub(crate) model: Option<String>,
    /// Explicit native CLI session/conversation ID to resume.
    #[arg(long, value_name = "SESSION_ID", conflicts_with = "fresh")]
    pub(crate) resume: Option<String>,
    /// Start a fresh Sub-director session instead of auto-resuming the last saved one.
    #[arg(long, conflicts_with = "resume")]
    pub(crate) fresh: bool,
    /// Force an in-place restart even if the Sub-director is already running.
    #[arg(long)]
    pub(crate) restart: bool,
    /// Optional initial prompt for the Sub-director.
    #[arg(long)]
    pub(crate) prompt: Option<String>,
    /// Output machine-readable JSON.
    #[arg(long)]
    pub(crate) json: bool,
}

/// Arguments of `hrn mux config`.
#[derive(Debug, Default, Args)]
pub(crate) struct MuxConfigArgs {
    /// Output machine-readable JSON.
    #[arg(long)]
    pub(crate) json: bool,
    /// Landing view on bare `hrn` (`monitor`, `director`, or `last_session`).
    #[arg(long)]
    pub(crate) startup: Option<String>,
    /// Default agent driver for the Global Director (`hrn`, `claude`, `codex`, `agy`).
    #[arg(long)]
    pub(crate) director_driver: Option<String>,
    /// Optional model override for the Global Director (pass `""` to clear).
    #[arg(long)]
    pub(crate) director_model: Option<String>,
    /// Auto-start the Global Director when the daemon boots (`true`/`false`).
    #[arg(long)]
    pub(crate) director_auto_start: Option<bool>,
    /// Default agent driver for workspace Sub-directors (`hrn`, `claude`, `codex`, `agy`).
    #[arg(long)]
    pub(crate) subdirector_driver: Option<String>,
    /// Optional model override for workspace Sub-directors (pass `""` to clear).
    #[arg(long)]
    pub(crate) subdirector_model: Option<String>,
    /// Auto-start a Sub-director for each workspace when the daemon boots (`true`/`false`).
    #[arg(long)]
    pub(crate) subdirector_auto_start: Option<bool>,
    /// Default agent driver for new Main Agent sessions (`hrn`, `claude`, `codex`, `agy`, `shell`).
    #[arg(long)]
    pub(crate) default_driver: Option<String>,
    /// Persist workspace definitions across daemon restarts (`true`/`false`).
    #[arg(long)]
    pub(crate) persist_workspaces: Option<bool>,
    /// Persist open tabs and resume CLI sessions across daemon restarts (`true`/`false`).
    #[arg(long)]
    pub(crate) persist_sessions: Option<bool>,
    /// Maximum concurrent L1 sessions per workspace (`0` = unlimited, default `8`).
    #[arg(long, value_name = "N")]
    pub(crate) max_tabs_per_workspace: Option<usize>,
    /// Maximum total tabs across the daemon (`0` = unlimited, default `24`).
    #[arg(long, value_name = "N")]
    pub(crate) max_total_tabs: Option<usize>,
    /// Automatically wake idle Directors / Sub-directors when delegated sessions finish or exit (`true`/`false`).
    #[arg(long)]
    pub(crate) orchestrator_notify: Option<bool>,
    /// Maximum daemon wakeup deliveries per orchestrator tab per rolling hour (`0` = unlimited, default `30`).
    #[arg(long, value_name = "N")]
    pub(crate) notify_max_per_hour: Option<usize>,
    /// Terminal bell when an agent finishes a turn or waits on input (`off`, `background`, `all`).
    #[arg(long, value_name = "MODE")]
    pub(crate) notify_sound: Option<hrn_edge_ipc::NotifySound>,
}

/// `hrn mux ws <command>`: create, list, rename, and close project workspaces.
#[derive(Debug, Subcommand)]
pub(crate) enum MuxWorkspaceCommand {
    /// List workspaces, their git branch, and active tab counts.
    Ls {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Create a new workspace bound to a directory (default: current directory).
    New {
        /// Directory for the workspace (default: current directory).
        #[arg(value_name = "DIR")]
        cwd: Option<PathBuf>,
        /// Display name for the workspace (default: directory name).
        #[arg(long)]
        name: Option<String>,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Rename an existing workspace.
    Rename {
        /// Workspace index, id (`ws_1`), or unique name.
        workspace: String,
        /// New display name.
        name: String,
    },
    /// Close a workspace and terminate all of its tabs.
    Close {
        /// Workspace index, id (`ws_1`), or unique name.
        workspace: String,
    },
}

/// `hrn sub <command>`: flat (`depth = 1`) leaf subagents scoped horizontally to the calling tab.
#[derive(Debug, Subcommand)]
pub(crate) enum SubCommand {
    /// List leaf subagents owned by the current tab.
    List {
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Spawn a single flat leaf subagent (Tier A `hrn` in-process or Tier C cross-family `ConPTY`).
    Spawn(Box<SubSpawnArgs>),
    /// Spawn a parallel batch of leaf subagents from a JSON array.
    Batch {
        /// Inline JSON array of subagent items (`[{"role":"scout","prompt":"..."}]`).
        #[arg(long = "json", value_name = "JSON", conflicts_with = "file")]
        json_spec: Option<String>,
        /// Path to a JSON file containing the batch array.
        #[arg(long, value_name = "PATH", conflicts_with = "json_spec")]
        file: Option<PathBuf>,
        /// Wait for all items in the batch to finish before returning.
        #[arg(long)]
        wait: bool,
        /// Wait timeout in seconds (when `--wait` is set).
        #[arg(long)]
        timeout_secs: Option<u64>,
        /// Output machine-readable JSON results.
        #[arg(long = "output-json")]
        json: bool,
    },
    /// Block until the specified (or all) leaf subagents in this tab finish.
    Wait {
        /// Optional subagent ids to wait for (omit to wait for all in this tab).
        #[arg(value_name = "ID")]
        ids: Vec<String>,
        /// Wait timeout in seconds.
        #[arg(long)]
        timeout_secs: Option<u64>,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Fetch the final summary and markdown artifact of one leaf subagent.
    #[command(visible_alias = "show")]
    Result {
        /// Leaf subagent identifier (e.g. `sub_01`).
        id: String,
        /// Output machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
}

/// Arguments of `hrn sub spawn`.
#[expect(
    clippy::struct_excessive_bools,
    reason = "SubSpawnArgs mirrors independent CLI spawn flags"
)]
#[derive(Debug, Default, Args)]
pub(crate) struct SubSpawnArgs {
    /// Role profile (`scout`, `implementer`, `reviewer`, `codex`, `claude`, `agy`, ...).
    #[arg(long)]
    pub(crate) role: String,
    /// Task prompt for the leaf subagent.
    #[arg(long)]
    pub(crate) prompt: String,
    /// Explicit runtime override (`hrn`, `claude`, `codex`, `agy`).
    #[arg(long)]
    pub(crate) runtime: Option<String>,
    /// Optional model override.
    #[arg(long)]
    pub(crate) model: Option<String>,
    /// Spawn inside an isolated git worktree (`<repo>/.harness/wt/...`).
    #[arg(long)]
    pub(crate) worktree: bool,
    /// Restrict leaf to read-only tools / sandbox.
    #[arg(long)]
    pub(crate) read_only: bool,
    /// Verification command(s) pinned to the worker and run authoritatively before apply/commit.
    #[arg(long = "check", value_name = "CMD")]
    pub(crate) checks: Vec<String>,
    /// Apply the captured worktree patch back into the parent working tree when checks pass.
    #[arg(long)]
    pub(crate) apply: bool,
    /// Allowed workspace-relative path globs or prefixes for edits (forces worktree isolation).
    #[arg(long = "allow-path", value_name = "GLOB")]
    pub(crate) allowed_paths: Vec<String>,
    /// Denied workspace-relative path globs or prefixes for edits (forces worktree isolation).
    #[arg(long = "deny-path", value_name = "GLOB")]
    pub(crate) denied_paths: Vec<String>,
    /// Explicit tool allowlist for Tier A leaves.
    #[arg(long = "allow-tool", value_name = "TOOL")]
    pub(crate) allow_tools: Vec<String>,
    /// Explicit tool denylist for Tier A leaves.
    #[arg(long = "deny-tool", value_name = "TOOL")]
    pub(crate) deny_tools: Vec<String>,
    /// Optional step budget override for Tier A leaves.
    #[arg(long, value_name = "N")]
    pub(crate) max_steps: Option<usize>,
    /// Block until the spawned leaf completes.
    #[arg(long)]
    pub(crate) wait: bool,
    /// Wait timeout in seconds (when `--wait` is set).
    #[arg(long)]
    pub(crate) timeout_secs: Option<u64>,
    /// Output machine-readable JSON.
    #[arg(long)]
    pub(crate) json: bool,
}
