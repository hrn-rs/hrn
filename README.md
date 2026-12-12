# `hrn`

[![CI](https://github.com/hrn-rs/hrn/actions/workflows/ci.yml/badge.svg)](https://github.com/hrn-rs/hrn/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Rust 1.97+ (Edition 2024)](https://img.shields.io/badge/rust-1.97%2B%20%282024%29-orange.svg)](Cargo.toml)

**Multi-agent terminal multiplexer (ConPTY) and modular Rust coding harness for Claude Code, Codex, AGY, and native LLM loops.**

`hrn` combines a Windows-first Rust terminal multiplexer (`hrn-mux`) with a standalone modular agent runtime (`hrn chat` / `hrn exec`). In `hrn-mux`, subscription CLIs (`claude`, `codex`, `agy`) run through their official interactive binaries inside live ConPTY panes (preserving vendor prompt caches and native UX), while high-volume API/local workloads and flat subagent fan-out run in an in-process Rust loop.

---

## Core Modes

| Command | Mode | What It Does |
| --- | --- | --- |
| `hrn` | **`hrn-mux` (default)** | Starts or attaches to the background daemon and opens the multi-workspace ConPTY multiplexer + Monitor Dashboard |
| `hrn chat` | **Standalone TUI** | Scrollback-native inline Ratatui coding session backed directly by `hrn`'s multi-provider LLM runtime |
| `hrn exec "<prompt>"` | **Headless / CI** | Non-interactive single-shot or `--goal` agent run (`text` or line-delimited `json` on stdout) |

> Inside an `hrn-mux` shell pane, bare `hrn` automatically falls back to `hrn chat` so you never nest multiplexers accidentally.

---

## `hrn-mux`: Multi-Agent ConPTY Multiplexer

`hrn-mux` supervises heterogeneous coding CLIs behind one unified TUI, loopback HTTP+WS daemon, and CLI control plane.

```mermaid
flowchart TD
    TUI["hrn TUI / Monitor Dashboard (auto-reconnect)"]
    Daemon["hrn daemon (Loopback HTTP + WS · Hook Sink · Session Store)"]
    L3["L3 · Director (#0 · HRN_HUB_ADMIN=1)"]

    subgraph WS1 ["Workspace A (e.g. backend)"]
        L2A["L2 · Sub-director (HRN_WS_TOKEN · workspace-scoped)"]
        L1A["L1 · Session Tab: claude / codex / agy / hrn (HRN_TAB_TOKEN)"]
        L0A["L0 · Flat Leaf Subagents (depth=1 · HRN_SUB_LEAF=1 · no recursion)"]
        L2A --> L1A
        L1A --> L0A
    end

    subgraph WS2 ["Workspace B (e.g. frontend)"]
        L2B["L2 · Sub-director (HRN_WS_TOKEN · workspace-scoped)"]
        L1B["L1 · Session Tab: claude / codex / agy / hrn (HRN_TAB_TOKEN)"]
        L2B --> L1B
    end

    TUI <--> Daemon
    Daemon --> L3
    Daemon --> WS1
    Daemon --> WS2
    L3 -. "cross-workspace dispatch" .-> WS1
    L3 -. "cross-workspace dispatch" .-> WS2
```

### Highlights

- **4-tier hierarchy & token isolation:**
  - **L3 Global Director (`#0`):** optional cross-workspace coordinator (`HRN_HUB_ADMIN=1`).
  - **L2 Workspace Sub-directors:** strictly scoped to one workspace (`HRN_WS_TOKEN`; cannot see or touch sibling workspaces).
  - **L1 Project Sessions:** isolated per-tab `Win32 Job Object` / process group (`HRN_TAB_TOKEN`, zero orphans on close).
  - **L0 Flat Leaf Subagents (`depth = 1`):** `hrn sub batch|spawn|wait|result` (alias `show`) fans out Tier A (`hrn NativeLoop`), Tier B (native CLI subagents, passively tracked), or Tier C (child ConPTY panes across CLI families) while hard-blocking nested recursion (`HRN_SUB_LEAF=1`, stripped spawn tokens, disallowed subagent tools, and worktree salvage on tab close).
- **Per-tab `hrn tool` loopback bridge:**
  - Exposes `hrn`'s read-only workspace tools (`read`, `grep`, `glob`, `find`, `ast_*`, `lsp_*`, `web_*`) plus `check` (compacted test/lint runner) to external CLI tabs over a per-tab authenticated loopback socket (`HRN_TOOL_SOCK`) without adding MCP schema bloat. Read-only leaves receive read-only tools only.
- **Verified native CLI drivers (`claude`, `codex`, `agy`, `hrn`, `shell`):**
  - Dual-channel supervision: live interactive ConPTY (`portable-pty` + headless `vt100` screen buffer with touchpad/RDP scrollback; hold `Shift+drag` in TUI to select/copy terminal text) paired with a fast synchronous loopback hook sink (`hrn hook-sink`) and read-only JSONL transcript tailing.
  - Zero user config mutation: ephemeral per-tab `--settings` for Claude/AGY and refcounted RAII merge/restore guards for shared hook files.
  - Native Windows `codex.exe` auto-discovery (bypassing `codex.cmd` wrappers) and `codex queue` Turn 2+ injection.
- **Zero-token coordination:**
  - `hrn mux wait` sleeps at **0 API tokens** until target tabs finish their turn, change state, or exit.
  - **Director Wakeup Inbox:** coalesced, debounced turn-completion notifications wake idle orchestrators automatically while respecting human takeover, subagent-aware turn confirmation, and hourly rate budgets.
- **Persistent workspaces, sessions & auto-reconnect:**
  - Open workspaces (`[[mux.workspaces]]` in `config.toml` with stable `ws_<slug>` IDs) and live tabs (`mux-sessions.json` with validated native `cli_session_id` / transcripts) restore across daemon restarts via each CLI's native `--resume` flag.
  - Attached TUI clients detect `run.json` swaps and reconnect automatically without dropping the terminal.
- **Per-provider native CLI statuslines (`hrn statusline`):**
  - Injects a fast (~11 ms), Tokyo Night 256-color single-line statusline into `claude`, `codex`, and `agy` tabs without editing global CLI configs:
    ```text
    Claude Opus (1M) | ctx 22% (44.8k/200k) | main | 5h 82% (2h15m) 7d 65% (3d4h)
    ```
  - Reads `.git/HEAD` directly (including worktree `gitdir:` pointers, zero git subprocesses), adapts across 4 width tiers with ANSI-safe truncation, skips leaf subagents, respects `HRN_NO_STATUSLINE=1`, and **never overrides** an existing user statusline (such as `agy-kit` or custom `~/.claude/settings.json` / `~/.codex/config.toml` configs).

### Common `hrn mux`, `hrn sub`, & `hrn tool` Commands

```bash
# Workspaces & tabs
hrn mux ws ls                                     # List workspaces & git branches
hrn mux ws new /path/to/repo --name api           # Register a workspace
hrn mux ls                                        # List live tabs & subagent counts
hrn mux new --driver claude --cwd /path/to/repo   # Spawn a native CLI tab
hrn mux send tab_2 "Run the test suite"           # Deliver a prompt (bracketed-paste safe)
hrn mux wait tab_2 tab_3 --on idle                # Block at 0 tokens until tabs settle
hrn mux screen tab_2                              # Snapshot a tab's virtual terminal screen
hrn mux director                                  # Start, resume, or inspect L3 Global Director (#0)
hrn mux subdirector --workspace ws_api            # Start, resume, or inspect L2 Sub-director
hrn mux restart --driver agy                      # Restart/resume one tab or a driver/workspace group
hrn mux config                                    # Inspect or update [mux] daemon settings
hrn mux stop                                      # Gracefully save sessions & stop daemon

# Flat (depth=1) leaf subagents from inside any tab
hrn sub spawn --role scout --prompt "Map all auth entry points" --wait
hrn sub spawn --role implementer --worktree --check "cargo test" --apply --prompt "..." --wait
hrn sub batch --wait --file tasks.json            # Fan out heterogeneous leaves in one turn
hrn sub show sub_01                               # Alias for `hrn sub result sub_01`

# Daemon-bridged workspace tools inside any hrn-mux tab (zero MCP overhead)
hrn tool                                          # List tools allowed in this tab
hrn tool check "cargo test -p hrn-kernel"         # Compact PASS/FAIL diagnostic runner
```

For empirical Windows ConPTY benchmarks, driver contracts, and teardown guarantees, see [docs/HRN_MUX_SPEC.md](docs/HRN_MUX_SPEC.md).

---

## Standalone Harness (`hrn chat` & `hrn exec`)

For a single-binary coding agent with low RAM (~25-30 MB) and no external CLI dependency:

- **Multi-provider LLM routing & auth:** Anthropic Messages (prompt caching), OpenAI `/responses`, OpenAI-compatible `/chat/completions`, official Gemini Developer API, generic RFC 8252 PKCE OAuth2 (`hrn login <provider>`), built-in `<provider>/<id>` catalog (`models.yml`), semantic roles (`default`, `fast`, `plan`, `reviewer`), model preset bundles, fallback chains, and local Ollama discovery. Optional subscription login flows (`hrn login claude`, `hrn login chatgpt`, `hrn login kimi-code`) are also available for standalone mode; for subscription accounts, running official CLIs inside `hrn-mux` is recommended (check each provider's Terms of Service before using third-party OAuth clients). Guardrails refuse harvesting third-party CLI secret files and block consumer Google Gemini CLI / Antigravity OAuth client IDs.
- **Scrollback-native Ratatui TUI:** Runs inline without taking over the alternate screen; supports themes, custom keybindings, clipboard image tray with inline previews, SQLite session DAG navigation (`/tree`, `/fork`), `/plan` mode, `/btw` side queries, live mid-turn steering, instant cancel, passive post-turn `/advisor` reviews, HTML `ask` forms, hashline `edit`, compacted `check`, and background PTY/subagent jobs (`proc://`, `agent://`).
- **Layered discovery & extensibility:** Auto-discovers agents, `skills/*/SKILL.md`, `rules/*.md|.mdc`, custom slash commands (`commands/*.md`), hooks, custom tools, `models.yml`, and `mcp.json` across `~/.harness/`, `.harness/`, and compatibility directories (`.claude/`, `.codex/`, `.agents/`, `.cursor/`).
- **Native MCP client & strict stdio server:** Cached server tool discovery, token-budgeted deferred loading via `tool_search`, and `hrn mcp serve` exposing `run_agent`, `spawn_agent`, `wait_agent`, `cancel_job`, and `list_jobs` under mechanical `ScopePolicy` / `ScopeGuardHook` enforcement.
- **Git, worktrees & remoting:** Fullscreen git workbench (`hrn git`), session-attributed commits (`hrn commit`), isolated worktrees (`hrn worktree`), SSH-tunneled remote daemons (`hrn remote`), and SHA-256 verified self-updates (`hrn update`).

---

## Architecture & Removable Modules

The workspace enforces compile-time layer boundaries and feature isolation mechanically via `cargo xtask check` and [`deps.allow`](deps.allow) (`unsafe_code = "forbid"`, no `unwrap`/`expect`/`panic` in production code):

| Layer | Crates | Responsibility |
| --- | --- | --- |
| **Kernel** | `hrn-kernel` | Zero-I/O canonical IR, event-sourced DAG types, and port traits (`LlmProvider`, `Tool`, `HarnessHook`, `ApprovalGate`, `AskHandler`, `SessionStore`) |
| **Core Harness** | `hrn-harness` | Agent turn loop, parallel read-only tool batching, 3-tier overlay context compaction, extensibility discovery, unified `DelegationSpec`, and `ScopePolicy` / `ScopeGuardHook` |
| **Edges** | `hrn-edge-{ast,http,ipc,llm,mcp,oauth,proc,rt,store,tools}` | Tree-sitter AST helpers, HTTP/SSE + loopback WS, `hrn-mux` IPC protocol + `hrn tool` bridge + daemon + SSH tunnel remoting, multi-provider LLM router, native MCP client/server, PKCE OAuth2, ConPTY `PtyPane` + `Win32 Job` supervision + git worktrees, runtime helpers, SQLite DAG store, and builtin tools |
| **Modules** | `hrn-mod-{ast,browser,checkpoint,edit,find,fs,hooks,lsp,meta,shell,web}` | Removable feature modules implementing `pub fn register(&mut Registry)`. Managed exclusively through `cargo xtask module new|remove <id>` |
| **Frontends & Binaries** | `hrn-tui`, `hrn` (`crates/bins/harness`), `hrn-ast` (`crates/bins/ast`), `hrn-relay` (`crates/bins/relay`) | Inline chat TUI + `hrn-mux` Monitor Dashboard & PTY viewport, main CLI/daemon/statusline binary, tree-sitter AST sidecar, and remote relay binary |

---

## Installation & Quick Start

### Prerequisites

- **Rust stable** (Edition 2024, MSRV `1.97`; see [`Cargo.toml`](Cargo.toml))
- Optional tools depending on drivers/modules you use: `claude`, `codex`, `agy`, `git`, Chrome/Edge/Brave (`browser`), language servers (`lsp`)

### Build & Install

```bash
# Install `hrn` onto PATH (~/.cargo/bin/hrn) straight from GitHub
cargo install --git https://github.com/hrn-rs/hrn --tag v0.1.0 --locked hrn

# Or from a clone
git clone https://github.com/hrn-rs/hrn && cd hrn
cargo install --path crates/bins/harness --locked

# Or build release binaries directly
cargo build --release -p hrn --locked

# Optional: tree-sitter sidecar for the `ast` module
cargo build --release -p hrn-ast --locked

# Optional: minimal core binary without optional modules
cargo build --release -p hrn --no-default-features --locked
```

### Configure & Run

Copy [`hrn.example.toml`](hrn.example.toml) to `~/.harness/config.toml` (or run `hrn setup` / `hrn login`):

```bash
# Linux / macOS
mkdir -p ~/.harness
cp hrn.example.toml ~/.harness/config.toml
```

```powershell
# Windows (PowerShell)
New-Item -ItemType Directory -Force "$HOME\.harness" | Out-Null
Copy-Item hrn.example.toml "$HOME\.harness\config.toml"
```

```bash
# Launch the multi-agent ConPTY multiplexer (default)
hrn

# Open a standalone inline chat session
hrn chat

# Run a headless single-shot task
hrn exec "Summarize the workspace architecture"
hrn exec --model fast --json "List public structs in hrn-kernel"

# Check config, auth, and installed native CLI drivers
hrn doctor
hrn auth status
hrn config check
```

---

## Development & Verification

See [CONTRIBUTING.md](CONTRIBUTING.md) for layer rules, cross-platform testing tips, and the PR checklist:

```bash
cargo fmt --all -- --check
cargo xtask check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked
cargo check -p hrn --no-default-features --locked
cargo test --workspace --all-features --locked
cargo xtask removability   # verifies every optional module can be cleanly removed
```

## Credits & Inspiration

The standalone agent harness (`hrn chat` / `hrn exec`), including its hashline `edit` contract, HTML `ask` forms, `<provider>/<id>` model catalog, layered extensibility model, and checkpoint workflows, was originally inspired by [can1357/oh-my-pi](https://github.com/can1357/oh-my-pi). `hrn` is an independent Rust project and is not affiliated with or endorsed by upstream.

## Security & License

- Security disclosures & credential guardrail policy: see [SECURITY.md](SECURITY.md).
- Licensed under the [MIT License](LICENSE).
