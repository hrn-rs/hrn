# `hrn`

[![CI](https://github.com/hrn-rs/hrn/actions/workflows/ci.yml/badge.svg)](https://github.com/hrn-rs/hrn/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Rust 1.97+ (Edition 2024)](https://img.shields.io/badge/rust-1.97%2B%20%282024%29-orange.svg)](Cargo.toml)

**Multi-agent orchestration daemon and CLI for Claude Code, Codex, Antigravity (AGY), `hrn` and shells.**

`hrn` runs coding agents as tabs grouped into workspaces, under one daemon (`hrn-mux`) on loopback HTTP:

- Each tab drives the vendor's own CLI either as a ConPTY terminal or over its machine protocol (`claude -p` stream-json, `codex app-server`, `agy acp`, `hrn acp-worker`). A live tab can switch between the two.
- Every tab produces a typed, persisted event stream: tool calls with status and duration, file diffs, approval and ask requests answerable over HTTP, todos, token usage with context-window fill. PTY tabs get it by tailing the CLI's JSONL transcript.
- Orchestration is built in: a Director, per-workspace Sub-directors with scoped tokens, flat leaf subagents (`hrn sub`), and wakeups that resume an idle orchestrator when delegated work finishes, at zero token cost while waiting.
- Clients use the documented HTTP contract ([docs/DAEMON_HTTP_API.md](docs/DAEMON_HTTP_API.md)), with capability flags and a versioned protocol.

Clients: the terminal UI (`hrn`, `hrn mux ...`), [hrn-desk](https://github.com/hrn-rs/hrn-desk), a native desktop command center built on [gpui-hrn](https://github.com/hrn-rs/gpui-hrn), and phones, paired by QR from hrn-desk.

![hrn-desk: structured transcript with subagent activity and an inline ask form](docs/assets/hrn_01_transcript_framed.png)

<table>
  <tr>
    <td><img src="docs/assets/hrn_desk_light.png" alt="hrn-desk, light theme"></td>
    <td><img src="docs/assets/hrn_desk_remote.png" alt="hrn-desk, Settings > Remote with the pairing QR"></td>
  </tr>
  <tr>
    <td align="center"><sub>hrn-desk, light theme</sub></td>
    <td align="center"><sub>Settings > Remote: pair a phone</sub></td>
  </tr>
</table>

On the phone, the daemon's opt-in `[remote]` listener serves a PWA (dark and light, installable from Safari or Chrome). [hrn-mobile](https://github.com/hrn-rs/hrn-mobile) is the native Flutter client for Android and iPhone: it scans the same QR. Both reach the computer over the same Wi-Fi, Tailscale, or a relay you run yourself, through one encrypted channel, see [Phone access](#phone-access).

<table>
  <tr>
    <td align="center"><img src="docs/assets/hrn_pwa_dark.png" width="180" alt="Phone PWA, dark"><br><sub>PWA, dark</sub></td>
    <td align="center"><img src="docs/assets/hrn_pwa_light.png" width="180" alt="Phone PWA, light"><br><sub>PWA, light</sub></td>
    <td align="center"><a href="https://github.com/hrn-rs/hrn-mobile"><img src="docs/assets/hrn_mobile_pair.png" width="180" alt="hrn-mobile, pairing"></a><br><sub>hrn-mobile, pairing</sub></td>
    <td align="center"><a href="https://github.com/hrn-rs/hrn-mobile"><img src="docs/assets/hrn_mobile_dark.png" width="180" alt="hrn-mobile, transcript"></a><br><sub>hrn-mobile, transcript</sub></td>
  </tr>
</table>

The same binary also contains a standalone agent harness (`hrn chat`, `hrn exec`) with its own multi-provider LLM loop; it is one of the drivers the daemon can run, and is usable on its own.

## Quickstart

Prebuilt binaries (Windows x64, Linux x64, macOS Apple silicon):

```bash
curl -fsSL https://raw.githubusercontent.com/hrn-rs/hrn/main/install.sh | sh
```

```powershell
irm https://raw.githubusercontent.com/hrn-rs/hrn/main/install.ps1 | iex
```

The scripts install `hrn` and `hrn-ast` after checking the archive against the release's `SHA256SUMS.txt`: to `~/.local/bin` on Linux/macOS, and to `%LOCALAPPDATA%\hrn\bin` on Windows (added to the User PATH if missing). `HRN_VERSION=v0.1.4` pins a release, `HRN_INSTALL_DIR` changes the target, `HRN_NO_MODIFY_PATH=1` leaves the Windows PATH alone. Later, `hrn update` replaces both binaries in place from the latest release. Other platforms: [build from source](#install). Asset layout: [docs/RELEASES.md](docs/RELEASES.md).

Or through a package manager, [Homebrew](https://github.com/hrn-rs/homebrew-tap) on macOS/Linux and [Scoop](https://github.com/hrn-rs/scoop-bucket) on Windows:

```bash
brew install hrn-rs/tap/hrn
```

```powershell
scoop bucket add hrn-rs https://github.com/hrn-rs/scoop-bucket
scoop install hrn
```

Upgrade these with `brew upgrade hrn` / `scoop update hrn`.

Then run `hrn` to start the daemon and open the multiplexer, or `hrn setup` to configure providers.

## Entry points

| Command | What it does |
| --- | --- |
| `hrn` | Starts or attaches to the background daemon and opens the multiplexer TUI (Monitor Dashboard). |
| `hrn mux <command>` | Scriptable control of workspaces, tabs, Directors and the daemon. |
| `hrn chat` | Inline single-agent chat on `hrn`'s own LLM runtime. |
| `hrn exec "<prompt>"` | One headless agent run; `--mode json` prints one event per line. |

Inside an `hrn-mux` shell pane, bare `hrn` opens `hrn chat` instead of nesting the multiplexer.

## `hrn-mux`

```mermaid
flowchart TD
    Clients["hrn TUI / hrn-desk / phone PWA / hrn-mobile"]
    Daemon["hrn daemon: loopback HTTP + SSE + WS, hook sink, session store"]
    L3["L3 Director (tab 0, HRN_HUB_ADMIN=1)"]

    subgraph WS1 ["Workspace A"]
        L2A["L2 Sub-director (HRN_WS_TOKEN)"]
        L1A["L1 session tab: claude / codex / agy / hrn / shell (HRN_TAB_TOKEN)"]
        L0A["L0 leaf subagents (depth = 1, HRN_SUB_LEAF=1)"]
        L2A --> L1A
        L1A --> L0A
    end

    subgraph WS2 ["Workspace B"]
        L2B["L2 Sub-director"]
        L1B["L1 session tab"]
        L2B --> L1B
    end

    Clients <--> Daemon
    Daemon --> L3
    Daemon --> WS1
    Daemon --> WS2
    L3 -. "cross-workspace dispatch" .-> WS1
    L3 -. "cross-workspace dispatch" .-> WS2
```

What it does:

- **Scoped tabs.** Workspaces group tabs. A tab's token only works for that tab, a Sub-director's only for its workspace, and only the Director sees everything. Each tab runs in its own Win32 Job Object / process group, so closing it leaves no orphans.
- **PTY tabs.** The CLI runs in a ConPTY (`portable-pty` + a headless `vt100` screen). State comes from the CLI's own hooks through `hrn hook-sink` and from its JSONL transcript, never from screen scraping. Hooks are injected per tab without editing user config. Driver contracts and measurements: [docs/HRN_MUX_SPEC.md](docs/HRN_MUX_SPEC.md).
- **Structured tabs.** The daemon can instead drive `hrn acp-worker` (ACP), `codex app-server`, `claude -p` stream-json or `agy acp`. Codex tabs default to this (falling back to PTY if the app-server is unavailable); the other drivers default to PTY and opt in with `hrn mux new --transport structured`. A live tab can switch between PTY and structured through `POST /v1/mux/tabs/{id}/switch-transport` without losing its id or history. AGY structured tabs have an idle watchdog (90 s) and an RSS watchdog (4 GiB).
- **Tab events.** Structured tabs, and Claude/AGY PTY tabs through transcript tailing, produce a typed event stream: turns, assistant text and thinking, tool start/update/done with status and duration, file diffs, approvals and ask forms, todos, subagent activity, token usage with `context_window` / `context_used`. Events are stored in `tab_events.sqlite` and served as SSE at `GET /v1/mux/tabs/{id}/events` with `after_seq` / `Last-Event-ID` resume. Large outputs are spilled to artifacts.
- **Flat subagents.** `hrn sub` fans out leaf agents from any tab: in-process `hrn` loops (Tier A), native CLI subagents tracked passively (Tier B), or child CLI panes of another family (Tier C). Leaves cannot spawn further leaves.
- **`hrn tool` bridge.** External CLI tabs call the daemon's read-only tools (`read`, `grep`, `glob`, `find`, `lsp`, `web_fetch`, `web_search`, ...) and `check` over a per-tab loopback socket (`HRN_TOOL_SOCK`), with no MCP server per tab.
- **Zero-token waiting.** `hrn mux wait` blocks without spending tokens until tabs go idle, change state or exit, and idle Directors/Sub-directors are woken when delegated tabs finish (rate-limited per hour).
- **Persistence.** Workspaces (`[[mux.workspaces]]`) and open tabs (`mux-sessions.json`) are restored on daemon restart through each CLI's native resume. Attached TUIs reconnect by themselves.
- **Statuslines.** `claude`, `codex` and `agy` tabs get a one-line statusline (model, context, branch, rate limits) unless the user already configured one or sets `HRN_NO_STATUSLINE=1`.

The daemon's HTTP contract (routes, payloads, capability strings) is documented in [docs/DAEMON_HTTP_API.md](docs/DAEMON_HTTP_API.md).

### Common commands

```bash
# Workspaces and tabs
hrn mux ws ls                                     # list workspaces and git branches
hrn mux ws new /path/to/repo --name api           # register a workspace
hrn mux ls                                        # list tabs and subagent counts
hrn mux new claude --cwd /path/to/repo            # spawn a tab (driver: claude, codex, agy, hrn, shell)
hrn mux new claude --transport structured         # spawn a structured claude -p tab
hrn mux send tab_2 "Run the test suite"           # send a prompt
hrn mux send tab_2 --steer "Stop, fix the build"  # interrupt a busy structured tab and send next
hrn mux wait tab_2 tab_3 --on idle                # block until the tabs settle
hrn mux screen tab_2                              # print a tab's screen
hrn mux restart tab_2                             # restart a tab, resuming its CLI session
hrn mux restart --driver agy                      # restart every agy tab
hrn mux director                                  # start or resume the L3 Director (tab 0)
hrn mux subdirector --workspace api               # start or resume a workspace Sub-director
hrn mux config                                    # show or change [mux] settings
hrn mux stop                                      # save sessions and stop the daemon

# Leaf subagents, from inside a tab
hrn sub spawn --role scout --prompt "Map all auth entry points" --wait
hrn sub spawn --role implementer --worktree --check "cargo test" --apply --prompt "..." --wait
hrn sub batch --file tasks.json --wait            # or --json '[{"role":"scout","prompt":"..."}]'
hrn sub show sub_01                               # alias for `hrn sub result sub_01`

# Daemon tools, from inside a tab
hrn tool                                          # list the tools this tab may call
hrn tool check --command "cargo test -p hrn-kernel"
```

### Daemon settings

`[mux]` in `config.toml` (also editable with `hrn mux config`):

| Key | Default | Meaning |
| --- | --- | --- |
| `startup` | `monitor` | What bare `hrn` opens: `monitor`, `director` or `last_session`. |
| `default_session_driver` | `hrn` | Driver preselected for new tabs. |
| `persist_workspaces` | `true` | Write workspace changes back to `[[mux.workspaces]]`. |
| `persist_sessions` | `true` | Save open tabs and resume them on daemon start. |
| `max_tabs_per_workspace` | `8` | `0` = unlimited. |
| `max_total_tabs` | `24` | `0` = unlimited. |
| `orchestrator_notify` | `true` | Wake idle Directors/Sub-directors when delegated tabs finish. |
| `notify_max_per_hour` | `30` | Wakeups per orchestrator tab per hour, `0` = unlimited. |
| `notify_sound` | `background` | Terminal bell: `off`, `background` or `all`. |
| `[mux.director]`, `[mux.subdirector]` | driver `hrn` | `driver`, `model`, `auto_start` for the orchestrator roles. |

Environment overrides: `HRN_CLAUDE_BIN`, `HRN_CODEX_BIN`, `HRN_AGY_BIN`, `HRN_SHELL_BIN` (driver binaries), `HRN_NO_STATUSLINE=1`, `HRN_APPROVAL_TIMEOUT_SECS` (auto-deny for structured approvals with no client attached, default 900). See [`hrn.example.toml`](hrn.example.toml).

## Phone access

Pair a phone by QR from hrn-desk (**Settings -> Remote**) or with `hrn remote pair`, then confirm it on the computer: both screens show the same 6-digit code. Every connection runs a post-quantum hybrid encrypted channel between the phone and the daemon (X25519 + ML-KEM-768, AES-256-GCM), whichever way it travels:

- **Same Wi-Fi**: the phone connects to the computer directly.
- **Tailscale**: the same, over your tailnet, from anywhere.
- **Anywhere**: through a relay you run, either [`hrn-relay`](crates/bins/relay) behind Caddy or the [Cloudflare Worker](relay-worker) on your own account. The relay passes encrypted bytes along and cannot read them. There is no default public relay.

<table>
  <tr>
    <td><img src="docs/assets/hrn_remote_desk_confirm.png" alt="hrn-desk asking to allow a phone, with the code to compare"></td>
    <td><img src="docs/assets/hrn_remote_desk_devices.png" alt="hrn-desk list of paired phones with the route each one used"></td>
  </tr>
  <tr>
    <td align="center"><sub>Allow a phone after comparing the code</sub></td>
    <td align="center"><sub>Paired phones, Remove, older-app toggle</sub></td>
  </tr>
  <tr>
    <td colspan="2" align="center"><img src="docs/assets/hrn_remote_desk_relay.png" width="560" alt="hrn-desk relay setup with the hrn-relay commands"><br><sub>Anywhere: point the desk at your relay</sub></td>
  </tr>
</table>

<table>
  <tr>
    <td align="center"><img src="docs/assets/hrn_remote_pwa_code.png" width="180" alt="Phone PWA showing the pairing code"><br><sub>PWA, pairing code</sub></td>
    <td align="center"><a href="https://github.com/hrn-rs/hrn-mobile"><img src="docs/assets/hrn_remote_mobile_code.png" width="180" alt="hrn-mobile showing the pairing code"></a><br><sub>hrn-mobile, pairing code</sub></td>
    <td align="center"><a href="https://github.com/hrn-rs/hrn-mobile"><img src="docs/assets/hrn_remote_mobile_connected.png" width="180" alt="hrn-mobile connected via home Wi-Fi"></a><br><sub>hrn-mobile, via home Wi-Fi</sub></td>
  </tr>
</table>

The hrn app is end-to-end through the relay. A PWA loaded from a relay is only as trustworthy as that relay, because the relay serves the page. Phone apps from before this channel are refused on non-loopback listeners unless you allow them. Setup commands for each route and the full security model: [docs/REMOTE_ACCESS.md](docs/REMOTE_ACCESS.md). The API: [docs/DAEMON_HTTP_API.md](docs/DAEMON_HTTP_API.md#phone-remote-admin-token).

## Standalone harness (`hrn chat`, `hrn exec`)

- **Providers:** Anthropic Messages (with prompt caching), OpenAI `/responses`, OpenAI-compatible `/chat/completions`, the Gemini Developer API, local Ollama, and generic PKCE OAuth2 (`hrn login <provider>`). Models are named `<provider>/<id>`, with roles (`default`, `fast`, `plan`, `reviewer`), presets and fallback chains. Subscription logins (`hrn login claude`, `hrn login chatgpt`, `hrn login kimi-code`) exist for standalone use; for subscription accounts, running the official CLIs inside `hrn-mux` is recommended, and you should check each provider's terms before using third-party OAuth clients. `hrn` refuses to read other CLIs' credential files and blocks the consumer Gemini CLI / Antigravity OAuth clients.
- **TUI:** inline (no alternate screen), with themes, keybindings, image paste, a session tree (`/tree`, `/fork`), `/plan`, `/btw` side questions, steering mid-turn, `/advisor` reviews, `ask` forms, hashline `edit`, `check`, and background jobs.
- **Discovery:** agents, `skills/*/SKILL.md`, rules, slash commands, hooks, custom tools, `models.yml` and `mcp.json` from `~/.harness/`, `.harness/` and the `.claude/`, `.codex/`, `.agents/`, `.cursor/` directories.
- **MCP:** client with cached discovery and deferred loading (`tool_search`); `hrn mcp serve` runs `hrn` as a stdio MCP server.
- **Git and remote:** `hrn git` (fullscreen workbench), `hrn commit` (commit only this session's edits), `hrn worktree`, `hrn remote` (SSH-tunneled daemons). Phones pair with the daemon's opt-in `[remote]` listener (QR from hrn-desk) or with `hrn remote pair` behind a reverse proxy; `/remote` mirrors a single `hrn chat` session.

## Architecture

```text
crates/kernel        hrn-kernel      IR, events, port traits; no I/O
crates/harness       hrn-harness     native agent loop, subagents, compaction
crates/edge/*        hrn-edge-*      I/O adapters; hrn-edge-ipc holds the daemon wire contract
crates/engine/agents hrn-agents      structured protocol clients (ACP, codex app-server, claude stream-json)
crates/engine/mux    hrn-mux         multiplexer engine, drivers, tab event store
crates/modules/*     hrn-mod-*       removable tools: ast, browser, checkpoint, edit, find, fs, hooks, lsp, meta, shell, web
crates/front/tui     hrn-tui         chat TUI and mux TUI client
crates/bins/*        hrn, hrn-ast, hrn-relay
```

`cargo xtask check` enforces the layer rules: modules see only the kernel and edge crates, the engine crates never see modules or frontends, frontends see only the kernel and `hrn-edge-ipc`, and every external crate must be listed in [`deps.allow`](deps.allow). The binary connects to `hrn-mux` through the small `MuxHost` trait. The wire protocol is versioned (`protocol_version`, currently 1) with additive capability flags.

Details: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). The original design spec for the engine split, in Russian: [docs/HRN_ARCHITECTURE_DIVISION_SPEC.md](docs/HRN_ARCHITECTURE_DIVISION_SPEC.md).

## Install

From source. Needs Rust 1.97 or newer (edition 2024). Optional, depending on what you use: `claude`, `codex`, `agy`, `git`, Chrome/Edge/Brave (`browser` module), language servers (`lsp` module).

```bash
# From GitHub
cargo install --git https://github.com/hrn-rs/hrn --tag v0.1.4 --locked hrn

# From a clone
git clone https://github.com/hrn-rs/hrn && cd hrn
cargo install --path crates/bins/harness --locked

# Optional: tree-sitter sidecar for the `ast` module
cargo build --release -p hrn-ast --locked

# Optional: core binary without the optional modules
cargo build --release -p hrn --no-default-features --locked
```

`hrn update` also works on a source build: it replaces the running `hrn` (and `hrn-ast` beside it) with the release archive for this platform.

### Updates

The daemon checks GitHub for a new release once a day, starting two minutes after it comes up. The answer is cached in `update-check.json` in the data directory (`%LOCALAPPDATA%\harness`, or `~/.local/share/harness`), with its `ETag`, so a repeat check that finds nothing new does not count against the GitHub API rate limit. When the API is rate limited, the daemon reads the tag from the `github.com/hrn-rs/hrn/releases/latest` redirect instead. Nothing else is sent: no token and no identifiers. When a newer release is out, `hrn-mux` shows `hrn vX.Y.Z available` at the right end of its footer. The badge never shows while you are typing into a tab.

`hrn update --check` checks right away and prints how `hrn` was installed. On a Scoop, Homebrew or WinGet install, `hrn update` refuses to replace the binary and prints the package-manager command instead (`scoop update hrn`, `brew upgrade hrn-rs/tap/hrn`, `winget upgrade hrn-rs.hrn`). Clients such as `hrn-desk` read the same status from the daemon and can stage a verified `hrn.exe.new` / `hrn.new` without stopping it, see [Updates](docs/DAEMON_HTTP_API.md#updates-admin-token).

To turn the background check off, set `HRN_NO_UPDATE_CHECK=1` or put this in `~/.harness/config.toml`. `hrn update` and `hrn update --check` keep working either way.

```toml
[update]
auto_check = false          # default true
check_interval_hours = 24   # 12 to 168
```

### Configure and run

Copy [`hrn.example.toml`](hrn.example.toml) to `~/.harness/config.toml`, or run `hrn setup` / `hrn login`:

```bash
mkdir -p ~/.harness && cp hrn.example.toml ~/.harness/config.toml
```

```powershell
New-Item -ItemType Directory -Force "$HOME\.harness" | Out-Null
Copy-Item hrn.example.toml "$HOME\.harness\config.toml"
```

```bash
hrn                                         # multiplexer
hrn chat                                    # inline chat
hrn exec "Summarize the workspace architecture"
hrn exec --model fast --mode json "List public structs in hrn-kernel"
hrn doctor                                  # config, credentials, agy health
hrn auth status
hrn config check
```

## Development

The full check, same as CI, is `just ci`:

```bash
cargo fmt --all --check
cargo xtask check                    # layer graph, deps.allow, module feature isolation
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo check -p hrn --no-default-features
cargo test --workspace --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features
cargo xtask clean --auto             # prune target/debug once it passes 8 GiB
```

`cargo xtask removability` (also `just removability`, and a separate CI job) builds and tests the binary with each module removed in turn. Add or remove a module only with `cargo xtask module new <id>` / `cargo xtask module remove <id>`.

The dev profile keeps line tables only for workspace crates and no debug info for dependencies, which keeps `target/debug` small; release builds use fat LTO, `opt-level = "s"` and `panic = "abort"`.

See [CONTRIBUTING.md](CONTRIBUTING.md) for layer rules, cross-platform test tips and the PR checklist.

## Credits

The standalone harness (`hrn chat` / `hrn exec`), including the hashline `edit` contract, `ask` forms, the `<provider>/<id>` model catalog, the layered extensibility model and checkpoints, was originally inspired by [can1357/oh-my-pi](https://github.com/can1357/oh-my-pi). `hrn` is an independent Rust project and is not affiliated with or endorsed by upstream.

## Security and license

- Security disclosures and the credential policy: [SECURITY.md](SECURITY.md).
- [MIT License](LICENSE).
