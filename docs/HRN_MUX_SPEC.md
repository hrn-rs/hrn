# Architecture Spec: `hrn-mux` - Dual-Channel ConPTY Multiplexer & Scoped Subagent Trees

> **Empirical foundation:** All Windows ConPTY protocol timings, launch flags, hook contracts, memory measurements, and teardown guarantees in this spec were verified across **34 live Windows 11 ConPTY benchmark runs** (`portable-pty 0.9` + `vt100` screen buffer, currently `vt100 0.18` in `Cargo.toml`, + Win32 Job Objects) covering `claude v2.1.332`, `codex v0.152.1`, `agy v1.5.18`, and `hrn v0.1.0`.

---

## 1. Core Principles & Boundaries

1. **Native CLIs for subscriptions in `hrn-mux`, `hrn NativeLoop` for local/API workloads:**
   - In `hrn-mux`, subscription-backed coding agents (`claude`, `codex`, `agy`) run through their official interactive CLIs inside live ConPTY panes, preserving vendor prompt-cache fidelity and native UX.
   - High-volume local gateways (`local-aigw`) and API-key workloads run inside `hrn NativeLoop` (`crates/harness`) at ~25-30 MB RAM and zero PTY overhead.
2. **Dual-Channel ConPTY (Live Interactive PTY + Structured Side-Channel):**
   - **Channel 1 (Raw PTY):** Live interactive terminal via `portable-pty` + headless `vt100` screen buffer, attachable from local `hrn` TUI or browser/mobile `xterm.js` over WebSocket. No headless black boxes, no ANSI screen scraping.
   - **Channel 2 (Structured Control):** Native CLI hooks POSTing JSON to a loopback HTTP sink + read-only JSONL/SQLite transcript tailers for busy/idle state, turn completion, mobile chat cards, and subagent result delivery.
3. **4-Tier Authority & 2D Isolation Model (Horizontal Wall × Vertical Fan-Out):**
   - **L3 Global Director (Optional Tab `#0`):** Cross-workspace orchestrator explicitly granted `HRN_HUB_ADMIN=1` + `HRN_MUX_ADMIN_TOKEN`.
   - **L2 Workspace Sub-directors:** Per-workspace orchestrators strictly scoped to one workspace (`HRN_WORKSPACE_ID` + `HRN_WS_TOKEN`) — cannot see or dispatch to sibling workspaces.
   - **L1 Project Sessions (Horizontal Wall):** Each top-level tab is an isolated workspace session (`HRN_TAB_ID` + `HRN_TAB_TOKEN`, isolated Win32 Job Object, private artifacts directory). Sibling tabs cannot observe or address one another.
   - **L0 Flat Leaf Subagents (`depth = 1`):** Every tab can fan out its own private tree of subagents across any configured runtime/model (`local-aigw`, API, `codex`, `claude`, `agy`) strictly scoped to that tab. Subagents are always leaves (`main → leaf`) with `HRN_SUB_LEAF=1`, stripped spawn tokens, and disabled recursion tools.
4. **CLI-First Subagent & Tool Surface (Zero MCP Sprawl):**
   - Subagent fan-out uses a single `hrn sub` CLI (`batch`, `spawn`, `wait`, `result` / `show`) injected via `PATH` + a compact role prompt, and external CLI tabs invoke `hrn`'s read-only tools plus `check` via the per-tab loopback `hrn tool` bridge (`HRN_TOOL_SOCK`).
5. **Workspace Safety Invariants:**
   - Strictly adheres to workspace lints (`unsafe_code = "forbid"`, no `unwrap`/`expect`/`panic` in production paths) — uses safe `win32job` wrappers matching [`crates/edge/proc/src/tree_guard.rs`](../crates/edge/proc/src/tree_guard.rs).

---

## 2. Workload Profile & Memory / CPU Economics

Multi-agent coding workflows exhibit three structural properties:
- **Subagent fan-out drives request volume:** The majority of requests come from short, high-volume local/cheap subagents (`scout`, research, lint/test helpers), while subscription CLIs carry deep main-session reasoning with high prompt-cache reuse.
- **Single-tool-call turn habit:** Models frequently emit one tool call per turn, motivating a single-invocation `hrn sub batch` interface so orchestrators fan out 5-10 parallel subagents in one turn instead of N sequential round-trips.
- **True concurrent independent main sessions** are modest (typically 1-5 active simultaneously, peaking around 8-9), while total concurrent processes including subagents reach 15-25.

### Honest RAM & CPU Breakdown

| Layer | Classic Setup (Separate Windows / Shells) | `hrn-mux` (ConPTY + NativeLoop) | Real Saving |
|---|---|---|---|
| **Terminal UI + shell per tab** | Separate Electron/IDE windows (~80-250 MB/window) or per-tab `pwsh.exe` shells (~50-80 MB); note Windows Terminal shares one UI process across tabs | **1 shared UI** (`hrn` TUI or PWA) + headless `OpenConsole.exe` (**~12 MB**) + `vt100` grid (~1-2 MB) | Avoids per-window GPU/Electron overhead and background tab redraws |
| **Codex npm wrapper chain** | `cmd.exe` + `node.exe` + `codex.exe` (~90-127 MB pre-MCP) | Direct native `codex.exe` (**~50 MB** pre-MCP, 1 process) | **-40 to -77 MB** + avoids npm update modal |
| **Native CLI runtime itself** | `claude` ~250 MB / `codex+MCP` ~265 MB / `agy` ~275 MB | Same (~250-290 MB; full native fidelity preserved) | Neutral by design |
| **High-volume local/API subagents** | Heavy standalone CLIs / external runtimes | In-daemon `hrn NativeLoop` (**~23-30 MB**, 0 PTY) | **~10x lighter** |

At extreme load (20 simultaneous live ConPTY tabs + 20 active `local-aigw` NativeLoop subagents), total RAM is ~5.8 GB with near-zero GPU/UI overhead for unfocused tabs.

---

## 3. 2D Topology: Isolated Tabs × Flat Leaf Subagents (`depth = 1`)

```mermaid
flowchart TD
    UI["Local hrn TUI / Monitor Dashboard (auto-reconnect)"]
    Daemon["hrn-mux Daemon (Root Job + Loopback Hook Sink + Session Store)"]
    Dir["L3 · Tab #0: Director (Optional · HRN_HUB_ADMIN=1)"]

    subgraph T1 ["Tab #1: project-a (Win32 Job #1 · HRN_TAB_ID=tab_01 · depth=0)"]
        M1["Main: claude (Live ConPTY)"]
        S1A["Tier A Leaf: scout-1 (local-aigw · hrn NativeLoop · 0 PTY)"]
        S1B["Tier A Leaf: scout-2 (local-aigw · hrn NativeLoop · 0 PTY)"]
        S1C["Tier B Leaf: native Claude Task (98% cache · observed via JSONL)"]
        S1D["Tier C Leaf: codex reviewer (Child ConPTY / codex queue · inspectable)"]
        A1[(".hrn/tabs/tab_01/artifacts/")]
        M1 --> S1A
        M1 --> S1B
        M1 --> S1C
        M1 --> S1D
        M1 -.-> A1
        S1A -.-> A1
        S1D -.-> A1
    end

    subgraph T2 ["Tab #2: project-b (Win32 Job #2 · HRN_TAB_ID=tab_02 · depth=0)"]
        M2["Main: agy (Live ConPTY)"]
        S2A["Tier A Leaf: impl-1 (local-aigw · git worktree)"]
        M2 --> S2A
    end

    UI <--> Daemon
    Daemon --> Dir
    Daemon --> T1
    Daemon --> T2
    Dir -. "explicit cross-tab admin" .-> T1
    Dir -. "explicit cross-tab admin" .-> T2
```

### Three Subagent Tiers Behind One Interface
All role definitions live centrally in `hrn` subagent profiles ([`crates/harness/src/profiles.rs`](../crates/harness/src/profiles.rs)): `scout`, `implementer`, `reviewer`, `codex`, `opus`, `neon`, plus arbitrary `--model` / `--runtime` overrides.

1. **Tier A — Fast / High-Volume (`local-aigw`, API):** Executes in-process inside `hrn NativeLoop` ([`crates/harness/src/agents.rs`](../crates/harness/src/agents.rs)). Zero ConPTY overhead, full Rust tool suite (`ast`, `lsp`, `edit`, `browser`), optional `JobIsolation` git worktree for write-enabled roles.
2. **Tier B — Native Same-Family:** Native `Task` inside `claude` tabs and `invoke_subagent` inside `agy` tabs remain untouched (preserving prompt caches); `hrn-mux` surfaces them passively in the tab tree via hooks and transcripts.
3. **Tier C — Cross-Family Subscription Subagents:** E.g., a `claude` tab delegating to `codex` or `agy`, or an `hrn` tab delegating to `claude`. Runs as a **child live ConPTY pane nested inside the parent tab's tree and Win32 Job Object** — inspectable and manually steerable in TUI/Web if stuck, automatically returning its summary + artifact path on `Stop` and archiving cleanly.

### Flat Depth (`depth = 1`) Double Enforcement

| Leaf Runtime | Role System Prompt & Scope | Hard Recursion Block (Capabilities + Tools) |
|---|---|---|
| **`hrn NativeLoop`** | Role prompt (`agents/<role>.md` + leaf contract, RO vs RW-in-worktree) | `task` / `subagent` tool omitted from `ToolRegistry`; `TaskConfig.max_recursion_depth = 1`; no `spawn` token |
| **`claude` (child ConPTY)** | `--append-system-prompt "<role + leaf contract>"` | `--disallowedTools Agent,Task` + `HRN_SUB_TOKEN` omitted (or `scope=leaf`) |
| **`codex` (child ConPTY)** | Profile / `-c developer_instructions="..."` with leaf contract | Multi-agent/collab disabled + no `HRN_SUB_TOKEN` |
| **`agy` (child ConPTY)** | Leaf role preamble + scoped `cwd`/worktree | No `HRN_SUB_TOKEN` + explicit leaf instruction |

### Subagent Ergonomics (`hrn sub`)
- **Inside `hrn` tabs:** Built-in `task` tool ([`crates/harness/src/subagent.rs`](../crates/harness/src/subagent.rs)), extended to route Tier C profiles alongside `AgentRuntime`.
- **Inside external CLI tabs (`claude` / `codex` / `agy`):** Daemon injects `HRN_TAB_ID`, scoped `HRN_TAB_TOKEN` (valid ONLY for its own tab), `HRN_MUX_URL`, and `HRN_ARTIFACTS_DIR`:
  ```bash
  # Single-turn parallel fan-out across heterogeneous runtimes (or --file tasks.json):
  hrn sub batch --wait --json '[
    {"role": "scout", "prompt": "map all worktree call sites"},
    {"role": "codex", "worktree": true, "prompt": "add tests for module X"},
    {"role": "agy", "prompt": "audit races in artifacts/plan.md"}
  ]'
  ```
  Async equivalents: `hrn sub spawn --role <role> [--worktree] --prompt "<prompt>"` (returns at once unless `--wait`), `hrn sub wait <ids...>`, `hrn sub result <id>` (alias `show`), `hrn sub list`. Each leaf writes its full output to a markdown artifact in the tab's artifacts directory (`HRN_ARTIFACTS_DIR`); only a concise summary + path returns to parent context.

---

## 4. Empirical Windows ConPTY Findings & Mandatory Driver Contracts

All rules below were empirically measured on Windows 11 across 34 benchmark runs and are mandatory invariants for `hrn-mux`.

### Master Benchmark Matrix (Windows 11, `portable-pty 0.9` + `vt100` (`0.18` current) + Win32 Job Objects)

| Metric | `claude` v2.1.332 | `codex` v0.152.1 (native `.exe`) | `agy` v1.5.18 | `hrn` v0.1.0 |
|---|---:|---:|---:|---:|
| **Startup (NO ConPTY probe reply)** | 3,498 ms | 4,094 ms | 5,298 ms | 3,386 ms |
| **Startup (WITH DSR `6n` + DA1 `c` reply)** | **313 ms** *(1,269 ms warm)* | **768 ms** *(1.9-2.2 s w/ MCP)* | **2,280-2,583 ms** | **364 ms** |
| **Steady / Peak Tree RAM (+ `OpenConsole`)** | 241-270 / 292 MB (+13 MB) | 50 MB *(pre-MCP)* -> 255-274 / 473 MB (+12 MB) | 262-291 / 487 MB (+12 MB) | **23-29 / 33 MB** (+12 MB) |
| **Bracketed Paste (`?2004h`)** | YES | YES | YES | **YES** *(fixed in Phase 0)* |
| **Sync Output (`?2026h`)** | NO | YES | Conditional *(if host replies `?2026$p`)* | YES |
| **Alt Screen (`?1049h`) / Win32 Input (`?9001h`)** | YES / YES | Modals only / YES | NO / YES | NO / YES |
| **Multi-line Paste (`3 lines`)** | PASS (1 turn) | PASS *(requires 200 ms delay before `\r`)* | PASS (1 turn) | **PASS (1 turn)** *(fixed in Phase 0)* |
| **Native Hooks in ConPTY (lag vs screen)** | PASS (`-15..+10 ms`) | PASS *(shell = `pwsh.exe`)* | PASS (`+24 / +112 ms`) | PASS (`+16 ms`) |
| **Live Transcript Flush at `Stop`** | PASS (`.jsonl` 227 KB) | PASS (`rollout-*.jsonl` + `state_5.sqlite`) | PASS (`transcript_full.jsonl` + WAL DB) | `event.final_text` in hook |
| **OSC Status Titles / `BEL`** | `OSC 0` spinner / 0 BEL | `OSC 0` *(child `cmd.exe` leaks)* / 0 BEL | **NONE** / 0 BEL | `OSC 0` working/idle / 0 BEL |
| **Resize (`120×40 → 50×24 → 140×45`)** | PASS | PASS | PASS (compact 50-col footer) | PASS |
| **Graceful Exit / Win32 Job Teardown** | `/exit\r` (800 ms) / **0 surv** | `Ctrl+C`/`D` FAIL (5 procs) / **0 surv** | `Ctrl+C`×2 (1,000 ms) / **0 surv** | `Ctrl+C`/`D` FAIL / **0 surv** |

---

### Mandatory Rule 1: Synchronous ConPTY Handshake Responder (−3,000 ms on Every Spawn)
Every Windows `portable-pty` spawn starts `OpenConsole.exe` (~12 MB), which immediately writes a 27-byte terminal probe:
```text
\x1b[1t  \x1b[6n  \x1b[c  \x1b[?1004h  \x1b[?9001h
```
If the PTY host does not respond while detached, `OpenConsole.exe` **stalls child console I/O for exactly 3,000 ms**.
- **Reply synchronously inside the PTY reader loop** (when no live terminal client is attached):
  - `\x1b[6n` (DSR CPR) → `\x1b[1;1R` (or current `vt100` cursor row;col)
  - `\x1b[c` (DA1) → `\x1b[?61;6;7;21;22;23;24;28;32;42c`
  - Optional `\x1b[?2026$p` (DECRQM sync output) → `\x1b[?2026;2$y` (enables tear-free `?2026h` frames in `agy`).
- **NEVER reply asynchronously to `OSC 10;?` / `OSC 11;?`:** An async reply arriving after a CLI's color-probe timeout leaked literal `]11;rgb:0000/0000/0000` straight into `hrn`'s prompt input.

### Mandatory Rule 2: Standardized Prompt Injection (Never One-Shot `text + \r`)
- **`claude`, `agy`, and `codex` (Turn 1):**
  1. Wrap payload in Bracketed Paste: `\x1b[200~` + payload + `\x1b[201~`.
  2. Sleep **200 ms** (required to clear Codex's paste-burst detector, which otherwise converts `\r` into a literal newline and leaves the prompt unsubmitted, and to let TUIs commit pasted state).
  3. Write `\r` separately.
- **`codex` (Turn 2+):** Once `SessionStart` delivers `session_id`, prefer native **`codex.exe queue --thread <UUID> --message <TEXT>`**. Verified empirically: populates `queue_1.sqlite` and the live interactive ConPTY `codex.exe` automatically dequeues and runs it within ~2 s (immune to TUI timing, works while busy or idle, multi-line safe).
- **`hrn`:**
  - Bracketed paste (`?2004h`) + `Event::Paste` handling on Windows shipped in Phase 0 ([`crates/front/tui/src/term.rs`](../crates/front/tui/src/term.rs)), so multi-line pastes submit as a single turn identically to `claude` and `agy`.
  - `\x1b\r` (`Alt+Enter`) also inserts a literal newline without submitting.

### Mandatory Rule 3: Native Hooks + Transcripts Only (Zero Reliance on OSC/BEL)
OSC titles and `BEL` are unreliable across CLIs (`agy` emits none; `codex` leaks child `cmd.exe` titles; none emit `BEL`). All state transitions flow through a tiny `hrn hook-sink` subcommand posting JSON to `hrn-mux`'s loopback HTTP endpoint (10–25 ms latency):

| Driver | Launch & Trust Contract | Hook Injection (Zero User Config Mutation) | Turn-Complete Payload Source |
|---|---|---|---|
| **`claude`** | `claude.exe` + `--settings <tmp-file>` *(untrusted dirs show trust modal even with `--dangerously-skip-permissions`, with default selection **`> No, exit`** — send `\x1b[B` + delay + `\r` only when trust modal is detected)* | Temporary `--settings <path>` registering `SessionStart`, `UserPromptSubmit`, `Stop`, `Notification` | `Stop` hook delivers `last_assistant_message` + already-flushed `transcript_path` (`.jsonl`, −15..+10 ms) |
| **`codex`** | **MUST spawn native `codex.exe`** (`...\@openai\codex-win32-x64\vendor\x86_64-pc-windows-msvc\bin\codex.exe`). NEVER `"codex"` (`os error 193`) or `codex.cmd` (3 procs + blocking npm update modal). Pass `-c check_for_update_on_startup=false --dangerously-bypass-hook-trust -c 'projects={"<abs>"={trust_level="trusted"}}'` *(inline-table syntax avoids TOML dot-path errors; include canonical `\\?\` & lowercase keys; avoid retired models that trigger `?1049h` modals)* | `.codex/hooks.json` with commands **prefixed by PowerShell `&`** (`& "<hrn-exe>" hook-sink ...`) because Codex executes Windows hooks via `pwsh.exe` | `Stop` hook + live flushed `rollout-*.jsonl` & `state_5.sqlite` |
| **`agy`** | `agy.exe --settings '{"trustedWorkspaces":["<abs-path>"]}'` *(zero file mutation)* | `.agents/hooks.json` (`SessionStart`, `PreInvocation`, `PostInvocation`, `Stop`) | `Stop` (`fullyIdle: true`, +112 ms) omits assistant text → read last line of `transcriptPath` (`transcript_full.jsonl`, already flushed at `PostInvocation` +24 ms) |
| **`hrn`** | `hrn.exe chat --hook <sink>` (or in-process `AgentRuntime` for Tier A) | `--hook` flag (`session_start`, `user_prompt`, `turn_end`) | `turn_end` directly carries `event.final_text` (+16 ms) |

### Mandatory Rule 4: Win32 Job Object Supervision (Zero `unsafe`, Zero Orphans)
- [`crates/edge/proc/src/tree_guard.rs`](../crates/edge/proc/src/tree_guard.rs) already provides safe `win32job::Job` (`ExtendedLimitInfo::new().limit_kill_on_job_close()`) under `unsafe_code = "forbid"`.
- **Every root tab gets its own `win32job::Job`** nested under `guard_process_tree()`, assigned immediately on spawn — automatically enclosing `OpenConsole.exe`, `codex` Node MCP trees, and all Tier C child ConPTY subagents.
- **Teardown sequence:**
  1. Attempt graceful exit (`claude`: `/exit\r`, `agy`: `\x03` + 500 ms + `\x03`, `hrn`: `/exit\r`) with a **1.5 s** timeout.
  2. Drop the tab's `win32job::Job` handle → instant kernel termination of all remaining descendants (verified **0/34 orphans**) + cleanup of ephemeral child git worktrees.

---

## 5. Implemented Modules & Extensions

| Capability | Implemented Location | Summary |
|---|---|---|
| **PTY & Win32 Jobs** | [`crates/edge/proc/src/pty_pane.rs`](../crates/edge/proc/src/pty_pane.rs), [`crates/edge/proc/src/terminal_query.rs`](../crates/edge/proc/src/terminal_query.rs), [`crates/edge/proc/src/tree_guard.rs`](../crates/edge/proc/src/tree_guard.rs) | `PtyPane` (`portable-pty 0.9` + synchronous DSR `6n`/DA1 `c` responder + `vt100 0.18` screen state + per-tab `win32job::Job` lifecycle) |
| **Mux Engine, Drivers & IPC** | [`crates/engine/mux/src/`](../crates/engine/mux/src/) (`manager.rs`, `drivers.rs`, `hooks.rs`, `config_store.rs`, `tool_bridge.rs`), [`crates/bins/harness/src/mux/bootstrap.rs`](../crates/bins/harness/src/mux/bootstrap.rs) (CLI and daemon startup), [`crates/edge/ipc/src/mux_protocol.rs`](../crates/edge/ipc/src/mux_protocol.rs) | 4-tier token isolation (`Director` / `Sub-director` / `Session` / `Leaf`), stable `ws_<slug>` workspace IDs, per-tab `hrn tool` loopback bridge (`HRN_TOOL_SOCK`), refcounted hook merge/restore guards, loopback `/api/hooks/{tab_id}` + `/ws/pty/{pane_id}`, session caps & auto-prune |
| **Zero-Token Coordination** | [`crates/engine/mux/src/notify.rs`](../crates/engine/mux/src/notify.rs), [`crates/bins/harness/src/mux/bootstrap.rs`](../crates/bins/harness/src/mux/bootstrap.rs) | `hrn mux wait` (0 API tokens) and Director/Sub-director Wakeup Inbox with coalescing, debounce, human-takeover protection, subagent-aware turn hold, and hourly delivery caps |
| **Session Persistence & Auto-Reconnect** | [`crates/engine/mux/src/session_store.rs`](../crates/engine/mux/src/session_store.rs), [`crates/bins/harness/src/mux/tui_client.rs`](../crates/bins/harness/src/mux/tui_client.rs) | Atomic `mux-sessions.json` persistence with validated per-driver native `--resume` on daemon boot and automatic `run.json` swap/reconnect in attached TUI clients |
| **Native CLI Statuslines** | [`crates/bins/harness/src/mux/statusline.rs`](../crates/bins/harness/src/mux/statusline.rs), [`crates/engine/mux/src/drivers.rs`](../crates/engine/mux/src/drivers.rs) | Synchronous `hrn statusline --driver <auto\|claude\|agy>` Tokyo Night renderer + per-tab injection for `claude`, `codex`, and `agy` (respecting existing user configs and skipping leaf subagents) |
| **Flat Leaf Subagents & Worktrees** | [`crates/engine/mux/src/subagents.rs`](../crates/engine/mux/src/subagents.rs), [`crates/bins/harness/src/sub_cmd.rs`](../crates/bins/harness/src/sub_cmd.rs), [`crates/edge/proc/src/worktree.rs`](../crates/edge/proc/src/worktree.rs) | `hrn sub {batch,spawn,wait,result}` routing Tier A (`hrn NativeLoop`), Tier B (passive native), and Tier C (child ConPTY) under strict `depth = 1` isolation |
| **Structured Transports** | [`crates/engine/agents/src/`](../crates/engine/agents/src/) (`hrn_acp.rs`, `codex.rs`, `claude.rs`, `agy.rs`), [`crates/engine/mux/src/structured.rs`](../crates/engine/mux/src/structured.rs) | Daemon-managed `hrn acp-worker`, `codex app-server`, `claude -p` stream-json and `agy acp` tabs, live `switch-transport`; see [ARCHITECTURE.md](ARCHITECTURE.md#tab-transports) |
| **Tab Event Stream** | [`crates/engine/mux/src/event_store.rs`](../crates/engine/mux/src/event_store.rs), [`crates/engine/mux/src/pty_transcript.rs`](../crates/engine/mux/src/pty_transcript.rs) | `tab_events.sqlite`, `GET /v1/mux/tabs/{id}/events` SSE with `after_seq` replay, artifact spilling, and Claude/AGY PTY transcript tailing; see [DAEMON_HTTP_API.md](DAEMON_HTTP_API.md) |
| **TUI Multiplexer UI** | [`crates/front/tui/src/mux.rs`](../crates/front/tui/src/mux.rs), [`crates/front/tui/src/mux_draw_monitor.rs`](../crates/front/tui/src/mux_draw_monitor.rs), [`crates/front/tui/src/term.rs`](../crates/front/tui/src/term.rs) | Bare `hrn` launches the multiplexer (auto-starting/attaching to daemon), Monitor Dashboard + collapsible workspace/tab/subagent tree, live PTY attach with touchpad/RDP scrollback |

---

## 6. Implementation Status

1. **Phase 0 — `hrn` TUI Hygiene (Shipped):** Bracketed Paste (`?2004h`) + `Event::Paste` on Windows in `crates/front/tui/src/{term.rs,input.rs}` and clean ConPTY exit.
2. **Phase 1 — Core ConPTY Pane Engine (Shipped · PR #6):** `PtyPane`, synchronous ConPTY handshake responder, `hrn hook-sink`, loopback hook receiver, per-tab `win32job::Job`, and Monitor Dashboard.
3. **Phase 2 — Verified CLI Drivers & 4-Tier Hierarchy (Shipped · PR #6–#7):** `claude`, native `codex.exe`, `agy`, `hrn`, and `shell` drivers with refcounted hook guards, L3 Director / L2 Sub-director / L1 Session / L0 Leaf scoping, session caps & prune, and touchpad/RDP scrollback.
4. **Phase 3 — Zero-Token Coordination (Shipped · PR #8–#9):** `hrn mux wait` and Director/Sub-director Wakeup Inbox with subagent-aware turn gating and persistent autonomous watch.
5. **Phase 4 — Persistent Sessions & Auto-Reconnect (Shipped · PR #10):** Atomic `mux-sessions.json` persistence, validated native `--resume` across restarts, and automatic TUI reconnect on daemon restart.
6. **Phase 5 - Per-Provider Native Statuslines (Shipped · PR #11):** Fast synchronous `hrn statusline` renderer and non-destructive per-tab injection for `claude`, `codex`, and `agy`.
7. **Engine split and structured transports (Shipped in `v0.1.0`):** `hrn-mux` and `hrn-agents` moved to `crates/engine/`, structured transports for all four agent drivers, `tab_events.sqlite` and the per-tab event stream. See [ARCHITECTURE.md](ARCHITECTURE.md).
