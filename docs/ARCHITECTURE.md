# Architecture

How the `hrn` workspace is laid out as of `v0.1.0`. The original design document for the engine split is [HRN_ARCHITECTURE_DIVISION_SPEC.md](HRN_ARCHITECTURE_DIVISION_SPEC.md) (Russian); this page is the English summary of what shipped and where the code differs from that spec. ConPTY driver contracts are in [HRN_MUX_SPEC.md](HRN_MUX_SPEC.md), and the daemon's HTTP contract is in [DAEMON_HTTP_API.md](DAEMON_HTTP_API.md).

## Crates and layers

One Cargo workspace. Every crate belongs to a layer by its path, and `cargo xtask check` ([`xtask/src/graph.rs`](../xtask/src/graph.rs)) rejects dependency edges the table does not allow:

| Layer | Path | Crates | May depend on | External crates |
| --- | --- | --- | --- | --- |
| Kernel | `crates/kernel/` | `hrn-kernel` | nothing | `serde`, `serde_json` only |
| Harness | `crates/harness/` | `hrn-harness` | Kernel | `serde`, `serde_json` only |
| Edge | `crates/edge/` | `hrn-edge-{ast,http,ipc,llm,mcp,oauth,proc,rt,store,tools}` | Kernel, Edge | listed in [`deps.allow`](../deps.allow) |
| Engine | `crates/engine/` | `hrn-agents`, `hrn-mux` | Kernel, Edge, Harness, Engine | `deps.allow` |
| Module | `crates/modules/` | `hrn-mod-{ast,browser,checkpoint,edit,find,fs,hooks,lsp,meta,shell,web}` | Kernel, Edge | none (`tokio` as a dev-dependency only) |
| Front | `crates/front/` | `hrn-tui` | Kernel, `hrn-edge-ipc` | `deps.allow` |
| Bin | `crates/bins/` | `hrn`, `hrn-ast`, `hrn-relay` | anything but Xtask; another Bin only as a dev-dependency | `deps.allow` |
| Xtask | `xtask/` | `xtask` | nothing | `deps.allow` |

What each part does:

- `hrn-kernel`: the canonical IR with no I/O: messages, `AgentEvent`, DAG node types, approval and ask requests, and the port traits (`LlmProvider`, `Tool`, `HarnessHook`, `ApprovalGate`, `AskHandler`, `SessionStore`).
- `hrn-harness`: the native agent loop (`AgentRuntime`, also called NativeLoop), subagent profiles, compaction, discovery and scope enforcement.
- `hrn-edge-*`: adapters for I/O. `hrn-edge-ipc` is the shared wire contract: daemon HTTP/SSE/WS servers and clients, all mux DTOs, `RunFile`, the `HRN_TOOL_SOCK` bridge and the ACP credential proxy. `hrn-edge-proc` owns `PtyPane`, `VirtualPane`, process jobs and git worktrees.
- `hrn-agents` (`crates/engine/agents`): clients for structured agent protocols. Stdio NDJSON JSON-RPC framing (`rpc`), the ACP client used for `agy acp`, `hrn acp-worker` and the Zed supervisor (`acp_client`), the four backends (`hrn_acp`, `codex`, `claude`, `agy`) behind the `AgentSession` trait, sanitized worker environments (`env`), and watchdogs (`supervise`).
- `hrn-mux` (`crates/engine/mux`): the multiplexer engine. `MuxManager`, CLI drivers and hook installation, hook ingestion, orchestrator wakeups (`notify`), session persistence, flat subagents, the per-tab tool bridge, the structured tab runtime, `tab_events.sqlite` (`event_store`) and PTY transcript tailing (`pty_transcript`).
- Modules: optional tools and hooks, each registered through `pub fn register(&mut Registry)` and wired only in [`crates/bins/harness/src/modules.rs`](../crates/bins/harness/src/modules.rs).
- `hrn-tui`: the inline `hrn chat` UI and the `hrn mux` TUI client (Monitor Dashboard, PTY viewport).
- `hrn` (`crates/bins/harness`): CLI, config, daemon wiring, the `hrn mux` TUI bootstrap, statusline renderer, ACP server and `hrn acp-worker`, and the `MuxHost` implementation.

Modules cannot reach the engine crates, and frontends cannot reach the engine, harness or modules. A module can be deleted with its directory: `cargo xtask removability` builds and tests the binary with each module left out in turn.

## `MuxHost`

`hrn-mux` does not depend on the binary. The few things it needs from it go through [`MuxHost`](../crates/engine/mux/src/host.rs):

```rust
pub trait MuxHost: Send + Sync + 'static {
    fn save_mux_config(&self, config_path: &Path, cfg: &MuxConfigDto) -> Result<()>;
    fn create_worktree_isolator(&self, _artifacts: Option<Arc<ArtifactStore>>)
        -> Option<Arc<dyn WorktreeIsolator>> { None }
    fn resolve_self_exe(&self) -> Result<PathBuf> { /* current hrn binary */ }
    fn active_profile(&self) -> Option<String> { /* HRN_PROFILE */ }
}
```

The binary implements it in [`crates/bins/harness/src/mux/host.rs`](../crates/bins/harness/src/mux/host.rs) (TOML editing through `toml_edit`, the git worktree isolator). `NoopMuxHost` is used in tests. The daemon hands `MuxManager` the shared `Arc<RwLock<AgentRuntime>>`, so tools added after MCP warm-up are visible to `HRN_TOOL_SOCK` and Tier A subagents.

## Wire compatibility

All wire surfaces share one version, `IPC_PROTOCOL_VERSION = 1` ([`protocol.rs`](../crates/edge/ipc/src/protocol.rs)): HTTP/SSE/WS routes, the `HRN_TOOL_SOCK` line protocol, hook ingestion, the ACP credential proxy routes, `run.json`, and the `HRN_*` environment contract. It is reported in `GET /v1/health` and `run.json`, with defaults for older daemons.

Changes inside version 1 are additive:

- `TabTransport`, `StructuredProtocol`, `TabEvent`, `ToolStatus`, `MuxEvent` and the kernel's `AgentEvent` each have a `#[serde(other)] Unknown` variant, so old clients skip new variants.
- New fields are optional with serde defaults.
- New features are announced as capability strings on `/v1/health` and `run.json` (`tab_events_sse`, `file_diff`, `tool_duration`, `tool_status`, `pty_jsonl_transcript`, `artifacts`, `context_window`).
- `TabTransport::Pty` is the serde default and is omitted from `TabDto`; the IDE bridge transport keeps its `"acp"` wire tag.

An incompatible change to any of these surfaces must bump `protocol_version`.

## Tab transports

A tab is one `TabDto` whatever drives it:

- `pty`: the CLI runs in its own ConPTY with hooks and transcript tailing ([HRN_MUX_SPEC.md](HRN_MUX_SPEC.md)).
- `structured`: the daemon runs the agent's machine protocol and turns it into `TabEvent`s.
- `acp`: an IDE session (Zed) bridged in by `hrn acp` over `/v1/mux/acp/bridge`.

Structured backends (all in `hrn-agents`, each child in its own process job with a sanitized environment that keeps only `HRN_CONFIG`/`HRN_PROFILE` from the parent plus the tab's own `HRN_*` variables):

| Protocol | Driver | Launch | Default for driver | `switch_to_pty` |
| --- | --- | --- | --- | --- |
| `hrn_acp` | `hrn` | `hrn acp-worker --mcp daemon` (ACP v1 plus `_hrn/fork`, `_hrn/rewind`, `_hrn/compact`, `_hrn/ask`) | no, PTY | yes |
| `codex_app_server` | `codex` | `codex -c shell_environment_policy.set.HRN_*=... -c sandbox_workspace_write.network_access=true app-server --stdio` | yes; falls back to PTY with a diagnostic if the app-server schema check or launch fails | yes |
| `claude_stream_json` | `claude` | `claude -p --input-format stream-json --output-format stream-json --verbose --include-partial-messages --replay-user-messages --permission-prompts host --permission-prompt-tool stdio` (+ `--resume`) | no, PTY | yes |
| `agy_acp` | `agy` | `agy acp --stdio`, with no MCP servers passed on `session/new` | no, PTY | no |

Backend notes:

- Codex: the `app-server generate-json-schema` check is cached per `codex --version`. `HRN_*` variables are passed through `shell_environment_policy.set` because Codex drops `*TOKEN*` variables from tool shells by default.
- Claude: one long-lived process per tab. Stdout is drained while a `can_use_tool` request waits for the user, and cancel denies open permission requests before sending the interrupt.
- AGY: an idle watchdog (90 s without stream output during a turn) and an RSS watchdog (4 GiB) emit warning `diagnostic` events; the idle one also sets the tab's `attention` to `stalled` until the next turn starts. These are the only backend watchdogs.
- Capabilities come from the backend: ACP backends read `initialize`, so `fork` and `images` depend on the installed `agy` version.

`hrn mux new --transport auto|pty|structured` and `CreateTabRequest.transport` pick the transport. `POST /v1/mux/tabs/{id}/switch-transport` moves a live tab between PTY and its structured protocol: it requires a `cli_session_id`, refuses a busy tab with `409` unless forced, tears down the old process tree, increments the generation, rotates the tab and hook tokens (so late hooks and `hrn sub` calls from the old process are rejected), and resumes the native session on the new transport.

## Tab events

Structured tabs, and Claude/AGY PTY tabs through transcript tailing, produce a typed `TabEvent` stream:

- Stored in `<data dir>/tab_events.sqlite` (WAL), separate from the native session DAG store. Every persisted event gets a per-tab `seq` that only grows, across restarts and transport switches, and is committed before it is broadcast.
- Streaming deltas (`text_delta`, `thinking_delta`, `tool_delta`) are live-only on a per-tab channel; they never enter SQLite or the global `MuxEvent` bus. The finished text is persisted as `assistant_message` and `turn_done`.
- Clients read `GET /v1/mux/tabs/{id}/events?after_seq=N` (or `Last-Event-ID`) and get the stored backlog followed by live events.
- Outputs and diffs over 32 KiB are spilled to `<data dir>/mux-artifacts/<tab_id>/` and served by the artifacts route.
- PTY transcript tailing polls every 500 ms, imports at most the last 4 MiB of an existing transcript, and deduplicates entries by their `uuid` so `--resume` copying history into a new file does not repeat it.

The full event list and payloads are in [DAEMON_HTTP_API.md](DAEMON_HTTP_API.md#tab-events).

## Clients

- `hrn` (bare) and `hrn mux`: the terminal client. Structured tabs appear there as a read-only virtual pane with a text mirror of the events.
- [hrn-desk](https://github.com/hrn-rs/hrn-desk): the desktop client built on [gpui-hrn](https://github.com/hrn-rs/gpui-hrn). It renders the typed event stream (tool cards, diffs, approvals, todos, context usage) and talks to the daemon only over the HTTP API, discovering it through `run.json`.
- Phone PWA, served by `hrn-edge-ipc`: the daemon's opt-in `[remote]` listener (managed from hrn-desk through `/v1/remote/*`), `hrn remote pair` for the same tabs behind a reverse proxy on a Unix socket, and `/remote` in `hrn chat` to mirror one live session.

## Status against the spec

The spec planned waves W0 to W5. W0 to W4 shipped; W5 did not, and its UI part moved out of this repository.

| Wave | Planned | State in `v0.1.0` |
| --- | --- | --- |
| W0 | `Unknown` variants, `protocol_version`, shared runtime for the mux | Done. |
| W1 | `Layer::Engine`, `hrn-mux` moved to `crates/engine/mux`, `MuxHost`, `lock_unpoisoned` in `hrn-edge-rt` | Done. |
| W2 | `hrn-agents` with `rpc` and `acp_client`; Zed supervisor on top of it | Done. |
| W3 | `TabEvent`, `BackendCaps`, `tab_events.sqlite`, events SSE, `hrn_acp` and `codex_app_server` | Done. |
| W4 | `claude_stream_json`, `agy_acp`, `switch-transport` | Done. |
| W5 | `apps/ui` SPA, `crates/front/web`, structured rendering in `hrn-tui`, splitting `manager.rs` | Not done. The desktop UI is the separate hrn-desk repository; there is no `crates/front/web` or `apps/ui`; `hrn-tui` shows structured tabs as text; `manager.rs` is still one large file with a `manager/pty_events.rs` submodule. |

Where the shipped wire format differs from the spec text:

- `TabEvent` is tagged by `type`, not `kind`, and does not wrap `AgentEvent`. It has its own variants (`turn_start`, `assistant_message`, `tool_start`, `tool_update`, `tool_done`, `llm_call`, `turn_done`, ...).
- The spec's `PlanUpdated` is `todos_updated` (phases of todo items), and `StderrLine` was dropped: stderr is batched into a `diagnostic` event with an artifact. `diagnostic` has no `code` field.
- `file_diff` has `state` (`proposed`, `applied`, `rejected`) instead of `applied: bool`, plus `added`/`removed` line counts.
- `BackendCaps` fields are `structured`, `streaming_thinking`, `tool_approvals`, `fork`, `rewind`, `compact`, `ask_form`, `images`, `switch_to_pty`. The spec's `parallel_tool_calls`, `interactive_approvals`, `mid_turn_steer`, `load_session` and `manual_compact` do not exist.
- `TabEventEnvelope` also carries `tab_id`, `turn_id`, `step_id` and `sub_id`.
- The IDE transport variant is `TabTransport::Acp`, not `ExternalAcp`; the wire tag is `"acp"` as planned.
- `hrn_acp` reports `switch_to_pty: true`.
- Artifacts live in `<data dir>/mux-artifacts/<tab_id>/`, not `.hrn/tabs/<tab_id>/artifacts/`.
- `MuxHost::save_mux_config` takes the config path, and `create_worktree_isolator` returns an `Option`.
