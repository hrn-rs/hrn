# `hrn daemon` HTTP API

This is the loopback HTTP contract that `hrn` clients use: the `hrn mux` TUI, `hrn sub`, `hrn hook-sink`, `hrn acp`, and the desktop client [hrn-desk](https://github.com/hrn-rs/hrn-desk). It describes `protocol_version` 1 as shipped in `v0.1.0`.

The wire types live in `hrn-edge-ipc`:

- [`crates/edge/ipc/src/protocol.rs`](../crates/edge/ipc/src/protocol.rs): `HealthResponse`, capability strings, `/v1/sessions/*` DTOs.
- [`crates/edge/ipc/src/mux_protocol.rs`](../crates/edge/ipc/src/mux_protocol.rs): tabs, workspaces, `TabEvent`, `MuxEvent`, request bodies.
- [`crates/edge/ipc/src/auth.rs`](../crates/edge/ipc/src/auth.rs): `RunFile`.
- Routing: [`server.rs`](../crates/edge/ipc/src/server.rs) and [`mux_server.rs`](../crates/edge/ipc/src/mux_server.rs).

If this page and those files disagree, the code wins.

## Discovery

A running daemon writes `run.json` into the per-user data directory:

| Platform | Default path |
| --- | --- |
| Windows | `%LOCALAPPDATA%\harness\run.json` |
| Linux / macOS | `$XDG_DATA_HOME/harness/run.json`, else `~/.local/share/harness/run.json` |

With a profile (`HRN_PROFILE=<name>` or `--profile <name>`) the directory is `<data dir>/profiles/<name>/`. On Unix the file is mode `0600`.

```json
{
  "pid": 12345,
  "addr": "127.0.0.1:53111",
  "token": "<64 hex chars>",
  "host_key": "SHA256:<hex>",
  "started_at_ms": 1765600000000,
  "protocol_version": 1,
  "capabilities": ["file_diff", "tool_duration", "..."]
}
```

`addr` is always a loopback address. `protocol_version` and `capabilities` default to `1` and `[]` when absent (older daemons).

## Transport rules

- Plain HTTP/1.1 on `127.0.0.1`. The `Host` header must be a loopback host, and any request carrying an `Origin` header is rejected with `403`. Browser pages cannot talk to the daemon directly.
- JSON bodies in and out. Errors are `{"error": "<message>", "code": "<kind>"}` with the status of that kind; see [Errors](#errors).
- Unknown fields are ignored and every enum on the wire has an `unknown` fallback (`#[serde(other)]`), so a client built for protocol 1 keeps parsing payloads from a newer daemon. New fields are additive and optional.

## Authentication

| Scope | Token | Accepted on |
| --- | --- | --- |
| Admin | `run.json` `token` | everything below |
| Workspace (L2) | `HRN_WS_TOKEN` of that workspace | `/v1/ws/{ws_id}/*` |
| Tab (L1) | `HRN_TAB_TOKEN` of that tab | `/v1/tabs/{tab_id}/sub/*`, `/v1/tabs/{tab_id}/hooks` |
| Hook | per-tab hook token (`HRN_HOOK_TOKEN`) | `POST /api/hooks/{tab_id}[/{sub_id}]` |

Send it as `Authorization: Bearer <token>`. The PTY WebSocket (`GET /v1/mux/panes/{pane_id}/ws`) also accepts `?token=<token>` because browsers cannot set headers on a WebSocket upgrade.

Tab and hook tokens are rotated when a tab restarts or switches transport; requests from the previous process then fail.

## Health

`GET /v1/health` (admin):

```json
{
  "status": "ok",
  "pid": 12345,
  "version": "0.1.0",
  "host_key": "SHA256:<hex>",
  "sessions": 0,
  "protocol_version": 1,
  "capabilities": ["file_diff", "tool_duration", "tool_status", "pty_jsonl_transcript", "artifacts", "tab_events_sse", "context_window", "mux_events_replay", "typed_errors", "prompt_queue"]
}
```

`sessions` counts native `/v1/sessions` sessions, not mux tabs. Capabilities are additive feature flags; a client should check for a string before relying on the feature:

| Capability | Meaning |
| --- | --- |
| `tab_events_sse` | `GET /v1/mux/tabs/{id}/events` is available. |
| `file_diff` | Structured backends emit `file_diff` events. |
| `tool_duration` | `tool_done.duration_ms` is filled in when it can be measured. |
| `tool_status` | Tool events report `is_error` / `exit_code`, and `tool_update` carries a status. |
| `pty_jsonl_transcript` | Interactive Claude and AGY PTY tabs also get a `TabEvent` stream, tailed from the CLI's JSONL transcript. |
| `artifacts` | Large payloads are spilled and served at `GET /v1/mux/tabs/{id}/artifacts/{artifact_id}`. |
| `context_window` | `llm_call` and `turn_done` carry `context_window` (and `context_used`) when known. |

| `mux_events_replay` | `GET /v1/mux/events` resumes from `after_seq` / `Last-Event-ID` and reports gaps as `event: resync`. |
| `typed_errors` | Error bodies carry `code`, and statuses follow the table in [Errors](#errors). |
| `prompt_queue` | A prompt to a busy structured tab waits in `queued_prompts` and can be cancelled or steered, see [Prompt queue](#prompt-queue). |

`POST /v1/shutdown` (admin) stops the daemon. `hrn mux stop` uses it.

## Errors

Every error body is

```json
{"error": "not found: unknown tab `tab_9`", "code": "not_found"}
```

`error` is for people and may change; `code` is stable and is what a client should branch on. The status follows from the code, decided in one place (`ErrorKind` in `crates/edge/ipc/src/http_util.rs`), the same on every route:

| `code` | Status | Meaning |
| --- | --- | --- |
| `bad_request` | `400` | Malformed JSON, invalid field, unsupported option for this tab or driver. |
| `unauthorized` | `401` | Missing or wrong token. |
| `forbidden` | `403` | Token of another tab or workspace, `Origin` header, view-only session. |
| `not_found` | `404` | Unknown route, or the addressed workspace / tab / pane / subagent / artifact does not exist (or was closed while the request ran). |
| `method_not_allowed` | `405` | Route exists, method does not. |
| `conflict` | `409` | Another operation holds the entity: the tab is already restarting or switching transport, a `working` tab without `force`, a session already open in another tab. Retry later. |
| `invalid_state` | `409` | The entity exists but its state forbids the call: the tab has exited, its ACP bridge is disconnected, it is owned by an external ACP host, it has no `cli_session_id` yet, it is not PTY-backed. Retrying will not help until the state changes. |
| `payload_too_large` | `413` | Body over 2 MiB. |
| `internal` | `500` | Daemon-side failure: storage (SQLite), I/O, provider. A storage failure is never reported as `404`. |
| `not_implemented` | `501` | Mux route on a daemon started without mux. |

The phone web API adds `unsupported_media_type` (`415`), `rate_limited` (`429`) and `unavailable` (`503`) from the same table.


Daemons without `typed_errors` (0.1.0) send only `{"error": "..."}`, answer `500` for an exited tab, `404` for any storage failure, and `400` or `409` for the same restart conflict depending on the route. Treat a missing `code` as "unknown kind" and fall back to the status.

## Mux routes (admin token)

All paths below are under `/v1/mux` and need the admin token.

### Workspaces

| Method and path | Body | Response |
| --- | --- | --- |
| `GET /workspaces` | - | `WorkspaceDto[]` |
| `POST /workspaces` | `{"cwd": "...", "name"?: "..."}` | `201` `WorkspaceDto` |
| `POST /workspaces/{id}/rename` | `{"name": "..."}` | `WorkspaceDto` |
| `POST /workspaces/{id}/close`, `DELETE /workspaces/{id}` | - | `{"ok": true}` |

`WorkspaceDto`: `id`, `index`, `name`, `cwd`, `git_branch?`, `created_at_ms`, `updated_at_ms`.

### Tabs

| Method and path | Body | Response |
| --- | --- | --- |
| `GET /tabs` | - | `TabDto[]` |
| `GET /tabs/{id}` | - | `TabDto` |
| `POST /tabs` | `CreateTabRequest` | `201` `TabDto` |
| `POST /tabs/{id}/rename` | `{"title": "..."}` | `TabDto` |
| `POST /tabs/{id}/prompt` | `SendPromptRequest` | `202` `SendPromptResponse` |
| `DELETE /tabs/{id}/queue/{queued_id}` | - | `TabDto` |
| `POST /tabs/{id}/queue/{queued_id}/steer` | - | `202` `TabDto` |
| `POST /tabs/{id}/cancel` | - | `{"ok": true}` |
| `POST /tabs/{id}/restart` | `RestartTabRequest` | `TabDto` |
| `POST /tabs/restart` | `RestartTabsRequest` | `{"restarted": TabDto[], "failed": [{"tab_id", "error"}]}` |
| `POST /tabs/prune` | - | `{"pruned_tab_ids": [...]}` |
| `POST /tabs/wait` | `WaitTabsRequest` | `{"timed_out", "matched_tab_ids", "tabs"}` |
| `POST /tabs/{id}/close`, `DELETE /tabs/{id}` | - | `{"ok": true}` |
| `GET /tabs/{id}/events` | - | SSE, see [Tab events](#tab-events) |
| `GET /tabs/{id}/artifacts/{artifact_id}` | - | raw bytes |
| `POST /tabs/{id}/approve` | `{"id": "...", "decision": ApprovalDecision}` | `{"ok": true}` |
| `POST /tabs/{id}/ask` | `{"id": "...", "answers"?: {...}}` | `{"ok": true}` |
| `POST /tabs/{id}/command` | `TabSessionActionRequest` | `{"ok": true}` |
| `POST /tabs/{id}/switch-transport` | `{"transport": TabTransport, "force"?: bool}` | `TabDto` |

`approve`, `ask` and `command` only work on structured tabs; the backend's `capabilities` says which actions it supports.

`CreateTabRequest`:

```json
{
  "driver": "claude",
  "cwd": "C:/src/project",
  "workspace_id": "ws_project",
  "title": "review",
  "model": "opus",
  "role": "session",
  "cols": 120,
  "rows": 40,
  "initial_prompt": "...",
  "notify_tab_id": "tab_0",
  "resume_session_id": "<native session id>",
  "fresh": false,
  "transport": {"kind": "structured", "protocol": "claude_stream_json"}
}
```

Only `driver` and `cwd` are required. `driver` is one of `claude`, `codex`, `agy`, `hrn`, `shell`; `role` is `session` (default), `subdirector` or `director`. Without `transport` the daemon picks the driver default: `codex` starts on `codex_app_server` (falling back to PTY if the app-server cannot start), every other driver starts on PTY.

`SendPromptRequest`: `{"prompt": "...", "notify_tab_id"?: "...", "client_msg_id"?: "...", "mode"?: "queue" | "steer"}`. `client_msg_id` comes back on the matching `turn_start` event so a client can reconcile an optimistic echo; the last 64 ids per tab are remembered and a repeated id is not sent twice (a repeat of a still-queued prompt answers with that queue item).

`SendPromptResponse`: `{"ok": true, "delivery": "sent" | "queued", "queued"?: QueuedPrompt, "position"?: 1}`. Daemons before `prompt_queue` answer `{"ok": true}`, which means `sent`.

### Prompt queue

With the `prompt_queue` capability, a prompt sent to a structured tab (`transport.kind` `structured` or `acp`) whose `status` is `working` or `waiting_input`, or whose queue is not empty, is not handed to the agent. It is appended to the tab's `queued_prompts` and the response says `"delivery": "queued"` with its 1-based `position`. When the running turn ends (`turn_done`, or `turn_error` on a structured tab) the daemon sends the oldest queued prompt; the next one waits for that turn, and so on. Every change to the queue comes as a `tab_updated` event on `GET /v1/mux/events`. A queued prompt keeps its `client_msg_id`, so its `turn_start` can be matched as usual. `notify_tab_id` is armed when the prompt is actually sent.

`QueuedPrompt`: `{"id": "qp_7", "prompt": "...", "client_msg_id"?: "...", "queued_at_ms": 1765600000000, "steer"?: true}`.

- `DELETE /tabs/{id}/queue/{queued_id}` drops a queued prompt; `404` once it was sent or dropped.
- `POST /tabs/{id}/queue/{queued_id}/steer` moves it to the front, marks it `steer`, and interrupts the running turn (as `POST /tabs/{id}/cancel`); the prompt goes out when the interrupted turn ends.
- `"mode": "steer"` on `POST /tabs/{id}/prompt` does both in one call. On an idle tab with an empty queue it just sends.
- An external ACP tab (`{"kind": "acp"}`) queues, but cannot be interrupted, so a steered prompt only moves to the front.
- PTY tabs never queue in the daemon: the prompt is typed in right away and the CLI holds it as type-ahead (Codex PTY tabs use `codex queue` after the first prompt). `mode` is ignored there.
- If the tab exits, its queued prompts are dropped.

`TabSessionActionRequest` is tagged by `action`:

```json
{"action": "fork", "from_id": "...", "label": "..."}
{"action": "rewind", "target_id": "...", "turns": 1}
{"action": "compact"}
{"action": "set_model", "model": "..."}
{"action": "set_mode", "mode": "plan"}
```

`ApprovalDecision` (from `hrn-kernel`) is tagged by `decision`:

```json
{"decision": "approve", "scope": "once"}
{"decision": "deny"}
{"decision": "deny_and_send", "message": "use the other file"}
```

`scope` is `once`, `file`, `directory`, `tool_session` or `persistent`.

### Switching transport

`POST /v1/mux/tabs/{id}/switch-transport` moves a tab between PTY and its structured protocol while keeping `tab_id`, workspace and event history:

- The target must be `{"kind": "pty"}` or the structured protocol that belongs to the tab's driver (`hrn` -> `hrn_acp`, `codex` -> `codex_app_server`, `claude` -> `claude_stream_json`, `agy` -> `agy_acp`).
- Switching a structured tab to PTY requires `capabilities.switch_to_pty`. It is `false` for `agy_acp`.
- The tab needs a `cli_session_id` to resume. A `working` tab returns `409` unless `force: true`, which cancels the turn first.
- The daemon stops the old process tree, increments the transport generation, rotates the tab tokens, resumes the native session on the new transport and emits a `transport_switched` event.

There is no `hrn mux` subcommand for this route yet.

### Panes (PTY)

| Method and path | Body | Response |
| --- | --- | --- |
| `GET /panes/{pane_id}/snapshot` | - | `PaneSnapshotDto` |
| `POST /panes/{pane_id}/input` | `{"data_base64"?, "text"?, "bracketed_paste"?, "submit_enter"?}` | `{"ok": true}` |
| `POST /panes/{pane_id}/resize` | `{"cols": 120, "rows": 40}` | `{"ok": true}` |
| `GET /panes/{pane_id}/ws` | WebSocket upgrade, optional `?cols=&rows=` | binary PTY stream |

`PaneSnapshotDto`: `pane_id`, `cols`, `rows`, `cursor_row`, `cursor_col`, `alive`, `screen_text`, `state_ansi_base64`.

On the WebSocket the daemon first sends the current screen state as one binary frame, then raw PTY output (coalesced up to 64 KiB per frame). If the client falls behind, the daemon sends a fresh screen snapshot. The client writes raw input as binary frames or sends JSON text frames `{"type": "input", "data": "..."}` and `{"type": "resize", "cols": 120, "rows": 40}`. Structured tabs have a read-only virtual pane; input to it is ignored.

### Config and the global event bus

| Method and path | Body | Response |
| --- | --- | --- |
| `GET /config` | - | `MuxConfigDto` |
| `PUT /config` or `POST /config` | `MuxConfigDto` | saved `MuxConfigDto` |
| `GET /events` | optional `?after_seq=N` or `Last-Event-ID` | SSE `event: mux` (`MuxEventEnvelope`) and `event: resync` |
| `GET /acp/bridge` | WebSocket upgrade | `hrn acp` bridge (Zed) |

`MuxEventEnvelope` is `{"seq", "timestamp_ms", "event"}` where `event.type` is one of `workspace_created`, `workspace_updated`, `workspace_closed`, `tab_created`, `tab_updated`, `tab_closed`, `subagent_updated`, `chat_message`, `hook_received`, `config_updated`. Each frame's SSE `id:` is its `seq`.

Resuming the global bus (capability `mux_events_replay`):

- `seq` rises by one per event. A daemon run starts numbering at its boot time in Unix milliseconds, so seqs keep rising across restarts and a cursor from an earlier run is never mistaken for one of this run.
- The daemon keeps the newest 1024 envelopes in memory. Reconnect with `?after_seq=N` or `Last-Event-ID: N` (the query wins); the daemon replays the retained envelopes with `seq > N`, then goes live without gaps or duplicates. `0` or no cursor means live only.
- When it cannot honour the cursor (older than the window, newer than the last seq, or from another run), or when a slow reader overflowed the live channel, it sends

  ```
  event: resync
  data: {"reason": "cursor_unknown" | "lagged", "missed": 36?, "latest_seq": 1765000000123?}
  ```

  and keeps streaming live events. The client re-reads `GET /v1/mux/workspaces` and `GET /v1/mux/tabs` and carries on with the stream. Clients that predate it ignore the unknown event name; its `data` does not parse as a `MuxEventEnvelope`.

Without the capability (0.1.0) the bus has no replay and a dropped frame shows only as a `: lagged <n> events` comment; re-read `GET /v1/mux/tabs` after every reconnect.

## `TabDto`

```json
{
  "id": "tab_3",
  "index": 3,
  "workspace_id": "ws_project",
  "title": "review",
  "driver": "codex",
  "transport": {"kind": "structured", "protocol": "codex_app_server"},
  "cwd": "C:/src/project",
  "pane_id": "pane_tab_3",
  "is_conductor": false,
  "role": "session",
  "status": "idle",
  "model": "<model>",
  "cli_session_id": "<native id>",
  "transcript_path": "...",
  "last_message": "...",
  "chat_history": [],
  "capabilities": {
    "structured": true,
    "streaming_thinking": true,
    "tool_approvals": true,
    "fork": true,
    "rewind": true,
    "compact": true,
    "ask_form": false,
    "images": true,
    "switch_to_pty": true
  },
  "last_seq": 42,
  "pending_approvals": 0,
  "attention": "approval",
  "cols": 120,
  "rows": 40,
  "created_at_ms": 1765600000000,
  "updated_at_ms": 1765600000000,
  "turn_done_at_ms": 1765600000000,
  "queued_prompts": [{"id": "qp_7", "prompt": "...", "queued_at_ms": 1765600000000}],
  "subagents": []
}
```

- `transport` is omitted for PTY tabs. Other values: `{"kind": "structured", "protocol": "hrn_acp" | "codex_app_server" | "claude_stream_json" | "agy_acp"}` and `{"kind": "acp", "client": "zed"}` for a tab bridged from an IDE.
- `status`: `starting`, `idle`, `working`, `waiting_input`, `exited`, `error`.
- `attention` (omitted when `none`): `approval`, `ask`, `error`, `stalled`. It lets a client show an inbox without opening every tab's event stream.
- `capabilities` is present on structured tabs and absent on plain PTY tabs.
- `queued_prompts` lists prompts waiting for the running turn, oldest first (see [Prompt queue](#prompt-queue)).
- `last_seq` and `pending_approvals` are omitted when zero; `chat_history` and `queued_prompts` are omitted when empty; `exit_code` appears once the main process has exited.
- `subagents` lists `SubagentPaneDto` entries (`id`, `role`, `runtime`, `tier`, `status`, `summary?`, `artifact_path?`, ...).

## Tab events

`GET /v1/mux/tabs/{id}/events` streams `TabEventEnvelope`s as Server-Sent Events:

```text
id: 42
event: tab
data: {"tab_id":"tab_3","seq":42,"generation":1,"timestamp_ms":1765600000000,"turn_id":"t1","event":{"type":"tool_done", ...}}

event: tab
data: {"tab_id":"tab_3","seq":0,"generation":1,"timestamp_ms":1765600000001,"event":{"type":"text_delta","delta":"Hel"}}

: ping
```

- Persisted events have `seq >= 1`, strictly increasing per tab across restarts and transport generations. They are written to `tab_events.sqlite` before they are broadcast.
- `text_delta`, `thinking_delta` and `tool_delta` are live-only: `seq` is `0` and the frame has no `id:` line. They are never replayed; the finished text arrives as `assistant_message` / `turn_done`.
- Resume with `?after_seq=N` or the `Last-Event-ID` header (the query wins). The daemon replays persisted events with `seq > N`, then switches to live events without gaps or duplicates.
- `: ping` comments arrive every 15 s. A `: lagged <n> events` comment means live events were dropped for a slow reader; reconnect with the last seen `seq` to refill from SQLite.
- Structured tabs and Claude/AGY PTY tabs (with `pty_jsonl_transcript`) produce events. Other tabs return a stream with only the replay.

Event types (`event.type`):

| Type | Fields |
| --- | --- |
| `turn_start` | `turn_id`, `user_text`, `client_msg_id?` |
| `thinking_delta` | `delta`, `block_id?` (live only) |
| `text_delta` | `delta`, `block_id?` (live only) |
| `assistant_message` | `text`, `thinking?` |
| `tool_start` | `call_id`, `name`, `arguments` (JSON string) |
| `tool_delta` | `call_id`, `delta`, `block_id?` (live only) |
| `tool_update` | `call_id`, `status` (`pending`, `running`, `ok`, `error`), `title?`, `kind?` |
| `tool_done` | `call_id`, `name`, `output`, `is_error`, `duration_ms?`, `exit_code?`, `artifact?` |
| `file_diff` | `call_id`, `path`, `unified_diff`, `state` (`proposed`, `applied`, `rejected`), `artifact?`, `added?`, `removed?` |
| `approval_requested` | `request` (`id`, `session_id`, `call_id?`, `tool_name`, `summary`, `diff?`, `reason?`, `targets?`) |
| `approval_resolved` | `id`, `decision`, `resolved_by?` |
| `ask_requested` | `request` (`hrn_kernel::AskRequest` form) |
| `ask_resolved` | `id`, `answered`, `resolved_by?` |
| `todos_updated` | `phases`: `[{"name", "tasks": [{"content", "status"}]}]` |
| `subagent_activity` | `sub_id`, `role`, `status`, `tier?`, `parent_call_id?`, `summary?` |
| `llm_call` | `model`, `first_token_ms?`, `duration_ms`, `finish_reason`, `usage?`, `context_window?`, `context_used?` |
| `turn_done` | `turn_id`, `model?`, `text`, `usage?`, `context_window?`, `context_used?` |
| `turn_error` | `turn_id`, `code`, `message` |
| `diagnostic` | `severity` (`info`, `warning`, `error`), `message`, `artifact?` |
| `transport_switched` | `from`, `to`, `generation` |

Readers must skip types they do not know; they decode as `unknown`.

Notes on specific fields:

- `tool_update` follows ACP `tool_call_update`; the daemon also emits `running` right after `tool_start`.
- `duration_ms` on `tool_done` is measured by the daemon from `tool_start` when the backend does not report it.
- `usage` is `{"prompt_tokens", "completion_tokens", "total_tokens", "cache_read_tokens"?, "cache_write_tokens"?, "reasoning_tokens"?, "cost_micros"?}`. On `turn_done` it is the turn total. `context_used` is the size of the last request's prompt (including cache reads and writes), which is what a context meter should show; `context_window` is the model's window.
- `approval_resolved.resolved_by` is `user`, `policy`, `timeout` or `cancel`. With no client attached to a tab's event stream, a pending approval is denied after 15 minutes (`HRN_APPROVAL_TIMEOUT_SECS` overrides).

## Artifacts

`tool_done.output` and `file_diff.unified_diff` larger than 32 KiB are cut to a 4 KiB preview and the full text is stored under `<data dir>/mux-artifacts/<tab_id>/`. The event then carries `artifact: {"id", "bytes", "mime"}` (`text/plain` or `text/x-diff`).

`GET /v1/mux/tabs/{tab_id}/artifacts/{artifact_id}` returns the raw bytes with that MIME type, `Cache-Control: no-store` and `X-Content-Type-Options: nosniff`. Ids are plain file names (`[A-Za-z0-9._-]`, at most 128 characters, no leading dot); anything else is `400`. Each new spill prunes the tab's artifacts older than 24 hours and keeps the directory under 64 MiB, so an old `artifact` reference can return `404`.

## Scoped routes

These are used by agents inside tabs, not by UI clients.

Workspace scope (`HRN_WS_TOKEN` or admin), used by Sub-directors:

- `GET|POST /v1/ws/{ws_id}/tabs`, `GET|DELETE /v1/ws/{ws_id}/tabs/{tab_id}`
- `POST /v1/ws/{ws_id}/tabs/{tab_id}/{prompt|rename|restart|close}`
- `POST /v1/ws/{ws_id}/tabs/{restart|prune|wait}`
- `GET /v1/ws/{ws_id}/panes/{pane_id}/snapshot`

Tab scope (`HRN_TAB_TOKEN` or admin), used by `hrn sub`:

- `GET /v1/tabs/{tab_id}/sub`, `GET /v1/tabs/{tab_id}/sub/{sub_id}`
- `POST /v1/tabs/{tab_id}/sub/{spawn|batch|wait}`
- `POST /v1/tabs/{tab_id}/hooks`

Hook ingestion (hook token), used by `hrn hook-sink`:

- `POST /api/hooks/{tab_id}` and `POST /api/hooks/{tab_id}/{sub_id}` with `{"driver", "event", "payload"}`.

## Phone remote (admin token)

The daemon can bind a second, opt-in listener for the phone PWA (`[remote]` in `config.toml`). These loopback routes manage it; the phone listener itself never serves `/v1/*`.

- `GET /v1/remote`: status (`config`, `bound`, `candidates`, `devices_active`, `warning`, `error`).
- `PUT /v1/remote/config` with `{"enabled", "bind", "port", "public_url", "pair_ttl_secs", "default_role"}`: apply and persist; `bind` is `loopback`, `tailscale`, `lan`, `all` or an IP.
- `POST /v1/remote/pairings` with optional `{"role", "ttl_secs"}`: mint a single-use code; `201` with `url`, `alt_urls`, `deep_link`, `expires_ms`, `role`, `qr`.
- `GET /v1/remote/devices`, `POST /v1/remote/devices/revoke-all`, `POST /v1/remote/devices/{id}/revoke`.

## Native sessions

`/v1/sessions/*` serves `hrn` NativeLoop sessions (used by `hrn attach` and `hrn remote`): `GET /v1/sessions`, `POST /v1/sessions`, `GET /v1/sessions/{id}/events` (SSE `event: agent`), and `POST /v1/sessions/{id}/{turns|steer|interrupt|approve|restore}`. It is separate from the mux tab model.
