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
  "capabilities": ["file_diff", "tool_duration", "tool_status", "pty_jsonl_transcript", "artifacts", "tab_events_sse", "context_window", "mux_events_replay", "typed_errors", "prompt_queue", "remote_pairing", "remote_e2ee_v1", "remote_relay_v2", "update", "attachments"]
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
| `remote_pairing` | `/v1/remote/*` manages the phone listener, pairing codes and paired devices, see [Phone remote](#phone-remote-admin-token). |
| `remote_e2ee_v1` | Phones connect through the encrypted tunnel on `/ws/c` and pair with a code confirmed on the computer: `POST /v1/remote/pairings` plus the long-poll and `decide` routes. |
| `remote_relay_v2` | `PUT /v1/remote/config` accepts `relay_url` and `relay_token`, the daemon keeps a connection to that relay, and `GET /v1/remote` reports it in `relay`. |
| `update` | `/v1/update`, `/v1/update/check` and `/v1/update/stage` are available, see [Updates](#updates-admin-token). |
| `attachments` | `POST /v1/mux/tabs/{id}/attachments` stores an image and `SendPromptRequest.attachments` sends it, see [Attachments](#attachments). |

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
| `POST /tabs/{id}/attachments` | raw image bytes | `201` `{"id", "mime", "bytes", "path"}` |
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

`SendPromptRequest`: `{"prompt": "...", "notify_tab_id"?: "...", "client_msg_id"?: "...", "mode"?: "queue" | "steer", "attachments"?: ["att_..."]}`. `client_msg_id` comes back on the matching `turn_start` event so a client can reconcile an optimistic echo; the last 64 ids per tab are remembered and a repeated id is not sent twice (a repeat of a still-queued prompt answers with that queue item).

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

## Attachments

`POST /v1/mux/tabs/{id}/attachments` takes the image itself as the body (any `Content-Type`). The daemon checks the magic bytes (PNG, JPEG, GIF or WebP, else `415`), caps the body at 10 MiB (`413`) and stores it as `<data dir>/mux-attachments/<tab_id>/att_<32 hex>.<ext>`; the client's file name is never used. A tab holds at most 64 attachments and 256 MiB, and all tabs together 1 GiB (`409` past either). An unknown tab is `404` before the body is read. The directory goes away when the tab closes; a new tab never inherits one, and directories of tabs that are not live are removed when the daemon starts.

`attachments` on `POST /tabs/{id}/prompt` lists up to 8 ids of that tab (`400` for a malformed id or more than 8, `404` for an unknown one). A queued prompt resolves its ids again when it is sent; if one is gone by then the prompt is dropped, with an error `diagnostic` event and the tab's `last_message` saying why. `prompt` may be empty when there is at least one attachment. Delivery depends on the backing:

- PTY tabs and external ACP tabs get the prompt text followed by one `[image: <absolute path>]` line per image; the agent opens the file with its own tools.
- Structured `claude` sends base64 `image` blocks. A file goes as a path line instead when it is over about 3.7 MB, does not end where its format says (truncated), or has a side over 8000 px; structured `codex` sends `localImage` items, structured `agy` and `hrn` send ACP `image` blocks (same checks, 8 MiB) when the agent advertises `promptCapabilities.image` and path lines otherwise.

The `turn_start.user_text` a structured tab emits carries the same `[image: ...]` lines, so every client sees one format. Only the daemon writes such lines: in prompt text from any route (and in orchestrator wakeups) a line starting with `[image: ` (any case, after any indentation) gets a leading U+200B. Clients should still preview only paths that are `att_<32 hex>.<ext>` files directly in that tab's `mux-attachments` directory.

The route and the field exist only on the loopback admin API. The phone listener, the tunnel and the workspace-token routes answer `400` to a prompt with `attachments` and have no upload route.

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

The daemon can bind a second, opt-in listener for phones (`[remote]` in `config.toml`). The loopback routes below manage it. The phone listener itself never serves `/v1/*`. How to set it up for each network: [REMOTE_ACCESS.md](REMOTE_ACCESS.md).

### Status and config

`GET /v1/remote`:

```json
{
  "config": {
    "enabled": true, "bind": "tailscale", "port": 48787, "public_url": "",
    "pair_ttl_secs": 300, "default_role": "control",
    "routes": {"lan": true, "tailscale": true, "relay": true},
    "relay_url": "https://relay.example.net"
  },
  "bound": "100.101.2.3:48787",
  "candidates": [{"kind": "loopback", "ip": "127.0.0.1"}, {"kind": "tailscale", "ip": "100.101.2.3"}],
  "devices_active": 1,
  "relay": {"url": "https://relay.example.net", "state": "connected"},
  "legacy_bearer": false
}
```

- `relay.state` is `off`, `connecting`, `connected` or `error` (with `relay.error`).
- `warning` is `phones_need_repair` when the sealed device store could not be read and was set aside (every phone has to pair again), or `plain_http_lan` / `plain_http_public_url` for an unencrypted older-app path.
- `legacy_bearer` is the value in effect, see [Older phone apps](#older-phone-apps).

`PUT /v1/remote/config` takes the `config` object, applies it (rebinding the listener if needed) and persists it. It answers with the new status.

| Field | Meaning |
| --- | --- |
| `enabled` | Bind the listener at all. |
| `bind` | `loopback`, `tailscale`, `lan`, `all` or a literal IP. |
| `port` | `0` picks a port on first start, which is then kept. |
| `public_url` | Optional `https://` base for the older app's QR (Tailscale Serve, a tunnel). |
| `pair_ttl_secs` | Pairing code lifetime, clamped to 30..3600 s. |
| `default_role` | `control` or `view`. |
| `routes` | `{lan, tailscale, relay}` booleans: which routes phones are told about. Omitted keeps the saved value. |
| `relay_url` | Relay origin, `https://host[:port]` with no path. `""` removes the relay; omitted keeps it. |
| `relay_token` | Relay operator token. Write-only: stored in the sealed store, never echoed. Omitted keeps it. |
| `legacy_bearer` | Allow older bearer apps from non-loopback peers. Omitted keeps the saved value. |

### Pairing

`POST /v1/remote/pairings` with optional `{"role": "view|control", "ttl_secs": 300}` (`ttl_s` is accepted too). `201`:

```json
{
  "id": "pr_...",
  "url": "https://relay.example.net/h/<hid>/#<secret>",
  "alt_urls": ["http://192.168.1.20:48787/#<secret>"],
  "deep_link": "",
  "route": "relay",
  "expires_ms": 1765600300000,
  "role": "control",
  "qr": {"size": 41, "modules_b64": "..."}
}
```

- `url` is the pair link the QR encodes: the bootstrap route (the first enabled of relay, Tailscale, LAN) plus a fragment holding the single-use secret. The fragment never reaches a server. Treat the whole response as a secret and never log it.
- `alt_urls` is the same pairing over the other enabled routes, for "Copy link".
- `qr` is the module grid of `url`, error correction level M, row-major, one bit per module, MSB first.
- `deep_link` is an `hrn://pair?...` link for older app builds, and is empty unless older apps are allowed.
- At most 4 pairings are live at once. `409` when the listener is off or no route is enabled.

`GET /v1/remote/pairings/{id}?wait_ms=25000[&seen=<state>]` is a long-poll. It answers as soon as the state differs from `seen` (without `seen`: from the state this route last reported) or the pairing has finished, and after `wait_ms` (at most 60 000) otherwise:

```json
{"state": "confirm", "request": {"req_id": "rq_...", "label": "iPhone - Safari", "platform": "ios-pwa", "code": "482913"}}
```

| `state` | Meaning |
| --- | --- |
| `waiting` | Nobody has used the code yet. |
| `confirm` | A phone completed the handshake and shows `request.code`. Show label, role and code, and ask the user to compare. |
| `granted` | Allowed; `device_id` is the new device. Terminal. |
| `denied` | Denied on the computer, or no answer within 120 s. Terminal. |
| `expired` | The code's lifetime ran out. Terminal. |
| `contested` | A second phone tried the same code while the first was pairing; both are refused and the code is burned. Terminal. |
| `interrupted` | The phone dropped mid-pairing. The code stays usable until it expires. |

`POST /v1/remote/pairings/{id}/decide` with `{"req_id": "...", "allow": true}` answers `{"state": "granted|denied"}`. A `req_id` that is not the current request gets `409`. There is no way to skip the decision: `hrn remote pair` prompts on its TTY and refuses without one.

`DELETE /v1/remote/pairings/{id}` cancels a pairing and wipes its secret.

### Devices

`GET /v1/remote/devices` lists every paired phone:

```json
[{"id": "dev_9f2c...", "name": "iPhone", "role": "control", "created_ms": 0, "last_seen_ms": 0,
  "kind": "e2ee", "state": "active", "last_route": "relay", "platform": "ios-pwa"}]
```

`kind` is `e2ee` or `legacy`. `state` (`pending|active`), `last_route` (`lan|tailscale|relay`) and `platform` are set for `e2ee` devices; `expires_ms` and `last_ip` for `legacy` ones. A device is `pending` from Allow until its first reconnect with the stored key, and is dropped if that does not happen within 120 s.

- `POST /v1/remote/devices/{id}/revoke` deletes the device, sends `REVOKED` on its open tunnels and closes them. Every later connection attempt from it is refused.
- `POST /v1/remote/devices/revoke-all` does that for every device and also rotates the relay identity, so old pair links and relay paths stop working. `{"revoked": <n>}`.

### Older phone apps

The listener still serves the older bearer API (`POST /api/pair`, `Authorization: Bearer` on `/api/*` and `/ws/pty/*`, `/api/sessions/*`, `/api/proxy-session`) for app builds without the tunnel. `config.legacy_bearer` decides whether non-loopback peers may use it:

- unset: on for a loopback bind (`loopback` or a `127.0.0.0/8` / `::1` address), off for every other bind;
- `false`: those routes answer `404` to every non-loopback peer, so there is no bearer token left to sniff on the network;
- `true`: older apps keep working, at the older plane's security level.

Loopback peers (a local reverse proxy, `tailscale serve`, tests) always get the older API. The PWA shell, `manifest.json`, `sw.js`, icons and `/ws/c` are served either way.

### Tunnel (`/ws/c`)

Phones running the current app or PWA talk only to `GET /ws/c`, a WebSocket on the phone listener (and the same bytes through a relay, below). All protocol frames are binary; the text frames `"ping"` and `"pong"` are keepalives, answered by the listener itself.

1. **Handshake** (`pq-e2ee-v1`, one round trip): ClientHello (1235 B) -> ServerHello (1153 B) -> ClientFinished (33 B). X25519 and ML-KEM-768 ephemeral keys, authenticated by the device key (paired) or by the QR secret (pairing), HKDF-SHA256 key schedule. A ClientHello whose tag matches no device is refused before any key work.
2. **Records**: AES-256-GCM with implicit counters, each `kind(1) ‖ stream(u32) ‖ payload`, at most 64 KiB. A dropped, replayed or reordered record breaks the session and the phone reconnects.
3. **Pairing mode** runs `SESSION`, `HELLO`, `PAIR_NONCE`, `PAIR_REVEAL`, `PAIR_STATE` on stream 0. Phone and computer then show the same 6-digit code, derived after the phone committed to its nonce, so a man in the middle cannot choose it. Allow sends `GRANT` with a fresh 32-byte device key; the phone reconnects in paired mode to prove it stored the key.
4. **Paired mode**: the host sends `SESSION` (`host_uuid`, `host_name`, `dev_id`, `role`, `build`, `api`, `pwa`, `max_streams` 16, `window` 262144) and `ROUTES` (the route book: LAN, Tailscale and relay WebSocket URLs). Then every phone API call travels as a stream: `REQ` `{"m":"POST","p":"/api/mux/tabs/t3/prompt","h":{...}}`, `REQ_BODY`, `REQ_END` -> `RES_HEAD` `{"s":202,"h":{...}}`, `RES_DATA`, `RES_END`. Requests reach the same router as the HTTP listener, so routes, bodies and statuses are those of the phone API. A PTY is `REQ {"m":"GET","p":"/ws/pty/<pane>","up":"pty"}` followed by `op ‖ data` records.
5. **Limits**: 16 concurrent streams, 256 KiB of credit per stream and direction (`WINDOW` records return it), 8 MiB request bodies. Streaming responses are batched to at most 20 records per second per stream. Over the tunnel, `prompt` must carry `client_msg_id` and `cancel` must carry `turn_id`, because the client retries them after a reconnect.

`RES_ERR` codes: `bad_request`, `forbidden` (view role), `not_found`, `too_large`, `too_many_streams`, `cancelled`, `internal`. `CLOSE` codes: `SHUTDOWN`, `ROTATE`, `PROTOCOL`, `REC_AUTH`, `IDLE`, `REVOKED`, `PAIR_FAIL`.

The wire format lives in [`crates/edge/e2ee`](../crates/edge/e2ee) (test vectors in `tests/vectors/pq-e2ee-v1.json`), the server in [`crates/edge/ipc/src/tunnel`](../crates/edge/ipc/src/tunnel).

### Relay

With `relay_url` and `relay_token` set, the daemon keeps one control WebSocket to `<relay>/h/<hid>/ws/host`. `hid` is derived from a per-daemon secret and the relay origin, and carries a MAC under the operator token, so the relay can refuse random paths without keeping any state. When a phone connects to `<relay>/h/<hid>/ws/c`, the relay hands its ClientHello to the daemon, the daemon either refuses it or dials a dedicated pipe socket, and from then on the relay forwards bytes 1:1. It never holds keys and never parses records. The relay also serves the daemon's own PWA at `/h/<hid>/`, uploaded by hash. Both relays (`hrn-relay` and [`relay-worker/`](../relay-worker)) speak the same protocol.

## Updates (admin token)

These routes are on the loopback API only. The phone listener and the `/ws/c` tunnel serve `/api/*` from their own table, which has no update routes.

- `GET /v1/update`: the cached status. No network.
- `POST /v1/update/check`: asks GitHub now, ignoring the interval. It still sends the cached `ETag`.
- `POST /v1/update/stage`: downloads the release archive for this platform, checks it against `SHA256SUMS.txt`, and writes `hrn.exe.new` / `hrn.new` (and `hrn-ast(.exe).new`) next to the running binary. The running binary and the daemon are left alone; swapping in the staged file is up to the client.

All three return:

```json
{
  "current": "0.1.4",
  "latest": "0.1.5",
  "update_available": true,
  "release_url": "https://github.com/hrn-rs/hrn/releases/tag/v0.1.5",
  "install_method": "standalone",
  "checked_at": 1765700000,
  "staged": { "version": "0.1.5", "path": "C:\\Users\\me\\AppData\\Local\\hrn\\bin\\hrn.exe.new" },
  "auto_check": true
}
```

`latest`, `release_url`, `checked_at` and `staged` are `null` until known. `install_method` is one of `standalone`, `scoop`, `homebrew`, `winget`, `cargo`, `unknown`. On a Scoop, Homebrew or WinGet install, `stage` answers 409 `{"error":"managed_install","command":"scoop update hrn"}` (or `brew upgrade hrn-rs/tap/hrn`, `winget upgrade hrn-rs.hrn`) and downloads nothing. When there is nothing newer, `stage` answers 409 `invalid_state`. A GitHub error, a checksum mismatch or a refused redirect is 400 `bad_request`.

## Native sessions

`/v1/sessions/*` serves `hrn` NativeLoop sessions (used by `hrn attach` and `hrn remote`): `GET /v1/sessions`, `POST /v1/sessions`, `GET /v1/sessions/{id}/events` (SSE `event: agent`), and `POST /v1/sessions/{id}/{turns|steer|interrupt|approve|restore}`. It is separate from the mux tab model.
