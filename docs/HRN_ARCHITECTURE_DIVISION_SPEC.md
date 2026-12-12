# Architecture Spec: Разделение `hrn` на домены (Harness / Mux & Agents / Headless UI)

> **English summary:** this is the original design spec (in Russian) for splitting `hrn` into the engine crates. Waves W0-W4 shipped in `v0.1.0`; W5 did not, and the desktop UI became the separate [hrn-desk](https://github.com/hrn-rs/hrn-desk) repository. For the architecture as shipped and where the code differs from this text (event names, `BackendCaps` fields, artifact paths), read [ARCHITECTURE.md](ARCHITECTURE.md). The daemon HTTP contract is in [DAEMON_HTTP_API.md](DAEMON_HTTP_API.md).

> **Статус:** Согласованная финальная спецификация (0 открытых P0 после 2 раундов adversarial-ревью по реальной кодовой базе `hrn`).
> **Дата:** 2026-12-10
> **Базовая точка репозитория:** `28` крейтов, `~244k` LOC, release-бинарник `hrn.exe` = `15.96 MB` (теплый запуск `hrn --version`: `10-15 ms`), `edition = "2024"`, `rust-version = "1.97"`, `unsafe_code = "forbid"`, `panic = "abort"`, строгий 7-слойный граф в [`xtask/src/graph.rs`](../xtask/src/graph.rs).
> **Связанная спека:** [`docs/HRN_MUX_SPEC.md`](./HRN_MUX_SPEC.md) (инварианты ConPTY, 4-уровневая изоляция L0-L3, плоские субагенты `depth = 1`, `HRN_TOOL_SOCK`).

---

## 1. Диагноз текущей кодовой базы и цели разделения

Внутренние слои `hrn` уже спроектированы чисто (`hrn-kernel` 7.3k LOC без I/O, `hrn-harness` 36.1k LOC поверх только `kernel`, 12 удаляемых модулей `crates/modules/*` с проверкой `cargo xtask removability`), но на уровне рантайма и UI накопились 4 структурных узких места:

1. **Монолитный бинарный крейт (`crates/bins/harness`, `59,607` LOC, 126 файлов):**
   - Внутри `bin`-крейта лежит весь движок мультиплексора (`src/mux/`, `17,058` LOC, включая `manager.rs` на `7,580` LOC), Zed ACP-сервер (`src/acp/`, `4,679` LOC), склейка `chat` TUI (`6,006` LOC), `remote_web` (`1,140` LOC), `daemon.rs`, `wiring.rs` и весь CLI.
2. **Двойная модель сессий и живой split-brain баг внутри процесса:**
   - `DaemonServer` (`/v1/sessions/*` + `SessionHub` + `hrn_kernel::AgentEvent`) обслуживает только `hrn NativeLoop`.
   - `MuxManager` (`/v1/mux/*` + `TabDto` + `MuxEvent`) обслуживает только ConPTY-вкладки (`TabTransport::Pty`) и пассивный мост от внешней IDE (`TabTransport::Acp { client }`, например Zed) с грубой историей `chat_history` из хуков.
   - В `crates/bins/harness/src/daemon.rs:187` в `MuxManager` передается снимок `initial_runtime` (до асинхронного прогрева MCP), тогда как `RuntimeDaemonBackend` использует `shared_runtime: Arc<RwLock<AgentRuntime>>`. Из-за этого `HRN_TOOL_SOCK` и Tier A субагенты не видят MCP-инструменты.
3. **Отсутствие первого класса для сторонних headless/structured-бэкендов:**
   - Сейчас нельзя открыть вкладку внутри `hrn-mux` (с теми же воркспейсами, L0-L3 правами, `HRN_TOOL_SOCK`, `hrn sub`), которая нативно гонит структурированный протокол (`codex app-server`, `claude -p stream-json`, `agy acp`, `hrn acp-worker`) в богатый не-терминальный UI (стриминг мыслей, карточки тулов, диффы, кнопки approve, план, переключение в ConPTY и обратно).
4. **Смешанный UI-слой:**
   - `crates/front/tui` (`46.3k` LOC) держит и in-process `hrn chat` TUI, и WS-клиент `hrn mux` TUI.
   - `mobile_pwa.html` (`97 KB`, `2,429` строк) зашит через `include_str!` прямо внутри `crates/edge/ipc/data/` и жестко связан с SHA-256 CSP-хэшами в `hrn-edge-ipc::relay::server`.

### Главный вердикт: один Cargo workspace, три жестко изолированных домена

Не дробим проект на 3 отдельных git-репозитория заранее (иначе платим налог lockstep-релизов и дублируем CI при активном росте wire-протокола). Вместо этого фиксируем **1 Cargo workspace с 3 четкими доменами**, единственным новым слоем `Layer::Engine` в `xtask/src/graph.rs` и версионируемой границей контракта, позволяющей вынести `apps/ui` (и позже при желании `hrn-mux`) в отдельный репозиторий без переписывания протокола.

### Что изменилось и подтвердилось за 2 раунда дискуссии с Claude Opus 5.5

| Тема | Черновик v1 | Итоговое решение (после Раундов 1-2 и замеров на живых CLI) |
|---|---|---|
| **Число новых слоев в `graph.rs`** | 3 слоя (`Protocol`, `Backend`, `Mux`) | **1 новый слой `Layer::Engine`** (`crates/engine/mux`, `crates/engine/agents`). `Module` не может зависеть от `Engine`, поэтому модули тулов физически не могут импортировать агентских клиентов |
| **Число крейтов бэкендов** | 5 крейтов (`core`, `agy`, `codex`, `claude`, `native`) | **1 крейт `crates/engine/agents`** (`hrn-agents`) с модулями `rpc`, `acp_client`, `codex`, `claude`, `supervise` (~6-8k LOC) |
| **Исполнение нативных `hrn`-табов** | In-process `AgentRuntime` | **Out-of-process через существующий `hrn acp-worker`!** Изолирует `panic = "abort"` краши от демона, дает единый `ProcessJob` и переиспользует один `acp_client` с `agy acp` |
| **Зависимость `hrn-mux -> hrn-harness`** | Инвертировать через 2 больших трейта | **Прямая зависимость `hrn-mux -> hrn-harness`** (`hrn-harness` чистый serde-only без I/O). Инвертируем только bin-зависимости через компактный `MuxHost` |
| **Распил бинарника `hrn.exe`** | Распилить на 3 бинарника ради ~86 ms Defender | **Не пилить заранее!** Живой замер теплого `hrn --version`: **10-15 ms** (Defender кэширует чистые хэши). В W0 только честный benchmark (warm/cold); второй `[[bin]]` в том же пакете - только если реальный разрыв >30 ms |
| **Совместимость wire-энамов** | Добавить новые варианты сразу | **Жесткий W0-релиз заранее:** сохранить wire-тег `"acp"`, оставить `#[derive(Default)]` на `TabTransport`, добавить `#[serde(other)] Unknown` в `TabTransport`, `AgentEvent`, `MuxEvent` и `protocol_version` в `HealthResponse`/`RunFile` |
| **JSON-RPC фрейминг** | Слить `acp`, `mcp` и `codex` | Объединить только stdio NDJSON (`acp/jsonrpc.rs` + `acp_client` + `codex`) в `hrn-agents::rpc`. `hrn-edge-mcp` оставить отдельно (он MCP-типизирован и умеет HTTP/SSE) |
| **TypeScript-типы для `apps/ui`** | `ts-rs` в `hrn-kernel` | Запрещено `graph.rs` (kernel только `serde`/`serde_json`) и orphan rule. Вместо этого: **golden JSON fixtures из Rust-тестов + проверка TS/zod-схем в CI `apps/ui`** |
| **Переезд `mobile_pwa.html`** | В W0 вынести в `crates/front/web` | Отложить в **W5** вместе с `apps/ui` через инжектируемый `WebAssets { index_html, manifest_json, csp }`, чтобы не сломать `Edge -> Front` и SHA-256 CSP + AES-GCM в `hrn-relay` |
| **Скрытые провайдерские мины (P0)** | Не учтены в v1 | Зафиксированы два обязательных spike-gate: **P0-1** (`codex` по умолчанию вырезает `*TOKEN*`, включая `HRN_TAB_TOKEN`, и блокирует loopback в `workspace-write`) и **P0-2** (MCP-проксирование для `--mcp=daemon` строго через per-tab `build_tab_tool_registry` и одиночный approve в воркере) |

---

## 2. Целевая топология крейтов и слоев (`xtask/src/graph.rs`)

### 2.1 Граф зависимостей

```mermaid
flowchart TD
    subgraph D1 ["Домен 1: Core Harness"]
        K["crates/kernel (Kernel)"]
        H["crates/harness (Harness)"]
        E["crates/edge/* (Edge: http, mcp, oauth, llm, proc, rt, store, ast, tools)"]
        M["crates/modules/* (Module: 12 удаляемых тулов)"]
    end

    IPC["crates/edge/ipc (Shared Contract & Transport)"]

    subgraph D2 ["Домен 2: Mux & Headless Agents (Layer::Engine)"]
        AG["crates/engine/agents (hrn-agents)"]
        MX["crates/engine/mux (hrn-mux)"]
    end

    subgraph D3 ["Домен 3: Frontends & Headless UI"]
        TUI["crates/front/tui (Front)"]
        WEB["crates/front/web (Front, W5)"]
        UI["apps/ui (TS/Vite SPA + опц. Tauri, W5)"]
    end

    subgraph BINS ["Сборка (Layer::Bin)"]
        BIN["crates/bins/harness (hrn)"]
        REL["crates/bins/relay (hrn-relay)"]
    end

    H --> K
    E --> K
    IPC --> K
    IPC --> E
    M --> K
    M --> E

    AG --> K
    AG --> E
    AG --> IPC
    MX --> K
    MX --> H
    MX --> E
    MX --> IPC
    MX --> AG

    TUI --> K
    TUI --> IPC
    WEB --> K
    UI -. "HTTP + SSE + WS (версионированный wire-контракт)" .-> IPC

    BIN --> H
    BIN --> M
    BIN --> MX
    BIN --> AG
    BIN --> TUI
    BIN --> WEB
    REL --> IPC
    REL --> WEB
```

### 2.2 Правила слоев в `xtask/src/graph.rs`

В `xtask/src/graph.rs` добавляется ровно **один** новый вариант `Layer::Engine` (префикс `crates/engine/`). Остальные 7 слоев сохраняют текущие инварианты без ослаблений:

| Слой | Префикс пути | Разрешенные внутренние зависимости | Политика внешних крейтов |
|---|---|---|---|
| `Kernel` | `crates/kernel/` | нет | только `serde`, `serde_json` |
| `Harness` | `crates/harness/` | `Kernel` | только `serde`, `serde_json` |
| `Edge` | `crates/edge/` | `Kernel`, `Edge` | `deps.allow` |
| `Module` | `crates/modules/` | `Kernel`, `Edge` (НИКАКОГО `Engine`!) | нет (`tokio` только в `dev-dependencies`) |
| **`Engine` (NEW)** | **`crates/engine/`** | **`Kernel`, `Edge`, `Harness`, `Engine`** (НИКАКОГО `Front`, `Module`, `Bin`!) | `deps.allow` |
| `Front` | `crates/front/` | `Kernel`, `hrn-edge-ipc` (НИКАКОГО `Engine`, `Harness`, `Module`!) | `deps.allow` |
| `Bin` | `crates/bins/` | любые кроме `Xtask` (без `Bin -> Bin` в normal deps) | `deps.allow` |
| `Xtask` | `xtask/` | нет | `deps.allow` |

### 2.3 Распределение кода по крейтам

| Крейт | Слой | Домен | Что внутри |
|---|---|---|---|
| `hrn-kernel` | `Kernel` | Harness | Канонический IR, `AgentEvent` (+ `#[serde(other)] Unknown`), `DagNode`, `Tool`, `ApprovalRequest`, `AskRequest`, `SessionCommand` |
| `hrn-harness` | `Harness` | Harness | Чистый `AgentRuntime` (`NativeLoop`), профили субагентов, компактизация, делегация |
| `hrn-edge-rt` | `Edge` | Harness | Рантайм-утилиты + перенесенный из `session_hub.rs` общий хелпер `lock_unpoisoned` |
| `hrn-edge-ipc` | `Edge` | **Shared Contract** | Wire DTO (`TabDto`, `TabTransport`, `TabEvent`, `BackendCaps`, `MuxEvent`, `DaemonEvent`), HTTP/SSE/WS серверы (`DaemonServer`, `mux_server`, `MobileWebServer`, `relay`), `BridgeServer`/`tool_cli`, `RunFile` (+ `protocol_version`), `AcpCredProxy`. В W5 при появлении `apps/ui` чистые serde-DTO могут быть выделены в `hrn-edge-wire` |
| `hrn-agents` (`crates/engine/agents`, NEW) | `Engine` | Mux & Agents | `rpc` (единый stdio NDJSON JSON-RPC, перенесен из `acp/jsonrpc.rs`), `acp_client` (выделенная из `acp/supervisor.rs` клиентская половина, управляющая `agy acp` и `hrn acp-worker`), `codex` (`codex app-server`), `claude` (`claude -p stream-json`), `supervise` (watchdog, RSS через `win32job`, таймауты, single-owner lease); трейт `AgentSession` + `BackendCaps` |
| `hrn-mux` (`crates/engine/mux`, NEW) | `Engine` | Mux & Agents | Перенесенное ядро из `crates/bins/harness/src/mux/`: `manager`, `drivers`, `hooks`, `notify`, `session_store`, `subagents`, `tool_bridge`, `config_store`, новый `event_store` (`tab_events.sqlite`), новый `structured` (диспетчер `TabTransport::Structured` + `switch-transport`); компактный трейт `MuxHost` |
| `hrn-tui` (`crates/front/tui`) | `Front` | Headless UI | Существующий TUI (`hrn chat` + `hrn mux`) + новый рендер `TabTransport::Structured` вкладок через `port_events.rs` / `transcript.rs` / `tool.rs` / `diff.rs` |
| `hrn-front-web` (`crates/front/web`, W5) | `Front` | Headless UI | `WebAssets { index_html, manifest_json, csp }` (PWA и/или бандл `apps/ui/dist`), инжектируется из `hrn` и `hrn-relay` в `MobileWebServer` / `relay` |
| `apps/ui` (W5) | Out-of-Cargo | Headless UI | Типизированный Web SPA (React/Solid + Vite + ленивый `xterm.js` для ConPTY/shell + опциональная обертка Tauri), проверяемый против Rust golden JSON fixtures |
| `hrn` (`crates/bins/harness`) | `Bin` | Assembly | Тонкий CLI-слой, `config*`, `wiring`, `daemon`, `chat`, `bootstrap`, `statusline`, `tui_client`, Zed-часть `acp` (`supervisor` поверх `hrn-agents::acp_client` + `hrn_worker`), реализация `MuxHost` |

### 2.4 Граница `MuxHost` (что остается в `Bin`, что уходит в `hrn-mux`)

В `crates/bins/harness` **остаются** (из-за прямых зависимостей на `clap`, `hrn-tui`, `wiring`, `Config`):
- `src/mux/bootstrap.rs`, `src/mux/tui_client.rs`, `src/mux/statusline.rs`
- `src/acp/hrn_worker.rs` и Zed-обвязка `src/acp/supervisor.rs` (переведенная на `hrn-agents::acp_client`)
- `src/config*.rs`, `src/toml_write.rs`, `src/task_isolation.rs`

В `crates/engine/mux` (`hrn-mux`) передается узкий трейт `MuxHost: Send + Sync + 'static`:
- `save_mux_config(&self, cfg: &MuxConfigDto) -> Result<()>` (инкапсулирует `Config` + `toml_write`)
- `create_worktree_isolator(&self, artifacts: Option<Arc<ArtifactStore>>) -> Arc<dyn WorktreeIsolator>` (инкапсулирует `GitWorktreeIsolator`)
- `resolve_self_exe(&self) -> Result<PathBuf>` и `active_profile(&self) -> Option<String>` (для спавна `hrn acp-worker` и `hrn hook-sink`)
- Доступ к рантайму передается как `Arc<RwLock<AgentRuntime>>` (фикс live-бага `daemon.rs:187`!), а не клонированный `initial_runtime`.

---

## 3. Контракт 3 доменов и честная карта выноса в отдельные репозитории

Чтобы разделение на 3 домена (**Harness**, **Mux & Agents**, **Headless UI**) было честным, фиксируем реальное состояние границ без иллюзий:

1. **Домен 3 (`apps/ui` + PWA)** - **полностью отделим в самостоятельный репозиторий** сразу после W5: общается только по версионированному wire-контракту, не импортирует Rust-крейты, синхронизируется через golden JSON fixtures.
   - *Честная оговорка по `hrn-tui`:* `hrn-tui` сегодня **не** является чистым протокольным клиентом, потому что `hrn chat` гоняет его in-process через `port::Backend` поверх `AgentRuntime` и использует типы `hrn-kernel`. Вынос `hrn-tui` в отдельный репо потребует либо публикации `hrn-kernel`, либо перевода `hrn chat` целиком на демон.
2. **Домен 2 (`hrn-mux` + `hrn-agents`)** - изолирован от всех модулей тулов (`crates/modules/*`) и всех фронтендов (`crates/front/*`). Зависит от Домена 1 только по стабильному чистому API (`hrn-kernel`, `hrn-harness`, базовые `hrn-edge-*`) и узкому `MuxHost`.
3. **`hrn-edge-ipc` - общий контрактно-транспортный крейт** (разделяемый всеми 3 доменами). Триггер его разделения: при старте `apps/ui` в W5 вынести чистые serde-DTO в `hrn-edge-wire`, оставив серверную HTTP/WS-механику в `hrn-edge-ipc`.

### Полная поверхность версионируемого контракта (не только HTTP/SSE/WS!)

Любое несовместимое изменение на **любой** из 6 поверхностей ниже обязано инкрементировать `protocol_version`:

1. **HTTP + SSE + Binary PTY WebSocket API** (`/v1/mux/*`, `/v1/sessions/*`, `/v1/ws/*`, `/v1/tabs/*`, `/v1/mux/panes/{id}/ws`) + поле `protocol_version: u32` в `HealthResponse`.
2. **Протокол `HRN_TOOL_SOCK`** (`crates/edge/ipc/src/bridge.rs`: формат `port:token:cid`, построчный JSON запрос/ответ `hrn tool`).
3. **Схема приема хуков** (`POST /api/hooks/{tab_id}[/{sub_id}]` и `HookIngestBody`).
4. **Набор маршрутов `AcpCredProxy`** (проксирование токенов/маршрутов для долгоживущих внешних `hrn acp` воркеров).
5. **Схема `RunFile`** (`run.json`: добавляется `protocol_version: u32`, проверяется клиентами и при апдейте бинарника).
6. **Контракт переменных окружения `HRN_*`** (`HRN_TAB_ID`, `HRN_TAB_TOKEN`, `HRN_WS_TOKEN`, `HRN_WORKSPACE_ID`, `HRN_MUX_URL`, `HRN_TOOL_SOCK`, `HRN_ARTIFACTS_DIR`, `HRN_SUB_LEAF`, `HRN_HUB_ADMIN`, `HRN_MUX_ADMIN_TOKEN`, `HRN_PROFILE`, `HRN_CONFIG`).

---

## 4. Единая модель вкладок, событий и персистенции

### 4.1 `TabTransport` с обратной совместимостью

Один объект вкладки (`TabDto`) объединяет все три режима работы внутри `hrn-mux`:

```rust
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TabTransport {
    /// Интерактивный ConPTY/PTY процесс (fallback/turbo-режим, обычный shell).
    #[default]
    Pty,
    /// Структурированный headless-бэкенд, управляемый демоном hrn-mux.
    Structured {
        protocol: StructuredProtocol,
    },
    /// Внешняя IDE-сессия (например Zed), подключенная через /v1/mux/acp/bridge.
    /// Wire-тег строго остается "acp" для обратной совместимости со старыми клиентами!
    #[serde(rename = "acp")]
    ExternalAcp {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        client: Option<String>,
    },
    /// Forward-compat catch-all (unit-вариант: поддерживается serde на internally-tagged enum).
    #[serde(other)]
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StructuredProtocol {
    HrnAcp,
    CodexAppServer,
    ClaudeStreamJson,
    AgyAcp,
    #[serde(other)]
    Unknown,
}
```

**Обязательный порядок раскатки (W0 -> W3):**
- В **W0** выкатывается релиз с `#[serde(other)] Unknown` в `TabTransport`, `AgentEvent`, `MuxEvent` и `protocol_version` в `HealthResponse`/`RunFile` **до** того, как демон начнет эмитить `Structured` или новые события. Это гарантирует, что долгоживущий Zed `hrn acp`, старый TUI или `hrn remote` не упадут на парсинге `Vec<TabDto>` / SSE.
- Legacy-маршруты `/v1/sessions/*` сохраняются как совместимый фасад на период миграции.

### 4.2 Явные возможности бэкенда (`BackendCaps`)

`TabDto` дополняется опциональным полем `capabilities: Option<BackendCaps>` (`#[serde(default, skip_serializing_if = "Option::is_none")]`). UI никогда не угадывает возможности по имени драйвера или номеру версии CLI - все флаги определяются динамически из handshake (`initialize` в ACP / схема `codex app-server` / флаги `claude`):

- `streaming_thinking: bool`
- `parallel_tool_calls: bool` (`false` для `agy acp`, пока открыт `#2284` -> UI честно показывает индикатор и предлагает ConPTY-режим)
- `interactive_approvals: bool`
- `mid_turn_steer: bool`
- `fork: bool` (читать строго из ACP `initialize` capabilities, не хардкодить по версии `agy`!)
- `load_session: bool` (читать строго из ACP `initialize.loadSession`!)
- `rewind: bool` (`true` для `HrnAcp` через `_hrn/rewind`; `false` для `agy acp` из-за `#1834`)
- `manual_compact: bool`
- `switch_to_pty: bool` (`false` для `agy`, пока живой spike не докажет совместимость resume между ACP и интерактивным `agy`; `true` для `codex` и `claude` после захвата `cli_session_id`)

### 4.3 `TabEvent` и персистенция (`tab_events.sqlite`)

Не раздуваем `hrn_kernel::AgentEvent` провайдерской спецификой. В `hrn-edge-ipc` вводится wire-обертка `TabEvent`:

```rust
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TabEvent {
    /// Канонические события жизненного цикла агента (текст, thinking, tool calls, approvals, ask, todos, usage).
    Agent(hrn_kernel::AgentEvent),
    /// Обновление плана (Codex / ACP plan mode).
    PlanUpdated { steps: Vec<PlanStepDto> },
    /// Предпросмотр/результат патча файла до или после approve.
    FileDiff { call_id: String, path: String, unified_diff: String, applied: bool },
    /// Активность дочерних субагентов (Tier A/B/C) в единой ленте вкладки.
    SubagentActivity { sub_id: String, role: String, status: SubagentStatus, summary: Option<String> },
    /// Диагностика супервизора (idle watchdog, RSS warning, MCP timeout, sandbox block).
    Diagnostic { severity: DiagnosticSeverity, code: String, message: String },
    /// Сырая строка stderr процесса для сворачиваемой диагностической панели UI.
    StderrLine { line: String },
    #[serde(other)]
    Unknown,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TabEventEnvelope {
    pub seq: u64,
    pub generation: u64,
    pub timestamp_ms: u64,
    pub event: TabEvent,
}
```

**Правила доставки, backpressure и хранения:**
1. **Отдельный файл `tab_events.sqlite` (WAL):** append-only таблица `tab_events(tab_id, generation, seq, ts_ms, kind, payload_json)`. НЕ смешивается с `DagNode` в `hrn-edge-store` (убирает борьбу за write-lock и не засоряет LLM-DAG сторонними CLI, которые хранят собственный контекст на диске).
2. **Персистенция блоков, не сырых дельт:** живые `TextDelta` / `ThinkingDelta` / `ToolDelta` идут только в per-tab live-канал (`broadcast` на вкладку, **никогда** не попадают в глобальный 512-слотовый `MuxEvent`-канал!). В `tab_events.sqlite` пишутся склеенные завершенные блоки (`TurnStart`, собранный ассистентский блок, `ToolStart`, `ToolDone`, `ApprovalRequested`/`Resolved`, `PlanUpdated`, `TurnDone`/`TurnError`, `Diagnostic`).
3. **Write-before-broadcast + `after_seq`:** любое персистентное событие сначала коммитится в `tab_events.sqlite` с монотонным `seq`, и только потом рассылается подписчикам `GET /v1/mux/tabs/{id}/events?after_seq=N` (поддерживается также заголовок `Last-Event-ID`). При отставании подписчика (`Lagged`) клиент дочитывает пропущенное из SQLite по `after_seq` без потери состояния.
4. **Сброс больших выводов в `ArtifactStore`:** любой `ToolDone.output` / `FileDiff` выше лимита (например 32 KB) сохраняется в `.hrn/tabs/<tab_id>/artifacts/<id>`, а в `TabEvent` едет усеченный превью + `artifact_path`.
5. **Окно реплея `session/load`:** во время ACP `session/load` бэкенд переигрывает историю до ответа на RPC - клиент помечает это окно флагом `replaying = true`, чтобы не дублировать записи в `tab_events.sqlite`.
6. **Персистенция ожидающих approve:** активные `ApprovalRequested` хранятся в состоянии вкладки и восстанавливаются при переподключении UI (если к вкладке вообще нет подключенных UI-клиентов, срабатывает настраиваемая политика `approval_timeout` -> auto-deny, чтобы ход не зависал навсегда).

---

## 5. Слой бэкендов (`crates/engine/agents`) и контракты провайдеров

### 5.1 Общие инварианты для всех структурированных бэкендов

- **Изоляция процесса:** каждый `Structured` таб работает внутри собственного Win32 `ProcessJob` (kill-on-close, 0 сирот при закрытии).
- **Санитизация окружения (`build_sanitized_worker_env`):** за основу берется логика из `acp/mod.rs:130-149`, которая сперва удаляет все унаследованные `HRN_*` родителя (исключая утечку админ-токенов демона), а **затем** явно добавляет из `extra` скопированные токены именно этой вкладки: `HRN_TOOL_SOCK`, `HRN_TAB_ID`, `HRN_TAB_TOKEN`, `HRN_MUX_URL`, `HRN_ARTIFACTS_DIR` (+ `HRN_WORKSPACE_ID`/`HRN_WS_TOKEN` для L2, `HRN_HUB_ADMIN`/`HRN_MUX_ADMIN_TOKEN` для L3).
- **Единые wakeup'ы оркестраторов:** `notify.rs` (`classify_transition_notice`, `OrchestratorInbox`) не должен предполагать PTY + `submit_prompt_to_pane`. Для `Structured`-вкладок статусы берутся напрямую из `TabEvent` (`TurnStart`/`TurnDone`/`ApprovalRequested`), а доставка wakeup-промпта идет через `AgentSession::send_prompt()` (устраняя хрупкие паузы вставки + `\r`).
- **Мониторинг памяти:** RSS дерева процессов читается через учет `win32job` (без обхода списка всех процессов ОС).
- **Восстановление после рестарта демона:** `restore_saved_workspaces` обязан восстанавливать не только ConPTY-вкладки, но и `Structured`-вкладки через `session/load` / `thread/resume` / `--resume <cli_session_id>` (проверяется в W0/W3).

### 5.2 Контракт четырех провайдеров и обязательные Spike-Gates

#### 1) `HrnAcp` (`hrn acp-worker`, переиспользует `hrn-agents::acp_client`)
- **Запуск:** демон спавнит сам себя (`resolve_self_exe`) как `hrn acp-worker --mcp=daemon` внутри `ProcessJob`.
- **Поведение IDE vs Mux:** в `crates/bins/harness/src/acp/hrn_worker.rs:1126-1144` отключение `lsp.format_on_write` и `edit.auto_repair` привязывается строго к capability клиента `fs.writeTextFile == true` (Zed получает безопасный `ActionLog`, а `hrn-mux` с `fs.writeTextFile: false` сохраняет полноценные `format_on_write` и `auto_repair` без лишнего флага `--mux-managed`).
- **Расширения `_hrn/*` поверх ACP:** `_hrn/fork`, `_hrn/rewind`, `_hrn/compact`, `_hrn/ask` (для структурированных форм `AskRequest`, которых нет в базовом ACP v1).
- **ОБЯЗАТЕЛЬНЫЙ GATE P0-2 (безопасность `--mcp=daemon`):**
  - Чтобы 5 открытых `hrn`-вкладок не спавнили 5 копий тяжелых stdio MCP-серверов, `--mcp=daemon` пропускает локальный `build_runtime_with_mcp` (`hrn_worker.rs:496`) и пробрасывает MCP-инструменты демона через `HRN_TOOL_SOCK`.
  - **Жесткое условие приемки:** все проброшенные вызовы обязаны проходить через per-tab отфильтрованный реестр `build_tab_tool_registry` (`tool_bridge.rs:151`), а не через глобальный `permission_mode` демона; подтверждение (approval) выполняется строго в одном месте - в воркере через ACP `session/request_permission`, чтобы исключить двойные промпты и дыры на read-only вкладках.

#### 2) `CodexAppServer` (`codex app-server`, проверено на `codex-cli 0.152.1`)
- **Транспорт:** строго `codex app-server --stdio` (НИКОГДА не использовать `--listen ws://`, так как это неаутентифицированный loopback-порт). Пробовать прямой `codex.exe`, но оставлять fallback на npm-шим (путь к vendored бинарнику меняется между релизами).
- **Протокол:** JSON-RPC 2.0 через `hrn-agents::rpc`. Сервер шлет обратные запросы `item/commandExecution/requestApproval` и `item/fileChange/requestApproval` (ход блокируется до ответа) и дельты `item/agentMessage/delta`.
- **Контроль версии схемы:** кэшировать вывод `codex app-server generate-json-schema` по ключу `codex --version`; при несовместимой/неизвестной версии безопасно откатываться на `TabTransport::Pty` с диагностическим сообщением.
- **ОБЯЗАТЕЛЬНЫЙ GATE P0-1 (W3 Windows Spike):**
  1. По умолчанию `codex` вырезает из shell-команд переменные окружения по маске `*KEY*`/`*SECRET*`/`*TOKEN*`, и `-c shell_environment_policy.inherit=all` это не отменяет - значит `HRN_TAB_TOKEN` (для `hrn sub`) может потеряться. Проверить на Windows `0.152.1` флаг `-c shell_environment_policy.ignore_default_excludes=true` либо явный `shell_environment_policy.set` для `HRN_*`.
  2. Дефолтный Windows-песочник `workspace-write` режет сеть, что ломает TCP `127.0.0.1` к `HRN_TOOL_SOCK`. Проверить на Windows `-c sandbox_workspace_write.network_access=true` и зафиксировать поведение (при отказе - явная диагностика в UI и/или fallback).
- **Режим по умолчанию:** после прохождения W3 spike - **первый сторонний бэкенд с `Structured` по умолчанию**.

#### 3) `ClaudeStreamJson` (`claude -p stream-json`, проверено на `claude 2.1.341`)
- **Процесс:** один долгоживущий дочерний процесс с открытым `stdin` на всю жизнь вкладки (НЕ респавнить на каждый ход!). Запись в `stdin` на Windows строго UTF-8 без BOM и с `\n` (без `\r\n`).
- **Флаги запуска:** `claude -p --input-format stream-json --output-format stream-json --verbose --include-partial-messages --replay-user-messages --permission-prompts host` (+ `--resume <uuid>` при рестарте).
- **W4 Live Spike (обязательный до реализации):**
  - В `claude 2.1.341 --help` задокументирован `--permission-prompts host` ("the SDK host or `--permission-prompt-tool`"), а `--permission-prompt-tool stdio` не описан в `--help`. Сначала тестируем документированный `--permission-prompts host` (с отправкой `initialize` control_request до первого промпта); `--permission-prompt-tool stdio` используем только как fallback; если Anthropic сломает stdio control protocol - fallback на ConPTY (loopback MCP approve-сервер рассматривается только как резерв с учетом таймаутов MCP-тулов).
- **Обязательные защитные инварианты:**
  - **Анти-дедлок pipe:** непрерывно вычитывать `stdout` во время ожидания ответа пользователя на `can_use_tool` (иначе узкий буфер Windows-пайпа повесит `claude`).
  - **Прерывание (interrupt):** отправлять control-request прерывания (не убивать процесс); если в момент interrupt открыт запрос `can_use_tool` - немедленно ответить `deny`, иначе ход зависнет.
  - **Перечитывание `session_id`:** обновлять `cli_session_id` из каждого `system/init` после `--resume`.
  - **Дедупликация хуков и `PreToolUse`:** в `-p` режиме нативные хуки Claude продолжают срабатывать (включая пользовательские `PreToolUse` хуки). `MuxManager` обязан дедуплицировать события хуков против `stream-json`, чтобы не дублировать сообщения в `chat_history`/`tab_events`, а `hrn hook-sink` должен иметь короткий таймаут (иначе зависший POST заблокирует ход до permission prompt).
  - **Allow-правила `~/.claude/settings.json`:** разрешенные правилами тулы не шлют `can_use_tool` - UI не должен рисовать для них состояние "ожидание approve".
  - **Юридическая граница:** только персональное использование на подписке пользователя (никакого multi-user SaaS) + кнопка мгновенного отката в `TabTransport::Pty`.

#### 4) `AgyAcp` (`agy acp --stdio`, проверено на `agy 1.5.27`)
- **Единый клиент:** использует тот же `hrn-agents::acp_client`, что и Zed `acp/supervisor.rs` и `HrnAcp`. Для демон-управляемых вкладок `AcpCredProxy` не нужен (он нужен только внешнему Zed-супервизору, чтобы переживать рестарт демона).
- **Флаги запуска:** строго `agy acp --stdio` (НЕ передавать `--process-per-session`, так как `hrn-mux` сам держит 1 процесс на вкладку внутри `ProcessJob`, и НИКОГДА не передавать `--dangerously-skip-permissions` по умолчанию).
- **Защита от известных открытых багов `agy acp` (декабрь 2026):**
  - **Zero heavy stdio MCP в `session/new`:** не передавать тяжелые stdio MCP (обход `#1746` 10-сек таймаута предзагрузки и `#2284` 10 KB порога MCP-вывода); инструменты даются через `HRN_TOOL_SOCK` (`hrn tool`).
  - **Stream idle watchdog (`#2390`):** если во время `Working` нет чанков >90 с -> эмит `TabEvent::Diagnostic` с кнопкой cancel/retry.
  - **RSS watchdog (`#2443`):** мониторить потребление памяти `ProcessJob` через `win32job`; при превышении порога (например 4 GB) -> предупреждение в UI + предложение мягкого рестарта с `session/load`.
  - **Динамические capabilities:** `supports_fork` и `supports_load` читаются строго из ответа `initialize` (на машине сейчас `1.5.27`, тогда как `session/fork` пришел в `1.5.28`).
  - **Режим по умолчанию:** **`TabTransport::Pty` (ConPTY) остается дефолтом** для `agy`, пока Google не закроет `#2284` (0% параллелизма tool calls). `Structured` доступен как opt-in переключатель; `supports_switch_to_pty = false`, пока живой spike не подтвердит, что интерактивный `agy` умеет `--resume` сессии, созданной в ACP.
  - **ToS-граница:** никакого проксирования сырого API/OAuth-токенов; только официальный `agy` CLI (а для `hrn NativeLoop` - только оплаченные API-кредиты AI Studio `GEMINI_API_KEY` или `local-aigw`).

### 5.3 Протокол живого переключения `POST /v1/mux/tabs/{id}/switch-transport`

Позволяет бесшовно перевести вкладку `Structured <-> Pty` с сохранением `tab_id`, `workspace_id` и истории в UI:

1. Проверить `capabilities.switch_to_pty == true` и наличие `cli_session_id`. Если вкладка занята (`Working`), отклонить с `409 Conflict` (если не передан `force: true`, который сперва шлет `cancel`).
2. **Удерживать single-owner lease на `cli_session_id` непрерывно** от начала остановки старого транспорта до успешного запуска нового (исключая гонку перехвата сессии).
3. Инкрементировать `transport_generation: u64` и **сгенерировать новый `HRN_TAB_TOKEN`** (и обновить `HRN_TOOL_SOCK` биндинг). Любые запоздавшие хуки / `hrn sub` / `hrn tool` от умирающего поколения немедленно отбрасываются по старому токену/generation.
4. Завершить старый транспорт: для `Pty` обязательно **продолжать вычитывать stdout ConPTY во время `ClosePseudoConsole`** (иначе дедлок на Windows!), дождаться реального выхода процесса и опустошения `ProcessJob` (недостаточно только послать `/exit` - иначе новый процесс форкнет или попортит файл сессии!).
5. Запустить целевой транспорт в новом `ProcessJob` с `--resume <cli_session_id>` / `thread/resume` / `session/load` и новым токеном.

---

## 6. Архитектура UI (`hrn-tui`, `crates/front/web`, `apps/ui`)

### 6.1 Двухуровневый UI поверх одного протокола

1. **`hrn-tui` (`crates/front/tui`) - поддержка `Structured` вкладок в терминале:**
   - Уже имеет весь нужный рендер (`transcript.rs`, `tool.rs`, `diff.rs`, `approvals.rs`, `markdown.rs`, `port_events.rs`).
   - Вкладки с `TabTransport::Structured` подключают свой per-tab SSE поток `GET /v1/mux/tabs/{id}/events` в существующий пайплайн `port_events.rs` (аналогично `hrn attach`), стартуя в read-mostly / prompt+approve режиме, а вкладки `Pty`/`ExternalAcp` продолжают рендериться через `vt100` + `WS /v1/mux/panes/{id}/ws`.
2. **`apps/ui` + `crates/front/web` (W5) - выделенный кастомный UI для headless-режима:**
   - **Structured-вкладки:** нативный стриминг Markdown, сворачиваемые блоки размышлений (`ThinkingDelta`), структурированные карточки тулов с превью и ссылками на артефакты, inline/side-by-side диффы (`FileDiff`), модалка `Approve / Deny / Always`, дерево субагентов (Tier A/B/C), панель плана (`PlanUpdated`) и сворачиваемый лог `StderrLine`.
   - **ConPTY / Shell-вкладки:** ленивая загрузка `xterm.js` внутри той же рамки воркспейса, с тем же сайдбаром L0-L3 и кнопкой `Switch to Structured / ConPTY`.
   - **Стек:** TypeScript SPA (React или Solid + Vite), работает локально в браузере, как Mobile PWA (QR-пэйринг / Tailscale / `hrn-relay`), и при желании заворачивается в Tauri desktop-окно без дублирования логики.
   - **Типизация без `ts-rs` в `hrn-kernel`:** Rust интеграционный тест генерирует набор golden JSON fixtures для всех DTO (`TabDto`, `TabEventEnvelope`, `MuxEventEnvelope`, `HealthResponse`, `RunFile`); CI в `apps/ui` валидирует их через zod/TS-типы.

### 6.2 Инварианты безопасности `hrn-relay` и `WebAssets` (W5)

- В W0-W4 `mobile_pwa.html` и `share_viewer.html` в `hrn-edge-ipc` **не трогаются** (нулевой риск регрессии relay/PWA).
- В W5 `MobileWebServer` и `relay::server` переходят на инжектируемую структуру:
  ```rust
  pub struct WebAssets {
      pub index_html: &'static str,
      pub manifest_json: &'static str,
      pub csp: String,
      // + опциональный static/dist файловый провайдер для локального apps/ui
  }
  ```
- Оба `Bin`-крейта (`crates/bins/harness` и `crates/bins/relay`) импортируют `hrn-front-web` (Layer `Front`) и передают `WebAssets` вниз в `hrn-edge-ipc` - zero `Edge -> Front` нарушений!
- **Обязательное security-ревью при переходе `hrn-relay` на Vite `dist/`:** сейчас `relay/server.rs:333-334` строит CSP из SHA-256 хэшей инлайновых `<script>`/`<style>`, а PWA расшифровывает `collab`/`share` фреймы на клиенте через AES-GCM. Переход на многофайловый бандл (`script-src 'self'` с хэшированными именами файлов) и перенос AES-GCM в `apps/ui` проходят отдельный security-чек перед заменой PWA в `hrn-relay`.

---

## 7. Экономика бинарников и изоляция отказов на Windows

### 7.1 Бинарная стратегия (без преждевременного распила)

- **Эмпирический факт:** release-бинарник `hrn.exe` весит `15.96 MB`, но на Windows Defender хэш кэшируется после первого запуска - живой замер `hrn --version` (5 прогонов) показал **`15, 10, 10, 10, 10 ms`**.
- **Решение:** оставляем **один бинарник `hrn`** в W0-W4.
  - В W0 фиксируем честный `hyperfine`-замер (cold после пересборки + warm) для `hrn tool`, `hrn sub`, `hrn hook-sink`.
  - Если в W5 реальные замеры покажут системный оверхед **>30 ms**, рассматриваем **только** добавление второго `[[bin]]` таргета (`hrn-ctl` / `hrnd`) **внутри того же Cargo-пакета** (сохраняется один `cargo install`, линкер выкидывает лишний код), с обязательным решением Windows-краев: обработка `CTRL_C` без `unsafe` (`tokio::signal::windows::ctrl_c`), проброс exit codes, `CREATE_BREAKAWAY_FROM_JOB` для вложенных Job Objects и version handshake при неатомарном self-update.
  - Отдельный бинарник `hrn-tui` (Option C) **отклонен**: `hrn chat` держит `AgentRuntime` in-process, а `hrn mux` TUI уже является отдельным процессом-клиентом к демону и перезапускается независимо от живых вкладок.

### 7.2 Граница `panic = "abort"` (Tier A субагенты и `tool_bridge`)

- **Топовые `Structured` вкладки** (включая нативные `hrn` через `hrn acp-worker`) полностью изолированы по процессам и `ProcessJob`.
- **Tier A субагенты и `MuxToolBridge` (`HRN_TOOL_SOCK`)** остаются in-process внутри демона:
  - Основная in-process поверхность - именно `tool_bridge.rs` (через него идут все `hrn tool check/find/ast` от всех вкладок), а `tree-sitter` - это C-код, где падение дает segfault, от которого не спасет даже `panic = "unwind"`.
  - Главная практическая защита уже работает: быстрый рестарт демона + автоматический `restore_saved_workspaces` (расширенный на `Structured`-вкладки через `session/load` / `thread/resume`).
  - **Именованный триггер эскалации:** если телеметрия падений зафиксирует реальные краши демона из-за `tool_bridge` / `tree-sitter` / Tier A, оба компонента (`tool_bridge` + Tier A) выносятся **вместе** в один долгоживущий дочерний процесс `hrn tool-host` (~25 MB RAM).

---

## 8. Пошаговая дорожная карта миграции (`W0 -> W5`)

Каждая волна мержится независимо и обязана оставлять зелеными `cargo xtask check`, `cargo test --workspace` и `cargo xtask removability`.

| Волна | Цель и объем работ | Обязательные гейты / Definition of Done |
|---|---|---|
| **W0** | **Фундамент совместимости и фикс split-brain.** 1) Добавить `#[serde(other)] Unknown` в `TabTransport`, `AgentEvent`, `MuxEvent` (сохранив `#[default] Pty` и wire-тег `"acp"`). 2) Добавить `protocol_version: u32` в `HealthResponse` и `RunFile`. 3) Передать `Arc<RwLock<AgentRuntime>>` в `MuxManager` (`daemon.rs:187`), починив видимость MCP в `HRN_TOOL_SOCK` и Tier A. 4) Провести `hyperfine` замер (cold + warm) `hrn tool`/`sub`/`hook-sink`. 5) Убедиться, что `restore_saved_workspaces` закладывает resume для structured-вкладок. | Выпустить релиз W0 до добавления новых wire-вариантов! Тесты backward/forward deserialization; `cargo xtask check` + `removability` зеленые. |
| **W1** | **Механический вынос `hrn-mux` в `crates/engine/mux`.** 1) Добавить `Layer::Engine` в `xtask/src/graph.rs`. 2) Перенести `lock_unpoisoned` в `hrn-edge-rt`. 3) Определить узкий трейт `MuxHost`. 4) Перенести `manager`, `drivers`, `hooks`, `notify`, `session_store`, `subagents`, `tool_bridge`, `config_store` (~14k LOC) в `crates/engine/mux` **БЕЗ распила `manager.rs`** (сохраняем чистый `git blame` и ревью). | `crates/bins/harness` худеет на ~14k LOC; `hrn-mux` компилируется без `hrn-tui`, `clap`, `hrn-mod-*`; 100% существующих mux-тестов проходят без изменений поведения. |
| **W2** | **Создание `crates/engine/agents` (`hrn-agents`) и единого `acp_client`.** 1) Перенести `acp/jsonrpc.rs` в `hrn-agents::rpc` (оставив `hrn-edge-mcp` нетронутым). 2) Выделить клиентскую половину `acp/supervisor.rs` (спавн, рестарты, `build_sanitized_worker_env`) в `hrn-agents::acp_client`. 3) Перевести Zed-супервизор `bins/harness/src/acp/supervisor.rs` на `hrn-agents::acp_client`. | 0 дублирования ACP-клиента; весь существующий набор тестов `acp` зеленый; `Module` не может зависеть от `hrn-agents` (проверено `graph.rs`). |
| **W3** | **`TabTransport::Structured`, `tab_events.sqlite` и первые 2 бэкенда (`HrnAcp` + `CodexAppServer`).** 1) **Провести Windows Spike P0-1** (`codex 0.152.1`: сохранение `HRN_TAB_TOKEN` через `ignore_default_excludes`/`set` + `sandbox_workspace_write.network_access=true` для `HRN_TOOL_SOCK`). 2) **Провести проверку P0-2** (`--mcp=daemon` для `hrn acp-worker` через `build_tab_tool_registry` + одиночный approve в воркере; привязать `format_on_write`/`auto_repair` в `hrn_worker.rs:1126-1144` к `fs.writeTextFile`). 3) Реализовать `TabEvent`, `BackendCaps`, `tab_events.sqlite`, `GET /v1/mux/tabs/{id}/events?after_seq=N`, structured wakeup'ы оркестраторов и `_hrn/{fork,rewind,compact,ask}`. 4) Запустить `HrnAcp` и `CodexAppServer` (с кэшем `generate-json-schema`). | Пройдены P0-1 и P0-2; `codex` работает в `Structured` по умолчанию, `hrn` работает через изолированный `hrn acp-worker`; рестарт демона восстанавливает structured-вкладки. |
| **W4** | **Бэкенды `ClaudeStreamJson` и `AgyAcp` + `switch-transport`.** 1) **Live Spike для `claude 2.1.341`**: проверить `--permission-prompts host` + `initialize` + `--replay-user-messages` + interrupt во время `can_use_tool` + `HRN_TOOL_SOCK` + `PreToolUse` hook dedup. 2) Реализовать `hrn-agents::claude` (долгоживущий процесс, анти-дедлок pipe, UTF-8 без BOM `\n`, ConPTY fallback). 3) Реализовать `hrn-agents::agy` на общем `acp_client` (opt-in пока открыт `#2284`, idle watchdog `#2390`, `win32job` RSS watchdog `#2443`, `supports_switch_to_pty = false` до проверки resume, динамические capabilities). 4) Реализовать `POST /v1/mux/tabs/{id}/switch-transport` с ротацией `HRN_TAB_TOKEN`, `transport_generation`, непрерывным lease и вычиткой ConPTY при `ClosePseudoConsole`. | Все 4 бэкенда работают за единым `AgentSession` + `TabEvent`; нет двойных записей хуков в Claude; безопасный `switch-transport` без утечек процессов и гонок токенов. |
| **W5** | **UI для headless-режима, `apps/ui`, рефакторинг `manager.rs` и решение по бинарникам.** 1) Добавить рендер `TabTransport::Structured` в `hrn-tui` через `port_events.rs`. 2) Вынести `hrn-edge-wire` (при необходимости) + Rust golden JSON fixture тесты. 3) Ввести `crates/front/web` (`WebAssets { index_html, manifest_json, csp }`), собрать `apps/ui` (Web + Mobile PWA + ленивый `xterm.js` + перенос AES-GCM и security-ревью CSP для `hrn-relay`). 4) Разбить `crates/engine/mux/src/manager.rs` (`7.5k` LOC) на модули (`tab_lifecycle`, `workspace_ops`, `acp_bridge`, `subagent_ops`, `watchers`). 5) По `hyperfine`-цифрам из W0 принять решение, нужен ли второй `[[bin]]` в пакете `hrn`. | `apps/ui` собирается и валидируется против golden fixtures; `hrn-tui` и `apps/ui` отображают и `Structured`, и `Pty` вкладки; `manager.rs` декомпозирован. |
