//! Integration tests for Phase 1 `hrn-mux` IPC: hook-sink auth, horizontal tab-token isolation,
//! binary PTY WebSocket streaming, mux SSE events, and graceful daemon shutdown.

#![expect(
    clippy::unwrap_used,
    reason = "integration tests unwrap setup/assertions"
)]

use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use hrn_edge_http::WsEvent;
use hrn_edge_ipc::{
    AgentDriverKind, ApproveRequest, CreateSessionRequest, CreateTabRequest,
    CreateWorkspaceRequest, DaemonBackend, DaemonEvent, DaemonServer, HookIngestBody, IpcClient,
    MuxBackend, MuxConfigDto, MuxEvent, MuxEventEnvelope, MuxPtyAttachment, MuxStartupView,
    PaneSnapshotDto, PtyInputRequest, SendPromptRequest, SendPromptResponse, SessionSummaryDto,
    StartTurnRequest, SubBatchRequest, SubResultDto, SubSpawnRequest, SubWaitRequest,
    SubagentPaneDto, SubagentStatus, SubagentTier, TabDto, TabRole, TabStatus, WaitTabsMode,
    WaitTabsRequest, WaitTabsResponse, WorkspaceDto, ct_eq, post_hook_sync,
};
use hrn_kernel::{BoxFuture, HrnError, Result};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::broadcast;

struct DummyDaemonBackend;

impl DaemonBackend for DummyDaemonBackend {
    fn list_sessions(&self) -> BoxFuture<Result<Vec<SessionSummaryDto>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn create_session(&self, _req: CreateSessionRequest) -> BoxFuture<Result<SessionSummaryDto>> {
        Box::pin(async { Err(HrnError::Config("unused".to_owned())) })
    }
    fn start_turn(&self, _session_id: String, _req: StartTurnRequest) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn steer(&self, _session_id: String, _text: String) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn interrupt(&self, _session_id: String) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn approve(&self, _session_id: String, _req: ApproveRequest) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn subscribe(
        &self,
        _session_id: String,
    ) -> BoxFuture<Result<broadcast::Receiver<DaemonEvent>>> {
        let (tx, rx) = broadcast::channel(8);
        drop(tx);
        Box::pin(async move { Ok(rx) })
    }
}

type HookRecord = (String, Option<String>, String, String);

struct MockMuxBackend {
    hook_tokens: HashMap<String, String>,
    tab_tokens: HashMap<String, String>,
    ws_tokens: HashMap<String, String>,
    hooks_seen: Mutex<Vec<HookRecord>>,
    inputs_seen: Mutex<Vec<Vec<u8>>>,
    resizes_seen: Mutex<Vec<(u16, u16)>>,
    workspaces: Mutex<Vec<WorkspaceDto>>,
    tabs: Mutex<Vec<TabDto>>,
    config: Mutex<MuxConfigDto>,
    pty_tx: broadcast::Sender<Vec<u8>>,
    events_tx: broadcast::Sender<MuxEventEnvelope>,
    tab_events_replay: Mutex<Vec<hrn_edge_ipc::TabEventEnvelope>>,
    tab_events_tx: broadcast::Sender<hrn_edge_ipc::TabEventEnvelope>,
}

impl MockMuxBackend {
    fn new() -> Self {
        let mut hook_tokens = HashMap::new();
        hook_tokens.insert("tab_1".to_owned(), "hook-tok-1".to_owned());
        hook_tokens.insert("tab_2".to_owned(), "hook-tok-2".to_owned());
        let mut tab_tokens = HashMap::new();
        tab_tokens.insert("tab_1".to_owned(), "tab-tok-1".to_owned());
        tab_tokens.insert("tab_2".to_owned(), "tab-tok-2".to_owned());
        let mut ws_tokens = HashMap::new();
        ws_tokens.insert("ws_1".to_owned(), "ws-tok-1".to_owned());
        ws_tokens.insert("ws_2".to_owned(), "ws-tok-2".to_owned());
        let (pty_tx, _) = broadcast::channel(32);
        let (events_tx, _) = broadcast::channel(32);
        let (tab_events_tx, _) = broadcast::channel(32);
        let mut t0 = Self::sample_tab("tab_0", 0);
        t0.role = TabRole::Director;
        t0.is_conductor = true;
        t0.workspace_id = None;
        let mut t1 = Self::sample_tab("tab_1", 1);
        t1.workspace_id = Some("ws_1".to_owned());
        let mut t2 = Self::sample_tab("tab_2", 2);
        t2.workspace_id = Some("ws_2".to_owned());
        Self {
            hook_tokens,
            tab_tokens,
            ws_tokens,
            hooks_seen: Mutex::new(Vec::new()),
            inputs_seen: Mutex::new(Vec::new()),
            resizes_seen: Mutex::new(Vec::new()),
            workspaces: Mutex::new(Vec::new()),
            tabs: Mutex::new(vec![t0, t1, t2]),
            config: Mutex::new(MuxConfigDto::default()),
            pty_tx,
            events_tx,
            tab_events_replay: Mutex::new(Vec::new()),
            tab_events_tx,
        }
    }

    fn sample_tab(id: &str, index: usize) -> TabDto {
        TabDto {
            id: id.to_owned(),
            index,
            workspace_id: None,
            title: format!("Project {index}"),
            driver: AgentDriverKind::Hrn,
            transport: hrn_edge_ipc::TabTransport::Pty,
            cwd: ".".to_owned(),
            pane_id: format!("pane_{id}"),
            role: if index == 0 {
                TabRole::Director
            } else {
                TabRole::Session
            },
            is_conductor: index == 0,
            status: TabStatus::Idle,
            model: None,
            cli_session_id: None,
            transcript_path: None,
            last_message: None,
            chat_history: Vec::new(),
            capabilities: None,
            last_seq: 0,
            pending_approvals: 0,
            attention: hrn_edge_ipc::TabAttention::None,
            cols: 120,
            rows: 40,
            created_at_ms: 1,
            updated_at_ms: 1,
            exit_code: None,
            turn_done_at_ms: None,
            subagents: Vec::new(),
            queued_prompts: Vec::new(),
        }
    }
}

impl MuxBackend for MockMuxBackend {
    fn list_workspaces(&self) -> BoxFuture<Result<Vec<WorkspaceDto>>> {
        let list = self.workspaces.lock().unwrap().clone();
        Box::pin(async move { Ok(list) })
    }

    fn create_workspace(&self, req: CreateWorkspaceRequest) -> BoxFuture<Result<WorkspaceDto>> {
        let mut guard = self.workspaces.lock().unwrap();
        let idx = guard.len() + 1;
        let ws = WorkspaceDto {
            id: format!("ws_{idx}"),
            index: idx,
            name: req.name.unwrap_or_else(|| format!("space-{idx}")),
            cwd: req.cwd,
            git_branch: Some("main".to_owned()),
            created_at_ms: 1,
            updated_at_ms: 1,
        };
        guard.push(ws.clone());
        drop(guard);
        let _ = self.events_tx.send(MuxEventEnvelope {
            seq: 10,
            timestamp_ms: 10,
            event: MuxEvent::WorkspaceCreated {
                workspace: ws.clone(),
            },
        });
        Box::pin(async move { Ok(ws) })
    }

    fn rename_workspace(
        &self,
        workspace_id: String,
        name: String,
    ) -> BoxFuture<Result<WorkspaceDto>> {
        let mut guard = self.workspaces.lock().unwrap();
        let res = guard
            .iter_mut()
            .find(|w| w.id == workspace_id)
            .map(|w| {
                w.name = name;
                w.clone()
            })
            .ok_or_else(|| HrnError::NotFound(format!("unknown workspace `{workspace_id}`")));
        drop(guard);
        if let Ok(ws) = &res {
            let _ = self.events_tx.send(MuxEventEnvelope {
                seq: 11,
                timestamp_ms: 11,
                event: MuxEvent::WorkspaceUpdated {
                    workspace: ws.clone(),
                },
            });
        }
        Box::pin(async move { res })
    }

    fn close_workspace(&self, workspace_id: String) -> BoxFuture<Result<()>> {
        let mut guard = self.workspaces.lock().unwrap();
        let before = guard.len();
        guard.retain(|w| w.id != workspace_id);
        let removed = guard.len() != before;
        drop(guard);
        if removed {
            let _ = self.events_tx.send(MuxEventEnvelope {
                seq: 12,
                timestamp_ms: 12,
                event: MuxEvent::WorkspaceClosed { workspace_id },
            });
            Box::pin(async { Ok(()) })
        } else {
            Box::pin(async move {
                Err(HrnError::NotFound(format!(
                    "unknown workspace `{workspace_id}`"
                )))
            })
        }
    }

    fn list_tabs(&self) -> BoxFuture<Result<Vec<TabDto>>> {
        Box::pin(async {
            Ok(vec![
                Self::sample_tab("tab_1", 1),
                Self::sample_tab("tab_2", 2),
            ])
        })
    }

    fn get_tab(&self, tab_id: String) -> BoxFuture<Result<TabDto>> {
        Box::pin(async move { Ok(Self::sample_tab(&tab_id, 1)) })
    }

    fn create_tab(&self, req: CreateTabRequest) -> BoxFuture<Result<TabDto>> {
        let tx = self.events_tx.clone();
        Box::pin(async move {
            let mut tab = Self::sample_tab("tab_3", 3);
            tab.driver = req.driver;
            tab.workspace_id = req.workspace_id;
            let _ = tx.send(MuxEventEnvelope {
                seq: 1,
                timestamp_ms: 10,
                event: MuxEvent::TabCreated { tab: tab.clone() },
            });
            Ok(tab)
        })
    }

    fn rename_tab(&self, tab_id: String, title: String) -> BoxFuture<Result<TabDto>> {
        let tx = self.events_tx.clone();
        Box::pin(async move {
            let mut tab = Self::sample_tab(&tab_id, 1);
            tab.title = title;
            let _ = tx.send(MuxEventEnvelope {
                seq: 13,
                timestamp_ms: 13,
                event: MuxEvent::TabUpdated { tab: tab.clone() },
            });
            Ok(tab)
        })
    }

    fn send_prompt(
        &self,
        _tab_id: String,
        _req: SendPromptRequest,
    ) -> BoxFuture<Result<SendPromptResponse>> {
        Box::pin(async { Ok(SendPromptResponse::sent()) })
    }

    fn close_tab(&self, _tab_id: String) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn pane_snapshot(&self, pane_id: String) -> BoxFuture<Result<PaneSnapshotDto>> {
        Box::pin(async move {
            Ok(PaneSnapshotDto {
                pane_id,
                cols: 120,
                rows: 40,
                cursor_row: 0,
                cursor_col: 0,
                alive: true,
                screen_text: "hello mux".to_owned(),
                state_ansi_base64: B64.encode(b"hello mux"),
            })
        })
    }

    fn pane_input(&self, _pane_id: String, req: PtyInputRequest) -> BoxFuture<Result<()>> {
        let mut guard = self.inputs_seen.lock().unwrap();
        if let Some(b64) = req.data_base64
            && let Ok(raw) = B64.decode(b64)
        {
            guard.push(raw);
        } else if let Some(text) = req.text {
            guard.push(text.into_bytes());
        }
        Box::pin(async { Ok(()) })
    }

    fn pane_resize(&self, _pane_id: String, cols: u16, rows: u16) -> BoxFuture<Result<()>> {
        self.resizes_seen.lock().unwrap().push((cols, rows));
        Box::pin(async { Ok(()) })
    }

    fn attach_pane_pty(&self, _pane_id: String) -> BoxFuture<Result<MuxPtyAttachment>> {
        let rx = self.pty_tx.subscribe();
        Box::pin(async move {
            Ok(MuxPtyAttachment {
                cols: 120,
                rows: 40,
                initial_state: b"\x1b[2JINIT_SCREEN".to_vec(),
                output_rx: rx,
            })
        })
    }

    fn subscribe_mux_events(&self) -> BoxFuture<Result<broadcast::Receiver<MuxEventEnvelope>>> {
        let rx = self.events_tx.subscribe();
        Box::pin(async move { Ok(rx) })
    }

    fn verify_hook_token(&self, tab_id: &str, token: &str) -> bool {
        self.hook_tokens
            .get(tab_id)
            .is_some_and(|expected| ct_eq(expected.as_bytes(), token.as_bytes()))
    }

    fn ingest_hook(
        &self,
        tab_id: String,
        sub_id: Option<String>,
        body: HookIngestBody,
    ) -> BoxFuture<Result<()>> {
        self.hooks_seen
            .lock()
            .unwrap()
            .push((tab_id, sub_id, body.driver, body.event));
        Box::pin(async { Ok(()) })
    }

    fn verify_tab_token(&self, tab_id: &str, token: &str) -> bool {
        self.tab_tokens
            .get(tab_id)
            .is_some_and(|expected| ct_eq(expected.as_bytes(), token.as_bytes()))
    }

    fn sub_list(&self, tab_id: String) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        Box::pin(async move {
            Ok(vec![SubagentPaneDto {
                id: "sub_01".to_owned(),
                tab_id,
                pane_id: None,
                role: "scout".to_owned(),
                runtime: "hrn".to_owned(),
                model: None,
                tier: SubagentTier::TierA,
                status: SubagentStatus::Completed,
                prompt_preview: "inspect".to_owned(),
                summary: Some("done".to_owned()),
                artifact_path: None,
                worktree_path: None,
                patch_path: None,
                branch: None,
                started_at_ms: 1,
                finished_at_ms: Some(2),
                error: None,
            }])
        })
    }

    fn sub_spawn(
        &self,
        tab_id: String,
        req: SubSpawnRequest,
    ) -> BoxFuture<Result<SubagentPaneDto>> {
        Box::pin(async move {
            Ok(SubagentPaneDto {
                id: "sub_02".to_owned(),
                tab_id,
                pane_id: None,
                role: req.role,
                runtime: "hrn".to_owned(),
                model: req.model,
                tier: SubagentTier::TierA,
                status: SubagentStatus::Running,
                prompt_preview: req.prompt,
                summary: None,
                artifact_path: None,
                worktree_path: None,
                patch_path: None,
                branch: None,
                started_at_ms: 1,
                finished_at_ms: None,
                error: None,
            })
        })
    }

    fn sub_batch(
        &self,
        _tab_id: String,
        _req: SubBatchRequest,
    ) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn sub_wait(
        &self,
        _tab_id: String,
        _req: SubWaitRequest,
    ) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn sub_result(&self, tab_id: String, sub_id: String) -> BoxFuture<Result<SubResultDto>> {
        Box::pin(async move {
            Ok(SubResultDto {
                subagent: SubagentPaneDto {
                    id: sub_id,
                    tab_id,
                    pane_id: None,
                    role: "scout".to_owned(),
                    runtime: "hrn".to_owned(),
                    model: None,
                    tier: SubagentTier::TierA,
                    status: SubagentStatus::Completed,
                    prompt_preview: "inspect".to_owned(),
                    summary: Some("ok".to_owned()),
                    artifact_path: None,
                    worktree_path: None,
                    patch_path: None,
                    branch: None,
                    started_at_ms: 1,
                    finished_at_ms: Some(2),
                    error: None,
                },
                artifact_content: Some("# Artifact".to_owned()),
            })
        })
    }

    fn get_mux_config(&self) -> BoxFuture<Result<MuxConfigDto>> {
        let cfg = self.config.lock().unwrap().clone();
        Box::pin(async move { Ok(cfg) })
    }

    fn update_mux_config(&self, cfg: MuxConfigDto) -> BoxFuture<Result<MuxConfigDto>> {
        *self.config.lock().unwrap() = cfg.clone();
        let _ = self.events_tx.send(MuxEventEnvelope {
            seq: 20,
            timestamp_ms: 20,
            event: MuxEvent::ConfigUpdated {
                config: Box::new(cfg.clone()),
            },
        });
        Box::pin(async move { Ok(cfg) })
    }

    fn verify_workspace_token(&self, workspace_id: &str, token: &str) -> bool {
        self.ws_tokens
            .get(workspace_id)
            .is_some_and(|expected| ct_eq(expected.as_bytes(), token.as_bytes()))
    }

    fn verify_tab_workspace_token(&self, tab_id: &str, token: &str) -> bool {
        let tabs = self.tabs.lock().unwrap();
        let Some(tab) = tabs.iter().find(|t| t.id == tab_id) else {
            return false;
        };
        if tab.effective_role() == TabRole::Director {
            return false;
        }
        let Some(ws_id) = tab.workspace_id.as_deref() else {
            return false;
        };
        self.ws_tokens
            .get(ws_id)
            .is_some_and(|expected| ct_eq(expected.as_bytes(), token.as_bytes()))
    }

    fn side_query(
        &self,
        tab_id: String,
        req: hrn_edge_ipc::SideQueryRequest,
        caller_is_relay: bool,
    ) -> BoxFuture<Result<hrn_edge_ipc::SideQueryResponse>> {
        let tabs = self.tabs.lock().unwrap();
        let tab = tabs.iter().find(|t| t.id == tab_id).cloned();
        drop(tabs);
        Box::pin(async move {
            let Some(tab) = tab else {
                return Err(HrnError::Store(format!("unknown tab `{tab_id}`")));
            };
            if !req.read_only {
                return Err(HrnError::Auth("read_only=false forbidden".to_owned()));
            }
            Ok(hrn_edge_ipc::SideQueryResponse {
                answer: format!(
                    "answer({}): {} [relay={}]",
                    tab.id, req.prompt, caller_is_relay
                ),
                digest: format!("digest({})", tab.id),
                target_tab: tab.id,
                provider: req
                    .provider_override
                    .unwrap_or_else(|| "mock/default".to_owned()),
                skill_used: req.skill,
                redacted: false,
            })
        })
    }

    fn ws_side_query(
        &self,
        workspace_id: String,
        tab_id: String,
        req: hrn_edge_ipc::SideQueryRequest,
        caller_is_relay: bool,
    ) -> BoxFuture<Result<hrn_edge_ipc::SideQueryResponse>> {
        let belongs =
            self.tabs.lock().unwrap().iter().any(|t| {
                t.id == tab_id && t.workspace_id.as_deref() == Some(workspace_id.as_str())
            });
        if !belongs {
            return Box::pin(async move {
                Err(HrnError::Auth(format!(
                    "tab `{tab_id}` is outside workspace `{workspace_id}`"
                )))
            });
        }
        self.side_query(tab_id, req, caller_is_relay)
    }

    fn list_workspace_tabs(&self, workspace_id: String) -> BoxFuture<Result<Vec<TabDto>>> {
        let tabs: Vec<TabDto> = self
            .tabs
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.workspace_id.as_deref() == Some(workspace_id.as_str()))
            .cloned()
            .collect();
        Box::pin(async move { Ok(tabs) })
    }

    fn get_workspace_tab(&self, workspace_id: String, tab_id: String) -> BoxFuture<Result<TabDto>> {
        let found = self
            .tabs
            .lock()
            .unwrap()
            .iter()
            .find(|t| t.id == tab_id && t.workspace_id.as_deref() == Some(workspace_id.as_str()))
            .cloned();
        Box::pin(async move {
            found.ok_or_else(|| {
                HrnError::Auth(format!(
                    "tab `{tab_id}` does not belong to workspace `{workspace_id}`"
                ))
            })
        })
    }

    fn create_workspace_tab(
        &self,
        workspace_id: String,
        req: CreateTabRequest,
    ) -> BoxFuture<Result<TabDto>> {
        if req.effective_role() != TabRole::Session {
            return Box::pin(async {
                Err(HrnError::Auth(
                    "Sub-director may only spawn L1 Session tabs".to_owned(),
                ))
            });
        }
        let mut guard = self.tabs.lock().unwrap();
        let idx = guard.len() + 1;
        let mut tab = Self::sample_tab(&format!("tab_{idx}"), idx);
        tab.driver = req.driver;
        tab.workspace_id = Some(workspace_id);
        tab.role = TabRole::Session;
        tab.is_conductor = false;
        if let Some(title) = req.title {
            tab.title = title;
        }
        guard.push(tab.clone());
        Box::pin(async move { Ok(tab) })
    }

    fn send_workspace_prompt(
        &self,
        workspace_id: String,
        tab_id: String,
        _req: SendPromptRequest,
    ) -> BoxFuture<Result<SendPromptResponse>> {
        let ok =
            self.tabs.lock().unwrap().iter().any(|t| {
                t.id == tab_id && t.workspace_id.as_deref() == Some(workspace_id.as_str())
            });
        Box::pin(async move {
            if ok {
                Ok(SendPromptResponse::sent())
            } else {
                Err(HrnError::Auth("cross-workspace prompt denied".to_owned()))
            }
        })
    }

    fn rename_workspace_tab(
        &self,
        workspace_id: String,
        tab_id: String,
        title: String,
    ) -> BoxFuture<Result<TabDto>> {
        let mut guard = self.tabs.lock().unwrap();
        let res = guard
            .iter_mut()
            .find(|t| t.id == tab_id && t.workspace_id.as_deref() == Some(workspace_id.as_str()))
            .map(|t| {
                t.title = title;
                t.clone()
            })
            .ok_or_else(|| HrnError::Auth("cross-workspace rename denied".to_owned()));
        Box::pin(async move { res })
    }

    fn close_workspace_tab(&self, workspace_id: String, tab_id: String) -> BoxFuture<Result<()>> {
        let mut guard = self.tabs.lock().unwrap();
        let before = guard.len();
        guard.retain(|t| {
            !(t.id == tab_id && t.workspace_id.as_deref() == Some(workspace_id.as_str()))
        });
        let removed = guard.len() != before;
        Box::pin(async move {
            if removed {
                Ok(())
            } else {
                Err(HrnError::Auth("cross-workspace close denied".to_owned()))
            }
        })
    }

    fn workspace_pane_snapshot(
        &self,
        workspace_id: String,
        pane_id: String,
    ) -> BoxFuture<Result<PaneSnapshotDto>> {
        let ok = self.tabs.lock().unwrap().iter().any(|t| {
            t.pane_id == pane_id && t.workspace_id.as_deref() == Some(workspace_id.as_str())
        });
        Box::pin(async move {
            if ok {
                Ok(PaneSnapshotDto {
                    pane_id,
                    cols: 120,
                    rows: 40,
                    cursor_row: 0,
                    cursor_col: 0,
                    alive: true,
                    screen_text: "ws1 screen".to_owned(),
                    state_ansi_base64: B64.encode(b"ws1 screen"),
                })
            } else {
                Err(HrnError::Auth(
                    "cross-workspace pane snapshot denied".to_owned(),
                ))
            }
        })
    }

    fn wait_tabs(&self, req: WaitTabsRequest) -> BoxFuture<Result<WaitTabsResponse>> {
        let tabs = self.tabs.lock().unwrap().clone();
        Box::pin(async move {
            let matched: Vec<TabDto> = tabs
                .into_iter()
                .filter(|t| req.tab_ids.is_empty() || req.tab_ids.contains(&t.id))
                .collect();
            let matched_tab_ids = matched.iter().map(|t| t.id.clone()).collect();
            Ok(WaitTabsResponse {
                timed_out: false,
                matched_tab_ids,
                tabs: matched,
            })
        })
    }

    fn wait_workspace_tabs(
        &self,
        workspace_id: String,
        req: WaitTabsRequest,
    ) -> BoxFuture<Result<WaitTabsResponse>> {
        let tabs = self.tabs.lock().unwrap().clone();
        Box::pin(async move {
            let matched: Vec<TabDto> = tabs
                .into_iter()
                .filter(|t| t.workspace_id.as_deref() == Some(workspace_id.as_str()))
                .filter(|t| req.tab_ids.is_empty() || req.tab_ids.contains(&t.id))
                .collect();
            let matched_tab_ids = matched.iter().map(|t| t.id.clone()).collect();
            Ok(WaitTabsResponse {
                timed_out: false,
                matched_tab_ids,
                tabs: matched,
            })
        })
    }

    fn subscribe_tab_events(
        &self,
        tab_id: String,
        after_seq: u64,
    ) -> BoxFuture<Result<hrn_edge_ipc::TabEventsAttachment>> {
        let live_rx = self.tab_events_tx.subscribe();
        let replay: Vec<hrn_edge_ipc::TabEventEnvelope> = self
            .tab_events_replay
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.tab_id == tab_id && e.seq > after_seq)
            .cloned()
            .collect();
        Box::pin(async move { Ok(hrn_edge_ipc::TabEventsAttachment { replay, live_rx }) })
    }

    fn read_tab_artifact(
        &self,
        tab_id: String,
        artifact_id: String,
    ) -> BoxFuture<Result<hrn_edge_ipc::TabArtifact>> {
        let res = if tab_id == "tab_1" && artifact_id == "tool-1-1.txt" {
            Ok(hrn_edge_ipc::TabArtifact {
                mime: "text/plain; charset=utf-8".to_owned(),
                bytes: b"full tool output".to_vec(),
            })
        } else {
            Err(HrnError::NotFound(format!(
                "unknown artifact `{artifact_id}`"
            )))
        };
        Box::pin(async move { res })
    }

    fn switch_tab_transport(
        &self,
        tab_id: String,
        req: hrn_edge_ipc::SwitchTransportRequest,
    ) -> BoxFuture<Result<TabDto>> {
        let mut guard = self.tabs.lock().unwrap();
        let res = match guard.iter_mut().find(|t| t.id == tab_id) {
            None => Err(HrnError::NotFound(format!("unknown tab `{tab_id}`"))),
            Some(tab) => {
                if tab.status == TabStatus::Working && !req.force {
                    Err(HrnError::Conflict(format!("tab `{tab_id}` is working")))
                } else {
                    tab.transport = req.transport;
                    Ok(tab.clone())
                }
            }
        };
        Box::pin(async move { res })
    }
}

#[tokio::test]
async fn mux_hooks_horizontal_isolation_and_binary_pty_ws_roundtrip() {
    let mux = Arc::new(MockMuxBackend::new());
    let listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let handle = DaemonServer::bind_with_mux(
        listen,
        "admin-secret".to_owned(),
        "host-fp".to_owned(),
        Arc::new(DummyDaemonBackend),
        Some(Arc::clone(&mux) as Arc<dyn MuxBackend>),
    )
    .await
    .expect("bind daemon with mux");
    let addr = handle.addr();

    // 1. Synchronous hook-sink succeeds with matching per-tab token and rejects cross-tab token.
    let hook_url = format!("http://{addr}/api/hooks/tab_1");
    let body = HookIngestBody {
        driver: "claude".to_owned(),
        event: "Stop".to_owned(),
        payload: serde_json::json!({"last_assistant_message": "done"}),
    };
    let hook_url_clone = hook_url.clone();
    let body_clone = body.clone();
    let ok_status = tokio::task::spawn_blocking(move || {
        post_hook_sync(&hook_url_clone, "hook-tok-1", &body_clone)
    })
    .await
    .expect("join")
    .expect("valid hook token succeeds");
    assert_eq!(ok_status, 200);

    let bad_hook =
        tokio::task::spawn_blocking(move || post_hook_sync(&hook_url, "hook-tok-2", &body))
            .await
            .expect("join");
    assert!(
        bad_hook.is_err(),
        "tab_2 hook token must be rejected on tab_1"
    );
    assert_eq!(mux.hooks_seen.lock().unwrap().len(), 1);

    // 2. Horizontal isolation wall: tab_1 token can access tab_1/sub, NEVER tab_2/sub or admin /v1/mux/tabs.
    let tab1_client = IpcClient::new(addr, "tab-tok-1".to_owned(), None).expect("client");
    let subs = tab1_client
        .sub_list("tab_1")
        .await
        .expect("own tab sub list ok");
    assert_eq!(subs.len(), 1);
    let cross_err = tab1_client
        .sub_list("tab_2")
        .await
        .expect_err("cross-tab denied");
    assert!(matches!(cross_err, HrnError::Auth(_)), "got {cross_err:?}");
    let admin_err = tab1_client
        .list_tabs()
        .await
        .expect_err("tab token cannot list all tabs");
    assert!(matches!(admin_err, HrnError::Auth(_)), "got {admin_err:?}");

    // 3. Admin client can stream binary PTY WebSocket (initial state + live chunks + input + resize).
    let admin = IpcClient::new(addr, "admin-secret".to_owned(), Some("host-fp".to_owned()))
        .expect("admin client");
    let mut ws = admin
        .connect_pane_ws("pane_tab_1")
        .await
        .expect("connect ws");
    let init = tokio::time::timeout(Duration::from_secs(5), ws.next_event())
        .await
        .expect("init timeout")
        .expect("init ws event");
    assert_eq!(init, WsEvent::Binary(b"\x1b[2JINIT_SCREEN".to_vec()));

    let _ = mux.pty_tx.send(b"LIVE_BYTES".to_vec());
    let live = tokio::time::timeout(Duration::from_secs(5), ws.next_event())
        .await
        .expect("live timeout")
        .expect("live ws event");
    assert_eq!(live, WsEvent::Binary(b"LIVE_BYTES".to_vec()));

    ws.send_input(b"ls\r").await.expect("send input");
    ws.send_resize(140, 44).await.expect("send resize");
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        mux.inputs_seen.lock().unwrap().as_slice(),
        &[b"ls\r".to_vec()]
    );
    assert_eq!(mux.resizes_seen.lock().unwrap().as_slice(), &[(140, 44)]);
    let _ = ws.send_close().await;

    // 4. Graceful remote shutdown via POST /v1/shutdown.
    let mut shutdown_rx = handle.subscribe_shutdown();
    admin.shutdown().await.expect("shutdown call");
    let _ = tokio::time::timeout(Duration::from_secs(5), shutdown_rx.changed())
        .await
        .expect("shutdown signal");
    assert!(*shutdown_rx.borrow());
    handle.shutdown().await;
}

#[tokio::test]
async fn mux_workspaces_and_rename_http_and_sse_roundtrip() {
    let mux = Arc::new(MockMuxBackend::new());
    let listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let handle = DaemonServer::bind_with_mux(
        listen,
        "admin-secret".to_owned(),
        "host-fp".to_owned(),
        Arc::new(DummyDaemonBackend),
        Some(Arc::clone(&mux) as Arc<dyn MuxBackend>),
    )
    .await
    .expect("bind daemon with mux");
    let addr = handle.addr();

    let admin = IpcClient::new(addr, "admin-secret".to_owned(), Some("host-fp".to_owned()))
        .expect("admin client");
    let tab1_client = IpcClient::new(addr, "tab-tok-1".to_owned(), None).expect("tab client");

    // Tab-scoped bearer cannot access admin workspace routes.
    assert!(matches!(
        tab1_client.list_workspaces().await.expect_err("denied"),
        HrnError::Auth(_)
    ));

    let mut sse = admin
        .subscribe_mux_events()
        .await
        .expect("subscribe mux SSE");

    // Create -> list -> rename -> close workspace + rename tab.
    let ws = admin
        .create_workspace(&CreateWorkspaceRequest {
            cwd: "/proj/harness".to_owned(),
            name: Some("harness".to_owned()),
        })
        .await
        .expect("create workspace");
    assert_eq!(ws.id, "ws_1");
    assert_eq!(ws.name, "harness");
    let ev1 = tokio::time::timeout(Duration::from_secs(5), sse.next_event())
        .await
        .expect("ws created timeout")
        .expect("ws created ok")
        .expect("ws created event");
    assert!(matches!(ev1.event, MuxEvent::WorkspaceCreated { .. }));

    let spaces = admin.list_workspaces().await.expect("list workspaces");
    assert_eq!(spaces.len(), 1);

    let renamed = admin
        .rename_workspace(&ws.id, "harness-core".to_owned())
        .await
        .expect("rename workspace");
    assert_eq!(renamed.name, "harness-core");
    let ev2 = tokio::time::timeout(Duration::from_secs(5), sse.next_event())
        .await
        .expect("ws updated timeout")
        .expect("ws updated ok")
        .expect("ws updated event");
    assert!(matches!(ev2.event, MuxEvent::WorkspaceUpdated { .. }));

    let renamed_tab = admin
        .rename_tab("tab_1", "dev-shell".to_owned())
        .await
        .expect("rename tab");
    assert_eq!(renamed_tab.title, "dev-shell");
    let ev3 = tokio::time::timeout(Duration::from_secs(5), sse.next_event())
        .await
        .expect("tab updated timeout")
        .expect("tab updated ok")
        .expect("tab updated event");
    assert!(matches!(ev3.event, MuxEvent::TabUpdated { .. }));

    admin
        .close_workspace(&ws.id)
        .await
        .expect("close workspace");
    let ev4 = tokio::time::timeout(Duration::from_secs(5), sse.next_event())
        .await
        .expect("ws closed timeout")
        .expect("ws closed ok")
        .expect("ws closed event");
    assert!(matches!(ev4.event, MuxEvent::WorkspaceClosed { .. }));
    let workspaces = admin.list_workspaces().await.expect("list empty");
    assert!(workspaces.is_empty(), "{workspaces:?}");

    handle.shutdown().await;
}

#[tokio::test]
async fn mux_config_get_and_put_roundtrip() {
    let mux = Arc::new(MockMuxBackend::new());
    let listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let handle = DaemonServer::bind_with_mux(
        listen,
        "admin-secret".to_owned(),
        "host-fp".to_owned(),
        Arc::new(DummyDaemonBackend),
        Some(Arc::clone(&mux) as Arc<dyn MuxBackend>),
    )
    .await
    .expect("bind daemon with mux");
    let addr = handle.addr();

    let admin = IpcClient::new(addr, "admin-secret".to_owned(), Some("host-fp".to_owned()))
        .expect("admin client");
    let ws1 = IpcClient::new(addr, "ws-tok-1".to_owned(), None).expect("ws1 client");

    assert!(matches!(
        ws1.get_mux_config()
            .await
            .expect_err("ws token denied on config"),
        HrnError::Auth(_)
    ));
    let mut cfg = admin.get_mux_config().await.expect("get_mux_config");
    assert!(!cfg.configured);
    assert!(cfg.orchestrator_notify);
    assert_eq!(cfg.notify_max_per_hour, 30);
    cfg.configured = true;
    cfg.startup = MuxStartupView::Director;
    cfg.director.driver = AgentDriverKind::Claude;
    cfg.subdirector.driver = AgentDriverKind::Codex;
    cfg.orchestrator_notify = false;
    cfg.notify_max_per_hour = 12;
    let saved = admin
        .update_mux_config(&cfg)
        .await
        .expect("update_mux_config");
    assert!(saved.configured);
    assert_eq!(saved.startup, MuxStartupView::Director);
    assert_eq!(saved.director.driver, AgentDriverKind::Claude);
    assert_eq!(saved.subdirector.driver, AgentDriverKind::Codex);
    assert!(!saved.orchestrator_notify);
    assert_eq!(saved.notify_max_per_hour, 12);

    handle.shutdown().await;
}

#[tokio::test]
async fn workspace_token_enforces_subdirector_isolation() {
    let mux = Arc::new(MockMuxBackend::new());
    let listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let handle = DaemonServer::bind_with_mux(
        listen,
        "admin-secret".to_owned(),
        "host-fp".to_owned(),
        Arc::new(DummyDaemonBackend),
        Some(Arc::clone(&mux) as Arc<dyn MuxBackend>),
    )
    .await
    .expect("bind daemon with mux");
    let addr = handle.addr();
    let ws1 = IpcClient::new(addr, "ws-tok-1".to_owned(), None).expect("ws1 client");

    // 1. L2 workspace token (`ws_1`) can list/create/prompt/rename/snapshot/close ONLY `ws_1`.
    let ws1_tabs = ws1.ws_list_tabs("ws_1").await.expect("ws1 list");
    assert_eq!(ws1_tabs.len(), 1);
    assert_eq!(ws1_tabs[0].id, "tab_1");

    let created = ws1
        .ws_create_tab(
            "ws_1",
            &CreateTabRequest {
                driver: AgentDriverKind::Shell,
                cwd: ".".to_owned(),
                workspace_id: Some("ws_1".to_owned()),
                title: Some("worker-1".to_owned()),
                model: None,
                role: TabRole::Session,
                is_conductor: false,
                cols: None,
                rows: None,
                initial_prompt: None,
                notify_tab_id: None,
                resume_session_id: None,
                fresh: false,
                transport: None,
                auto_approve: None,
            },
        )
        .await
        .expect("ws1 create session");
    assert_eq!(created.workspace_id.as_deref(), Some("ws_1"));

    let renamed = ws1
        .ws_rename_tab("ws_1", &created.id, "worker-1-v2".to_owned())
        .await
        .expect("ws1 rename");
    assert_eq!(renamed.title, "worker-1-v2");
    ws1.ws_send_tab_prompt("ws_1", &created.id, "hi".to_owned())
        .await
        .expect("ws1 prompt");
    let waited = ws1
        .ws_wait_tabs(
            "ws_1",
            &WaitTabsRequest {
                tab_ids: vec![created.id.clone()],
                any: true,
                mode: WaitTabsMode::Idle,
                timeout_secs: Some(5),
            },
        )
        .await
        .expect("ws1 wait");
    assert!(!waited.timed_out);
    assert_eq!(waited.matched_tab_ids, vec![created.id.clone()]);
    assert_eq!(waited.tabs.len(), 1);
    let snap = ws1
        .ws_pane_snapshot("ws_1", "pane_tab_1")
        .await
        .expect("ws1 snapshot");
    assert_eq!(snap.screen_text, "ws1 screen");
    ws1.ws_close_tab("ws_1", &created.id)
        .await
        .expect("ws1 close");

    // 2. Cross-workspace, role escalation, Director tab, and admin endpoints MUST be denied.
    assert_ws1_isolation_denials(&ws1).await;

    handle.shutdown().await;
}

async fn assert_ws1_isolation_denials(ws1: &IpcClient) {
    assert!(matches!(
        ws1.ws_wait_tabs(
            "ws_2",
            &WaitTabsRequest {
                tab_ids: Vec::new(),
                any: true,
                mode: WaitTabsMode::Idle,
                timeout_secs: Some(5),
            },
        )
        .await,
        Err(HrnError::Auth(_))
    ));
    assert!(matches!(
        ws1.wait_tabs(&WaitTabsRequest {
            tab_ids: Vec::new(),
            any: true,
            mode: WaitTabsMode::Idle,
            timeout_secs: Some(5),
        })
        .await,
        Err(HrnError::Auth(_))
    ));
    assert!(matches!(
        ws1.ws_list_tabs("ws_2").await,
        Err(HrnError::Auth(_))
    ));
    assert!(matches!(
        ws1.ws_get_tab("ws_1", "tab_2").await,
        Err(HrnError::Auth(_))
    ));
    assert!(matches!(
        ws1.ws_get_tab("ws_1", "tab_0").await,
        Err(HrnError::Auth(_))
    ));
    assert!(matches!(
        ws1.ws_create_tab(
            "ws_1",
            &CreateTabRequest {
                driver: AgentDriverKind::Hrn,
                cwd: ".".to_owned(),
                workspace_id: Some("ws_1".to_owned()),
                title: None,
                model: None,
                role: TabRole::Director,
                is_conductor: true,
                cols: None,
                rows: None,
                initial_prompt: None,
                notify_tab_id: None,
                resume_session_id: None,
                fresh: false,
                transport: None,
                auto_approve: None,
            },
        )
        .await,
        Err(HrnError::Auth(_))
    ));
    assert!(matches!(
        ws1.list_workspaces().await,
        Err(HrnError::Auth(_))
    ));
    assert!(matches!(ws1.shutdown().await, Err(HrnError::Auth(_))));
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end HTTP SSE test covering replay, duplicate suppression, and ephemeral deltas"
)]
async fn tab_events_sse_replay_dedup_and_ephemeral_deltas() {
    let mux = Arc::new(MockMuxBackend::new());
    {
        let mut rep = mux.tab_events_replay.lock().unwrap();
        rep.push(hrn_edge_ipc::TabEventEnvelope {
            tab_id: "tab_1".to_owned(),
            seq: 1,
            generation: 1,
            timestamp_ms: 100,
            turn_id: Some("t1".to_owned()),
            step_id: None,
            sub_id: None,
            event: hrn_edge_ipc::TabEvent::TurnStart {
                turn_id: "t1".to_owned(),
                user_text: "first".to_owned(),
                client_msg_id: Some("m1".to_owned()),
            },
        });
        rep.push(hrn_edge_ipc::TabEventEnvelope {
            tab_id: "tab_1".to_owned(),
            seq: 2,
            generation: 1,
            timestamp_ms: 101,
            turn_id: Some("t1".to_owned()),
            step_id: None,
            sub_id: None,
            event: hrn_edge_ipc::TabEvent::AssistantMessage {
                text: "done".to_owned(),
                thinking: None,
            },
        });
    }
    let listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let handle = DaemonServer::bind_with_mux(
        listen,
        "admin-secret".to_owned(),
        "host-fp".to_owned(),
        Arc::new(DummyDaemonBackend),
        Some(Arc::clone(&mux) as Arc<dyn MuxBackend>),
    )
    .await
    .expect("bind daemon with mux");
    let client = IpcClient::new(
        handle.addr(),
        "admin-secret".to_owned(),
        Some("host-fp".to_owned()),
    )
    .expect("ipc client");

    let mut stream = client
        .subscribe_tab_events("tab_1", 1)
        .await
        .expect("subscribe_tab_events");

    // Replay yields seq=2 (skips seq=1 because after_seq=1).
    let ev1 = tokio::time::timeout(Duration::from_secs(3), stream.next_event())
        .await
        .expect("replay timeout")
        .expect("decode seq=2")
        .expect("stream open");
    assert_eq!(ev1.seq, 2);

    // Broadcast a duplicate seq=2 (must be deduplicated), an ephemeral delta seq=0 (must pass),
    // and a new durable seq=3 (must pass).
    let _ = mux.tab_events_tx.send(ev1.clone());
    let _ = mux.tab_events_tx.send(hrn_edge_ipc::TabEventEnvelope {
        tab_id: "tab_1".to_owned(),
        seq: 0,
        generation: 1,
        timestamp_ms: 102,
        turn_id: Some("t2".to_owned()),
        step_id: None,
        sub_id: None,
        event: hrn_edge_ipc::TabEvent::TextDelta {
            delta: "hi".to_owned(),
            block_id: Some("b1".to_owned()),
        },
    });
    let _ = mux.tab_events_tx.send(hrn_edge_ipc::TabEventEnvelope {
        tab_id: "tab_1".to_owned(),
        seq: 3,
        generation: 1,
        timestamp_ms: 103,
        turn_id: Some("t2".to_owned()),
        step_id: None,
        sub_id: None,
        event: hrn_edge_ipc::TabEvent::TurnDone {
            turn_id: "t2".to_owned(),
            model: Some("mock".to_owned()),
            text: "hi".to_owned(),
            usage: None,
            context_window: None,
            context_used: None,
        },
    });

    let live_delta = tokio::time::timeout(Duration::from_secs(3), stream.next_event())
        .await
        .expect("delta timeout")
        .expect("decode delta")
        .expect("stream open");
    assert_eq!(live_delta.seq, 0);
    assert!(matches!(
        live_delta.event,
        hrn_edge_ipc::TabEvent::TextDelta { ref delta, .. } if delta == "hi"
    ));

    let live_durable = tokio::time::timeout(Duration::from_secs(3), stream.next_event())
        .await
        .expect("durable timeout")
        .expect("decode seq=3")
        .expect("stream open");
    assert_eq!(live_durable.seq, 3);

    // Verify `POST /v1/mux/tabs/tab_1/switch-transport` returns 409 Conflict when Working + !force,
    // and succeeds when force=true.
    {
        let mut tabs = mux.tabs.lock().unwrap();
        if let Some(t) = tabs.iter_mut().find(|t| t.id == "tab_1") {
            t.status = TabStatus::Working;
        }
    }
    let conflict = client
        .switch_tab_transport(
            "tab_1",
            &hrn_edge_ipc::SwitchTransportRequest {
                transport: hrn_edge_ipc::TabTransport::Structured {
                    protocol: hrn_edge_ipc::StructuredProtocol::ClaudeStreamJson,
                },
                force: false,
            },
        )
        .await
        .expect_err("Working without force must return HTTP 409");
    assert!(
        conflict.to_string().contains("409"),
        "expected HTTP 409 Conflict, got: {conflict}"
    );
    let switched = client
        .switch_tab_transport(
            "tab_1",
            &hrn_edge_ipc::SwitchTransportRequest {
                transport: hrn_edge_ipc::TabTransport::Structured {
                    protocol: hrn_edge_ipc::StructuredProtocol::ClaudeStreamJson,
                },
                force: true,
            },
        )
        .await
        .expect("force switch succeeds");
    assert_eq!(
        switched.transport,
        hrn_edge_ipc::TabTransport::Structured {
            protocol: hrn_edge_ipc::StructuredProtocol::ClaudeStreamJson,
        }
    );

    handle.shutdown().await;
}

async fn raw_get_status(addr: SocketAddr, path: &str, token: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
    );
    sock.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut buf)).await;
    let text = String::from_utf8_lossy(&buf);
    text.lines().next().unwrap_or_default().to_owned()
}

#[tokio::test]
async fn tab_artifact_route_serves_body_and_enforces_auth_and_ids() {
    let mux = Arc::new(MockMuxBackend::new());
    let listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let handle = DaemonServer::bind_with_mux(
        listen,
        "admin-secret".to_owned(),
        "host-fp".to_owned(),
        Arc::new(DummyDaemonBackend),
        Some(Arc::clone(&mux) as Arc<dyn MuxBackend>),
    )
    .await
    .expect("bind daemon with mux");
    let client = IpcClient::new(
        handle.addr(),
        "admin-secret".to_owned(),
        Some("host-fp".to_owned()),
    )
    .expect("ipc client");

    let art = client
        .tab_artifact("tab_1", "tool-1-1.txt")
        .await
        .expect("artifact 200");
    assert_eq!(art.bytes, b"full tool output");
    assert_eq!(art.mime, "text/plain; charset=utf-8");

    let missing = client
        .tab_artifact("tab_1", "tool-9-9.txt")
        .await
        .expect_err("unknown artifact must 404");
    assert!(matches!(missing, HrnError::NotFound(_)), "got {missing:?}");

    let bad_client = IpcClient::new(
        handle.addr(),
        "wrong-token".to_owned(),
        Some("host-fp".to_owned()),
    )
    .expect("bad client");
    let denied = bad_client
        .tab_artifact("tab_1", "tool-1-1.txt")
        .await
        .expect_err("wrong token must be rejected");
    assert!(matches!(denied, HrnError::Auth(_)), "got {denied:?}");

    // A tab token is not an admin token.
    let status = raw_get_status(
        handle.addr(),
        "/v1/mux/tabs/tab_1/artifacts/tool-1-1.txt",
        "tab-tok-1",
    )
    .await;
    assert!(status.contains(" 401"), "tab token status: {status}");
    for path in [
        "/v1/mux/tabs/tab_1/artifacts/..",
        "/v1/mux/tabs/tab_1/artifacts/..%2F..%2Ftab_events.sqlite",
        "/v1/mux/tabs/tab_1/artifacts/.hidden",
    ] {
        let status = raw_get_status(handle.addr(), path, "admin-secret").await;
        assert!(status.contains(" 400"), "{path}: {status}");
    }
    let status = raw_get_status(
        handle.addr(),
        "/v1/mux/tabs/tab_1/artifacts/tool-1-1.txt",
        "admin-secret",
    )
    .await;
    assert!(status.contains(" 200"), "admin status: {status}");

    handle.shutdown().await;
}

async fn raw_post_side_query(
    addr: SocketAddr,
    path: &str,
    token: Option<&str>,
    extra_headers: &[(&str, &str)],
    body: &str,
) -> (String, String) {
    use std::fmt::Write as _;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut req = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    if let Some(tok) = token {
        let _ = write!(req, "Authorization: Bearer {tok}\r\n");
    }
    for &(k, v) in extra_headers {
        let _ = write!(req, "{k}: {v}\r\n");
    }
    req.push_str("\r\n");
    req.push_str(body);
    sock.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut buf)).await;
    let text = String::from_utf8_lossy(&buf).into_owned();
    let status = text.lines().next().unwrap_or_default().to_owned();
    let resp_body = text
        .split_once("\r\n\r\n")
        .map_or_else(String::new, |(_, b)| b.to_owned());
    (status, resp_body)
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "integration test covers admin, ws-scoped, cross-ws, oracle, origin, read-only, and zero-mutation checks"
)]
async fn side_query_route_enforces_admin_and_ws_scope_readonly_and_no_tab_mutation() {
    let mux = Arc::new(MockMuxBackend::new());
    let listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let handle = DaemonServer::bind_with_mux(
        listen,
        "admin-secret".to_owned(),
        "host-fp".to_owned(),
        Arc::new(DummyDaemonBackend),
        Some(Arc::clone(&mux) as Arc<dyn MuxBackend>),
    )
    .await
    .expect("bind daemon with mux");

    let before_tabs = mux.tabs.lock().unwrap().clone();

    // 1. Admin client (`HRN_HUB_ADMIN`) can side-query any tab (including Director #0).
    let admin = IpcClient::new(
        handle.addr(),
        "admin-secret".to_owned(),
        Some("host-fp".to_owned()),
    )
    .expect("admin client");
    let resp = admin
        .side_query(
            "tab_0",
            &hrn_edge_ipc::SideQueryRequest {
                prompt: "status?".to_owned(),
                thread_digest: Some("thread summary".to_owned()),
                skill: Some("rust-debug".to_owned()),
                read_only: true,
                max_tool_calls: Some(0),
                provider_override: Some("fast".to_owned()),
            },
        )
        .await
        .expect("admin side-query tab_0");
    assert_eq!(resp.target_tab, "tab_0");
    assert_eq!(resp.provider, "fast");
    assert_eq!(resp.skill_used.as_deref(), Some("rust-debug"));
    assert!(resp.answer.contains("relay=false"));

    // 2. Relay header sets caller_is_relay=true and succeeds with read_only=true.
    let relay_resp = admin
        .side_query_as_relay(
            "tab_1",
            &hrn_edge_ipc::SideQueryRequest {
                prompt: "relay q".to_owned(),
                thread_digest: None,
                skill: None,
                read_only: true,
                max_tool_calls: Some(0),
                provider_override: None,
            },
        )
        .await
        .expect("relay side-query tab_1");
    assert_eq!(relay_resp.target_tab, "tab_1");
    assert!(relay_resp.answer.contains("relay=true"));

    // 3. `HRN_WS_TOKEN` for ws_1 can side-query tab_1 directly on `/v1/tabs/tab_1/side-query`
    //    AND via `/v1/ws/ws_1/tabs/tab_1/side-query`.
    let ws1 = IpcClient::new(handle.addr(), "ws-tok-1".to_owned(), None).expect("ws1 client");
    let ws1_direct = ws1
        .side_query(
            "tab_1",
            &hrn_edge_ipc::SideQueryRequest {
                prompt: "ws1 direct".to_owned(),
                thread_digest: None,
                skill: None,
                read_only: true,
                max_tool_calls: None,
                provider_override: None,
            },
        )
        .await
        .expect("ws_1 token authorized for tab_1");
    assert_eq!(ws1_direct.target_tab, "tab_1");

    let ws1_scoped = ws1
        .ws_side_query(
            "ws_1",
            "tab_1",
            &hrn_edge_ipc::SideQueryRequest {
                prompt: "ws1 scoped".to_owned(),
                thread_digest: None,
                skill: None,
                read_only: true,
                max_tool_calls: None,
                provider_override: None,
            },
        )
        .await
        .expect("ws_1 scoped route authorized for tab_1");
    assert_eq!(ws1_scoped.target_tab, "tab_1");

    // 4. Cross-workspace, Director #0, unknown tab (no oracle!), L1 tab token, and hook token
    //    must ALL uniformly return 403 Forbidden.
    let body = r#"{"prompt":"probe","read_only":true}"#;
    for (path, tok, label) in [
        ("/v1/tabs/tab_2/side-query", Some("ws-tok-1"), "other ws"),
        ("/v1/tabs/tab_0/side-query", Some("ws-tok-1"), "director"),
        (
            "/v1/tabs/tab_999/side-query",
            Some("ws-tok-1"),
            "unknown tab no oracle",
        ),
        (
            "/v1/tabs/tab_1/side-query",
            Some("tab-tok-1"),
            "L1 tab token",
        ),
        (
            "/v1/tabs/tab_1/side-query",
            Some("hook-tok-1"),
            "hook token",
        ),
        (
            "/v1/ws/ws_1/tabs/tab_2/side-query",
            Some("ws-tok-1"),
            "ws scoped cross-ws",
        ),
    ] {
        let (status, _) = raw_post_side_query(handle.addr(), path, tok, &[], body).await;
        assert!(
            status.contains(" 403"),
            "{label} ({path}): expected 403, got {status}"
        );
    }

    // 5. Missing bearer token -> 401; Origin header -> 403; read_only=false -> 403.
    let (no_auth, _) =
        raw_post_side_query(handle.addr(), "/v1/tabs/tab_1/side-query", None, &[], body).await;
    assert!(no_auth.contains(" 401"), "missing auth: {no_auth}");

    let (origin_rej, _) = raw_post_side_query(
        handle.addr(),
        "/v1/tabs/tab_1/side-query",
        Some("admin-secret"),
        &[("Origin", "https://evil.example")],
        body,
    )
    .await;
    assert!(origin_rej.contains(" 403"), "Origin header: {origin_rej}");

    let (mut_rej, _) = raw_post_side_query(
        handle.addr(),
        "/v1/tabs/tab_1/side-query",
        Some("admin-secret"),
        &[("X-Hrn-Relay", "1")],
        r#"{"prompt":"pwn","read_only":false}"#,
    )
    .await;
    assert!(mut_rej.contains(" 403"), "read_only=false: {mut_rej}");

    // 6. Zero mutation invariant on target tabs and PTY inputs.
    assert_eq!(*mux.tabs.lock().unwrap(), before_tabs);
    assert!(mux.inputs_seen.lock().unwrap().is_empty());

    handle.shutdown().await;
}
